/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Evaluates a SPARQL 1.2 RL rule set over Turtle data and prints the inference graph:
//! `srl_reason [--strat spec|chains] [--check syntax|wellformed|strat] [--expect FILE] [--proof]
//! [--timing] <rules.srl> [data.ttl…]`
//!
//! The output is the inference graph as N-Triples 1.2.
//!
//! - `--strat chains` stratifies by chain stratification instead of the specification's
//!   algorithm, with head blank nodes as Skolem terms of their firing
//! - `--check` only parses, checks well-formedness, or stratifies, printing nothing
//! - `--proof` prints a `pe:` proof of the inference graph instead of the graph: every inferred
//!   triple with the rule step, or the data file, it rests on
//! - `--expect FILE` compares the inference graph with the Turtle in FILE, up to blank node
//!   names and with numbers by value, and prints what differs
//! - `--timing` writes `reasoning_ms=…` to stderr: loading and evaluation, not reading files
//!
//! Exit codes: 0 done (or the graphs agree), 1 any other error, 2 bad arguments, 3 the rule set
//! uses a feature reported as unsupported, 4 a rule is not well-formed, 5 the rule set does not
//! stratify, 6 the inference graph differs from `--expect`.

use n3::srl::{iso, output, parse_ruleset, parse_turtle, SrlReasoner, Stratification};
use n3::syntax::Document;
use n3::N3Error;
use std::process::ExitCode;
use std::time::Instant;

const UNSUPPORTED: u8 = 3;
const NOT_WELL_FORMED: u8 = 4;
const UNSTRATIFIABLE: u8 = 5;
const DIFFERS: u8 = 6;

#[derive(Default)]
struct Options {
    rules: String,
    data: Vec<String>,
    check: Option<String>,
    expect: Option<String>,
    timing: bool,
    chains: bool,
    proof: bool,
}

fn file_base(path: &str) -> String {
    match std::fs::canonicalize(path) {
        Ok(absolute) => format!("file://{}", absolute.display()),
        Err(_) => format!("file://{path}"),
    }
}

fn read(path: &str) -> Result<String, N3Error> {
    std::fs::read_to_string(path).map_err(|e| N3Error::syntax(format!("cannot read {path}: {e}")))
}

/// The file name a proof attributes a data file's facts to
fn label(path: &str) -> String {
    std::path::Path::new(path).file_name().map_or_else(
        || path.to_string(),
        |name| name.to_string_lossy().into_owned(),
    )
}

fn turtle(path: &str) -> Result<Document, N3Error> {
    parse_turtle(&read(path)?, Some(&file_base(path)))
}

fn run(options: &Options) -> Result<Option<String>, N3Error> {
    let set = parse_ruleset(&read(&options.rules)?, Some(&file_base(&options.rules)))?;
    match options.check.as_deref() {
        Some("syntax") => return Ok(None),
        Some("wellformed") => return n3::srl::wellformed::check(&set).map(|()| None),
        Some("strat") if options.chains => {
            return n3::srl::analyze::chain_strata(&set).map(|_| None)
        }
        Some("strat") => return n3::srl::analyze::stratify(&set).map(|_| None),
        _ => {}
    }
    let documents: Vec<(String, Document)> = options
        .data
        .iter()
        .map(|p| turtle(p).map(|d| (label(p), d)))
        .collect::<Result<_, _>>()?;
    let started = Instant::now();
    let mut reasoner = SrlReasoner::new();
    if options.proof {
        reasoner.enable_proofs();
    }
    for (label, document) in &documents {
        reasoner.set_source_label(label.clone());
        reasoner.load(document)?;
    }
    let stratification = if options.chains {
        Stratification::Chains
    } else {
        Stratification::Spec
    };
    reasoner.infer_with(&set, stratification)?;
    if options.timing {
        eprintln!(
            "reasoning_ms={:.3}",
            started.elapsed().as_secs_f64() * 1000.0
        );
    }
    if options.proof {
        return Ok(Some(reasoner.proof()));
    }
    let inferred = reasoner.inferred_statements();
    if let Some(expected) = &options.expect {
        let expected = turtle(expected)?.statements;
        if iso::isomorphic(&inferred, &expected) {
            return Ok(None);
        }
        let mut report = String::from("# only in this inference graph\n");
        report.push_str(&output::ntriples(&iso::difference(&inferred, &expected)));
        report.push_str("# only in the expected graph\n");
        report.push_str(&output::ntriples(&iso::difference(&expected, &inferred)));
        return Err(N3Error::Fuse(report));
    }
    Ok(Some(output::ntriples(&inferred)))
}

fn parse_options() -> Result<Options, String> {
    let mut options = Options::default();
    let mut args = std::env::args().skip(1);
    let mut files = Vec::new();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--check" => options.check = Some(args.next().ok_or("--check takes a mode")?),
            "--expect" => options.expect = Some(args.next().ok_or("--expect takes a file")?),
            "--timing" => options.timing = true,
            "--proof" => options.proof = true,
            "--strat" => match args.next().as_deref() {
                Some("spec") => options.chains = false,
                Some("chains") => options.chains = true,
                _ => return Err("--strat takes spec or chains".into()),
            },
            flag if flag.starts_with("--") => return Err(format!("unknown option {flag}")),
            _ => files.push(arg),
        }
    }
    if let Some(mode) = &options.check {
        if !matches!(mode.as_str(), "syntax" | "wellformed" | "strat") {
            return Err(format!("unknown --check mode {mode}"));
        }
    }
    let mut files = files.into_iter();
    options.rules = files.next().ok_or("expected a rule set file")?;
    options.data = files.collect();
    Ok(options)
}

fn main() -> ExitCode {
    let options = match parse_options() {
        Ok(options) => options,
        Err(message) => {
            eprintln!("{message}");
            eprintln!(
                "usage: srl_reason [--strat spec|chains] [--check syntax|wellformed|strat] \
                 [--expect FILE] [--proof] [--timing] <rules.srl> [data.ttl…]"
            );
            return ExitCode::from(2);
        }
    };
    match run(&options) {
        Ok(Some(text)) => {
            print!("{text}");
            ExitCode::SUCCESS
        }
        Ok(None) => ExitCode::SUCCESS,
        Err(N3Error::Fuse(report)) => {
            print!("{report}");
            ExitCode::from(DIFFERS)
        }
        Err(error) => {
            eprintln!("{error}");
            ExitCode::from(match error {
                N3Error::Unsupported(_) => UNSUPPORTED,
                N3Error::NotWellFormed(_) => NOT_WELL_FORMED,
                N3Error::Unstratifiable(_) => UNSTRATIFIABLE,
                _ => 1,
            })
        }
    }
}
