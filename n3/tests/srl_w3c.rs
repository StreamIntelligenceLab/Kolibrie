/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! The W3C SPARQL 1.2 RL test suite, run from its manifests in `tests/srl-w3c`

mod srl_cases;

use n3::syntax::Statement;
use n3::N3Error;
use srl_cases::{cases, turtle, Case};

/// Tests that do not pass yet, by directory and test name; each milestone empties it further
const KNOWN_FAILURES: &[&str] = &[];

/// Whether a case passes, or why it does not
fn run(case: &Case) -> Result<(), String> {
    let text = std::fs::read_to_string(&case.action).map_err(|e| e.to_string())?;
    let base = format!("file://{}", case.action.display());
    let parsed = n3::srl::parse_ruleset(&text, Some(&base)).map_err(|e| e.to_string());
    match case.kind.as_str() {
        "RulesPositiveSyntaxTest" => parsed.map(|_| ()),
        "RulesNegativeSyntaxTest" => match parsed {
            Ok(_) => Err("parsed, but the test expects a syntax error".into()),
            Err(_) => Ok(()),
        },
        "RulesPositiveWellFormednessTest" => {
            n3::srl::wellformed::check(&parsed?).map_err(|e| e.to_string())
        }
        "RulesNegativeWellFormednessTest" => match n3::srl::wellformed::check(&parsed?) {
            Err(N3Error::NotWellFormed(_)) => Ok(()),
            Ok(()) => Err("well-formed, but the test expects it not to be".into()),
            Err(e) => Err(e.to_string()),
        },
        "RulesPositiveStratificationTest" => n3::srl::analyze::stratify(&parsed?)
            .map(|_| ())
            .map_err(|e| e.to_string()),
        "RulesNegativeStratificationTest" => match n3::srl::analyze::stratify(&parsed?) {
            Err(N3Error::Unstratifiable(_)) => Ok(()),
            Ok(_) => Err("stratified, but the test expects it not to".into()),
            Err(e) => Err(e.to_string()),
        },
        "RulesEvalTest" => evaluate(case, parsed?),
        other => Err(format!("test type {other} is not run yet")),
    }
}

/// Evaluates a rule set over the case's data and compares the inference graph to the result
fn evaluate(case: &Case, set: n3::srl::RuleSet) -> Result<(), String> {
    let mut reasoner = n3::srl::SrlReasoner::new();
    if let Some(data) = &case.data {
        let document = n3::syntax::Document {
            statements: turtle(data)?,
            prefixes: Vec::new(),
        };
        reasoner.load(&document).map_err(|e| e.to_string())?;
    }
    reasoner.infer(&set).map_err(|e| e.to_string())?;
    let actual = reasoner.inferred_statements();
    let expected = turtle(case.result.as_ref().ok_or("no mf:result")?)?;
    if n3::srl::iso::isomorphic(&actual, &expected) {
        return Ok(());
    }
    let show = |s: Vec<Statement>| {
        s.iter()
            .map(|s| format!("    {s}"))
            .collect::<Vec<_>>()
            .join("\n")
    };
    Err(format!(
        "inference graph differs\n  extra:\n{}\n  missing:\n{}",
        show(n3::srl::iso::difference(&actual, &expected)),
        show(n3::srl::iso::difference(&expected, &actual)),
    ))
}

/// Runs a directory's cases, failing on any that fail and are not known to, or that pass but
/// are still listed as known failures
fn check(dir: &str, expected: usize) {
    let mut unexpected = Vec::new();
    let mut fixed = Vec::new();
    let cases = cases(dir);
    assert_eq!(cases.len(), expected, "{dir} has {} cases", cases.len());
    for case in cases {
        let key = format!("{dir}/{}", case.name);
        let known = KNOWN_FAILURES.contains(&key.as_str());
        match (run(&case), known) {
            (Err(reason), false) => unexpected.push(format!("{key}: {reason}")),
            (Ok(()), true) => fixed.push(key),
            _ => {}
        }
    }
    assert!(
        unexpected.is_empty() && fixed.is_empty(),
        "{} unexpected failures:\n{}\n{} known failures now pass:\n{}",
        unexpected.len(),
        unexpected.join("\n"),
        fixed.len(),
        fixed.join("\n"),
    );
}

#[test]
fn syntax() {
    check("syntax", 212);
}

#[test]
fn wellformed() {
    check("wellformed", 59);
}

#[test]
fn stratification() {
    check("stratification", 21);
}

#[test]
fn eval() {
    check("eval", 66);
}

#[test]
fn eval2() {
    check("eval2", 4);
}

#[test]
fn examples() {
    check("examples", 5);
}
