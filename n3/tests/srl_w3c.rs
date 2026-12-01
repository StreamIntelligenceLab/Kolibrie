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

use n3::syntax::{Node, Statement};
use n3::{parse_document, N3Error};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

const MF: &str = "http://www.w3.org/2001/sw/DataAccess/tests/test-manifest#";
const SRLT: &str = "http://www.w3.org/ns/sparql-rl-tests#";
const RDF_TYPE: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";

/// Tests that do not pass yet, by directory and test name; each milestone empties it further
const KNOWN_FAILURES: &[&str] = &[];

/// One manifest entry
struct Case {
    name: String,
    kind: String,
    action: PathBuf,
    data: Option<PathBuf>,
    result: Option<PathBuf>,
}

fn suite() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/srl-w3c")
}

/// The `file:` IRI of `path`, with forward slashes, so relative IRIs resolve against it on Windows
/// as on Unix (`file:///D:/dir/x.ttl`, `file:///home/dir/x.ttl`)
fn file_iri(path: &Path) -> String {
    let path = path.to_string_lossy().replace('\\', "/");
    if path.starts_with('/') {
        format!("file://{path}")
    } else {
        format!("file:///{path}")
    }
}

/// The local path a `file:` IRI names, the inverse of [`file_iri`]
fn file_of(node: &Node) -> PathBuf {
    match node {
        Node::Iri(iri) => {
            let path = iri.strip_prefix("file://").unwrap_or(iri);
            // `/D:/dir/x.ttl` is the Windows path `D:/dir/x.ttl`
            let path = match path.as_bytes() {
                [b'/', drive, b':', ..] if drive.is_ascii_alphabetic() => &path[1..],
                _ => path,
            };
            PathBuf::from(path)
        }
        other => panic!("expected a file IRI, found {other}"),
    }
}

/// The entries of `dir/manifest.ttl`, in manifest order
fn cases(dir: &str) -> Vec<Case> {
    let path = suite().join(dir).join("manifest.ttl");
    let text = std::fs::read_to_string(&path).expect("manifest");
    let base = file_iri(&path);
    let document = parse_document(&text, Some(&base)).expect("manifest parses");
    let mut about: HashMap<&Node, Vec<&Statement>> = HashMap::new();
    for statement in &document.statements {
        about.entry(&statement.subject).or_default().push(statement);
    }
    let value = |subject: &Node, predicate: &str| -> Option<Node> {
        about.get(subject)?.iter().find_map(|s| {
            matches!(&s.predicate, Node::Iri(p) if p == predicate).then(|| s.object.clone())
        })
    };
    let entries = document
        .statements
        .iter()
        .find_map(|s| match (&s.predicate, &s.object) {
            (Node::Iri(p), Node::List(items)) if *p == format!("{MF}entries") => {
                Some(items.clone())
            }
            _ => None,
        })
        .expect("mf:entries");
    entries
        .iter()
        .map(|entry| {
            let kind = match value(entry, RDF_TYPE) {
                Some(Node::Iri(iri)) => iri.trim_start_matches(SRLT).to_string(),
                other => panic!("entry {entry} has type {other:?}"),
            };
            let name = match value(entry, &format!("{MF}name")) {
                Some(Node::Literal { lexical, .. }) => lexical,
                _ => entry.to_string(),
            };
            let action = value(entry, &format!("{MF}action")).expect("mf:action");
            let (action, data) = match &action {
                Node::Iri(_) => (file_of(&action), None),
                blank => (
                    file_of(&value(blank, &format!("{SRLT}ruleset")).expect("srlt:ruleset")),
                    value(blank, &format!("{SRLT}data")).map(|d| file_of(&d)),
                ),
            };
            let result = value(entry, &format!("{MF}result")).map(|r| file_of(&r));
            Case {
                name,
                kind,
                action,
                data,
                result,
            }
        })
        .collect()
}

/// Whether a case passes, or why it does not
fn run(case: &Case) -> Result<(), String> {
    let text = std::fs::read_to_string(&case.action).map_err(|e| e.to_string())?;
    let base = file_iri(&case.action);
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

fn turtle(path: &Path) -> Result<Vec<Statement>, String> {
    let text = std::fs::read_to_string(path).map_err(|e| e.to_string())?;
    let base = file_iri(&path);
    n3::srl::parse_turtle(&text, Some(&base))
        .map(|d| d.statements)
        .map_err(|e| format!("{}: {e}", path.display()))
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
