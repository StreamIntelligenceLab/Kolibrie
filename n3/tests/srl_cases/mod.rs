/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Reading the W3C SPARQL 1.2 RL test manifests in `tests/srl-w3c`

use n3::parse_document;
use n3::syntax::{Node, Statement};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

const MF: &str = "http://www.w3.org/2001/sw/DataAccess/tests/test-manifest#";
const SRLT: &str = "http://www.w3.org/ns/sparql-rl-tests#";
const RDF_TYPE: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";

/// One manifest entry
pub(crate) struct Case {
    /// The entry's `mf:name`
    pub(crate) name: String,
    /// The entry's test type, without the namespace
    pub(crate) kind: String,
    /// The rule set file
    pub(crate) action: PathBuf,
    /// The base graph file, if any
    pub(crate) data: Option<PathBuf>,
    /// The expected inference graph file, if any
    pub(crate) result: Option<PathBuf>,
}

fn suite() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/srl-w3c")
}

/// The `file:` IRI of `path`, with forward slashes, so relative IRIs resolve against it on Windows
/// as on Unix (`file:///D:/dir/x.ttl`, `file:///home/dir/x.ttl`)
pub(crate) fn file_iri(path: &Path) -> String {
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
pub(crate) fn cases(dir: &str) -> Vec<Case> {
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

/// The statements of a Turtle file
pub(crate) fn turtle(path: &Path) -> Result<Vec<Statement>, String> {
    let text = std::fs::read_to_string(path).map_err(|e| e.to_string())?;
    let base = file_iri(path);
    n3::srl::parse_turtle(&text, Some(&base))
        .map(|d| d.statements)
        .map_err(|e| format!("{}: {e}", path.display()))
}
