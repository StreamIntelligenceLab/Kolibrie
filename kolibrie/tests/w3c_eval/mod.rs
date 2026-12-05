/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Reading the W3C evaluation manifests and the data and results their tests name

#![allow(dead_code)]
#![allow(unreachable_pub)]

pub mod compare;
pub mod results;
pub mod terms;

use kolibrie::database::KolibrieDB;
use n3::syntax::{Node, Statement};
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};

const MF: &str = "http://www.w3.org/2001/sw/DataAccess/tests/test-manifest#";
const QT: &str = "http://www.w3.org/2001/sw/DataAccess/tests/test-query#";
const UT: &str = "http://www.w3.org/2009/sparql/tests/test-update#";
const DAWGT: &str = "http://www.w3.org/2001/sw/DataAccess/tests/test-dawg#";
const RDF_TYPE: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";
const RDFS_LABEL: &str = "http://www.w3.org/2000/01/rdf-schema#label";

/// Directories not run: they test entailment regimes, federation over the network, or the HTTP
/// protocols rather than the query language, and their data was not copied
pub const SKIPPED_DIRECTORIES: &[&str] = &[
    "sparql11/entailment",
    "sparql11/service",
    "sparql11/protocol",
    "sparql11/http-rdf-update",
    "sparql11/graph-store-protocol",
    "sparql11/service-description",
];

/// What kind of evaluation a test asks for
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// Run a query and compare its answer
    Query,
    /// Run a query and compare its CSV serialisation
    CsvResult,
    /// Run an update and compare the dataset afterwards
    Update,
}

/// A graph file and the name it is loaded under; `None` is the default graph
#[derive(Debug, Clone)]
pub struct GraphFile {
    pub file: PathBuf,
    pub name: Option<String>,
}

/// One evaluation test
#[derive(Debug, Clone)]
pub struct Case {
    /// `suite/directory/test`, the key the known-failures list uses
    pub key: String,
    pub kind: Kind,
    /// The query or update file
    pub request: PathBuf,
    /// The dataset before the test
    pub data: Vec<GraphFile>,
    /// The expected answer file of a query test
    pub result: Option<PathBuf>,
    /// The expected dataset of an update test
    pub result_data: Vec<GraphFile>,
}

/// The suite's root directory
pub fn suite_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("w3c")
}

/// The `file:` IRI of a path, with forward slashes so it reads the same on Windows and Unix
pub fn file_iri(path: &Path) -> String {
    let path = path.to_string_lossy().replace('\\', "/");
    if path.starts_with('/') {
        format!("file://{path}")
    } else {
        format!("file:///{path}")
    }
}

/// The path a `file:` IRI names, the inverse of [`file_iri`]
pub fn path_of(iri: &str) -> PathBuf {
    let path = iri.strip_prefix("file://").unwrap_or(iri);
    let path = match path.as_bytes() {
        [b'/', drive, b':', ..] if drive.is_ascii_alphabetic() => &path[1..],
        _ => path,
    };
    PathBuf::from(path)
}

/// Every evaluation test of both suites, in directory and manifest order
pub fn all_cases() -> Vec<Case> {
    let mut cases = Vec::new();
    for suite in ["sparql10", "sparql11"] {
        let mut directories: Vec<PathBuf> = fs::read_dir(suite_root().join(suite))
            .expect("suite directory exists")
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.join("manifest.ttl").is_file())
            .collect();
        directories.sort();
        for directory in directories {
            let name = format!(
                "{suite}/{}",
                directory.file_name().unwrap().to_string_lossy()
            );
            if SKIPPED_DIRECTORIES.contains(&name.as_str()) {
                continue;
            }
            cases.extend(read_manifest(&directory.join("manifest.ttl"), &name));
        }
    }
    cases
}

fn read_manifest(manifest: &Path, directory: &str) -> Vec<Case> {
    let text = fs::read_to_string(manifest).expect("manifest is readable");
    let document = n3::parse_document(&text, Some(&file_iri(manifest)))
        .unwrap_or_else(|error| panic!("{directory}: manifest does not parse: {error}"));
    let mut about: HashMap<&Node, Vec<&Statement>> = HashMap::new();
    for statement in &document.statements {
        about.entry(&statement.subject).or_default().push(statement);
    }
    let values = |subject: &Node, predicate: &str| -> Vec<Node> {
        about.get(subject).map_or_else(Vec::new, |statements| {
            statements
                .iter()
                .filter(|s| matches!(&s.predicate, Node::Iri(p) if p == predicate))
                .map(|s| s.object.clone())
                .collect()
        })
    };
    let value = |subject: &Node, predicate: &str| values(subject, predicate).into_iter().next();
    let Some(entries) = document
        .statements
        .iter()
        .find_map(|s| match (&s.predicate, &s.object) {
            (Node::Iri(p), Node::List(items)) if *p == format!("{MF}entries") => {
                Some(items.clone())
            }
            _ => None,
        })
    else {
        return Vec::new();
    };

    let file = |node: &Node| -> PathBuf {
        match node {
            Node::Iri(iri) => path_of(iri),
            other => panic!("{directory}: expected a file IRI, found {other}"),
        }
    };
    let graph_files = |subject: &Node, data: &str, graph_data: &str| -> Vec<GraphFile> {
        let mut graphs: Vec<GraphFile> = values(subject, data)
            .iter()
            .map(|node| GraphFile {
                file: file(node),
                name: None,
            })
            .collect();
        for node in values(subject, graph_data) {
            match &node {
                Node::Iri(iri) => graphs.push(GraphFile {
                    file: path_of(iri),
                    name: Some(iri.clone()),
                }),
                blank => {
                    let graph = value(blank, &format!("{UT}graph")).expect("ut:graph");
                    let name = match value(blank, RDFS_LABEL) {
                        Some(Node::Literal { lexical, .. }) => lexical,
                        _ => panic!("{directory}: a graph without rdfs:label"),
                    };
                    graphs.push(GraphFile {
                        file: file(&graph),
                        name: Some(name),
                    });
                }
            }
        }
        graphs
    };

    let mut cases = Vec::new();
    for entry in &entries {
        let kind = match value(entry, RDF_TYPE) {
            Some(Node::Iri(iri)) => match iri.strip_prefix(MF) {
                Some("QueryEvaluationTest") => Kind::Query,
                Some("CSVResultFormatTest") => Kind::CsvResult,
                Some("UpdateEvaluationTest") => Kind::Update,
                _ => continue,
            },
            _ => continue,
        };
        if matches!(
            value(entry, &format!("{DAWGT}approval")),
            Some(Node::Iri(ref iri)) if iri == &format!("{DAWGT}Withdrawn")
        ) {
            continue;
        }
        let name = match entry {
            Node::Iri(iri) => iri.rsplit('#').next().unwrap_or(iri).to_string(),
            other => other.to_string(),
        };
        let action = value(entry, &format!("{MF}action")).expect("mf:action");
        let result = value(entry, &format!("{MF}result"));
        let case = match kind {
            Kind::Query | Kind::CsvResult => Case {
                key: format!("{directory}/{name}"),
                kind,
                request: file(&value(&action, &format!("{QT}query")).expect("qt:query")),
                data: graph_files(&action, &format!("{QT}data"), &format!("{QT}graphData")),
                result: result.as_ref().map(file),
                result_data: Vec::new(),
            },
            Kind::Update => Case {
                key: format!("{directory}/{name}"),
                kind,
                request: file(&value(&action, &format!("{UT}request")).expect("ut:request")),
                data: graph_files(&action, &format!("{UT}data"), &format!("{UT}graphData")),
                result: None,
                result_data: result.map_or_else(Vec::new, |result| {
                    graph_files(&result, &format!("{UT}data"), &format!("{UT}graphData"))
                }),
            },
        };
        cases.push(case);
    }
    cases
}

/// The triples of a data or result file, by its extension
pub fn read_graph(path: &Path) -> Result<Vec<Statement>, String> {
    let text = fs::read_to_string(path)
        .map_err(|error| format!("cannot read {}: {error}", path.display()))?;
    let base = file_iri(path);
    match path.extension().and_then(|e| e.to_str()) {
        Some("ttl") | Some("nt") => n3::srl::parse_turtle(&text, Some(&base))
            .map(|document| {
                document
                    .statements
                    .into_iter()
                    .map(|s| {
                        Statement::new(
                            terms::normalize(s.subject),
                            terms::normalize(s.predicate),
                            terms::normalize(s.object),
                        )
                    })
                    .collect()
            })
            .map_err(|error| format!("{}: {error}", path.display())),
        Some("rdf") => {
            let mut scratch = KolibrieDB::new();
            scratch.parse_rdf(&text);
            Ok(dump(&scratch)?.remove(&None).unwrap_or_default())
        }
        other => Err(format!("cannot read graph files of type {other:?}")),
    }
}

/// Loads the files into the store, each blank node scoped to its file
pub fn load(database: &mut KolibrieDB, graphs: &[GraphFile]) -> Result<(), String> {
    let mut nquads = String::new();
    for (index, graph) in graphs.iter().enumerate() {
        let mut labels: HashMap<String, usize> = HashMap::new();
        let mut write = |node: &Node| -> Result<String, String> {
            Ok(match node {
                Node::Blank(label) => {
                    let next = labels.len();
                    let number = *labels.entry(label.clone()).or_insert(next);
                    format!("_:f{index}b{number}")
                }
                Node::Iri(_) | Node::Literal { .. } => node.to_string(),
                other => return Err(format!("cannot load the term {other}")),
            })
        };
        for statement in read_graph(&graph.file)? {
            let subject = write(&statement.subject)?;
            let predicate = write(&statement.predicate)?;
            let object = write(&statement.object)?;
            match &graph.name {
                Some(name) => {
                    nquads.push_str(&format!("{subject} {predicate} {object} <{name}> .\n"))
                }
                None => nquads.push_str(&format!("{subject} {predicate} {object} .\n")),
            }
        }
    }
    database.parse_nquads_and_add(&nquads);
    Ok(())
}

/// The store's graphs: the default graph under `None`, empty graphs left out
pub fn dump(database: &KolibrieDB) -> Result<BTreeMap<Option<String>, Vec<Statement>>, String> {
    let mut graphs: BTreeMap<Option<String>, Vec<Statement>> = BTreeMap::new();
    for line in database.generate_nquads().lines() {
        if line.trim().is_empty() {
            continue;
        }
        let terms = terms::read_quad_line(line)?;
        let (triple, graph) = match terms.as_slice() {
            [s, p, o] => ((s, p, o), None),
            [s, p, o, Node::Iri(graph)] => ((s, p, o), Some(graph.clone())),
            _ => return Err(format!("not an N-Quads line: {line}")),
        };
        graphs.entry(graph).or_default().push(Statement::new(
            triple.0.clone(),
            triple.1.clone(),
            triple.2.clone(),
        ));
    }
    Ok(graphs)
}
