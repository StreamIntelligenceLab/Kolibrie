/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Readers for the expected results: SPARQL Results XML, JSON and TSV, and result sets written
//! as RDF with the `rs:` vocabulary

use super::terms::{literal, normalize, read_term};
use n3::syntax::{Node, Statement};
use quick_xml::events::Event;
use quick_xml::Reader;
use std::collections::HashMap;

const RS: &str = "http://www.w3.org/2001/sw/DataAccess/tests/result-set#";
const RDF_TYPE: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";

/// What a query is expected to answer
#[derive(Debug, Clone)]
pub enum Answer {
    /// SELECT: variables and rows, a value or unbound per variable
    Solutions {
        variables: Vec<String>,
        rows: Vec<Vec<Option<Node>>>,
    },
    /// ASK
    Boolean(bool),
    /// CONSTRUCT or DESCRIBE
    Graph(Vec<Statement>),
}

/// SPARQL Query Results XML
pub fn read_xml(text: &str) -> Result<Answer, String> {
    let mut reader = Reader::from_str(text);
    let mut variables = Vec::new();
    let mut rows = Vec::new();
    let mut row: HashMap<String, Node> = HashMap::new();
    let mut binding: Option<String> = None;
    // The element whose text is being read: uri, bnode, literal or boolean, with its attributes
    let mut value: Option<(String, Option<String>, Option<String>)> = None;
    let mut text_buffer = String::new();
    let mut boolean = None;
    loop {
        let event = reader.read_event().map_err(|error| error.to_string())?;
        match event {
            Event::Start(ref element) | Event::Empty(ref element) => {
                let empty = matches!(event, Event::Empty(_));
                let name = String::from_utf8_lossy(element.local_name().as_ref()).into_owned();
                let mut attributes = HashMap::new();
                for attribute in element.attributes().filter_map(Result::ok) {
                    let key = String::from_utf8_lossy(attribute.key.as_ref()).into_owned();
                    let raw = reader
                        .decoder()
                        .decode(&attribute.value)
                        .map_err(|error| error.to_string())?;
                    let unescaped =
                        quick_xml::escape::unescape(&raw).map_err(|error| error.to_string())?;
                    attributes.insert(key, unescaped.into_owned());
                }
                match name.as_str() {
                    "variable" => {
                        if let Some(variable) = attributes.get("name") {
                            variables.push(variable.clone());
                        }
                    }
                    "result" => {
                        row.clear();
                        if empty {
                            rows.push(HashMap::new());
                        }
                    }
                    "binding" => binding = attributes.get("name").cloned(),
                    "uri" | "bnode" | "literal" | "boolean" => {
                        text_buffer.clear();
                        value = Some((
                            name.clone(),
                            attributes.get("datatype").cloned(),
                            attributes.get("xml:lang").cloned(),
                        ));
                        if empty {
                            finish_value(
                                &mut value,
                                &text_buffer,
                                &binding,
                                &mut row,
                                &mut boolean,
                            )?;
                        }
                    }
                    _ => {}
                }
            }
            Event::Text(text) => {
                if value.is_some() {
                    let raw = reader
                        .decoder()
                        .decode(text.as_ref())
                        .map_err(|error| error.to_string())?;
                    let unescaped =
                        quick_xml::escape::unescape(&raw).map_err(|error| error.to_string())?;
                    text_buffer.push_str(&unescaped);
                }
            }
            Event::CData(data) => {
                if value.is_some() {
                    text_buffer.push_str(&String::from_utf8_lossy(data.as_ref()));
                }
            }
            Event::GeneralRef(reference) => {
                if value.is_some() {
                    let name = String::from_utf8_lossy(reference.as_ref()).into_owned();
                    text_buffer.push(resolve_entity(&name)?);
                }
            }
            Event::End(element) => {
                let name = String::from_utf8_lossy(element.local_name().as_ref()).into_owned();
                match name.as_str() {
                    "uri" | "bnode" | "literal" | "boolean" => {
                        finish_value(&mut value, &text_buffer, &binding, &mut row, &mut boolean)?;
                    }
                    "result" => {
                        rows.push(std::mem::take(&mut row));
                    }
                    "binding" => binding = None,
                    _ => {}
                }
            }
            Event::Eof => break,
            _ => {}
        }
    }
    finish(boolean, variables, rows)
}

/// An XML entity or character reference
fn resolve_entity(name: &str) -> Result<char, String> {
    Ok(match name {
        "amp" => '&',
        "lt" => '<',
        "gt" => '>',
        "quot" => '"',
        "apos" => '\'',
        _ => {
            let code = if let Some(hex) = name.strip_prefix("#x") {
                u32::from_str_radix(hex, 16).ok()
            } else if let Some(decimal) = name.strip_prefix('#') {
                decimal.parse().ok()
            } else {
                None
            };
            code.and_then(char::from_u32)
                .ok_or_else(|| format!("unknown entity &{name};"))?
        }
    })
}

fn finish_value(
    value: &mut Option<(String, Option<String>, Option<String>)>,
    text: &str,
    binding: &Option<String>,
    row: &mut HashMap<String, Node>,
    boolean: &mut Option<bool>,
) -> Result<(), String> {
    let Some((kind, datatype, language)) = value.take() else {
        return Ok(());
    };
    let node = match kind.as_str() {
        "boolean" => {
            *boolean = Some(text.trim() == "true");
            return Ok(());
        }
        "uri" => Node::Iri(text.trim().to_string()),
        "bnode" => Node::Blank(text.trim().to_string()),
        _ => literal(text, datatype.as_deref(), language.as_deref()),
    };
    let variable = binding.clone().ok_or("a value outside any binding")?;
    row.insert(variable, node);
    Ok(())
}

fn finish(
    boolean: Option<bool>,
    variables: Vec<String>,
    rows: Vec<HashMap<String, Node>>,
) -> Result<Answer, String> {
    if let Some(boolean) = boolean {
        return Ok(Answer::Boolean(boolean));
    }
    let rows = rows
        .into_iter()
        .map(|mut row| {
            variables
                .iter()
                .map(|variable| row.remove(variable))
                .collect()
        })
        .collect();
    Ok(Answer::Solutions { variables, rows })
}

/// SPARQL 1.1 Query Results JSON
pub fn read_json(text: &str) -> Result<Answer, String> {
    let document: serde_json::Value = serde_json::from_str(text).map_err(|e| e.to_string())?;
    if let Some(boolean) = document.get("boolean").and_then(|b| b.as_bool()) {
        return Ok(Answer::Boolean(boolean));
    }
    let variables: Vec<String> = document["head"]["vars"]
        .as_array()
        .ok_or("no head.vars")?
        .iter()
        .filter_map(|v| v.as_str().map(str::to_string))
        .collect();
    let mut rows = Vec::new();
    for binding in document["results"]["bindings"]
        .as_array()
        .ok_or("no results.bindings")?
    {
        let mut row = HashMap::new();
        for (variable, value) in binding.as_object().ok_or("a binding is not an object")? {
            let lexical = value["value"].as_str().ok_or("a value without text")?;
            let node = match value["type"].as_str() {
                Some("uri") => Node::Iri(lexical.to_string()),
                Some("bnode") => Node::Blank(lexical.to_string()),
                Some("literal") | Some("typed-literal") => literal(
                    lexical,
                    value.get("datatype").and_then(|d| d.as_str()),
                    value.get("xml:lang").and_then(|l| l.as_str()),
                ),
                other => return Err(format!("unknown term type {other:?}")),
            };
            row.insert(variable.clone(), node);
        }
        rows.push(row);
    }
    finish(None, variables, rows)
}

/// SPARQL 1.1 Query Results TSV
pub fn read_tsv(text: &str) -> Result<Answer, String> {
    let mut lines = text.lines();
    let header = lines.next().ok_or("an empty TSV file")?;
    let variables: Vec<String> = header
        .split('\t')
        .map(|v| v.trim().trim_start_matches(['?', '$']).to_string())
        .collect();
    let mut rows = Vec::new();
    for line in lines {
        let line = line.trim_end_matches('\r');
        let mut row = Vec::new();
        for cell in line.split('\t') {
            if cell.trim().is_empty() {
                row.push(None);
            } else {
                let (node, rest) = read_term(cell)?;
                if !rest.trim().is_empty() {
                    return Err(format!("trailing text in TSV cell {cell:?}"));
                }
                row.push(Some(normalize(node)));
            }
        }
        row.resize(variables.len(), None);
        rows.push(row);
    }
    Ok(Answer::Solutions { variables, rows })
}

/// A result set written in RDF with the `rs:` vocabulary; rows carry `rs:index` when ordered
pub fn read_result_graph(statements: &[Statement]) -> Result<Answer, String> {
    let objects = |subject: &Node, predicate: &str| -> Vec<Node> {
        statements
            .iter()
            .filter(|s| {
                &s.subject == subject && matches!(&s.predicate, Node::Iri(p) if p == predicate)
            })
            .map(|s| s.object.clone())
            .collect()
    };
    let result_set = statements
        .iter()
        .find(|s| {
            matches!(&s.predicate, Node::Iri(p) if p == RDF_TYPE)
                && matches!(&s.object, Node::Iri(o) if *o == format!("{RS}ResultSet"))
        })
        .map(|s| s.subject.clone())
        .ok_or("no rs:ResultSet")?;
    if let Some(Node::Literal { lexical, .. }) =
        objects(&result_set, &format!("{RS}boolean")).first()
    {
        return Ok(Answer::Boolean(lexical == "true"));
    }
    let variables: Vec<String> = objects(&result_set, &format!("{RS}resultVariable"))
        .into_iter()
        .filter_map(|v| match v {
            Node::Literal { lexical, .. } => Some(lexical),
            _ => None,
        })
        .collect();
    let mut indexed = Vec::new();
    for solution in objects(&result_set, &format!("{RS}solution")) {
        let index = objects(&solution, &format!("{RS}index"))
            .first()
            .and_then(|i| match i {
                Node::Literal { lexical, .. } => lexical.parse::<usize>().ok(),
                _ => None,
            });
        let mut row = HashMap::new();
        for binding in objects(&solution, &format!("{RS}binding")) {
            let variable = match objects(&binding, &format!("{RS}variable")).first() {
                Some(Node::Literal { lexical, .. }) => lexical.clone(),
                _ => return Err("a binding without rs:variable".to_string()),
            };
            let value = objects(&binding, &format!("{RS}value"))
                .into_iter()
                .next()
                .ok_or("a binding without rs:value")?;
            row.insert(variable, normalize(value));
        }
        indexed.push((index, row));
    }
    indexed.sort_by_key(|(index, _)| *index);
    let rows = indexed.into_iter().map(|(_, row)| row).collect();
    finish(None, variables, rows)
}
