/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! SPARQL 1.1 Query Results CSV and TSV Formats
//!
//! CSV keeps values only, so an IRI and a string with the same text look alike; TSV writes each
//! term in Turtle syntax and loses nothing.

use super::term::ResultTerm;
use super::Solutions;

/// CSV: a header of variable names, then one line per solution, lines ended by CRLF
pub(super) fn csv(solutions: &Solutions) -> String {
    let mut out = String::new();
    let header: Vec<String> = solutions
        .variables()
        .iter()
        .map(|variable| csv_field(variable))
        .collect();
    out.push_str(&header.join(","));
    out.push_str("\r\n");
    for solution in solutions.iter() {
        let fields: Vec<String> = solution
            .values()
            .map(|value| {
                value.map_or_else(String::new, |value| csv_value(&ResultTerm::parse(value)))
            })
            .collect();
        out.push_str(&fields.join(","));
        out.push_str("\r\n");
    }
    out
}

/// TSV: a header of `?`-prefixed variables, then one line per solution in Turtle term syntax
pub(super) fn tsv(solutions: &Solutions) -> String {
    let mut out = String::new();
    let header: Vec<String> = solutions
        .variables()
        .iter()
        .map(|variable| format!("?{variable}"))
        .collect();
    out.push_str(&header.join("\t"));
    out.push('\n');
    for solution in solutions.iter() {
        let fields: Vec<String> = solution
            .values()
            .map(|value| {
                value.map_or_else(String::new, |value| ResultTerm::parse(value).to_ntriples())
            })
            .collect();
        out.push_str(&fields.join("\t"));
        out.push('\n');
    }
    out
}

/// A term's CSV value: an IRI as is, a literal's lexical form, a blank node as `_:label`
fn csv_value(term: &ResultTerm) -> String {
    let text = match term {
        ResultTerm::Iri(iri) => iri.clone(),
        ResultTerm::BlankNode(label) => format!("_:{label}"),
        ResultTerm::Literal { lexical, .. } => lexical.clone(),
        ResultTerm::Triple(_) => term.to_ntriples(),
    };
    csv_field(&text)
}

/// Quotes a field holding a comma, a quote or a line break, doubling its quotes (RFC 4180)
fn csv_field(text: &str) -> String {
    if text.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", text.replace('"', "\"\""))
    } else {
        text.to_string()
    }
}
