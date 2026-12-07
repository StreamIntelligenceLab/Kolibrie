/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! SPARQL Query Results XML Format, with RDF-star's `triple` terms

use super::term::ResultTerm;
use super::Solutions;
use std::fmt::Write;

const HEADER: &str =
    "<?xml version=\"1.0\"?>\n<sparql xmlns=\"http://www.w3.org/2005/sparql-results#\">\n";

pub(super) fn solutions(solutions: &Solutions) -> String {
    let mut out = String::from(HEADER);
    out.push_str("  <head>\n");
    for variable in solutions.variables() {
        let _ = writeln!(out, "    <variable name=\"{}\"/>", escape(variable));
    }
    out.push_str("  </head>\n  <results>\n");
    for solution in solutions.iter() {
        out.push_str("    <result>\n");
        for (variable, value) in solutions.variables().iter().zip(solution.values()) {
            if let Some(value) = value {
                let _ = write!(out, "      <binding name=\"{}\">", escape(variable));
                term(&ResultTerm::parse(value), &mut out);
                out.push_str("</binding>\n");
            }
        }
        out.push_str("    </result>\n");
    }
    out.push_str("  </results>\n</sparql>\n");
    out
}

pub(super) fn boolean(answer: bool) -> String {
    format!("{HEADER}  <head/>\n  <boolean>{answer}</boolean>\n</sparql>\n")
}

fn term(term: &ResultTerm, out: &mut String) {
    match term {
        ResultTerm::Iri(iri) => {
            let _ = write!(out, "<uri>{}</uri>", escape(iri));
        }
        ResultTerm::BlankNode(label) => {
            let _ = write!(out, "<bnode>{}</bnode>", escape(label));
        }
        ResultTerm::Literal {
            lexical,
            datatype,
            language,
        } => {
            match (language, datatype) {
                (Some(language), _) => {
                    let _ = write!(out, "<literal xml:lang=\"{}\">", escape(language));
                }
                (None, Some(datatype)) => {
                    let _ = write!(out, "<literal datatype=\"{}\">", escape(datatype));
                }
                (None, None) => out.push_str("<literal>"),
            }
            out.push_str(&escape(lexical));
            out.push_str("</literal>");
        }
        ResultTerm::Triple(terms) => {
            out.push_str("<triple>");
            for (role, part) in ["subject", "predicate", "object"].iter().zip(terms.iter()) {
                let _ = write!(out, "<{role}>");
                self::term(part, out);
                let _ = write!(out, "</{role}>");
            }
            out.push_str("</triple>");
        }
    }
}

/// Escapes text for element content and attribute values
fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for character in text.chars() {
        match character {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\r' => out.push_str("&#13;"),
            _ => out.push(character),
        }
    }
    out
}
