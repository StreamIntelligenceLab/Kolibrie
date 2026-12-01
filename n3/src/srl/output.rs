/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Writes an inference graph as N-Triples 1.2, triple terms as `<<( s p o )>>`

use crate::syntax::{escape_string, Node, Statement};
use std::collections::HashMap;

/// The statements as N-Triples 1.2 lines, blank nodes renamed `_:b1`, `_:b2`, … in order of
/// first appearance
pub fn ntriples(statements: &[Statement]) -> String {
    let mut names: HashMap<String, usize> = HashMap::new();
    let mut out = String::new();
    for statement in statements {
        write_statement(statement, &mut names, &mut out);
        out.push_str(" .\n");
    }
    out
}

pub(crate) fn write_statement(
    statement: &Statement,
    names: &mut HashMap<String, usize>,
    out: &mut String,
) {
    write_node(&statement.subject, names, out);
    out.push(' ');
    write_node(&statement.predicate, names, out);
    out.push(' ');
    write_node(&statement.object, names, out);
}

pub(crate) fn write_node(node: &Node, names: &mut HashMap<String, usize>, out: &mut String) {
    match node {
        Node::Iri(iri) => {
            out.push('<');
            out.push_str(iri);
            out.push('>');
        }
        Node::Literal {
            lexical,
            datatype,
            language,
        } => {
            out.push('"');
            out.push_str(&escape_string(lexical));
            out.push('"');
            if let Some(tag) = language {
                out.push('@');
                out.push_str(tag);
            } else if let Some(iri) = datatype {
                out.push_str("^^<");
                out.push_str(iri);
                out.push('>');
            }
        }
        Node::Blank(label) => {
            let next = names.len() + 1;
            let n = *names.entry(label.clone()).or_insert(next);
            out.push_str(&format!("_:b{n}"));
        }
        Node::Formula(statements) if statements.len() == 1 => {
            out.push_str("<<( ");
            write_statement(&statements[0], names, out);
            out.push_str(" )>>");
        }
        other => out.push_str(&other.to_string()),
    }
}
