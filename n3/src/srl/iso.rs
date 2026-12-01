/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Graph isomorphism up to blank node names, with numeric literals compared by value

use super::value::Num;
use crate::canon::canonical_lines;
use crate::syntax::{Node, Statement};
use std::collections::{BTreeSet, HashMap};

/// A numeric literal in the canonical form of its own datatype, so `5.0` and `5.00` are one
/// decimal; any other node unchanged
pub fn normalize_node(node: &Node) -> Node {
    match node {
        Node::Literal {
            datatype: Some(datatype),
            ..
        } => match Num::of(node) {
            Some(num) => match num.literal() {
                Node::Literal { lexical, .. } => Node::typed(lexical, datatype),
                other => other,
            },
            None => node.clone(),
        },
        Node::Formula(statements) => Node::Formula(statements.iter().map(normalize).collect()),
        Node::List(items) => Node::List(items.iter().map(normalize_node).collect()),
        other => other.clone(),
    }
}

/// A statement with its numeric literals normalized
pub fn normalize(statement: &Statement) -> Statement {
    Statement::new(
        normalize_node(&statement.subject),
        normalize_node(&statement.predicate),
        normalize_node(&statement.object),
    )
}

/// Whether two graphs are the same up to blank node names, with numbers compared by value
pub fn isomorphic(left: &[Statement], right: &[Statement]) -> bool {
    let left: BTreeSet<Statement> = left.iter().map(normalize).collect();
    let right: BTreeSet<Statement> = right.iter().map(normalize).collect();
    if left.len() != right.len() {
        return false;
    }
    let (left, right): (Vec<Statement>, Vec<Statement>) =
        (left.into_iter().collect(), right.into_iter().collect());
    if canonical_lines(&left) == canonical_lines(&right) {
        return true;
    }
    let (ground_left, blank_left): (Vec<&Statement>, Vec<&Statement>) =
        left.iter().partition(|s| blanks_of(s).is_empty());
    let (ground_right, blank_right): (Vec<&Statement>, Vec<&Statement>) =
        right.iter().partition(|s| blanks_of(s).is_empty());
    if ground_left != ground_right || blank_left.len() != blank_right.len() {
        return false;
    }
    let mut from: Vec<String> = Vec::new();
    for statement in &blank_left {
        for label in blanks_of(statement) {
            if !from.contains(&label) {
                from.push(label);
            }
        }
    }
    let mut to: BTreeSet<String> = BTreeSet::new();
    for statement in &blank_right {
        to.extend(blanks_of(statement));
    }
    if from.len() != to.len() {
        return false;
    }
    let target: BTreeSet<&Statement> = blank_right.iter().copied().collect();
    let degree = |statements: &[&Statement], label: &str| {
        statements
            .iter()
            .filter(|s| blanks_of(s).contains(label))
            .count()
    };
    let candidates: Vec<Vec<String>> = from
        .iter()
        .map(|label| {
            let d = degree(&blank_left, label);
            to.iter()
                .filter(|t| degree(&blank_right, t) == d)
                .cloned()
                .collect()
        })
        .collect();
    let mut mapping: HashMap<String, String> = HashMap::new();
    let mut used: BTreeSet<String> = BTreeSet::new();
    search(
        &from,
        &candidates,
        0,
        &mut mapping,
        &mut used,
        &blank_left,
        &target,
    )
}

fn search(
    from: &[String],
    candidates: &[Vec<String>],
    at: usize,
    mapping: &mut HashMap<String, String>,
    used: &mut BTreeSet<String>,
    statements: &[&Statement],
    target: &BTreeSet<&Statement>,
) -> bool {
    // Every statement whose blank nodes are all mapped must land in the target
    let consistent = statements.iter().all(|s| {
        let labels = blanks_of(s);
        !labels.iter().all(|l| mapping.contains_key(l)) || target.contains(&rename(s, mapping))
    });
    if !consistent {
        return false;
    }
    let Some(label) = from.get(at) else {
        return true;
    };
    for candidate in &candidates[at] {
        if used.contains(candidate) {
            continue;
        }
        mapping.insert(label.clone(), candidate.clone());
        used.insert(candidate.clone());
        if search(from, candidates, at + 1, mapping, used, statements, target) {
            return true;
        }
        mapping.remove(label);
        used.remove(candidate);
    }
    false
}

fn blanks_of(statement: &Statement) -> BTreeSet<String> {
    fn visit(node: &Node, out: &mut BTreeSet<String>) {
        match node {
            Node::Blank(label) => {
                out.insert(label.clone());
            }
            Node::List(items) => items.iter().for_each(|i| visit(i, out)),
            Node::Formula(statements) => statements.iter().for_each(|s| {
                for n in [&s.subject, &s.predicate, &s.object] {
                    visit(n, out);
                }
            }),
            _ => {}
        }
    }
    let mut out = BTreeSet::new();
    for node in [&statement.subject, &statement.predicate, &statement.object] {
        visit(node, &mut out);
    }
    out
}

fn rename(statement: &Statement, mapping: &HashMap<String, String>) -> Statement {
    fn node(n: &Node, mapping: &HashMap<String, String>) -> Node {
        match n {
            Node::Blank(label) => Node::Blank(mapping.get(label).cloned().unwrap_or_default()),
            Node::List(items) => Node::List(items.iter().map(|i| node(i, mapping)).collect()),
            Node::Formula(statements) => {
                Node::Formula(statements.iter().map(|s| rename(s, mapping)).collect())
            }
            other => other.clone(),
        }
    }
    Statement::new(
        node(&statement.subject, mapping),
        node(&statement.predicate, mapping),
        node(&statement.object, mapping),
    )
}

/// The statements of `left` that `right` lacks after normalization, blank node names compared
/// as written, for reporting a mismatch
pub fn difference(left: &[Statement], right: &[Statement]) -> Vec<Statement> {
    let right: BTreeSet<Statement> = right.iter().map(normalize).collect();
    left.iter()
        .map(normalize)
        .filter(|s| !right.contains(s))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::srl::parse_turtle;

    fn graph(text: &str) -> Vec<Statement> {
        parse_turtle(&format!("PREFIX : <http://example/> {text}"), None)
            .expect("parses")
            .statements
    }

    #[test]
    fn blank_nodes_inside_triple_terms_are_renamed() {
        let a = graph("_:a :p <<( _:a :q 1 )>> .");
        let b = graph("_:z :p <<( _:z :q 1 )>> .");
        let c = graph("_:z :p <<( _:y :q 1 )>> . _:y :r 2 .");
        assert!(isomorphic(&a, &b));
        assert!(!isomorphic(&a, &c));
    }

    #[test]
    fn numbers_compare_by_value_within_a_datatype() {
        assert!(isomorphic(&graph(":s :p 5.0 ."), &graph(":s :p 5.00 .")));
        assert!(!isomorphic(&graph(":s :p 5.0 ."), &graph(":s :p 5 .")));
    }
}
