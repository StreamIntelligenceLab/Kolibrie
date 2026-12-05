/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Comparing solution multisets and graphs up to the renaming of blank nodes

use n3::syntax::{Node, Statement};
use std::collections::HashMap;

/// One row of terms, a solution or a triple; `None` is unbound
pub type Row = Vec<Option<Node>>;

/// The row with every blank node replaced by one marker, so rows that could match share a key
fn shape(row: &Row) -> Vec<Option<Node>> {
    row.iter()
        .map(|cell| match cell {
            Some(Node::Blank(_)) => Some(Node::Blank(String::new())),
            other => other.clone(),
        })
        .collect()
}

fn has_blank(row: &Row) -> bool {
    row.iter().any(|cell| matches!(cell, Some(Node::Blank(_))))
}

/// Whether the two bags of rows are equal once blank nodes are consistently renamed
pub fn same_bag(expected: &[Row], actual: &[Row]) -> bool {
    if expected.len() != actual.len() {
        return false;
    }
    let (mut expected_ground, expected_blank): (Vec<&Row>, Vec<&Row>) =
        expected.iter().partition(|row| !has_blank(row));
    let (mut actual_ground, actual_blank): (Vec<&Row>, Vec<&Row>) =
        actual.iter().partition(|row| !has_blank(row));
    expected_ground.sort();
    actual_ground.sort();
    if expected_ground != actual_ground || expected_blank.len() != actual_blank.len() {
        return false;
    }
    let mut candidates: HashMap<Vec<Option<Node>>, Vec<usize>> = HashMap::new();
    for (index, row) in actual_blank.iter().enumerate() {
        candidates.entry(shape(row)).or_default().push(index);
    }
    let mut order: Vec<&Row> = expected_blank;
    // Rows with the fewest candidates first prunes the search soonest
    order.sort_by_key(|row| candidates.get(&shape(row)).map_or(0, Vec::len));
    let mut used = vec![false; actual_blank.len()];
    let mut forward = HashMap::new();
    let mut backward = HashMap::new();
    assign(
        &order,
        0,
        &actual_blank,
        &candidates,
        &mut used,
        &mut forward,
        &mut backward,
    )
}

fn assign(
    expected: &[&Row],
    position: usize,
    actual: &[&Row],
    candidates: &HashMap<Vec<Option<Node>>, Vec<usize>>,
    used: &mut [bool],
    forward: &mut HashMap<String, String>,
    backward: &mut HashMap<String, String>,
) -> bool {
    let Some(row) = expected.get(position) else {
        return true;
    };
    let Some(options) = candidates.get(&shape(row)) else {
        return false;
    };
    for &candidate in options {
        if used[candidate] {
            continue;
        }
        let mut added = Vec::new();
        let consistent = row.iter().zip(actual[candidate].iter()).all(|pair| {
            let (Some(Node::Blank(left)), Some(Node::Blank(right))) = pair else {
                return true;
            };
            match (forward.get(left), backward.get(right)) {
                (Some(mapped), _) => mapped == right,
                (None, Some(_)) => false,
                (None, None) => {
                    forward.insert(left.clone(), right.clone());
                    backward.insert(right.clone(), left.clone());
                    added.push((left.clone(), right.clone()));
                    true
                }
            }
        });
        if consistent {
            used[candidate] = true;
            if assign(
                expected,
                position + 1,
                actual,
                candidates,
                used,
                forward,
                backward,
            ) {
                return true;
            }
            used[candidate] = false;
        }
        for (left, right) in added {
            forward.remove(&left);
            backward.remove(&right);
        }
    }
    false
}

/// Whether two graphs are isomorphic; duplicate triples count once
pub fn same_graph(expected: &[Statement], actual: &[Statement]) -> bool {
    let rows = |statements: &[Statement]| -> Vec<Row> {
        let mut rows: Vec<Row> = statements
            .iter()
            .map(|s| {
                vec![
                    Some(s.subject.clone()),
                    Some(s.predicate.clone()),
                    Some(s.object.clone()),
                ]
            })
            .collect();
        rows.sort();
        rows.dedup();
        rows
    };
    same_bag(&rows(expected), &rows(actual))
}

/// The rows of a graph, for printing a difference
pub fn describe_graph(statements: &[Statement]) -> String {
    let mut lines: Vec<String> = statements.iter().map(|s| format!("    {s}")).collect();
    lines.sort();
    lines.dedup();
    lines.join("\n")
}

/// The rows, for printing a difference
pub fn describe_rows(variables: &[String], rows: &[Row]) -> String {
    let mut lines: Vec<String> = rows
        .iter()
        .map(|row| {
            let cells: Vec<String> = variables
                .iter()
                .zip(row)
                .map(|(variable, cell)| match cell {
                    Some(node) => format!("?{variable}={node}"),
                    None => format!("?{variable}=UNDEF"),
                })
                .collect();
            format!("    {}", cells.join(" "))
        })
        .collect();
    lines.sort();
    lines.join("\n")
}
