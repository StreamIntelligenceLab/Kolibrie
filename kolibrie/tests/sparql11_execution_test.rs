/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! How the engine runs a plan does not change its answers: an `OPTIONAL` whose left side is
//! pushed into the optional pattern, and a `LIMIT` that stops computing once it has enough

mod common;

use common::{database_with, ordered, query};
use kolibrie::database::KolibrieDB;

/// 300 people in 30 departments; every third has an email, and some several
fn staff() -> KolibrieDB {
    let mut data = String::new();
    for i in 0..300 {
        data.push_str(&format!("<urn:p{i}> <urn:dept> <urn:d{}> .\n", i % 30));
        if i % 3 == 0 {
            data.push_str(&format!("<urn:p{i}> <urn:email> \"p{i}@a\" .\n"));
        }
        if i % 9 == 0 {
            data.push_str(&format!("<urn:p{i}> <urn:email> \"p{i}@b\" .\n"));
        }
        data.push_str(&format!("<urn:p{i}> <urn:age> {} .\n", 20 + i % 40));
    }
    database_with(&data)
}

#[test]
fn an_optional_from_a_selective_left_side_keeps_every_left_solution() {
    let mut database = staff();
    let rows = query(
        &mut database,
        "SELECT ?p ?e WHERE { ?p <urn:dept> <urn:d0> OPTIONAL { ?p <urn:email> ?e } }",
    );
    // d0 holds p0, p30, …, p270: those divisible by 3 have an email, by 9 a second one
    let mut expected = Vec::new();
    for i in (0..300).step_by(30) {
        let person = format!("urn:p{i}");
        match (i % 3 == 0, i % 9 == 0) {
            (true, true) => {
                expected.push(vec![person.clone(), format!("p{i}@a")]);
                expected.push(vec![person, format!("p{i}@b")]);
            }
            (true, false) => expected.push(vec![person, format!("p{i}@a")]),
            _ => expected.push(vec![person, String::new()]),
        }
    }
    expected.sort();
    let rows: Vec<Vec<String>> = rows
        .into_iter()
        .map(|row| row.into_iter().collect())
        .collect();
    assert_eq!(rows, expected);
}

#[test]
fn an_optional_condition_reads_the_left_solution() {
    let mut database = staff();
    let rows = query(
        &mut database,
        "SELECT ?p ?e WHERE { ?p <urn:dept> <urn:d0> ; <urn:age> ?age \
         OPTIONAL { ?p <urn:email> ?e FILTER(?age > 40) } }",
    );
    let mut people: Vec<&String> = rows.iter().map(|row| &row[0]).collect();
    people.dedup();
    assert_eq!(people.len(), 10, "every left solution survives: {rows:?}");
    // p270 is over 40 and has two emails
    assert_eq!(rows.len(), 11, "{rows:?}");
    for row in &rows {
        let i: usize = row[0].trim_start_matches("urn:p").parse().unwrap();
        let has_email = !row[1].is_empty();
        assert_eq!(has_email, i % 3 == 0 && 20 + i % 40 > 40, "{row:?}");
    }
}

#[test]
fn a_limit_returns_the_first_solutions_of_the_full_sequence() {
    let mut database = staff();
    let full = ordered(
        &mut database,
        "SELECT ?p ?e ?d WHERE { ?p <urn:email> ?e . ?p <urn:dept> ?d }",
    );
    for (offset, limit) in [(0, 1), (0, 7), (5, 20), (100, 1000)] {
        let sliced = ordered(
            &mut database,
            &format!(
                "SELECT ?p ?e ?d WHERE {{ ?p <urn:email> ?e . ?p <urn:dept> ?d }} \
                 OFFSET {offset} LIMIT {limit}"
            ),
        );
        let end = (offset + limit).min(full.len());
        assert_eq!(
            sliced,
            full[offset.min(end)..end],
            "OFFSET {offset} LIMIT {limit}"
        );
    }
    let none = ordered(
        &mut database,
        "SELECT ?p WHERE { ?p <urn:email> ?e . ?p <urn:dept> <urn:nowhere> } LIMIT 5",
    );
    assert!(none.is_empty());
}
