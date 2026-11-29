/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! A rule FILTER is evaluated exactly as a SPARQL FILTER

use kolibrie::database::KolibrieDB;
use kolibrie::rule_execution::process_rule_definition;

const DATA: &str = r#"
<http://ex.org/m1> <http://ex.org/value> "240" .
<http://ex.org/m2> <http://ex.org/value> "360" .
<http://ex.org/m3> <http://ex.org/value> "950"^^<http://www.w3.org/2001/XMLSchema#integer> .
<http://ex.org/m1> <http://ex.org/limit> "300" .
<http://ex.org/m2> <http://ex.org/limit> "300" .
<http://ex.org/m3> <http://ex.org/limit> "300"^^<http://www.w3.org/2001/XMLSchema#integer> .
"#;

/// The subjects a rule flags, sorted
fn flagged(filter: &str) -> Vec<String> {
    let mut database = KolibrieDB::new();
    database.parse_ntriples_and_add(DATA);
    let rule = format!(
        "PREFIX ex: <http://ex.org/>
         RULE :Flag :- CONSTRUCT {{ ?m ex:flag ex:yes . }}
         WHERE {{ ?m ex:value ?v . ?m ex:limit ?l . FILTER({filter}) }}"
    );
    let (_rule, inferred) = process_rule_definition(&rule, &mut database).expect("rule runs");
    let mut subjects: Vec<String> = inferred
        .iter()
        .map(|t| {
            database
                .dictionary()
                .decode(t.subject)
                .unwrap_or_default()
                .to_string()
        })
        .collect();
    subjects.sort();
    subjects
}

#[test]
fn comparing_two_variables_compares_their_values() {
    assert_eq!(flagged("?v > ?l"), ["http://ex.org/m2", "http://ex.org/m3"]);
    assert_eq!(flagged("?v < ?l"), ["http://ex.org/m1"]);
}

#[test]
fn a_disjunction_is_evaluated_not_passed() {
    assert_eq!(
        flagged("?v > 900 || ?v < 250"),
        ["http://ex.org/m1", "http://ex.org/m3"]
    );
    assert_eq!(flagged("?v > 900 || ?v > 600"), ["http://ex.org/m3"]);
}

#[test]
fn nested_connectives_and_negation_are_evaluated() {
    assert_eq!(
        flagged("(?v > 250 && ?v < 400) || !(?v < 900)"),
        ["http://ex.org/m2", "http://ex.org/m3"]
    );
}

#[test]
fn typed_numeric_literals_compare_by_value() {
    assert_eq!(flagged("?v > 900"), ["http://ex.org/m3"]);
}

#[test]
fn a_filter_on_an_unbound_variable_is_rejected() {
    let mut database = KolibrieDB::new();
    database.parse_ntriples_and_add(DATA);
    let rule = "PREFIX ex: <http://ex.org/>
        RULE :Flag :- CONSTRUCT { ?m ex:flag ex:yes . }
        WHERE { ?m ex:value ?v . FILTER(?v > ?missing) }";
    let error = process_rule_definition(rule, &mut database).expect_err("unbound FILTER variable");
    assert!(
        error.to_string().contains("missing"),
        "unexpected error: {error}"
    );
}
