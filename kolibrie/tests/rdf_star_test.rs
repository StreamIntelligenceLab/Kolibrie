/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

use kolibrie::database::KolibrieDB;
use kolibrie::execute_query::execute;
use shared::quoted_triple_store::{is_quoted_triple_id, QuotedTripleStore};

fn default_triples(db: &KolibrieDB) -> Vec<shared::triple::Triple> {
    db.query_default_triples(None, None, None)
}

fn default_len(db: &KolibrieDB) -> usize {
    default_triples(db).len()
}

fn default_is_empty(db: &KolibrieDB) -> bool {
    default_triples(db).is_empty()
}

#[test]
fn test_quoted_triple_store_encode_decode() {
    let mut store = QuotedTripleStore::new();
    let id = store.encode(1, 2, 3);
    assert!(is_quoted_triple_id(id));
    assert_eq!(store.decode(id), Some((1, 2, 3)));
}

#[test]
fn test_quoted_triple_store_deduplication() {
    let mut store = QuotedTripleStore::new();
    let id1 = store.encode(10, 20, 30);
    let id2 = store.encode(10, 20, 30);
    assert_eq!(id1, id2);
    assert_eq!(store.len(), 1);
}

#[test]
fn test_quoted_triple_store_nested() {
    let mut store = QuotedTripleStore::new();
    let inner = store.encode(1, 2, 3);
    let outer = store.encode(inner, 4, 5);
    assert_ne!(inner, outer);
    let (s, p, o) = store.decode(outer).unwrap();
    assert_eq!(s, inner);
    assert_eq!(p, 4);
    assert_eq!(o, 5);
}

#[test]
fn test_ntriples_star_basic_quoted_triple() {
    let mut db = KolibrieDB::new();
    let ntriples = r#"<< <http://example.org/emp38> <http://example.org/jobTitle> <http://example.org/AssistantDesigner> >> <http://example.org/statedBy> <http://example.org/emp22> .
"#;
    db.parse_ntriples_and_add(ntriples);

    assert!(
        !default_is_empty(&db),
        "Should have parsed the outer triple"
    );

    let qt = db.quoted_triples();
    assert_eq!(qt.len(), 1, "Should have one quoted triple");
}

#[test]
fn test_ntriples_star_multiple_quoted_triples() {
    let mut db = KolibrieDB::new();
    let ntriples = r#"<< <http://example.org/a> <http://example.org/b> <http://example.org/c> >> <http://example.org/source> <http://example.org/x> .
<< <http://example.org/d> <http://example.org/e> <http://example.org/f> >> <http://example.org/source> <http://example.org/y> .
"#;
    db.parse_ntriples_and_add(ntriples);
    assert_eq!(default_len(&db), 2, "Should have two outer triples");
    let qt = db.quoted_triples();
    assert_eq!(qt.len(), 2, "Should have two quoted triples");
}

#[test]
fn test_ntriples_star_literal_in_quoted_triple() {
    let mut db = KolibrieDB::new();
    let ntriples = r#"<< <http://example.org/sensor/S1> <http://example.org/temperature> "92" >> <http://example.org/reliability> "0.95" .
<< <http://example.org/sensor/S2> <http://example.org/temperature> "71" >> <http://example.org/reliability> "0.80" .
"#;
    db.parse_ntriples_and_add(ntriples);

    assert_eq!(
        default_len(&db),
        2,
        "Should have two outer triples (literal-in-qt bug)"
    );
    let qt = db.quoted_triples();
    assert_eq!(qt.len(), 2, "Should have two quoted triples");
}

#[test]
fn test_turtle_star_basic() {
    let mut db = KolibrieDB::new();
    let turtle = r#"<< <http://example.org/emp38> <http://example.org/jobTitle> <http://example.org/AssistantDesigner> >> <http://example.org/statedBy> <http://example.org/emp22> ."#;
    db.parse_turtle(turtle);

    assert!(
        !default_is_empty(&db),
        "Should have parsed at least one triple"
    );
    let qt = db.quoted_triples();
    assert_eq!(qt.len(), 1, "Should have one quoted triple");
}

#[test]
fn test_dictionary_decode_term_with_quoted_triple() {
    let mut db = KolibrieDB::new();
    let ntriples = r#"<< <http://example.org/a> <http://example.org/b> <http://example.org/c> >> <http://example.org/p> <http://example.org/x> .
"#;
    db.parse_ntriples_and_add(ntriples);

    let qt = db.quoted_triples();
    let qt_id = *qt.components_to_id.values().next().unwrap();
    let dict = db.dictionary();
    let decoded = dict.decode_term(qt_id, &qt).unwrap();
    assert!(
        decoded.starts_with("<<"),
        "Decoded should start with <<: {}",
        decoded
    );
    assert!(
        decoded.ends_with(">>"),
        "Decoded should end with >>: {}",
        decoded
    );
    assert!(
        decoded.contains("http://example.org/a"),
        "Should contain subject: {}",
        decoded
    );
    assert!(
        decoded.contains("http://example.org/b"),
        "Should contain predicate: {}",
        decoded
    );
    assert!(
        decoded.contains("http://example.org/c"),
        "Should contain object: {}",
        decoded
    );
}

#[test]
fn test_sparql_star_query_constant_quoted_triple() {
    let mut db = KolibrieDB::new();
    let ntriples = r#"<< <http://example.org/emp38> <http://example.org/jobTitle> <http://example.org/AssistantDesigner> >> <http://example.org/statedBy> <http://example.org/emp22> .
"#;
    db.parse_ntriples_and_add(ntriples);
    db.get_or_build_stats();

    let query = r#"
        SELECT ?who WHERE {
            << <http://example.org/emp38> <http://example.org/jobTitle> <http://example.org/AssistantDesigner> >> <http://example.org/statedBy> ?who .
        }
    "#;

    let results = execute(query, &mut db)
        .expect("query should run")
        .into_rows();
    assert!(
        !results.is_empty(),
        "Should return at least one result, got: {:?}",
        results
    );
    assert_eq!(results[0][0], "http://example.org/emp22");
}

#[test]
fn test_sparql_star_query_variable_in_quoted_triple() {
    let mut db = KolibrieDB::new();
    let ntriples = r#"<< <http://example.org/emp38> <http://example.org/jobTitle> <http://example.org/AssistantDesigner> >> <http://example.org/statedBy> <http://example.org/emp22> .
<< <http://example.org/emp39> <http://example.org/jobTitle> <http://example.org/Designer> >> <http://example.org/statedBy> <http://example.org/emp23> .
"#;
    db.parse_ntriples_and_add(ntriples);
    db.get_or_build_stats();

    let query = r#"
        SELECT ?emp ?title ?who WHERE {
            << ?emp <http://example.org/jobTitle> ?title >> <http://example.org/statedBy> ?who .
        }
    "#;

    let results = execute(query, &mut db)
        .expect("query should run")
        .into_rows();
    assert_eq!(
        results.len(),
        2,
        "Should return two results, got: {:?}",
        results
    );
}

/// The basic graph pattern of a `SELECT * WHERE { ... }` built around `pattern`
fn parsed_bgp(pattern: &str) -> Vec<(String, String, String)> {
    use kolibrie::parser::parse_combined_query;
    use shared::query::{GroupGraphPattern, SparqlOperation};
    let query = format!("SELECT * WHERE {{ {pattern} }}");
    let (_, request) = parse_combined_query(&query)
        .unwrap_or_else(|error| panic!("should parse {query}: {error:?}"));
    let Some(SparqlOperation::Select(select)) = request.sparql else {
        panic!("expected a SELECT");
    };
    let GroupGraphPattern::Bgp(triples) = select.pattern else {
        panic!("expected one basic graph pattern, got {:?}", select.pattern);
    };
    triples
        .into_iter()
        .map(|(s, p, o)| (s.to_string(), p.to_string(), o.to_string()))
        .collect()
}

#[test]
fn test_sparql_parser_quoted_triple_pattern() {
    let patterns = parsed_bgp(
        "<< <http://example.org/emp38> <http://example.org/jobTitle> <http://example.org/AssistantDesigner> >> <http://example.org/statedBy> ?who .",
    );
    assert_eq!(patterns.len(), 1, "Should have one pattern");
    let (s, _, _) = &patterns[0];
    assert!(s.starts_with("<<"), "Subject should start with <<: '{}'", s);
    assert!(s.ends_with(">>"), "Subject should end with >>: '{}'", s);
}

#[test]
fn test_parse_quoted_triple_simple() {
    let patterns = parsed_bgp(
        "<< <http://example.org/a> <http://example.org/b> <http://example.org/c> >> <http://example.org/d> ?o",
    );
    assert_eq!(
        patterns[0].0,
        "<< <http://example.org/a> <http://example.org/b> <http://example.org/c> >>"
    );
}

#[test]
fn test_parse_quoted_triple_with_variable() {
    let patterns = parsed_bgp("<< ?s <http://example.org/p> ?o >> <http://example.org/q> ?x");
    assert_eq!(patterns[0].0, "<< ?s <http://example.org/p> ?o >>");
}

#[test]
fn test_parse_quoted_triple_nested() {
    let patterns = parsed_bgp(
        "<< << <http://example.org/a> <http://example.org/b> <http://example.org/c> >> <http://example.org/d> <http://example.org/e> >> <http://example.org/f> ?o",
    );
    assert!(patterns[0].0.starts_with("<< <<"));
    assert!(patterns[0].0.ends_with(">>"));
}

#[test]
fn test_parse_triple_block_with_quoted_subject() {
    let triples = parsed_bgp(
        "<< <http://example.org/a> <http://example.org/b> <http://example.org/c> >> <http://example.org/d> <http://example.org/e>",
    );
    assert_eq!(triples.len(), 1);
    assert!(
        triples[0].0.starts_with("<<"),
        "Subject should be a quoted triple"
    );
}

#[test]
fn test_split_quoted_triple_content() {
    let content = "<http://example.org/a> <http://example.org/b> <http://example.org/c>";
    let (s, p, o) = KolibrieDB::split_quoted_triple_content(content);
    assert_eq!(s, "<http://example.org/a>");
    assert_eq!(p, "<http://example.org/b>");
    assert_eq!(o, "<http://example.org/c>");
}

#[test]
fn test_split_quoted_triple_content_nested() {
    let content = "<< <http://a> <http://b> <http://c> >> <http://d> <http://e>";
    let (s, p, o) = KolibrieDB::split_quoted_triple_content(content);
    assert_eq!(s, "<< <http://a> <http://b> <http://c> >>");
    assert_eq!(p, "<http://d>");
    assert_eq!(o, "<http://e>");
}

#[test]
fn test_encode_term_star_basic() {
    let db = KolibrieDB::new();
    let id = db.encode_term_star("http://example.org/foo");
    assert!(!is_quoted_triple_id(id));
}

#[test]
fn test_encode_term_star_quoted_triple() {
    let db = KolibrieDB::new();
    let id = db.encode_term_star("<< http://a http://b http://c >>");
    assert!(is_quoted_triple_id(id));

    let qt = db.quoted_triples();
    let (s, p, o) = qt.decode(id).unwrap();
    let dict = db.dictionary();
    assert_eq!(dict.decode(s).unwrap(), "http://a");
    assert_eq!(dict.decode(p).unwrap(), "http://b");
    assert_eq!(dict.decode(o).unwrap(), "http://c");
}

#[test]
fn test_decode_any_regular() {
    let db = KolibrieDB::new();
    let id = db.encode_term_star("http://example.org/test");
    let decoded = db.decode_any(id).unwrap();
    assert_eq!(decoded, "http://example.org/test");
}

#[test]
fn test_decode_any_quoted_triple() {
    let db = KolibrieDB::new();
    let id = db.encode_term_star("<< http://a http://b http://c >>");
    let decoded = db.decode_any(id).unwrap();
    assert!(decoded.contains("http://a"));
    assert!(decoded.contains("http://b"));
    assert!(decoded.contains("http://c"));
    assert!(decoded.starts_with("<<"));
    assert!(decoded.ends_with(">>"));
}

/// The FILTER of `SELECT * WHERE { ?t ?p ?o FILTER(...) }`, as the function name it calls
fn parsed_filter_function(filter: &str) -> String {
    use kolibrie::parser::parse_combined_query;
    use shared::query::{FilterExpression, GroupGraphPattern, SparqlOperation};
    let query = format!("SELECT * WHERE {{ ?t ?p ?o {filter} }}");
    let (_, request) = parse_combined_query(&query)
        .unwrap_or_else(|error| panic!("should parse {query}: {error:?}"));
    let Some(SparqlOperation::Select(select)) = request.sparql else {
        panic!("expected a SELECT");
    };
    let GroupGraphPattern::Join(elements) = select.pattern else {
        panic!("expected a triple and a FILTER");
    };
    match &elements[1] {
        GroupGraphPattern::Filter(FilterExpression::FunctionCall(name, _)) => name.to_string(),
        other => panic!("expected a function-call FILTER, got {other:?}"),
    }
}

#[test]
fn test_parse_function_call_istriple() {
    assert_eq!(parsed_filter_function("FILTER(isTRIPLE(?t))"), "isTRIPLE");
}

#[test]
fn test_parse_function_call_subject() {
    assert_eq!(parsed_filter_function("FILTER(SUBJECT(?t))"), "SUBJECT");
}

#[test]
fn test_bind_subject_predicate_object() {
    let mut db = KolibrieDB::new();
    let ntriples = r#"<< <http://example.org/alice> <http://example.org/knows> <http://example.org/bob> >> <http://example.org/source> <http://example.org/doc1> .
"#;
    db.parse_ntriples_and_add(ntriples);
    db.build_all_indexes();
    db.get_or_build_stats();

    let query = r#"
        SELECT ?t ?s WHERE {
            ?t <http://example.org/source> <http://example.org/doc1> .
            BIND(SUBJECT(?t) AS ?s)
        }
    "#;
    let results = execute(query, &mut db)
        .expect("query should run")
        .into_rows();
    assert_eq!(results.len(), 1, "Should return one result");
    let row = &results[0];
    let has_alice = row.iter().any(|v| v.contains("alice"));
    assert!(has_alice, "SUBJECT should extract alice, got: {:?}", row);
}

#[test]
fn test_bind_triple_constructor() {
    let mut db = KolibrieDB::new();
    let ntriples = r#"<http://example.org/alice> <http://example.org/knows> <http://example.org/bob> .
"#;
    db.parse_ntriples_and_add(ntriples);
    db.build_all_indexes();
    db.get_or_build_stats();

    let query = r#"
        SELECT ?s ?p ?o ?t WHERE {
            ?s ?p ?o .
            BIND(TRIPLE(?s, ?p, ?o) AS ?t)
        }
    "#;
    let results = execute(query, &mut db)
        .expect("query should run")
        .into_rows();
    assert_eq!(results.len(), 1, "Should return one result");
    let row = &results[0];
    let has_qt = row.iter().any(|v| v.contains("<<"));
    assert!(
        has_qt,
        "TRIPLE should construct a quoted triple, got: {:?}",
        row
    );
}

#[test]
fn test_insert_quoted_triple() {
    let mut db = KolibrieDB::new();

    let result = update_body(
        &mut db,
        r#"INSERT { << <http://example.org/alice> <http://example.org/knows> <http://example.org/bob> >> <http://example.org/source> <http://example.org/doc1> . }"#,
    );
    assert!(result.starts_with("Update Successful"), "{result}");

    assert!(!default_is_empty(&db), "Triple should have been inserted");

    let qt_store = db.quoted_triples();
    assert!(
        !qt_store.is_empty(),
        "QuotedTripleStore should have an entry"
    );
}

#[test]
fn test_insert_normal_triple() {
    let mut db = KolibrieDB::new();

    let result = update_body(
        &mut db,
        r#"INSERT { <http://example.org/alice> <http://example.org/knows> <http://example.org/bob> . }"#,
    );
    assert!(result.starts_with("Update Successful"), "{result}");
    assert_eq!(default_len(&db), 1, "Should have inserted one triple");
}

#[test]
fn test_delete_basic() {
    let mut db = KolibrieDB::new();
    let ntriples = r#"<http://example.org/alice> <http://example.org/knows> <http://example.org/bob> .
<http://example.org/alice> <http://example.org/name> "Alice" .
"#;
    db.parse_ntriples_and_add(ntriples);
    assert_eq!(default_len(&db), 2, "Should start with 2 triples");

    let result = update_body(
        &mut db,
        r#"DELETE { <http://example.org/alice> <http://example.org/knows> <http://example.org/bob> . }"#,
    );
    assert!(result.starts_with("Update Successful"), "{result}");
    assert_eq!(default_len(&db), 1, "Should have 1 triple after delete");
}

#[test]
fn test_delete_quoted_triple() {
    let mut db = KolibrieDB::new();
    let ntriples = r#"<< <http://example.org/alice> <http://example.org/knows> <http://example.org/bob> >> <http://example.org/source> <http://example.org/doc1> .
"#;
    db.parse_ntriples_and_add(ntriples);
    assert_eq!(default_len(&db), 1, "Should start with 1 triple");

    let result = update_body(
        &mut db,
        r#"DELETE { << <http://example.org/alice> <http://example.org/knows> <http://example.org/bob> >> <http://example.org/source> <http://example.org/doc1> . }"#,
    );
    assert!(result.starts_with("Update Successful"), "{result}");
    assert_eq!(default_len(&db), 0, "Should have 0 triples after delete");
}

#[test]
fn test_delete_where() {
    let mut db = KolibrieDB::new();
    let ntriples = r#"<http://example.org/alice> <http://example.org/knows> <http://example.org/bob> .
<http://example.org/alice> <http://example.org/knows> <http://example.org/carol> .
<http://example.org/alice> <http://example.org/name> "Alice" .
"#;
    db.parse_ntriples_and_add(ntriples);
    db.build_all_indexes();
    db.get_or_build_stats();
    assert_eq!(default_len(&db), 3, "Should start with 3 triples");

    let delete_query = r#"
        DELETE { ?s <http://example.org/knows> ?o . }
        WHERE { ?s <http://example.org/knows> ?o . }
    "#;
    execute(delete_query, &mut db)
        .expect("query should run")
        .into_rows();
    assert_eq!(
        default_len(&db),
        1,
        "Should have 1 triple after DELETE WHERE, got {}",
        default_len(&db)
    );
}

#[test]
fn test_generate_ntriples_basic() {
    let mut db = KolibrieDB::new();
    let ntriples = r#"<http://example.org/alice> <http://example.org/knows> <http://example.org/bob> .
"#;
    db.parse_ntriples_and_add(ntriples);

    let output = db.generate_ntriples();
    assert!(
        output.contains("<http://example.org/alice>"),
        "Should contain subject URI"
    );
    assert!(
        output.contains("<http://example.org/knows>"),
        "Should contain predicate URI"
    );
    assert!(
        output.contains("http://example.org/bob"),
        "Should contain object URI"
    );
    assert!(output.ends_with(".\n"), "Should end with dot-newline");
}

#[test]
fn test_generate_ntriples_star() {
    let mut db = KolibrieDB::new();
    let ntriples = r#"<< <http://example.org/alice> <http://example.org/knows> <http://example.org/bob> >> <http://example.org/source> <http://example.org/doc1> .
"#;
    db.parse_ntriples_and_add(ntriples);

    let output = db.generate_ntriples();
    assert!(
        output.contains("<<"),
        "Should contain quoted triple opening"
    );
    assert!(
        output.contains(">>"),
        "Should contain quoted triple closing"
    );
    assert!(
        output.contains("http://example.org/alice"),
        "Should contain inner subject"
    );
    assert!(
        output.contains("<http://example.org/source>"),
        "Should contain outer predicate"
    );
}

#[test]
fn test_generate_turtle_basic() {
    let mut db = KolibrieDB::new();
    let ntriples = r#"<http://example.org/alice> <http://example.org/knows> <http://example.org/bob> .
<http://example.org/alice> <http://example.org/name> "Alice" .
"#;
    db.parse_ntriples_and_add(ntriples);

    let output = db.generate_turtle();
    let alice_count = output.matches("<http://example.org/alice>").count();
    assert_eq!(
        alice_count, 1,
        "Subject should appear once (grouped), got output:\n{}",
        output
    );
    assert!(output.contains(";"), "Should use ; to separate predicates");
    assert!(output.contains("."), "Should end statements with .");
}

#[test]
fn test_generate_turtle_star() {
    let mut db = KolibrieDB::new();
    let ntriples = r#"<< <http://example.org/alice> <http://example.org/knows> <http://example.org/bob> >> <http://example.org/source> <http://example.org/doc1> .
"#;
    db.parse_ntriples_and_add(ntriples);

    let output = db.generate_turtle();
    assert!(output.contains("<<"), "Should render quoted triple subject");
    assert!(output.contains(">>"), "Should render quoted triple closing");
}

#[test]
fn test_handle_update_insert() {
    let mut db = KolibrieDB::new();
    let result = update_body(
        &mut db,
        r#"INSERT { <http://example.org/a> <http://example.org/b> <http://example.org/c> . }"#,
    );
    assert!(result.starts_with("Update Successful"), "{result}");
    assert_eq!(default_len(&db), 1);
}

#[test]
fn test_handle_update_delete() {
    let mut db = KolibrieDB::new();
    update_body(
        &mut db,
        r#"INSERT { <http://example.org/a> <http://example.org/b> <http://example.org/c> . }"#,
    );
    assert_eq!(default_len(&db), 1);

    let result = update_body(
        &mut db,
        r#"DELETE { <http://example.org/a> <http://example.org/b> <http://example.org/c> . }"#,
    );
    assert!(result.starts_with("Update Successful"), "{result}");
    assert_eq!(default_len(&db), 0);
}

#[test]
fn test_handle_update_insert_quoted_triple() {
    let mut db = KolibrieDB::new();
    let result = update_body(
        &mut db,
        r#"INSERT { << <http://example.org/a> <http://example.org/b> <http://example.org/c> >> <http://example.org/src> <http://example.org/d> . }"#,
    );
    assert!(result.starts_with("Update Successful"), "{result}");
    assert_eq!(default_len(&db), 1);
    let qt_store = db.quoted_triples();
    assert!(!qt_store.is_empty(), "QuotedTripleStore should have entry");
}

/// The body of the protocol's update outcome, which `db.handle_update` used to return
fn update_body(db: &mut KolibrieDB, update: &str) -> String {
    kolibrie::sparql_protocol::update_result(db, update).1
}
