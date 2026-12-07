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

#[test]
fn plain_select_reads_default_graph_only() {
    let mut db = KolibrieDB::new();
    db.add_triple_parts(
        "http://example.org/default-s",
        "http://example.org/p",
        "default-o",
    );

    execute(
        r#"
        INSERT {
            GRAPH <http://example.org/g1> {
                <http://example.org/named-s> <http://example.org/p> "named-o" .
            }
        }
        WHERE { }
        "#,
        &mut db,
    )
    .expect("query should run")
    .into_rows();

    let rows = execute(
        r#"
        SELECT ?s ?o
        WHERE {
            ?s <http://example.org/p> ?o .
        }
        "#,
        &mut db,
    )
    .expect("query should run")
    .into_rows();

    assert_eq!(
        rows,
        vec![vec![
            "http://example.org/default-s".to_string(),
            "default-o".to_string()
        ]]
    );
}

#[test]
fn graph_iri_select_reads_only_that_named_graph() {
    let mut db = KolibrieDB::new();

    execute(
        r#"
        INSERT {
            GRAPH <http://example.org/g1> {
                <http://example.org/s1> <http://example.org/p> "one" .
            }
            GRAPH <http://example.org/g2> {
                <http://example.org/s2> <http://example.org/p> "two" .
            }
        }
        WHERE { }
        "#,
        &mut db,
    )
    .expect("query should run")
    .into_rows();

    let rows = execute(
        r#"
        SELECT ?s ?o
        WHERE {
            GRAPH <http://example.org/g1> {
                ?s <http://example.org/p> ?o .
            }
        }
        "#,
        &mut db,
    )
    .expect("query should run")
    .into_rows();

    assert_eq!(
        rows,
        vec![vec!["http://example.org/s1".to_string(), "one".to_string()]]
    );
}

#[test]
fn graph_variable_binds_named_graphs_only() {
    let mut db = KolibrieDB::new();
    db.add_triple_parts(
        "http://example.org/default-s",
        "http://example.org/p",
        "default-o",
    );

    execute(
        r#"
        INSERT {
            GRAPH <http://example.org/g1> {
                <http://example.org/s> <http://example.org/p> "one" .
            }
            GRAPH <http://example.org/g2> {
                <http://example.org/s> <http://example.org/p> "two" .
            }
        }
        WHERE { }
        "#,
        &mut db,
    )
    .expect("query should run")
    .into_rows();

    let mut rows = execute(
        r#"
        SELECT ?g ?o
        WHERE {
            GRAPH ?g {
                <http://example.org/s> <http://example.org/p> ?o .
            }
        }
        "#,
        &mut db,
    )
    .expect("query should run")
    .into_rows();
    rows.sort();

    assert_eq!(
        rows,
        vec![
            vec!["http://example.org/g1".to_string(), "one".to_string()],
            vec!["http://example.org/g2".to_string(), "two".to_string()],
        ]
    );
}

#[test]
fn from_named_restricts_graph_variable_visibility() {
    let mut db = KolibrieDB::new();

    execute(
        r#"
        INSERT {
            GRAPH <http://example.org/g1> {
                <http://example.org/s> <http://example.org/p> "one" .
            }
            GRAPH <http://example.org/g2> {
                <http://example.org/s> <http://example.org/p> "two" .
            }
        }
        WHERE { }
        "#,
        &mut db,
    )
    .expect("query should run")
    .into_rows();

    let rows = execute(
        r#"
        SELECT ?g ?o
        FROM NAMED <http://example.org/g2>
        WHERE {
            GRAPH ?g {
                <http://example.org/s> <http://example.org/p> ?o .
            }
        }
        "#,
        &mut db,
    )
    .expect("query should run")
    .into_rows();

    assert_eq!(
        rows,
        vec![vec!["http://example.org/g2".to_string(), "two".to_string()]]
    );
}

#[test]
fn nquads_roundtrip_preserves_named_graph() {
    let mut db = KolibrieDB::new();
    db.parse_nquads_and_add(
        r#"<http://example.org/s> <http://example.org/p> "value" <http://example.org/g> ."#,
    );

    let rows = execute(
        r#"
        SELECT ?g ?o
        WHERE {
            GRAPH ?g {
                <http://example.org/s> <http://example.org/p> ?o .
            }
        }
        "#,
        &mut db,
    )
    .expect("query should run")
    .into_rows();

    assert_eq!(
        rows,
        vec![vec![
            "http://example.org/g".to_string(),
            "value".to_string()
        ]]
    );
    assert!(db.generate_nquads().contains("<http://example.org/g>"));
}

const TRIG: &str = r#"
@prefix : <http://example.org/> .
:s :p "default" .
:g1 { :s :p "one" }
GRAPH :g2 { :s :p "two" ; :q ( 1 2 ) . _:b :p "shared" }
{ :t :p "also default" }
:g3 { }
"#;

fn graph_rows(db: &mut KolibrieDB) -> Vec<Vec<String>> {
    let mut rows = execute(
        r#"
        SELECT ?g ?o
        WHERE {
            GRAPH ?g {
                <http://example.org/s> <http://example.org/p> ?o .
            }
        }
        "#,
        db,
    )
    .expect("query should run")
    .into_rows();
    rows.sort();
    rows
}

#[test]
fn trig_loads_each_block_into_its_graph() {
    let mut db = KolibrieDB::new();
    let added = db.try_parse_trig(TRIG).expect("parses");
    // two default, one in g1, two in g2 plus four list cells, one shared
    assert_eq!(added, 10);
    assert_eq!(db.default_triple_count(), 2);

    assert_eq!(
        graph_rows(&mut db),
        vec![
            vec!["http://example.org/g1".to_string(), "one".to_string()],
            vec!["http://example.org/g2".to_string(), "two".to_string()],
        ]
    );
    // the empty block still creates its graph
    assert_eq!(db.named_graphs().len(), 3);

    let list = execute(
        r#"
        PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>
        SELECT ?first
        WHERE {
            GRAPH <http://example.org/g2> {
                <http://example.org/s> <http://example.org/q> ?list .
                ?list rdf:first ?first .
            }
        }
        "#,
        &mut db,
    )
    .expect("query should run")
    .into_rows();
    assert_eq!(
        list.len(),
        1,
        "a collection's cells go to the graph it is in"
    );
}

#[test]
fn trig_graph_of_one_triple_is_not_a_quoted_triple() {
    let mut db = KolibrieDB::new();
    db.try_parse_trig(
        "<http://example.org/g> { <http://example.org/s> <http://example.org/p> \"v\" }",
    )
    .expect("parses");
    assert_eq!(db.default_triple_count(), 0);
    assert_eq!(
        graph_rows(&mut db),
        vec![vec!["http://example.org/g".to_string(), "v".to_string()]]
    );
}

#[test]
fn malformed_trig_adds_nothing() {
    let mut db = KolibrieDB::new();
    assert!(db
        .try_parse_trig("<http://example.org/g> { <http://example.org/s> <http://example.org/p> \"v\" } <oops> {")
        .is_err());
    assert_eq!(db.quad_count(), 0);
    assert!(db.named_graphs().is_empty());
}

#[test]
fn trig_roundtrip_preserves_every_graph() {
    let mut db = KolibrieDB::new();
    db.try_parse_trig(TRIG).expect("parses");
    let written = db.generate_trig();

    let mut reread = KolibrieDB::new();
    reread
        .try_parse_trig(&written)
        .unwrap_or_else(|error| panic!("rereads {written}: {error}"));
    assert_eq!(reread.quad_count(), db.quad_count());
    assert_eq!(reread.default_triple_count(), db.default_triple_count());
    assert_eq!(reread.named_graphs().len(), 3);
    assert_eq!(graph_rows(&mut reread), graph_rows(&mut db));
}

#[test]
fn trig_writes_quoted_triples_it_can_read_back() {
    let mut db = KolibrieDB::new();
    db.try_parse_trig("@prefix : <http://example.org/> .\n:g { :r :says << :a :b \"c\" >> }")
        .expect("parses");
    let written = db.generate_trig();
    assert!(
        written.contains("<< <http://example.org/a> <http://example.org/b> \"c\" >>"),
        "{written}"
    );
    let mut reread = KolibrieDB::new();
    reread.try_parse_trig(&written).expect("rereads");
    assert_eq!(reread.generate_trig(), written);
}

#[test]
fn trig_writes_a_string_with_a_colon_as_a_literal() {
    let mut db = KolibrieDB::new();
    db.try_parse_trig("<http://example.org/g> { <http://example.org/s> <http://example.org/p> \"Interview: who pays\" }")
        .expect("parses");
    let written = db.generate_trig();
    assert!(written.contains("\"Interview: who pays\""), "{written}");
    let mut reread = KolibrieDB::new();
    reread.try_parse_trig(&written).expect("rereads");
    assert_eq!(reread.generate_trig(), written);
}

#[test]
fn nquads_write_quoted_triples_they_can_read_back() {
    let mut db = KolibrieDB::new();
    db.try_parse_trig(
        "@prefix : <http://example.org/> .\n:g { :r :says << :a :b \"c d\" >> }\n:x :says << _:q :b :c >> .",
    )
    .expect("parses");
    let written = db.generate_nquads();
    assert!(
        written.contains(
            "<< <http://example.org/a> <http://example.org/b> \"c d\" >> <http://example.org/g> ."
        ),
        "{written}"
    );
    let mut reread = KolibrieDB::new();
    reread.parse_nquads_and_add(&written);
    assert_eq!(reread.quad_count(), 2);
    assert_eq!(reread.named_graphs().len(), 1);
    assert_eq!(
        reread.generate_nquads().replace(char::is_numeric, ""),
        written.replace(char::is_numeric, ""),
        "blank node labels aside, the quads are the same"
    );
}

#[test]
fn skolemising_reaches_blank_nodes_inside_quoted_triples() {
    let mut db = KolibrieDB::new();
    db.try_parse_trig("@prefix : <http://example.org/> .\n:x :says << _:q :b :c >> .")
        .expect("parses");
    for written in [
        db.generate_nquads_skolemised("http://sk/"),
        db.generate_ntriples_skolemised("http://sk/"),
    ] {
        assert!(!written.contains("_:"), "{written}");
        assert!(written.contains("<< <http://sk/"), "{written}");
    }
}

#[test]
fn a_syntax_error_points_into_the_text_given() {
    let mut db = KolibrieDB::new();
    db.try_parse_trig("@prefix ex: <http://example.org/> .\nex:a ex:b ex:c .")
        .expect("parses");
    let text = "<http://example.org/s> <http://example.org/p> .";
    let at = text.rfind('.').expect("a dot");
    for error in [
        db.try_parse_trig(text).expect_err("malformed"),
        db.try_parse_turtle(text).expect_err("malformed"),
    ] {
        match error {
            kolibrie::prelude::N3Error::Syntax { offset, .. } => assert_eq!(offset, Some(at)),
            other => panic!("expected a syntax error, got {other}"),
        }
    }
}
