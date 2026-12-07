/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! `ASK`, `CONSTRUCT` and `DESCRIBE` answer in their own forms, and every form is written in the
//! standard result formats

mod common;

use common::database_with;
use kolibrie::database::KolibrieDB;
use kolibrie::execute_query::{execute, execute_query_results, QueryError};
use kolibrie::results::{QueryResults, ResultFormat, TermTriple};

fn people() -> KolibrieDB {
    database_with(
        r#"<urn:ann> <urn:name> "Ann" .
<urn:ann> <urn:knows> <urn:bea> .
<urn:ann> <urn:address> _:home .
_:home <urn:city> "Leuven" .
_:home <urn:geo> _:point .
_:point <urn:lat> "50.88" .
<urn:bea> <urn:name> "Bea" .
<urn:bea> <urn:age> "30"^^<http://www.w3.org/2001/XMLSchema#integer> ."#,
    )
}

fn results(database: &mut KolibrieDB, sparql: &str) -> QueryResults {
    execute_query_results(sparql, database).unwrap_or_else(|error| panic!("{sparql}: {error}"))
}

fn graph(database: &mut KolibrieDB, sparql: &str) -> Vec<TermTriple> {
    let mut triples = results(database, sparql)
        .graph()
        .unwrap_or_else(|| panic!("{sparql} answers with a graph"))
        .to_vec();
    triples.sort();
    triples
}

#[test]
fn ask_says_whether_the_pattern_has_a_solution() {
    let mut database = people();
    for (sparql, expected) in [
        ("ASK { <urn:ann> <urn:knows> ?x }", true),
        ("ASK { <urn:bea> <urn:knows> ?x }", false),
        ("ASK {}", true),
        ("ASK { ?s <urn:name> ?n FILTER(?n = \"Bea\") }", true),
        ("ASK { ?s <urn:name> ?n } OFFSET 2", false),
        ("ASK { ?s <urn:name> ?n } OFFSET 1", true),
    ] {
        assert_eq!(
            results(&mut database, sparql),
            QueryResults::Boolean(expected),
            "{sparql}"
        );
    }
}

#[test]
fn construct_instantiates_the_template_once_per_solution() {
    let mut database = people();
    let triples = graph(
        &mut database,
        "CONSTRUCT { ?s <urn:label> ?n . ?n <urn:bad> ?s . ?s <urn:copy> ?n } \
         WHERE { ?s <urn:name> ?n }",
    );
    assert_eq!(
        triples,
        vec![
            TermTriple::new("urn:ann", "urn:copy", "Ann"),
            TermTriple::new("urn:ann", "urn:label", "Ann"),
            TermTriple::new("urn:bea", "urn:copy", "Bea"),
            TermTriple::new("urn:bea", "urn:label", "Bea"),
        ],
        "a literal subject is left out"
    );

    let shorthand = graph(&mut database, "CONSTRUCT WHERE { ?s <urn:knows> ?o }");
    assert_eq!(
        shorthand,
        vec![TermTriple::new("urn:ann", "urn:knows", "urn:bea")]
    );

    let none = graph(
        &mut database,
        "CONSTRUCT { ?s <urn:p> ?unbound } WHERE { ?s <urn:name> ?n }",
    );
    assert!(none.is_empty(), "an unbound variable leaves its triple out");
}

#[test]
fn construct_makes_new_blank_nodes_for_each_solution() {
    let mut database = people();
    let count = "SELECT (COUNT(*) AS ?n) WHERE { ?s ?p ?o }";
    let before = common::query(&mut database, count);
    let triples = graph(
        &mut database,
        "CONSTRUCT { _:card <urn:of> ?s ; <urn:says> ?n . [ <urn:about> ?s ] } \
         WHERE { ?s <urn:name> ?n }",
    );
    assert_eq!(triples.len(), 6, "{triples:?}");
    let card_of = |person: &str| -> String {
        triples
            .iter()
            .find(|t| t.predicate == "urn:of" && t.object == person)
            .map(|t| t.subject.clone())
            .unwrap()
    };
    let (ann, bea) = (card_of("urn:ann"), card_of("urn:bea"));
    assert!(ann.starts_with("_:") && bea.starts_with("_:"));
    assert_ne!(ann, bea, "each solution has its own blank node");
    assert!(triples
        .iter()
        .any(|t| t.subject == ann && t.predicate == "urn:says" && t.object == "Ann"));
    assert_eq!(
        common::query(&mut database, count),
        before,
        "CONSTRUCT changes nothing"
    );
}

#[test]
fn describe_gives_each_resource_and_its_blank_nodes() {
    let mut database = people();
    let ann = graph(&mut database, "DESCRIBE <urn:ann>");
    assert_eq!(ann.len(), 6, "{ann:?}");
    assert!(ann.iter().any(|t| t.predicate == "urn:lat"));
    assert!(
        !ann.iter().any(|t| t.subject == "urn:bea"),
        "a described IRI's own description is not followed"
    );

    let named = graph(&mut database, "DESCRIBE ?p WHERE { ?p <urn:name> \"Bea\" }");
    assert_eq!(named.len(), 2, "{named:?}");
    let both = graph(
        &mut database,
        "DESCRIBE * WHERE { <urn:ann> <urn:knows> ?p }",
    );
    assert_eq!(both, named);
    assert!(graph(&mut database, "DESCRIBE <urn:nobody>").is_empty());
}

#[test]
fn execute_names_the_call_for_the_forms_it_does_not_return() {
    let mut database = people();
    for sparql in [
        "ASK {}",
        "CONSTRUCT WHERE { ?s ?p ?o }",
        "DESCRIBE <urn:ann>",
    ] {
        match execute(sparql, &mut database) {
            Err(QueryError::Unsupported(message)) => {
                assert!(message.contains("execute_query_results"), "{message}")
            }
            other => panic!("{sparql}: {other:?}"),
        }
    }
}

#[test]
fn solutions_are_written_in_each_results_format() {
    let mut database = people();
    let answer = results(
        &mut database,
        "SELECT ?s ?n ?a WHERE { ?s <urn:name> ?n OPTIONAL { ?s <urn:age> ?a } } ORDER BY ?n",
    );

    let json: serde_json::Value =
        serde_json::from_str(&answer.write(ResultFormat::Json).unwrap()).unwrap();
    assert_eq!(json["head"]["vars"], serde_json::json!(["s", "n", "a"]));
    let bindings = &json["results"]["bindings"];
    assert_eq!(
        bindings[0]["s"],
        serde_json::json!({"type": "uri", "value": "urn:ann"})
    );
    assert_eq!(
        bindings[0]["n"],
        serde_json::json!({"type": "literal", "value": "Ann"})
    );
    assert!(bindings[0].get("a").is_none(), "unbound is left out");
    assert_eq!(
        bindings[1]["a"],
        serde_json::json!({
            "type": "literal",
            "value": "30",
            "datatype": "http://www.w3.org/2001/XMLSchema#integer"
        })
    );

    let xml = answer.write(ResultFormat::Xml).unwrap();
    assert!(xml.contains("<variable name=\"a\"/>"), "{xml}");
    assert!(
        xml.contains("<binding name=\"s\"><uri>urn:ann</uri></binding>"),
        "{xml}"
    );
    assert!(
        xml.contains("<literal datatype=\"http://www.w3.org/2001/XMLSchema#integer\">30</literal>"),
        "{xml}"
    );

    assert_eq!(
        answer.write(ResultFormat::Csv).unwrap(),
        "s,n,a\r\nurn:ann,Ann,\r\nurn:bea,Bea,30\r\n"
    );
    assert_eq!(
        answer.write(ResultFormat::Tsv).unwrap(),
        "?s\t?n\t?a\n<urn:ann>\t\"Ann\"\t\n<urn:bea>\t\"Bea\"\t\"30\"^^<http://www.w3.org/2001/XMLSchema#integer>\n"
    );
    assert!(answer.write(ResultFormat::NTriples).is_err());
}

#[test]
fn booleans_and_graphs_are_written_in_their_formats() {
    let mut database = people();
    let boolean = results(&mut database, "ASK { ?s <urn:knows> ?o }");
    assert_eq!(
        boolean.write(ResultFormat::Xml).unwrap(),
        "<?xml version=\"1.0\"?>\n<sparql xmlns=\"http://www.w3.org/2005/sparql-results#\">\n  <head/>\n  <boolean>true</boolean>\n</sparql>\n"
    );
    assert!(boolean.write(ResultFormat::Csv).is_err());

    let constructed = results(
        &mut database,
        "CONSTRUCT { ?s <urn:label> ?n } WHERE { ?s <urn:name> ?n FILTER(?n = \"Ann\") }",
    );
    assert_eq!(
        constructed.write(ResultFormat::NTriples).unwrap(),
        "<urn:ann> <urn:label> \"Ann\" .\n"
    );
    assert_eq!(
        constructed.write(ResultFormat::Turtle).unwrap(),
        constructed.write(ResultFormat::NTriples).unwrap()
    );
}

#[test]
fn the_protocol_answers_in_the_format_the_client_accepts() {
    use kolibrie::sparql_protocol::answer;
    let mut database = people();
    let post = |accept: Option<&str>, query: &str| {
        let accept = accept.map_or(String::new(), |a| format!("Accept: {a}\r\n"));
        format!(
            "POST /sparql HTTP/1.1\r\nContent-Type: application/sparql-query\r\n{accept}\r\n{query}"
        )
    };

    let ask = answer(
        &mut database,
        &post(
            Some("text/csv, application/sparql-results+json;q=0.5"),
            "ASK { ?s <urn:knows> ?o }",
        ),
    );
    assert!(ask.starts_with("HTTP/1.1 200 OK"), "{ask}");
    assert!(
        ask.contains("Content-Type: application/sparql-results+json\r\n"),
        "{ask}"
    );
    assert!(ask.ends_with(r#"{"head":{},"boolean":true}"#), "{ask}");

    let plain = answer(&mut database, &post(None, "ASK { ?s <urn:nothing> ?o }"));
    assert!(plain.contains("Content-Type: text/plain\r\n"), "{plain}");
    assert!(plain.ends_with("\r\n\r\nfalse"), "{plain}");

    let construct = "CONSTRUCT WHERE { ?s <urn:knows> ?o }";
    let turtle = answer(&mut database, &post(Some("text/turtle"), construct));
    assert!(turtle.contains("Content-Type: text/turtle\r\n"), "{turtle}");
    assert!(
        turtle.ends_with("<urn:ann> <urn:knows> <urn:bea> .\n"),
        "{turtle}"
    );

    let refused = answer(&mut database, &post(Some("text/csv"), construct));
    assert!(
        refused.starts_with("HTTP/1.1 406 Not Acceptable"),
        "{refused}"
    );
    assert!(
        refused.contains("text/turtle"),
        "names what it offers: {refused}"
    );

    let select = answer(
        &mut database,
        &post(
            Some("text/tab-separated-values"),
            "SELECT ?n WHERE { <urn:ann> <urn:name> ?n }",
        ),
    );
    assert!(select.ends_with("?n\n\"Ann\"\n"), "{select}");
}
