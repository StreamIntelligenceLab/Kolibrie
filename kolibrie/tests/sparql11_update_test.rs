/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! SPARQL 1.1 Update: graph management, `WITH` and `USING`, `LOAD`, templates, and requests
//! that are applied whole or not at all

mod common;

use common::{database_with, query, rows1};
use kolibrie::database::KolibrieDB;
use kolibrie::execute_query::execute_sparql_update;

fn update(database: &mut KolibrieDB, sparql: &str) {
    execute_sparql_update(sparql, database).unwrap_or_else(|error| panic!("{sparql}: {error}"));
}

fn refused(database: &mut KolibrieDB, sparql: &str) -> String {
    execute_sparql_update(sparql, database).expect_err(sparql)
}

/// The names in a graph, `None` for the default graph
fn names(database: &mut KolibrieDB, graph: Option<&str>) -> Vec<Vec<String>> {
    let pattern = "?s <urn:name> ?n";
    let sparql = match graph {
        Some(graph) => format!("SELECT ?n WHERE {{ GRAPH <{graph}> {{ {pattern} }} }}"),
        None => format!("SELECT ?n WHERE {{ {pattern} }}"),
    };
    query(database, &sparql)
}

fn graphs(database: &mut KolibrieDB) -> Vec<Vec<String>> {
    query(
        database,
        "SELECT DISTINCT ?g WHERE { GRAPH ?g { ?s ?p ?o } }",
    )
}

/// Ann in the default graph, Bea in `<urn:g1>`, Cy in `<urn:g2>`
fn three_graphs() -> KolibrieDB {
    let mut database = database_with(r#"<urn:ann> <urn:name> "Ann" ."#);
    update(
        &mut database,
        r#"INSERT DATA {
             GRAPH <urn:g1> { <urn:bea> <urn:name> "Bea" }
             GRAPH <urn:g2> { <urn:cy> <urn:name> "Cy" }
           }"#,
    );
    database
}

#[test]
fn clear_empties_graphs_and_drop_removes_them() {
    let mut database = three_graphs();
    update(&mut database, "CLEAR GRAPH <urn:g1>");
    assert!(names(&mut database, Some("urn:g1")).is_empty());
    update(&mut database, "CREATE SILENT GRAPH <urn:g1>");
    assert!(
        refused(&mut database, "CREATE GRAPH <urn:g1>").contains("already exists"),
        "a cleared graph still exists"
    );

    update(&mut database, "DROP GRAPH <urn:g1>");
    let error = refused(&mut database, "DROP GRAPH <urn:g1>");
    assert!(error.contains("does not exist"), "{error}");
    update(&mut database, "DROP SILENT GRAPH <urn:g1>");
    update(&mut database, "CREATE GRAPH <urn:g1>");

    let mut database = three_graphs();
    update(&mut database, "CLEAR NAMED");
    assert_eq!(names(&mut database, None), rows1(&["Ann"]));
    assert!(graphs(&mut database).is_empty());

    let mut database = three_graphs();
    update(&mut database, "DROP DEFAULT");
    assert!(names(&mut database, None).is_empty());
    assert_eq!(graphs(&mut database).len(), 2);

    let mut database = three_graphs();
    update(&mut database, "CLEAR ALL");
    assert!(names(&mut database, None).is_empty());
    assert!(graphs(&mut database).is_empty());
}

#[test]
fn add_copy_and_move_transfer_a_graph() {
    let mut database = three_graphs();
    update(&mut database, "ADD <urn:g1> TO <urn:g2>");
    assert_eq!(names(&mut database, Some("urn:g2")), rows1(&["Bea", "Cy"]));
    assert_eq!(names(&mut database, Some("urn:g1")), rows1(&["Bea"]));

    let mut database = three_graphs();
    update(&mut database, "COPY DEFAULT TO <urn:g2>");
    assert_eq!(
        names(&mut database, Some("urn:g2")),
        rows1(&["Ann"]),
        "COPY replaces"
    );
    assert_eq!(names(&mut database, None), rows1(&["Ann"]));

    let mut database = three_graphs();
    update(&mut database, "MOVE <urn:g1> TO DEFAULT");
    assert_eq!(names(&mut database, None), rows1(&["Bea"]), "MOVE replaces");
    assert!(names(&mut database, Some("urn:g1")).is_empty());
    let error = refused(&mut database, "MOVE <urn:g1> TO <urn:g2>");
    assert!(error.contains("does not exist"), "{error}");

    let mut database = three_graphs();
    update(&mut database, "MOVE <urn:g1> TO <urn:g1>");
    update(&mut database, "COPY SILENT <urn:missing> TO <urn:g1>");
    assert_eq!(names(&mut database, Some("urn:g1")), rows1(&["Bea"]));
}

#[test]
fn a_failed_request_changes_nothing() {
    let mut database = three_graphs();
    let error = refused(
        &mut database,
        r#"INSERT DATA { <urn:dee> <urn:name> "Dee" } ;
           MOVE <urn:g1> TO <urn:g2> ;
           CLEAR DEFAULT ;
           CREATE GRAPH <urn:g2>"#,
    );
    assert!(error.contains("already exists"), "{error}");
    assert_eq!(names(&mut database, None), rows1(&["Ann"]));
    assert_eq!(names(&mut database, Some("urn:g1")), rows1(&["Bea"]));
    assert_eq!(names(&mut database, Some("urn:g2")), rows1(&["Cy"]));

    update(
        &mut database,
        r#"INSERT DATA { <urn:dee> <urn:name> "Dee" } ; DROP SILENT GRAPH <urn:missing>"#,
    );
    assert_eq!(names(&mut database, None), rows1(&["Ann", "Dee"]));
}

#[test]
fn with_and_using_choose_the_graphs_an_update_reads_and_writes() {
    let mut database = three_graphs();
    update(
        &mut database,
        "WITH <urn:g1> INSERT { ?s <urn:seen> true } WHERE { ?s <urn:name> ?n }",
    );
    assert_eq!(
        query(
            &mut database,
            "SELECT ?s WHERE { GRAPH <urn:g1> { ?s <urn:seen> true } }"
        ),
        rows1(&["urn:bea"]),
        "WITH is both the pattern's default graph and the template's"
    );

    update(
        &mut database,
        "WITH <urn:g2> DELETE { ?s <urn:name> ?n } USING <urn:g1> WHERE { ?s <urn:name> ?n }",
    );
    assert_eq!(
        names(&mut database, Some("urn:g2")),
        rows1(&["Cy"]),
        "USING reads <urn:g1>, where nothing of <urn:g2> matches"
    );

    update(
        &mut database,
        "INSERT { ?s <urn:copied> ?n } USING NAMED <urn:g2> WHERE { GRAPH ?g { ?s <urn:name> ?n } }",
    );
    assert_eq!(
        query(&mut database, "SELECT ?n WHERE { ?s <urn:copied> ?n }"),
        rows1(&["Cy"]),
        "USING NAMED limits GRAPH to the graphs it names"
    );
}

#[test]
fn templates_take_blank_nodes_collections_and_the_base() {
    let mut database = database_with(r#"<urn:ann> <urn:name> "Ann" ."#);
    update(
        &mut database,
        "INSERT { ?s <urn:card> [ <urn:says> ?n ] ; <urn:list> ( 1 2 ) } WHERE { ?s <urn:name> ?n }",
    );
    assert_eq!(
        query(
            &mut database,
            "SELECT ?n WHERE { <urn:ann> <urn:card> [ <urn:says> ?n ] }"
        ),
        rows1(&["Ann"])
    );
    assert_eq!(
        query(
            &mut database,
            "PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>
             SELECT ?second WHERE { <urn:ann> <urn:list>/rdf:rest/rdf:first ?second }"
        ),
        rows1(&["\"2\"^^<http://www.w3.org/2001/XMLSchema#integer>"])
    );

    // The parser refuses a blank node in a DELETE template; the engine would too
    refused(
        &mut database,
        "DELETE { ?s <urn:card> [] } WHERE { ?s ?p ?o }",
    );

    update(
        &mut database,
        "BASE <http://example.org/> INSERT DATA { <bob> <name> \"Bob\" }",
    );
    assert_eq!(
        query(
            &mut database,
            "SELECT ?n WHERE { <http://example.org/bob> <http://example.org/name> ?n }"
        ),
        rows1(&["Bob"])
    );
}

#[test]
fn each_solution_gets_its_own_blank_node() {
    let mut database = database_with(
        r#"<urn:ann> <urn:name> "Ann" .
<urn:bea> <urn:name> "Bea" ."#,
    );
    update(
        &mut database,
        "INSERT { _:card <urn:of> ?s } WHERE { ?s <urn:name> ?n }",
    );
    assert_eq!(
        query(
            &mut database,
            "SELECT (COUNT(DISTINCT ?c) AS ?n) WHERE { ?c <urn:of> ?s }"
        ),
        rows1(&["\"2\"^^<http://www.w3.org/2001/XMLSchema#integer>"])
    );
}

/// A directory of its own under the system's temporary directory
fn scratch_directory(name: &str) -> std::path::PathBuf {
    let directory =
        std::env::temp_dir().join(format!("kolibrie-load-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    directory
}

fn file_iri(path: &std::path::Path) -> String {
    let path = path.to_string_lossy().replace('\\', "/");
    if path.starts_with('/') {
        format!("file://{path}")
    } else {
        format!("file:///{path}")
    }
}

#[test]
fn load_reads_files_only_where_allowed() {
    let directory = scratch_directory("allowed");
    let document = directory.join("people.ttl");
    std::fs::write(
        &document,
        "@prefix ex: <urn:> .\n<dee> ex:name \"Dee\" .\nex:eve ex:name \"Eve\" .\n",
    )
    .unwrap();
    let iri = file_iri(&document);

    let mut database = KolibrieDB::new();
    let error = refused(&mut database, &format!("LOAD <{iri}>"));
    assert!(
        error.contains("allow_file_load"),
        "LOAD is off by default: {error}"
    );
    update(&mut database, &format!("LOAD SILENT <{iri}>"));

    database.allow_file_load(&directory).unwrap();
    update(
        &mut database,
        &format!("LOAD <{iri}> INTO GRAPH <urn:people>"),
    );
    assert_eq!(
        names(&mut database, Some("urn:people")),
        rows1(&["Dee", "Eve"])
    );
    let subjects = query(
        &mut database,
        "SELECT ?s WHERE { GRAPH <urn:people> { ?s <urn:name> \"Dee\" } }",
    );
    assert!(
        subjects[0][0].starts_with("file:") && subjects[0][0].ends_with("/dee"),
        "a relative IRI resolves against the document: {subjects:?}"
    );
    update(&mut database, &format!("LOAD <{iri}>"));
    assert_eq!(names(&mut database, None), rows1(&["Dee", "Eve"]));

    let outside = scratch_directory("outside").join("secret.ttl");
    std::fs::write(&outside, "<urn:x> <urn:name> \"X\" .\n").unwrap();
    let error = refused(&mut database, &format!("LOAD <{}>", file_iri(&outside)));
    assert!(error.contains("outside"), "{error}");

    let error = refused(&mut database, "LOAD <http://example.org/data.ttl>");
    assert!(error.contains("network"), "{error}");
    update(
        &mut database,
        "LOAD SILENT <http://example.org/data.ttl> INTO GRAPH <urn:web>",
    );
    assert!(names(&mut database, Some("urn:web")).is_empty());

    let _ = std::fs::remove_dir_all(&directory);
    let _ = std::fs::remove_dir_all(outside.parent().unwrap());
}

#[test]
fn the_protocol_applies_an_update_once_and_names_the_error() {
    let mut database = database_with(r#"<urn:ann> <urn:name> "Ann" ."#);
    let (status, body) = kolibrie::sparql_protocol::update_result(
        &mut database,
        r#"INSERT DATA { <urn:bea> <urn:name> "Bea" }"#,
    );
    assert_eq!(status, "200 OK");
    assert_eq!(body, "Update Successful (inserted 1, deleted 0)");

    let (status, body) =
        kolibrie::sparql_protocol::update_result(&mut database, "DROP GRAPH <urn:missing>");
    assert_eq!(status, "400 Bad Request");
    assert!(
        body.starts_with("Update Failed: ") && body.contains("does not exist"),
        "{body}"
    );
    assert_eq!(names(&mut database, None), rows1(&["Ann", "Bea"]));
}
