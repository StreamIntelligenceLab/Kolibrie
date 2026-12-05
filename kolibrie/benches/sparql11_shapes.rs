/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! The query shapes SPARQL 1.1 adds, each timed on one thread and on every core
//!
//! Left joins, MINUS, EXISTS and property paths over a 20,000-person graph with 100,000 `knows`
//! edges and a management tree, and grouping, sorting and DISTINCT over 200,000 sales. A shape the
//! engine refuses is reported and skipped, so the bench runs against every stage of the work.
//!
//! `cargo bench -p kolibrie --bench sparql11_shapes`

extern crate criterion;
extern crate kolibrie;

use criterion::*;
use kolibrie::database::KolibrieDB;
use kolibrie::execute_query::{execute, execute_sparql_update};

const PEOPLE: usize = 20_000;
const KNOWS_PER_PERSON: usize = 5;
const SALES: usize = 200_000;
const DEPARTMENTS: usize = 50;
const EX: &str = "http://example.org/";

fn insert(database: &mut KolibrieDB, data: &str) {
    execute_sparql_update(&format!("INSERT DATA {{\n{data}\n}}"), database)
        .expect("fixture must load");
}

/// People with a department, every third with an email, a management tree with fan-out four,
/// pseudo-random `knows` edges, and sales with an amount and a department
fn setup_database() -> KolibrieDB {
    let mut database = KolibrieDB::new();
    let mut data = String::with_capacity(PEOPLE * 400);
    for i in 0..PEOPLE {
        data.push_str(&format!(
            "<{EX}p{i}> <{EX}dept> <{EX}d{}> .\n",
            i % DEPARTMENTS
        ));
        if i % 3 == 0 {
            data.push_str(&format!("<{EX}p{i}> <{EX}email> \"p{i}@example.org\" .\n"));
        }
        if i > 0 {
            data.push_str(&format!(
                "<{EX}p{i}> <{EX}reportsTo> <{EX}p{}> .\n",
                (i - 1) / 4
            ));
        }
        for k in 1..=KNOWS_PER_PERSON {
            let friend = (i * 7919 + k * 104_729) % PEOPLE;
            data.push_str(&format!("<{EX}p{i}> <{EX}knows> <{EX}p{friend}> .\n"));
        }
    }
    insert(&mut database, &data);

    let mut sales = String::with_capacity(SALES * 120);
    for i in 0..SALES {
        sales.push_str(&format!(
            "<{EX}s{i}> <{EX}amount> {} .\n<{EX}s{i}> <{EX}soldBy> <{EX}d{}> .\n",
            (i * 37) % 1000,
            i % DEPARTMENTS
        ));
    }
    insert(&mut database, &sales);
    database
}

const SHAPES: &[(&str, &str)] = &[
    (
        "optional_chain",
        "SELECT ?p ?d ?e ?m WHERE { ?p <http://example.org/dept> ?d \
         OPTIONAL { ?p <http://example.org/email> ?e } \
         OPTIONAL { ?p <http://example.org/reportsTo> ?m } }",
    ),
    (
        "optional_with_filter",
        "SELECT ?p ?m WHERE { ?p <http://example.org/dept> <http://example.org/d7> \
         OPTIONAL { ?p <http://example.org/reportsTo> ?m FILTER(?m != <http://example.org/p0>) } }",
    ),
    (
        "minus",
        "SELECT ?p WHERE { ?p <http://example.org/dept> ?d \
         MINUS { ?p <http://example.org/email> ?e } }",
    ),
    (
        "not_exists",
        "SELECT ?p WHERE { ?p <http://example.org/dept> ?d \
         FILTER NOT EXISTS { ?p <http://example.org/email> ?e } }",
    ),
    (
        "path_plus_to_root",
        "SELECT ?p WHERE { ?p <http://example.org/reportsTo>+ <http://example.org/p0> }",
    ),
    (
        "path_star_both_unbound",
        "SELECT ?p ?boss WHERE { ?p <http://example.org/reportsTo>* ?boss }",
    ),
    (
        "path_knows_reach",
        "SELECT ?x WHERE { <http://example.org/p5> <http://example.org/knows>+ ?x }",
    ),
    (
        "path_from_scan",
        "SELECT ?p ?boss WHERE { ?p <http://example.org/dept> <http://example.org/d7> . \
         ?p <http://example.org/reportsTo>+ ?boss }",
    ),
    (
        "filter_in_join",
        "SELECT ?p ?e ?m ?d WHERE { ?p <http://example.org/email> ?e . \
         ?p <http://example.org/reportsTo> ?m . ?m <http://example.org/dept> ?d \
         FILTER(STRSTARTS(STR(?e), \"p1\")) }",
    ),
    (
        "group_sum",
        "SELECT ?d (SUM(?a) AS ?total) (COUNT(?s) AS ?n) WHERE { \
         ?s <http://example.org/amount> ?a . ?s <http://example.org/soldBy> ?d } GROUP BY ?d",
    ),
    (
        "group_having",
        "SELECT ?d (AVG(?a) AS ?mean) WHERE { \
         ?s <http://example.org/amount> ?a . ?s <http://example.org/soldBy> ?d } \
         GROUP BY ?d HAVING (AVG(?a) > 400)",
    ),
    (
        "order_limit",
        "SELECT ?s ?a WHERE { ?s <http://example.org/amount> ?a } ORDER BY DESC(?a) LIMIT 10",
    ),
    (
        "distinct",
        "SELECT DISTINCT ?a WHERE { ?s <http://example.org/amount> ?a }",
    ),
    (
        "expression_filter",
        "SELECT ?p ?e WHERE { ?p <http://example.org/email> ?e \
         FILTER(STRSTARTS(STR(?e), \"p1\") && STRLEN(?e) > 15) }",
    ),
];

fn shapes(c: &mut Criterion) {
    let mut database = setup_database();
    let single = rayon::ThreadPoolBuilder::new()
        .num_threads(1)
        .build()
        .expect("a one-thread pool");

    let mut group = c.benchmark_group("sparql11_shapes");
    group.sample_size(10);
    for &(name, sparql) in SHAPES {
        if let Err(error) = execute(sparql, &mut database) {
            println!("sparql11_shapes/{name}: skipped, {error}");
            continue;
        }
        group.bench_function(format!("{name}/all_threads"), |b| {
            b.iter(|| black_box(execute(sparql, &mut database).expect("runs").len()))
        });
        group.bench_function(format!("{name}/one_thread"), |b| {
            b.iter(|| {
                single.install(|| black_box(execute(sparql, &mut database).expect("runs").len()))
            })
        });
    }
    group.finish();
}

criterion_group!(benches, shapes);
criterion_main!(benches);
