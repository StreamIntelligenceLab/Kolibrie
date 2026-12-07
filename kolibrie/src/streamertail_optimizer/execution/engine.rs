/*
 * Copyright Â© 2024 Volodymyr Kadzhaia
 * Copyright Â© 2024 Pieter Bonte
 * KU Leuven â€” Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! [`ExecutionEngine`]: running a physical plan against a store

use super::super::operators::PhysicalOperator;
use super::exec_stats::exec_count;
use super::join_table::{key_hash, JoinTable};
use super::parallel::{self, MIN_ROWS_PER_TASK};

use crate::database::KolibrieDB;
use rayon::prelude::*;

use shared::condition::ConditionExpression;
use shared::dataset_index::{GraphId, GraphTerm, QuadPattern};
use shared::expr::node::XSD_BOOLEAN;
use shared::expr::{Node, RowExpression};
use shared::quoted_triple_store::is_quoted_triple_id;
use shared::terms::{Bindings, Term, UNBOUND};

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Below this many rows a bind join runs on one thread, since splitting costs more in plan re-entry
/// than it saves
const BIND_JOIN_MIN_CHUNK: usize = 64;

/// Rows a FILTER evaluates under a single dictionary read guard
const FILTER_LOCK_CHUNK: usize = 1024;

/// The RDF dataset visible to one query execution
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatasetView {
    /// Graphs forming the default graph
    pub default_graphs: Vec<GraphId>,
    /// Graphs `GRAPH` can address
    pub named_graphs: HashSet<GraphId>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::streamertail_optimizer::Condition;
    use shared::dataset_index::Quad;

    fn encode(database: &KolibrieDB, value: &str) -> u32 {
        database.dictionary.write().encode(value)
    }

    fn row(pairs: &[(&str, u32)]) -> HashMap<String, u32> {
        pairs
            .iter()
            .map(|(variable, value)| ((*variable).to_string(), *value))
            .collect()
    }

    fn sorted(bindings: Bindings) -> Vec<Vec<(String, u32)>> {
        let mut rows: Vec<Vec<(String, u32)>> = bindings
            .into_iter()
            .map(|row| {
                let mut pairs: Vec<(String, u32)> = row.into_iter().collect();
                pairs.sort();
                pairs
            })
            .collect();
        rows.sort();
        rows
    }

    #[test]
    fn hash_join_agrees_with_the_nested_loop_on_every_row_shape() {
        let cases: Vec<(Bindings, Bindings)> = vec![
            (
                vec![row(&[("x", 1), ("a", 10)]), row(&[("x", 2), ("a", 20)])].into(),
                vec![
                    row(&[("x", 1), ("b", 11)]),
                    row(&[("x", 1), ("b", 12)]),
                    row(&[("x", 3), ("b", 13)]),
                ]
                .into(),
            ),
            (
                vec![row(&[("x", 1), ("a", 10)])].into(),
                vec![row(&[("b", 11)]), row(&[("x", 1), ("b", 12)])].into(),
            ),
            (
                vec![row(&[("a", 10)]), row(&[("x", 1), ("a", 11)])].into(),
                vec![row(&[("x", 1), ("b", 12)]), row(&[("x", 2), ("b", 13)])].into(),
            ),
            (vec![row(&[("x", 1)])].into(), vec![row(&[("x", 2)])].into()),
            (
                vec![row(&[("a", 1)]), row(&[("a", 2)])].into(),
                vec![row(&[("b", 3)]), row(&[("b", 4)])].into(),
            ),
        ];

        for (index, (left, right)) in cases.into_iter().enumerate() {
            let expected = sorted(ExecutionEngine::join_solution_sequences(
                left.clone(),
                right.clone(),
            ));
            let actual = sorted(ExecutionEngine::hash_join_solution_sequences(left, right));
            assert_eq!(
                actual, expected,
                "case {} disagreed with the nested loop",
                index
            );
        }
    }

    #[test]
    fn a_large_hash_join_minus_and_exists_agree_with_pairwise_checks() {
        // Above the size at which the table is built in parallel parts; every seventh right row
        // leaves the shared variable unbound
        let left: Bindings = Bindings::from_parts(
            vec!["x".to_string(), "a".to_string()],
            (0..2_000u32).map(|i| vec![i % 700, i]).collect(),
        );
        let right: Bindings = Bindings::from_parts(
            vec!["x".to_string(), "b".to_string()],
            (0..40_000u32)
                .map(|i| vec![if i % 7 == 0 { UNBOUND } else { i % 1_000 }, i])
                .collect(),
        );
        let small_right = Bindings::from_parts(
            right.schema().to_vec(),
            right
                .cells()
                .iter()
                .filter(|row| row[1] % 50 == 0)
                .cloned()
                .collect(),
        );
        assert_eq!(
            sorted(ExecutionEngine::hash_join_solution_sequences(
                left.clone(),
                small_right.clone()
            )),
            sorted(ExecutionEngine::join_solution_sequences(
                left.clone(),
                small_right
            )),
        );
        let joined = ExecutionEngine::hash_join_solution_sequences(left.clone(), right.clone());
        let unbound_rights = right.cells().iter().filter(|r| r[0] == UNBOUND).count();
        let expected: usize = left
            .cells()
            .iter()
            .map(|l| {
                unbound_rights
                    + right
                        .cells()
                        .iter()
                        .filter(|r| r[0] == l[0])
                        .count()
            })
            .sum();
        assert_eq!(joined.len(), expected);

        // MINUS: an unbound shared variable removes nothing
        let bound_right = Bindings::from_parts(
            right.schema().to_vec(),
            vec![vec![5, 0], vec![UNBOUND, 1]],
        );
        let kept = ExecutionEngine::hash_minus(left.clone(), bound_right);
        assert_eq!(
            kept.len(),
            left.cells().iter().filter(|l| l[0] != 5).count()
        );
    }

    #[test]
    fn unit_and_union_preserve_solution_multiplicity() {
        let mut database = KolibrieDB::new();
        let plan =
            PhysicalOperator::union(vec![PhysicalOperator::unit(), PhysicalOperator::unit()]);

        let results = ExecutionEngine::execute_with_ids(&plan, &mut database);
        assert_eq!(results, vec![HashMap::new(), HashMap::new()].into());
    }

    #[test]
    fn graph_variable_binds_before_filter_and_includes_empty_graphs() {
        let mut database = KolibrieDB::new();
        let first = encode(&database, "http://example.com/first");
        let second = encode(&database, "http://example.com/second");
        database.dataset_index.create_graph(GraphId::Named(first));
        database.dataset_index.create_graph(GraphId::Named(second));

        let plan = PhysicalOperator::graph(
            PhysicalOperator::filter(
                PhysicalOperator::unit(),
                Condition::new("$g".to_string(), "=".to_string(), "?expected".to_string()),
            ),
            GraphTerm::Variable("$g".to_string()),
        );
        let context = ExecutionContext::new(DatasetView::from_database(&database));
        let mut input = HashMap::new();
        input.insert("expected".to_string(), second);

        let results = ExecutionEngine::execute_with_ids_and_input(
            &plan,
            &mut database,
            &context,
            vec![input].into(),
        );

        assert_eq!(results.len(), 1);
        assert_eq!(results.row(0).expect("a row").get("g"), Some(second));
    }

    #[test]
    fn graph_scan_checks_repeated_variables_against_incoming_bindings() {
        let mut database = KolibrieDB::new();
        let graph = encode(&database, "http://example.com/graph");
        let subject = encode(&database, "http://example.com/subject");
        let predicate = encode(&database, "http://example.com/predicate");
        let other = encode(&database, "http://example.com/other");
        database.add_quad(Quad {
            subject,
            predicate,
            object: subject,
            graph: GraphId::Named(graph),
        });
        database.add_quad(Quad {
            subject,
            predicate,
            object: other,
            graph: GraphId::Named(graph),
        });

        let scan = PhysicalOperator::quad_index_scan(QuadPattern {
            subject: Term::Variable("?value".to_string()),
            predicate: Term::Constant(predicate),
            object: Term::Variable("$value".to_string()),
            graph: GraphTerm::Default,
        });
        let plan = PhysicalOperator::graph(scan, GraphTerm::Named(graph));

        let results = ExecutionEngine::execute_with_ids(&plan, &mut database);
        assert_eq!(results.len(), 1);
        assert_eq!(results.row(0).expect("a row").get("value"), Some(subject));
    }

    #[test]
    fn scan_matches_a_variable_repeated_within_one_pattern() {
        let mut database = KolibrieDB::new();
        let predicate = encode(&database, "http://example.com/self");
        let looping = encode(&database, "http://example.com/looping");
        let other = encode(&database, "http://example.com/other");
        database.add_quad(Quad {
            subject: looping,
            predicate,
            object: looping,
            graph: GraphId::Default,
        });
        database.add_quad(Quad {
            subject: looping,
            predicate,
            object: other,
            graph: GraphId::Default,
        });

        let plan = PhysicalOperator::quad_index_scan(QuadPattern {
            subject: Term::Variable("?x".to_string()),
            predicate: Term::Constant(predicate),
            object: Term::Variable("?x".to_string()),
            graph: GraphTerm::Default,
        });

        let results = ExecutionEngine::execute_with_ids(&plan, &mut database);
        assert_eq!(results.len(), 1);
        assert_eq!(results.row(0).expect("a row").get("x"), Some(looping));
    }

    #[test]
    fn merged_default_suppresses_duplicate_triples() {
        let mut database = KolibrieDB::new();
        let graph = encode(&database, "http://example.com/graph");
        let subject = encode(&database, "http://example.com/subject");
        let predicate = encode(&database, "http://example.com/predicate");
        let object = encode(&database, "value");
        database.add_quad(Quad {
            subject,
            predicate,
            object,
            graph: GraphId::Default,
        });
        database.add_quad(Quad {
            subject,
            predicate,
            object,
            graph: GraphId::Named(graph),
        });

        let plan = PhysicalOperator::table_scan((
            Term::Variable("?s".to_string()),
            Term::Variable("?p".to_string()),
            Term::Variable("?o".to_string()),
        ));
        let dataset = DatasetView::new(
            [GraphId::Default, GraphId::Named(graph)],
            std::iter::empty(),
        );

        let results = ExecutionEngine::execute_with_ids_and_dataset(&plan, &mut database, &dataset);
        assert_eq!(results.len(), 1);
    }

    fn scan(
        database: &KolibrieDB,
        pattern: &QuadPattern,
        dataset: DatasetView,
        incoming: Bindings,
    ) -> Bindings {
        let context = ExecutionContext::new(dataset);
        ExecutionEngine::execute_quad_scan_with_ids(database, pattern, &context, incoming)
    }

    fn candidates(
        database: &KolibrieDB,
        graph: GraphId,
        subject: Option<u32>,
        predicate: Option<u32>,
        object: Option<u32>,
    ) -> Vec<(u32, u32, u32)> {
        database
            .dataset_index
            .query_graph(graph, subject, predicate, object)
            .into_iter()
            .map(|quad| (quad.subject, quad.predicate, quad.object))
            .collect()
    }

    fn add(database: &mut KolibrieDB, subject: u32, predicate: u32, object: u32, graph: GraphId) {
        database.add_quad(Quad {
            subject,
            predicate,
            object,
            graph,
        });
    }

    fn variable(name: &str) -> Term {
        Term::Variable(name.to_string())
    }

    #[test]
    fn scan_emits_zero_one_and_many_matches_in_candidate_order() {
        let mut database = KolibrieDB::new();
        let predicate = encode(&database, "http://example.com/p");
        let many = encode(&database, "http://example.com/many");
        let one = encode(&database, "http://example.com/one");
        let none = encode(&database, "http://example.com/none");
        let single = encode(&database, "single");
        for value in ["first", "second", "third"] {
            let object = encode(&database, value);
            add(&mut database, many, predicate, object, GraphId::Default);
        }
        add(&mut database, one, predicate, single, GraphId::Default);

        let pattern = QuadPattern {
            subject: variable("?s"),
            predicate: Term::Constant(predicate),
            object: variable("?o"),
            graph: GraphTerm::Default,
        };
        let incoming: Bindings = vec![
            row(&[("s", many), ("tag", 1)]),
            row(&[("s", none), ("tag", 2)]),
            row(&[("s", one), ("tag", 3)]),
            row(&[("s", many), ("tag", 1)]),
        ]
        .into();

        let results = scan(
            &database,
            &pattern,
            DatasetView::from_database(&database),
            incoming,
        );

        let many_rows: Bindings = candidates(
            &database,
            GraphId::Default,
            Some(many),
            Some(predicate),
            None,
        )
        .into_iter()
        .map(|(_, _, object)| row(&[("s", many), ("tag", 1), ("o", object)]))
        .collect();
        assert_eq!(many_rows.len(), 3);
        let mut expected = many_rows.clone();
        expected.push(row(&[("s", one), ("tag", 3), ("o", single)]));
        expected.extend(many_rows);
        assert_eq!(results, expected);
    }

    #[test]
    fn scan_rejects_repeated_variable_conflicts_before_extending_rows() {
        let mut database = KolibrieDB::new();
        let predicate = encode(&database, "http://example.com/p");
        let b = encode(&database, "http://example.com/b");
        let a = encode(&database, "http://example.com/a");
        let c = encode(&database, "http://example.com/c");
        let d = encode(&database, "http://example.com/d");
        add(&mut database, a, predicate, b, GraphId::Default);
        add(&mut database, a, predicate, a, GraphId::Default);
        add(&mut database, c, predicate, c, GraphId::Default);
        add(&mut database, c, predicate, d, GraphId::Default);

        let all = candidates(&database, GraphId::Default, None, Some(predicate), None);
        assert!(all.iter().any(|(subject, _, object)| subject == object));
        assert!(all.iter().any(|(subject, _, object)| subject != object));

        let pattern = QuadPattern {
            subject: variable("?x"),
            predicate: Term::Constant(predicate),
            object: variable("$x"),
            graph: GraphTerm::Default,
        };
        let results = scan(
            &database,
            &pattern,
            DatasetView::from_database(&database),
            vec![
                row(&[]),
                row(&[("x", a), ("keep", 7)]),
                row(&[("x", d), ("keep", 8)]),
            ]
            .into(),
        );

        let mut expected: Bindings = all
            .iter()
            .filter(|(subject, _, object)| subject == object)
            .map(|(subject, _, _)| row(&[("x", *subject)]))
            .collect();
        assert_eq!(expected.len(), 2);
        expected.push(row(&[("x", a), ("keep", 7)]));
        assert_eq!(sorted(results), sorted(expected));
    }

    #[test]
    fn scan_binds_visible_named_graphs_once_per_match() {
        let mut database = KolibrieDB::new();
        let predicate = encode(&database, "http://example.com/p");
        let subject = encode(&database, "http://example.com/s");
        let first = encode(&database, "http://example.com/g1");
        let second = encode(&database, "http://example.com/g2");
        let hidden = encode(&database, "http://example.com/g3");
        let values: Vec<u32> = ["default", "one", "two", "three", "self"]
            .into_iter()
            .map(|value| encode(&database, value))
            .collect();
        add(
            &mut database,
            subject,
            predicate,
            values[0],
            GraphId::Default,
        );
        add(
            &mut database,
            subject,
            predicate,
            values[1],
            GraphId::Named(first),
        );
        add(
            &mut database,
            subject,
            predicate,
            values[2],
            GraphId::Named(second),
        );
        add(
            &mut database,
            subject,
            predicate,
            values[3],
            GraphId::Named(hidden),
        );
        add(
            &mut database,
            first,
            predicate,
            values[4],
            GraphId::Named(first),
        );
        let dataset = || {
            DatasetView::new(
                [GraphId::Default],
                [GraphId::Named(first), GraphId::Named(second)],
            )
        };

        let graph_pattern = QuadPattern {
            subject: variable("?s"),
            predicate: Term::Constant(predicate),
            object: variable("?o"),
            graph: GraphTerm::Variable("?g".to_string()),
        };
        let results = scan(
            &database,
            &graph_pattern,
            dataset(),
            vec![
                row(&[]),
                row(&[("g", second), ("tag", 1)]),
                row(&[("g", hidden), ("tag", 2)]),
            ]
            .into(),
        );
        let mut graphs = vec![GraphId::Named(first), GraphId::Named(second)];
        graphs.sort_unstable();
        let mut expected = Bindings::empty();
        for graph in graphs {
            let GraphId::Named(graph_id) = graph else {
                unreachable!()
            };
            for (s, _, o) in candidates(&database, graph, None, Some(predicate), None) {
                expected.push(row(&[("g", graph_id), ("s", s), ("o", o)]));
            }
        }
        assert_eq!(expected.len(), 3);
        expected.push(row(&[
            ("g", second),
            ("tag", 1),
            ("s", subject),
            ("o", values[2]),
        ]));
        assert_eq!(results, expected);

        let shared_pattern = QuadPattern {
            subject: variable("?g"),
            predicate: Term::Constant(predicate),
            object: variable("?o"),
            graph: GraphTerm::Variable("$g".to_string()),
        };
        let results = scan(&database, &shared_pattern, dataset(), vec![row(&[])].into());
        assert_eq!(results, vec![row(&[("g", first), ("o", values[4])])].into());

        let named_pattern = |graph| QuadPattern {
            subject: variable("?s"),
            predicate: Term::Constant(predicate),
            object: variable("?o"),
            graph: GraphTerm::Named(graph),
        };
        let results = scan(
            &database,
            &named_pattern(second),
            dataset(),
            vec![row(&[("tag", 3)]), row(&[("tag", 3)])].into(),
        );
        let second_row = row(&[("tag", 3), ("s", subject), ("o", values[2])]);
        assert_eq!(results, vec![second_row.clone(), second_row].into());
        let results = scan(
            &database,
            &named_pattern(hidden),
            dataset(),
            vec![row(&[])].into(),
        );
        assert!(results.is_empty());
    }

    #[test]
    fn scan_suppresses_merged_default_duplicates_for_each_input_row() {
        let mut database = KolibrieDB::new();
        let graph = encode(&database, "http://example.com/graph");
        let subject = encode(&database, "http://example.com/subject");
        let predicate = encode(&database, "http://example.com/predicate");
        let shared = encode(&database, "shared");
        let extra = encode(&database, "extra");
        add(&mut database, subject, predicate, shared, GraphId::Default);
        add(
            &mut database,
            subject,
            predicate,
            shared,
            GraphId::Named(graph),
        );
        add(
            &mut database,
            subject,
            predicate,
            extra,
            GraphId::Named(graph),
        );

        let pattern = QuadPattern {
            subject: variable("?s"),
            predicate: Term::Constant(predicate),
            object: variable("?o"),
            graph: GraphTerm::Default,
        };
        let dataset = DatasetView::new(
            [GraphId::Default, GraphId::Named(graph)],
            std::iter::empty(),
        );
        let results = scan(
            &database,
            &pattern,
            dataset,
            vec![row(&[("tag", 1)]), row(&[("tag", 2)])].into(),
        );

        let expected: Bindings = [1, 2]
            .into_iter()
            .flat_map(|tag| {
                [shared, extra]
                    .into_iter()
                    .map(move |object| row(&[("tag", tag), ("s", subject), ("o", object)]))
            })
            .collect();
        assert_eq!(results, expected);
    }

    #[test]
    fn scan_matches_quoted_triples_through_the_general_path() {
        let mut database = KolibrieDB::new();
        let predicate = encode(&database, "http://example.com/p");
        let source = encode(&database, "http://example.com/source");
        let first = encode(&database, "http://example.com/first");
        let second = encode(&database, "http://example.com/second");
        let plain = encode(&database, "http://example.com/plain");
        let alice = encode(&database, "http://example.com/alice");
        let bob = encode(&database, "http://example.com/bob");
        let one = encode(&database, "one");
        let two = encode(&database, "two");
        let (first_quoted, second_quoted) = {
            let mut store = database.quoted_triple_store.write().unwrap();
            (
                store.encode(first, predicate, one),
                store.encode(second, predicate, two),
            )
        };
        add(&mut database, first_quoted, source, alice, GraphId::Default);
        add(&mut database, second_quoted, source, bob, GraphId::Default);
        add(&mut database, plain, source, alice, GraphId::Default);

        let pattern = QuadPattern {
            subject: Term::QuotedTriple(Box::new((
                variable("?s"),
                Term::Constant(predicate),
                variable("?o"),
            ))),
            predicate: Term::Constant(source),
            object: variable("?who"),
            graph: GraphTerm::Default,
        };
        let results = scan(
            &database,
            &pattern,
            DatasetView::from_database(&database),
            vec![
                row(&[("tag", 1)]),
                row(&[("s", second), ("tag", 2)]),
                row(&[("s", second), ("who", alice)]),
            ]
            .into(),
        );

        let mut expected: Bindings =
            candidates(&database, GraphId::Default, None, Some(source), None)
                .into_iter()
                .filter_map(|(subject, _, who)| {
                    let (s, o) = if subject == first_quoted {
                        (first, one)
                    } else if subject == second_quoted {
                        (second, two)
                    } else {
                        return None;
                    };
                    Some(row(&[("tag", 1), ("s", s), ("o", o), ("who", who)]))
                })
                .collect();
        assert_eq!(expected.len(), 2);
        expected.push(row(&[("s", second), ("tag", 2), ("o", two), ("who", bob)]));
        assert_eq!(results, expected);
    }

    #[test]
    fn values_keeps_all_undef_and_heterogeneous_union_rows() {
        let mut database = KolibrieDB::new();
        let value = encode(&database, "value");
        let plan = PhysicalOperator::union(vec![
            PhysicalOperator::values(vec!["?x".to_string()], vec![vec![Some(value)]]),
            PhysicalOperator::values(vec!["?y".to_string()], vec![vec![None]]),
        ]);

        let results = ExecutionEngine::execute_with_ids(&plan, &mut database);
        assert_eq!(results.len(), 2);
        assert_eq!(results.row(0).expect("a row").get("x"), Some(value));
        assert!(results.row(1).expect("a second row").is_empty());
    }
}

impl DatasetView {
    /// The normal database dataset: the physical default graph plus every
    pub fn from_database(database: &KolibrieDB) -> Self {
        Self {
            default_graphs: vec![GraphId::Default],
            named_graphs: database.dataset_index.named_graphs().into_iter().collect(),
        }
    }

    /// Creates an explicit SPARQL dataset view
    pub fn new(
        default_graphs: impl IntoIterator<Item = GraphId>,
        named_graphs: impl IntoIterator<Item = GraphId>,
    ) -> Self {
        let mut seen_defaults = HashSet::new();
        let default_graphs = default_graphs
            .into_iter()
            .filter(|graph| seen_defaults.insert(*graph))
            .collect();
        let named_graphs = named_graphs
            .into_iter()
            .filter(|graph| matches!(graph, GraphId::Named(_)))
            .collect();
        Self {
            default_graphs,
            named_graphs,
        }
    }

    /// Creates a dataset with an empty query default and explicit named
    pub fn empty_default(named_graphs: impl IntoIterator<Item = GraphId>) -> Self {
        Self::new(std::iter::empty(), named_graphs)
    }

    /// Whether `GRAPH` may address this graph in the current dataset
    pub fn is_named_visible(&self, graph: GraphId) -> bool {
        matches!(graph, GraphId::Named(_)) && self.named_graphs.contains(&graph)
    }
}

/// Recursive execution state
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionContext {
    /// Shared, so deriving a child context per `GRAPH` scope does not rebuild the graph sets
    pub dataset: Arc<DatasetView>,
    /// Graph established by an enclosing `GRAPH` clause, or `None` at the top level, where patterns
    /// match the default graph
    pub active_graph: Option<GraphId>,
}

impl ExecutionContext {
    /// A top-level context over `dataset`, with no active graph
    pub fn new(dataset: DatasetView) -> Self {
        Self {
            dataset: Arc::new(dataset),
            active_graph: None,
        }
    }

    fn with_active_graph(&self, graph: GraphId) -> Self {
        Self {
            dataset: Arc::clone(&self.dataset),
            active_graph: Some(graph),
        }
    }
}

/// Where one of a pattern's positions sends its value
#[derive(Debug, Clone, Copy)]
enum ScanSlot {
    /// A fixed term: the candidate must equal it
    Constant(u32),
    /// A variable: the candidate goes in this column, or must agree with it
    Column(usize),
    /// A quoted triple pattern, which binds a variable number of nested variables and so takes the
    /// general path
    Quoted,
}

/// How a scan writes a pattern's matches into rows of its output schema
#[derive(Debug)]
struct ScanLayout {
    schema: Vec<String>,
    subject: ScanSlot,
    predicate: ScanSlot,
    object: ScanSlot,
    graph: Option<usize>,
}

impl ScanLayout {
    fn new(pattern: &QuadPattern, incoming: &[String]) -> Self {
        let mut schema = incoming.to_vec();
        let slot = |term: &Term, schema: &mut Vec<String>| match term {
            Term::Constant(value) => ScanSlot::Constant(*value),
            Term::QuotedTriple(triple) => {
                fn add_nested(term: &Term, schema: &mut Vec<String>) {
                    match term {
                        Term::Variable(variable) => {
                            let name = ExecutionEngine::normalize_variable(variable);
                            if !schema.iter().any(|existing| existing == name) {
                                schema.push(name.to_string());
                            }
                        }
                        Term::QuotedTriple(inner) => {
                            add_nested(&inner.0, schema);
                            add_nested(&inner.1, schema);
                            add_nested(&inner.2, schema);
                        }
                        Term::Constant(_) => {}
                    }
                }
                add_nested(&triple.0, schema);
                add_nested(&triple.1, schema);
                add_nested(&triple.2, schema);
                ScanSlot::Quoted
            }
            Term::Variable(variable) => {
                let name = ExecutionEngine::normalize_variable(variable);
                match schema.iter().position(|existing| existing == name) {
                    Some(column) => ScanSlot::Column(column),
                    None => {
                        schema.push(name.to_string());
                        ScanSlot::Column(schema.len() - 1)
                    }
                }
            }
        };
        let subject = slot(&pattern.subject, &mut schema);
        let predicate = slot(&pattern.predicate, &mut schema);
        let object = slot(&pattern.object, &mut schema);
        let graph = match &pattern.graph {
            GraphTerm::Variable(variable) => {
                let name = ExecutionEngine::normalize_variable(variable);
                Some(match schema.iter().position(|existing| existing == name) {
                    Some(column) => column,
                    None => {
                        schema.push(name.to_string());
                        schema.len() - 1
                    }
                })
            }
            _ => None,
        };
        Self {
            schema,
            subject,
            predicate,
            object,
            graph,
        }
    }

    fn width(&self) -> usize {
        self.schema.len()
    }

    /// An incoming row widened to the output schema
    fn base_row(&self, incoming: &[u32]) -> Vec<u32> {
        let mut row = Vec::with_capacity(self.width());
        row.extend_from_slice(incoming);
        row.resize(self.width(), UNBOUND);
        row
    }

    /// Whether any position is a quoted triple pattern
    fn has_quoted(&self) -> bool {
        matches!(self.subject, ScanSlot::Quoted)
            || matches!(self.predicate, ScanSlot::Quoted)
            || matches!(self.object, ScanSlot::Quoted)
    }

    /// The value a slot already has in `row`, which is what an index probe keys on
    fn probe(&self, slot: ScanSlot, row: &[u32]) -> Option<u32> {
        match slot {
            ScanSlot::Constant(value) => Some(value),
            ScanSlot::Quoted => None,
            ScanSlot::Column(column) => match row[column] {
                value if value == UNBOUND => None,
                value => Some(value),
            },
        }
    }

    /// The three index-probe keys for a row
    fn probe_keys(&self, row: &[u32]) -> (Option<u32>, Option<u32>, Option<u32>) {
        (
            self.probe(self.subject, row),
            self.probe(self.predicate, row),
            self.probe(self.object, row),
        )
    }

    /// Writes one position's value into `row`, or rejects the candidate
    fn place(&self, slot: ScanSlot, value: u32, row: &mut [u32]) -> bool {
        match slot {
            ScanSlot::Constant(constant) => constant == value,
            ScanSlot::Quoted => false,
            ScanSlot::Column(column) => {
                if row[column] == UNBOUND {
                    row[column] = value;
                    true
                } else {
                    row[column] == value
                }
            }
        }
    }
}

/// How two sequences' columns line up in the sequence their join produces
struct JoinLayout {
    schema: Vec<String>,
    from_left: Vec<Option<usize>>,
    from_right: Vec<Option<usize>>,
    shared: Vec<usize>,
    /// The left side's columns of the shared variables
    left_key: Vec<usize>,
    /// The right side's columns of the shared variables
    right_key: Vec<usize>,
}

impl JoinLayout {
    fn new(left: &[String], right: &[String]) -> Self {
        let mut schema: Vec<String> = left.to_vec();
        for name in right {
            if !schema.iter().any(|existing| existing == name) {
                schema.push(name.clone());
            }
        }
        let from_left: Vec<Option<usize>> = schema
            .iter()
            .map(|name| left.iter().position(|candidate| candidate == name))
            .collect();
        let from_right: Vec<Option<usize>> = schema
            .iter()
            .map(|name| right.iter().position(|candidate| candidate == name))
            .collect();
        let shared: Vec<usize> = (0..schema.len())
            .filter(|&column| from_left[column].is_some() && from_right[column].is_some())
            .collect();
        let left_key = shared.iter().filter_map(|&c| from_left[c]).collect();
        let right_key = shared.iter().filter_map(|&c| from_right[c]).collect();
        Self {
            schema,
            from_left,
            from_right,
            shared,
            left_key,
            right_key,
        }
    }

    /// Merges a pair if they agree on every shared variable
    fn merge(&self, left: &[u32], right: &[u32]) -> Option<Vec<u32>> {
        let mut merged = Vec::with_capacity(self.schema.len());
        for column in 0..self.schema.len() {
            let from_left = self.from_left[column].map_or(UNBOUND, |c| left[c]);
            let from_right = self.from_right[column].map_or(UNBOUND, |c| right[c]);
            merged.push(match (from_left, from_right) {
                (UNBOUND, value) => value,
                (value, UNBOUND) => value,
                (left, right) if left == right => left,
                _ => return None,
            });
        }
        Some(merged)
    }

    /// Whether a right row removes a left one under `MINUS`: they agree on every shared variable
    /// both bind, and both bind at least one
    fn minus_removes(&self, left: &[u32], right: &[u32]) -> bool {
        let mut shares_a_binding = false;
        for &column in &self.shared {
            let left_value = self.from_left[column].map_or(UNBOUND, |c| left[c]);
            let right_value = self.from_right[column].map_or(UNBOUND, |c| right[c]);
            if left_value == UNBOUND || right_value == UNBOUND {
                continue;
            }
            if left_value != right_value {
                return false;
            }
            shares_a_binding = true;
        }
        shares_a_binding
    }

    /// A left row on its own, with every variable only the right side has unbound
    fn left_alone(&self, left: &[u32]) -> Vec<u32> {
        self.from_left
            .iter()
            .map(|column| column.map_or(UNBOUND, |c| left[c]))
            .collect()
    }

    /// The positions of the right rows a left row may join with: those with its shared values,
    /// then those leaving a shared variable unbound; every row when it leaves one unbound itself
    fn candidates<'t>(
        &self,
        left: &[u32],
        table: &'t JoinTable,
        every: &'t [u32],
    ) -> (&'t [u32], &'t [u32]) {
        match key_hash(left, &self.left_key) {
            Some(hash) => (table.probe(hash), &table.unkeyed),
            None => (every, &[]),
        }
    }
}

/// Execution engine for physical operators
#[derive(Debug)]
pub struct ExecutionEngine;

impl ExecutionEngine {
    /// Executes a physical operator and returns string results
    pub fn execute(
        operator: &PhysicalOperator,
        database: &mut KolibrieDB,
    ) -> Vec<HashMap<String, String>> {
        let dataset = DatasetView::from_database(database);
        Self::execute_with_dataset(operator, database, &dataset)
    }

    /// Executes a plan against an explicit SPARQL dataset and decodes the results
    pub fn execute_with_dataset(
        operator: &PhysicalOperator,
        database: &mut KolibrieDB,
        dataset: &DatasetView,
    ) -> Vec<HashMap<String, String>> {
        let id_results = Self::execute_with_ids_and_dataset(operator, database, dataset);

        id_results
            .into_par_iter()
            .chunks(FILTER_LOCK_CHUNK)
            .flat_map_iter(|chunk| {
                let dict = database.dictionary.read();
                let qt_store = database.quoted_triple_store.read().unwrap();
                let decoded: Vec<HashMap<String, String>> = chunk
                    .into_iter()
                    .map(|id_result| {
                        id_result
                            .into_iter()
                            .map(|(var, id)| {
                                let value = dict
                                    .decode_term(id, &qt_store)
                                    .unwrap_or_else(|| "unknown".to_string());
                                (var, value)
                            })
                            .collect()
                    })
                    .collect();
                decoded.into_iter()
            })
            .collect()
    }

    /// Executes a physical operator and returns ID-based results for performance
    pub fn execute_with_ids(operator: &PhysicalOperator, database: &mut KolibrieDB) -> Bindings {
        let dataset = DatasetView::from_database(database);
        Self::execute_with_ids_and_dataset(operator, database, &dataset)
    }

    /// [`Self::execute_with_ids_and_dataset`] for a plan estimated to cost `estimated_cost`. A
    /// large plan runs inside rayon's pool, so its independent parts run at the same time; a
    /// small one runs on the calling thread and never waits on the pool
    pub fn execute_planned(
        operator: &PhysicalOperator,
        database: &mut KolibrieDB,
        dataset: &DatasetView,
        estimated_cost: u64,
    ) -> Bindings {
        let large = estimated_cost >= parallel::PARALLEL_PLAN_COST;
        parallel::run(large, || {
            Self::execute_with_ids_and_dataset(operator, database, dataset)
        })
    }

    /// Executes a plan against an explicit SPARQL dataset
    pub fn execute_with_ids_and_dataset(
        operator: &PhysicalOperator,
        database: &mut KolibrieDB,
        dataset: &DatasetView,
    ) -> Bindings {
        let context = ExecutionContext::new(dataset.clone());
        Self::execute_with_ids_and_context(operator, database, &context)
    }

    /// Executes a plan with an explicit recursive execution context
    pub fn execute_with_ids_and_context(
        operator: &PhysicalOperator,
        database: &KolibrieDB,
        context: &ExecutionContext,
    ) -> Bindings {
        Self::execute_with_ids_and_input(operator, database, context, Bindings::unit())
    }

    /// Executes a plan using the supplied solution sequence as input
    pub fn execute_with_ids_and_input(
        operator: &PhysicalOperator,
        database: &KolibrieDB,
        context: &ExecutionContext,
        incoming: Bindings,
    ) -> Bindings {
        #[cfg(debug_assertions)]
        let declared = operator.output_variables(incoming.schema());

        let produced =
            Self::execute_with_ids_and_input_inner(operator, database, context, incoming);

        #[cfg(debug_assertions)]
        for row in &produced {
            for variable in row.keys() {
                debug_assert!(
                    declared.iter().any(|name| name == variable),
                    "output_variables under-approximated: {operator:?} bound {variable:?}, \
                     declared {declared:?}"
                );
            }
        }

        produced
    }

    fn execute_with_ids_and_input_inner(
        operator: &PhysicalOperator,
        database: &KolibrieDB,
        context: &ExecutionContext,
        incoming: Bindings,
    ) -> Bindings {
        if incoming.is_empty() {
            return Bindings::empty();
        }

        match operator {
            PhysicalOperator::Unit => incoming,
            PhysicalOperator::TableScan { pattern } => {
                Self::execute_quad_scan_with_ids(database, pattern, context, incoming)
            }
            PhysicalOperator::IndexScan { pattern } => {
                Self::execute_quad_scan_with_ids(database, pattern, context, incoming)
            }
            PhysicalOperator::PathScan { pattern } => {
                super::paths::path_scan(database, pattern, context, incoming)
            }
            PhysicalOperator::Union { branches } => {
                // The branches run in parallel inside the pool and are concatenated in order
                let branch = |branch: &PhysicalOperator| {
                    Self::execute_with_ids_and_input(branch, database, context, incoming.clone())
                };
                let outputs: Vec<Bindings> = if parallel::in_pool() {
                    branches.par_iter().map(branch).collect()
                } else {
                    branches.iter().map(branch).collect()
                };
                let mut results = Bindings::empty();
                for output in outputs {
                    results.append(output);
                }
                results
            }
            PhysicalOperator::Graph { input, graph } => {
                Self::execute_graph_with_ids(database, input, graph, context, incoming)
            }
            PhysicalOperator::Filter { input, condition } => {
                let input_results =
                    Self::execute_with_ids_and_input(input, database, context, incoming);
                Self::apply_filter(condition, input_results, database)
            }
            PhysicalOperator::Projection { input, variables } => {
                let input_results =
                    Self::execute_with_ids_and_input(input, database, context, incoming);
                Self::apply_projection(variables, input_results)
            }
            PhysicalOperator::BindJoin { left, right } => {
                let left_results =
                    Self::execute_with_ids_and_input(left, database, context, incoming);
                Self::execute_bind_join(right, database, context, left_results)
            }
            PhysicalOperator::HashJoin { left, right } => {
                let (left_results, right_results) =
                    Self::both_sides(left, right, database, context, incoming);
                Self::hash_join_solution_sequences(left_results, right_results)
            }
            PhysicalOperator::HashLeftJoin {
                left,
                right,
                condition,
            } => {
                // The optional pattern is evaluated on its own, as SPARQL's LeftJoin says
                let (left_results, right_results) =
                    Self::both_sides(left, right, database, context, incoming);
                if left_results.is_empty() {
                    return Bindings::empty();
                }
                Self::hash_left_join(left_results, right_results, condition.as_ref(), database)
            }
            PhysicalOperator::BindLeftJoin {
                left,
                right,
                condition,
            } => {
                let left_results =
                    Self::execute_with_ids_and_input(left, database, context, incoming);
                Self::bind_left_join(left_results, right, condition.as_ref(), database, context)
            }
            PhysicalOperator::HashMinus { left, right } => {
                // The subtracted pattern is evaluated on its own, as SPARQL's Minus says
                let (left_results, right_results) =
                    Self::both_sides(left, right, database, context, incoming);
                if left_results.is_empty() {
                    return Bindings::empty();
                }
                Self::hash_minus(left_results, right_results)
            }
            PhysicalOperator::ExistsMark {
                input,
                pattern,
                variable,
                hashed,
            } => {
                let input = Self::execute_with_ids_and_input(input, database, context, incoming);
                if *hashed {
                    let found = Self::execute_with_ids_and_context(pattern, database, context);
                    Self::hashed_exists_mark(input, found, variable, database)
                } else {
                    Self::exists_mark(input, pattern, variable, database, context)
                }
            }
            PhysicalOperator::NestedLoopJoin { left, right } => {
                let (left_results, right_results) =
                    Self::both_sides(left, right, database, context, incoming);
                Self::join_solution_sequences(left_results, right_results)
            }
            PhysicalOperator::StarJoin { join_var, patterns } => {
                let _ = join_var;
                let mut results = incoming;
                for pattern in patterns {
                    let quad = QuadPattern {
                        subject: pattern.0.clone(),
                        predicate: pattern.1.clone(),
                        object: pattern.2.clone(),
                        graph: GraphTerm::Default,
                    };
                    results = Self::execute_quad_scan_with_ids(database, &quad, context, results);
                    if results.is_empty() {
                        break;
                    }
                }
                results
            }
            PhysicalOperator::InMemoryBuffer { content, origin: _ } => {
                Self::join_solution_sequences(incoming, content.clone())
            }
            PhysicalOperator::HashGroup {
                input,
                keys,
                aggregates,
            } => {
                let input = Self::execute_with_ids_and_input(input, database, context, incoming);
                super::modifiers::group_rows(input, keys, aggregates, database)
            }
            PhysicalOperator::Sort { input, keys, limit } => {
                let input = Self::execute_with_ids_and_input(input, database, context, incoming);
                super::modifiers::sort_rows(input, keys, *limit, database)
            }
            PhysicalOperator::HashDistinct { input } => {
                let input = Self::execute_with_ids_and_input(input, database, context, incoming);
                super::modifiers::distinct_rows(input)
            }
            PhysicalOperator::Slice {
                input,
                offset,
                limit,
            } => {
                let input = match limit {
                    Some(limit) => Self::execute_limited(
                        input,
                        database,
                        context,
                        incoming,
                        offset.saturating_add(*limit),
                    ),
                    None => Self::execute_with_ids_and_input(input, database, context, incoming),
                };
                super::modifiers::slice_rows(input, *offset, *limit)
            }
            PhysicalOperator::Bind {
                input,
                function_name,
                arguments,
                output_variable,
            } => {
                let mut input_results =
                    Self::execute_with_ids_and_input(input, database, context, incoming);
                let output_var = Self::normalize_variable(output_variable);

                if function_name == "CONCAT" {
                    let dict = database.dictionary.read();
                    let decoded_values: Vec<Vec<String>> = input_results
                        .iter()
                        .map(|row| {
                            arguments
                                .iter()
                                .map(|arg| {
                                    let arg_stripped = Self::normalize_variable(arg);
                                    if Self::is_variable(arg) {
                                        if let Some(id) = row.get(arg_stripped) {
                                            dict.decode(id).unwrap_or("").to_string()
                                        } else {
                                            String::new()
                                        }
                                    } else {
                                        arg.trim_matches('"').to_string()
                                    }
                                })
                                .collect()
                        })
                        .collect();
                    drop(dict);

                    let mut dict_write = database.dictionary.write();
                    let encoded: Vec<u32> = decoded_values
                        .iter()
                        .map(|decoded_row| dict_write.encode(&decoded_row.join("")))
                        .collect();
                    drop(dict_write);
                    input_results.bind_column(output_var, encoded);

                    input_results
                } else if let Some(func) = database.udf(function_name.as_str()) {
                    let dict = database.dictionary.read();
                    let decoded_args: Vec<Vec<String>> = input_results
                        .iter()
                        .map(|row| {
                            arguments
                                .iter()
                                .map(|arg| {
                                    let arg_stripped = Self::normalize_variable(arg);
                                    if Self::is_variable(arg) {
                                        if let Some(id) = row.get(arg_stripped) {
                                            dict.decode(id).unwrap_or("").to_string()
                                        } else {
                                            String::new()
                                        }
                                    } else {
                                        arg.trim_matches('"').to_string()
                                    }
                                })
                                .collect()
                        })
                        .collect();
                    drop(dict);

                    let mut dict_write = database.dictionary.write();
                    let encoded: Vec<u32> = decoded_args
                        .iter()
                        .map(|decoded_row| {
                            let resolved: Vec<&str> =
                                decoded_row.iter().map(String::as_str).collect();
                            dict_write.encode(&func.call(resolved))
                        })
                        .collect();
                    drop(dict_write);
                    input_results.bind_column(output_var, encoded);

                    input_results
                } else if function_name == "SUBJECT"
                    || function_name == "PREDICATE"
                    || function_name == "OBJECT"
                {
                    let qt_store = database.quoted_triple_store.read().unwrap();
                    let components: Vec<u32> = input_results
                        .iter()
                        .map(|row| {
                            let Some(arg) = arguments.first() else {
                                return UNBOUND;
                            };
                            let Some(id) = row.get(Self::normalize_variable(arg)) else {
                                return UNBOUND;
                            };
                            if !is_quoted_triple_id(id) {
                                return UNBOUND;
                            }
                            match qt_store.decode(id) {
                                Some((s, p, o)) => match function_name.as_str() {
                                    "SUBJECT" => s,
                                    "PREDICATE" => p,
                                    "OBJECT" => o,
                                    _ => unreachable!(),
                                },
                                None => UNBOUND,
                            }
                        })
                        .collect();
                    drop(qt_store);
                    input_results.bind_column(output_var, components);
                    input_results
                } else if function_name == "TRIPLE" {
                    if arguments.len() == 3 {
                        let quoted: Vec<u32> = input_results
                            .iter()
                            .map(|row| {
                                let args: Vec<Option<u32>> = arguments
                                    .iter()
                                    .map(|arg| {
                                        let arg_stripped = Self::normalize_variable(arg);
                                        if Self::is_variable(arg) {
                                            row.get(arg_stripped)
                                        } else {
                                            let mut dict = database.dictionary.write();
                                            Some(dict.encode(arg_stripped))
                                        }
                                    })
                                    .collect();
                                match (args[0], args[1], args[2]) {
                                    (Some(s), Some(p), Some(o)) => {
                                        let mut qt_store =
                                            database.quoted_triple_store.write().unwrap();
                                        qt_store.encode(s, p, o)
                                    }
                                    _ => UNBOUND,
                                }
                            })
                            .collect();
                        input_results.bind_column(output_var, quoted);
                    }
                    input_results
                } else if function_name == "isTRIPLE" {
                    let mut dict_write = database.dictionary.write();
                    let truths: Vec<u32> = input_results
                        .iter()
                        .map(|row| {
                            let Some(arg) = arguments.first() else {
                                return UNBOUND;
                            };
                            match row.get(Self::normalize_variable(arg)) {
                                Some(id) => dict_write.encode(if is_quoted_triple_id(id) {
                                    "true"
                                } else {
                                    "false"
                                }),
                                None => UNBOUND,
                            }
                        })
                        .collect();
                    drop(dict_write);
                    input_results.bind_column(output_var, truths);
                    input_results
                } else {
                    eprintln!("UDF_NOT_FOUND");
                    input_results
                }
            }
            PhysicalOperator::Extend {
                input,
                variable,
                expression,
            } => {
                let input_results =
                    Self::execute_with_ids_and_input(input, database, context, incoming);
                super::expressions::extend_rows(input_results, variable, expression, database)
            }
            PhysicalOperator::Values { variables, values } => {
                let stripped_vars: Vec<String> = variables
                    .iter()
                    .map(|v| Self::normalize_variable(v).to_string())
                    .collect();

                let mut results = Bindings::empty();

                for value_row in values {
                    let mut row = HashMap::new();

                    for (i, var) in stripped_vars.iter().enumerate() {
                        if let Some(Some(value_id)) = value_row.get(i) {
                            row.insert(var.clone(), *value_id);
                        }
                    }

                    results.push(row);
                }

                Self::join_solution_sequences(incoming, results)
            }
            PhysicalOperator::MLPredict {
                input,
                model_name,
                input_variables,
                output_variable,
                ..
            } => {
                if database.ml_context.approved_model(model_name).is_err() {
                    eprintln!("ML_EXECUTION_REJECTED");
                    return Bindings::empty();
                }
                let rows = Self::execute_with_ids_and_input(input, database, context, incoming);
                let data = {
                    let dict = database.dictionary.read();
                    rows.iter()
                        .map(|row| {
                            input_variables
                                .iter()
                                .map(|var| {
                                    row.get(Self::normalize_variable(var))
                                        .and_then(|id| dict.decode(id))
                                        .and_then(shared::rdf_term::numeric_value)
                                })
                                .collect::<Option<Vec<_>>>()
                        })
                        .collect::<Option<Vec<_>>>()
                };
                let Some(data) = data else {
                    return Bindings::empty();
                };
                match database.ml_context.predict(model_name, &data) {
                    Ok(predictions) => {
                        Self::merge_candle_predictions(rows, predictions, output_variable, database)
                    }
                    Err(_) => {
                        eprintln!("ML_EXECUTION_FAILED");
                        Bindings::empty()
                    }
                }
            }
        }
    }

    fn normalize_variable(variable: &str) -> &str {
        variable
            .strip_prefix('?')
            .or_else(|| variable.strip_prefix('$'))
            .unwrap_or(variable)
    }

    fn is_variable(value: &str) -> bool {
        value.starts_with('?') || value.starts_with('$')
    }

    fn execute_graph_with_ids(
        database: &KolibrieDB,
        input: &PhysicalOperator,
        graph: &GraphTerm,
        context: &ExecutionContext,
        incoming: Bindings,
    ) -> Bindings {
        match graph {
            GraphTerm::Default => {
                let default_context = ExecutionContext {
                    dataset: Arc::clone(&context.dataset),
                    active_graph: None,
                };
                Self::execute_with_ids_and_input(input, database, &default_context, incoming)
            }
            GraphTerm::Named(graph_id) => {
                let graph_id = GraphId::Named(*graph_id);
                if !context.dataset.is_named_visible(graph_id)
                    || !database.dataset_index.graph_exists(graph_id)
                {
                    return Bindings::empty();
                }
                let graph_context = context.with_active_graph(graph_id);
                Self::execute_with_ids_and_input(input, database, &graph_context, incoming)
            }
            GraphTerm::Variable(variable) => {
                let variable = Self::normalize_variable(variable).to_string();
                let mut visible_graphs: Vec<_> =
                    context.dataset.named_graphs.iter().copied().collect();
                visible_graphs.sort_unstable();

                let mut results = Bindings::empty();
                for row in incoming {
                    if let Some(&bound_graph) = row.get(&variable) {
                        let graph = GraphId::Named(bound_graph);
                        if context.dataset.is_named_visible(graph)
                            && database.dataset_index.graph_exists(graph)
                        {
                            let graph_context = context.with_active_graph(graph);
                            results.append(Self::execute_with_ids_and_input(
                                input,
                                database,
                                &graph_context,
                                Bindings::from(vec![row]),
                            ));
                        }
                        continue;
                    }

                    for graph in &visible_graphs {
                        if !database.dataset_index.graph_exists(*graph) {
                            continue;
                        }
                        let GraphId::Named(graph_id) = *graph else {
                            continue;
                        };
                        let mut graph_row = row.clone();
                        graph_row.insert(variable.clone(), graph_id);
                        let graph_context = context.with_active_graph(*graph);
                        results.append(Self::execute_with_ids_and_input(
                            input,
                            database,
                            &graph_context,
                            Bindings::from(vec![graph_row]),
                        ));
                    }
                }
                results
            }
        }
    }

    fn execute_quad_scan_with_ids(
        database: &KolibrieDB,
        pattern: &QuadPattern,
        context: &ExecutionContext,
        incoming: Bindings,
    ) -> Bindings {
        let layout = ScanLayout::new(pattern, incoming.schema());
        let mut rows: Vec<Vec<u32>> = Vec::new();

        let visible_graphs: Vec<GraphId> = if matches!(pattern.graph, GraphTerm::Variable(_)) {
            let mut graphs: Vec<GraphId> = context.dataset.named_graphs.iter().copied().collect();
            graphs.sort_unstable();
            graphs
        } else {
            Vec::new()
        };

        for incoming_row in incoming.cells() {
            let base = layout.base_row(incoming_row);
            match &pattern.graph {
                GraphTerm::Default => {
                    if let Some(active_graph) = context.active_graph {
                        Self::scan_one_graph(
                            database,
                            pattern,
                            &layout,
                            active_graph,
                            None,
                            &base,
                            &mut rows,
                        );
                    } else {
                        Self::scan_query_default(
                            database, pattern, &layout, context, &base, &mut rows,
                        );
                    }
                }
                GraphTerm::Named(graph_id) => {
                    let graph = GraphId::Named(*graph_id);
                    if context.dataset.is_named_visible(graph)
                        && database.dataset_index.graph_exists(graph)
                    {
                        Self::scan_one_graph(
                            database, pattern, &layout, graph, None, &base, &mut rows,
                        );
                    }
                }
                GraphTerm::Variable(_) => {
                    let column = layout.graph.expect("a variable graph has a column");
                    if base[column] != UNBOUND {
                        let graph = GraphId::Named(base[column]);
                        if context.dataset.is_named_visible(graph)
                            && database.dataset_index.graph_exists(graph)
                        {
                            Self::scan_one_graph(
                                database, pattern, &layout, graph, None, &base, &mut rows,
                            );
                        }
                    } else {
                        for graph in visible_graphs.iter().copied() {
                            if !database.dataset_index.graph_exists(graph) {
                                continue;
                            }
                            let GraphId::Named(graph_id) = graph else {
                                continue;
                            };
                            Self::scan_one_graph(
                                database,
                                pattern,
                                &layout,
                                graph,
                                Some(graph_id),
                                &base,
                                &mut rows,
                            );
                        }
                    }
                }
            }
        }

        Bindings::from_parts(layout.schema.clone(), rows)
    }

    fn scan_query_default(
        database: &KolibrieDB,
        pattern: &QuadPattern,
        layout: &ScanLayout,
        context: &ExecutionContext,
        base: &[u32],
        rows: &mut Vec<Vec<u32>>,
    ) {
        let (subject, predicate, object) = layout.probe_keys(base);
        let merges_graphs = context.dataset.default_graphs.len() > 1;
        let mut seen = HashSet::new();

        for graph in &context.dataset.default_graphs {
            exec_count!(SCAN_PROBES);
            for quad in database
                .dataset_index
                .query_graph(*graph, subject, predicate, object)
            {
                exec_count!(QUADS_EXAMINED);
                if merges_graphs && !seen.insert((quad.subject, quad.predicate, quad.object)) {
                    continue;
                }
                Self::match_quad(
                    database,
                    pattern,
                    layout,
                    quad.subject,
                    quad.predicate,
                    quad.object,
                    None,
                    base,
                    rows,
                );
            }
        }
    }

    fn scan_one_graph(
        database: &KolibrieDB,
        pattern: &QuadPattern,
        layout: &ScanLayout,
        graph: GraphId,
        fresh_graph: Option<u32>,
        base: &[u32],
        rows: &mut Vec<Vec<u32>>,
    ) {
        let mut placed: Option<Vec<u32>> = None;
        if let (Some(graph_id), Some(column)) = (fresh_graph, layout.graph) {
            if base[column] != UNBOUND && base[column] != graph_id {
                return;
            }
            let mut copy = base.to_vec();
            copy[column] = graph_id;
            placed = Some(copy);
        }
        let base: &[u32] = placed.as_deref().unwrap_or(base);

        let (subject, predicate, object) = layout.probe_keys(base);
        exec_count!(SCAN_PROBES);
        for quad in database
            .dataset_index
            .query_graph(graph, subject, predicate, object)
        {
            exec_count!(QUADS_EXAMINED);
            Self::match_quad(
                database,
                pattern,
                layout,
                quad.subject,
                quad.predicate,
                quad.object,
                fresh_graph,
                &base,
                rows,
            );
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn match_quad(
        database: &KolibrieDB,
        pattern: &QuadPattern,
        layout: &ScanLayout,
        subject: u32,
        predicate: u32,
        object: u32,
        fresh_graph: Option<u32>,
        base: &[u32],
        rows: &mut Vec<Vec<u32>>,
    ) {
        let _ = fresh_graph;

        if layout.has_quoted() {
            let mut bindings: HashMap<String, u32> = layout
                .schema
                .iter()
                .zip(base.iter().copied())
                .filter(|&(_, id)| id != UNBOUND)
                .map(|(name, id)| (name.clone(), id))
                .collect();
            for (term, value) in [
                (&pattern.subject, subject),
                (&pattern.predicate, predicate),
                (&pattern.object, object),
            ] {
                if !Self::match_term_with_store(database, term, value, &mut bindings) {
                    return;
                }
            }
            let mut row = base.to_vec();
            for (name, value) in bindings {
                if let Some(column) = layout.schema.iter().position(|existing| *existing == name) {
                    row[column] = value;
                }
            }
            exec_count!(ROWS_EMITTED);
            rows.push(row);
            return;
        }

        let mut row = base.to_vec();
        if !layout.place(layout.subject, subject, &mut row)
            || !layout.place(layout.predicate, predicate, &mut row)
            || !layout.place(layout.object, object, &mut row)
        {
            return;
        }

        exec_count!(ROWS_EMITTED);
        rows.push(row);
    }

    fn match_term_with_store(
        database: &KolibrieDB,
        term: &Term,
        value: u32,
        bindings: &mut HashMap<String, u32>,
    ) -> bool {
        match term {
            Term::Constant(constant) => *constant == value,
            Term::Variable(variable) => {
                let variable = Self::normalize_variable(variable);
                if let Some(&existing) = bindings.get(variable) {
                    existing == value
                } else {
                    bindings.insert(variable.to_string(), value);
                    true
                }
            }
            Term::QuotedTriple(pattern) => {
                if !is_quoted_triple_id(value) {
                    return false;
                }
                let components = {
                    let store = database.quoted_triple_store.read().unwrap();
                    store.decode(value)
                };
                let Some((subject, predicate, object)) = components else {
                    return false;
                };
                Self::match_term_with_store(database, &pattern.0, subject, bindings)
                    && Self::match_term_with_store(database, &pattern.1, predicate, bindings)
                    && Self::match_term_with_store(database, &pattern.2, object, bindings)
            }
        }
    }

    /// `input` without the solutions failing `condition`, in parallel
    fn apply_filter(
        condition: &super::super::types::Condition,
        input: Bindings,
        database: &KolibrieDB,
    ) -> Bindings {
        let (schema, cells) = input.into_parts();
        if let ConditionExpression::Sparql(expression) = &condition.expression {
            let kept = super::expressions::filter_rows(expression, &schema, cells, database);
            return Bindings::from_parts(schema, kept);
        }
        let kept: Vec<Vec<u32>> = cells
            .into_par_iter()
            .chunks(FILTER_LOCK_CHUNK)
            .flat_map_iter(|chunk| {
                let dict = database.dictionary.read();
                let kept: Vec<Vec<u32>> = chunk
                    .into_iter()
                    .filter(|row| condition.evaluate_with_ids(row, &schema, &dict))
                    .collect();
                drop(dict);
                kept.into_iter()
            })
            .collect();
        Bindings::from_parts(schema, kept)
    }

    /// `input` restricted to `variables`
    fn apply_projection(variables: &[String], input: Bindings) -> Bindings {
        let stripped_vars: Vec<String> = variables
            .iter()
            .map(|v| Self::normalize_variable(v).to_string())
            .collect();

        let columns: Vec<usize> = stripped_vars
            .iter()
            .filter_map(|variable| input.column(variable))
            .collect();
        // Keeping every column in place is no projection at all
        if columns.len() == input.schema().len()
            && columns
                .iter()
                .enumerate()
                .all(|(index, &column)| index == column)
        {
            return input;
        }
        let kept_schema: Vec<String> = columns
            .iter()
            .map(|&column| input.schema()[column].clone())
            .collect();
        let cells: Vec<Vec<u32>> = input
            .cells()
            .par_iter()
            .with_min_len(MIN_ROWS_PER_TASK)
            .map(|row| columns.iter().map(|&column| row[column]).collect())
            .collect();
        Bindings::from_parts(kept_schema, cells)
    }

    /// The first `wanted` solutions of `operator`, and possibly more, without computing all of
    /// them where it can. A chain of bind joins, filters, projections and extensions is
    /// row by row over its first input: that input is computed, then pushed through the chain in
    /// growing batches until enough solutions come out
    fn execute_limited(
        operator: &PhysicalOperator,
        database: &KolibrieDB,
        context: &ExecutionContext,
        incoming: Bindings,
        wanted: usize,
    ) -> Bindings {
        let mut stages: Vec<&PhysicalOperator> = Vec::new();
        let mut base = operator;
        loop {
            match base {
                PhysicalOperator::Filter { input, .. }
                | PhysicalOperator::Projection { input, .. }
                | PhysicalOperator::Extend { input, .. }
                | PhysicalOperator::BindJoin { left: input, .. } => {
                    stages.push(base);
                    base = input;
                }
                _ => break,
            }
        }
        if !stages
            .iter()
            .any(|stage| matches!(stage, PhysicalOperator::BindJoin { .. }))
        {
            return Self::execute_with_ids_and_input(operator, database, context, incoming);
        }
        let (schema, rows) =
            Self::execute_with_ids_and_input(base, database, context, incoming).into_parts();
        let mut output = Bindings::empty();
        let mut start = 0;
        let mut batch = wanted.max(64);
        while start < rows.len() && output.len() < wanted {
            let end = (start + batch).min(rows.len());
            let mut current = Bindings::from_parts(schema.clone(), rows[start..end].to_vec());
            for stage in stages.iter().rev() {
                current = match stage {
                    PhysicalOperator::Filter { condition, .. } => {
                        Self::apply_filter(condition, current, database)
                    }
                    PhysicalOperator::Projection { variables, .. } => {
                        Self::apply_projection(variables, current)
                    }
                    PhysicalOperator::Extend {
                        variable,
                        expression,
                        ..
                    } => super::expressions::extend_rows(current, variable, expression, database),
                    PhysicalOperator::BindJoin { right, .. } => {
                        Self::execute_bind_join(right, database, context, current)
                    }
                    _ => unreachable!("only row-by-row stages are collected"),
                };
            }
            if output.is_empty() && current.is_empty() {
                // Keep the schema, as computing everything would
                output = Bindings::from_parts(current.schema().to_vec(), Vec::new());
            } else {
                output.append(current);
            }
            start = end;
            batch = batch.saturating_mul(2);
        }
        output
    }

    /// The two sides of a join that evaluates its right side on its own, in parallel inside the pool
    fn both_sides(
        left: &PhysicalOperator,
        right: &PhysicalOperator,
        database: &KolibrieDB,
        context: &ExecutionContext,
        incoming: Bindings,
    ) -> (Bindings, Bindings) {
        parallel::fork(
            || Self::execute_with_ids_and_input(left, database, context, incoming),
            || Self::execute_with_ids_and_context(right, database, context),
        )
    }

    /// Feeds a solution sequence into a dependent plan in parallel chunks, concatenated in chunk
    /// order to match a sequential pass
    fn execute_bind_join(
        right: &PhysicalOperator,
        database: &KolibrieDB,
        context: &ExecutionContext,
        left_results: Bindings,
    ) -> Bindings {
        if left_results.is_empty() {
            return Bindings::empty();
        }

        let threads = rayon::current_num_threads();
        let chunk_size = (left_results.len() / threads.max(1)).max(BIND_JOIN_MIN_CHUNK);
        // Outside the pool, a few hundred probes cost less than the pool's round trip
        if chunk_size >= left_results.len()
            || (!parallel::in_pool() && left_results.len() < MIN_ROWS_PER_TASK)
        {
            return Self::execute_with_ids_and_input(right, database, context, left_results);
        }

        let schema = left_results.schema().to_vec();
        let chunks: Vec<Bindings> = left_results
            .cells()
            .par_chunks(chunk_size)
            .map(|chunk| {
                Self::execute_with_ids_and_input(
                    right,
                    database,
                    context,
                    Bindings::from_parts(schema.clone(), chunk.to_vec()),
                )
            })
            .collect();
        let mut joined = Bindings::empty();
        for chunk in chunks {
            joined.append(chunk);
        }
        joined
    }

    fn join_solution_sequences(left: Bindings, right: Bindings) -> Bindings {
        if left.is_empty() || right.is_empty() {
            return Bindings::empty();
        }

        let layout = &JoinLayout::new(left.schema(), right.schema());
        // Each left row meets every right row, so a task takes enough left rows to make up a
        // task's worth of pairs
        let per_task = (MIN_ROWS_PER_TASK / right.len().max(1)).max(1);
        let rows: Vec<Vec<u32>> = left
            .cells()
            .par_iter()
            .with_min_len(per_task)
            .flat_map_iter(|left_row| {
                right
                    .cells()
                    .iter()
                    .filter_map(move |right_row| layout.merge(left_row, right_row))
            })
            .collect();
        Bindings::from_parts(layout.schema.clone(), rows)
    }

    /// Build/probe join that builds on the right side and probes in parallel with the left, so
    /// emitted order matches the nested loop
    fn hash_join_solution_sequences(left: Bindings, right: Bindings) -> Bindings {
        if left.is_empty() || right.is_empty() {
            return Bindings::empty();
        }

        let layout = &JoinLayout::new(left.schema(), right.schema());
        if layout.shared.is_empty() {
            return Self::join_solution_sequences(left, right);
        }

        let right_rows = right.cells();
        let table = JoinTable::build(right_rows, &layout.right_key);
        let every = Self::every_position(&left, layout, right_rows.len());
        let (table, every) = (&table, every.as_slice());
        let rows: Vec<Vec<u32>> = left
            .cells()
            .par_iter()
            .with_min_len(MIN_ROWS_PER_TASK)
            .flat_map_iter(|left_row| {
                let (probed, residual) = layout.candidates(left_row, table, every);
                probed
                    .iter()
                    .chain(residual.iter())
                    .filter_map(move |&position| {
                        layout.merge(left_row, &right_rows[position as usize])
                    })
            })
            .collect();
        Bindings::from_parts(layout.schema.clone(), rows)
    }

    /// Every right position, which a left row leaving a shared variable unbound is checked
    /// against; empty when no left row does
    fn every_position(left: &Bindings, layout: &JoinLayout, right_len: usize) -> Vec<u32> {
        let any_unkeyed = left
            .cells()
            .iter()
            .any(|row| key_hash(row, &layout.left_key).is_none());
        if any_unkeyed {
            (0..right_len as u32).collect()
        } else {
            Vec::new()
        }
    }

    /// `OPTIONAL`: builds on the right side, then probes with the left in parallel chunks. Each
    /// left solution yields its compatible merges that satisfy `condition`, or, where none
    /// does, itself with the right's variables unbound; output follows left order
    fn hash_left_join(
        left: Bindings,
        right: Bindings,
        condition: Option<&RowExpression>,
        database: &KolibrieDB,
    ) -> Bindings {
        let layout = &JoinLayout::new(left.schema(), right.schema());
        let right_rows = right.cells();
        let table = &JoinTable::build(right_rows, &layout.right_key);
        let every = Self::every_position(&left, layout, right_rows.len());
        let every = every.as_slice();

        let rows: Vec<Vec<u32>> = left
            .cells()
            .par_chunks(FILTER_LOCK_CHUNK)
            .flat_map_iter(|chunk| {
                let rows = super::expressions::with_row_test(
                    condition,
                    &layout.schema,
                    database,
                    |holds| {
                        let mut rows = Vec::with_capacity(chunk.len());
                        for left_row in chunk {
                            let (probed, residual) = layout.candidates(left_row, table, every);
                            let before = rows.len();
                            for &position in probed.iter().chain(residual.iter()) {
                                let right_row = &right_rows[position as usize];
                                if let Some(merged) = layout.merge(left_row, right_row) {
                                    if holds(&merged) {
                                        rows.push(merged);
                                    }
                                }
                            }
                            if rows.len() == before {
                                rows.push(layout.left_alone(left_row));
                            }
                        }
                        rows
                    },
                );
                rows.into_iter()
            })
            .collect();
        Bindings::from_parts(layout.schema.clone(), rows)
    }

    /// `OPTIONAL` with the left solutions pushed into the optional pattern, each tagged with its
    /// position. The tagged matches come back grouped by position; each left solution keeps those
    /// that satisfy `condition`, or stands alone. Output follows left order
    fn bind_left_join(
        left: Bindings,
        right: &PhysicalOperator,
        condition: Option<&RowExpression>,
        database: &KolibrieDB,
        context: &ExecutionContext,
    ) -> Bindings {
        const TAG: &str = " optional row";
        if left.is_empty() {
            return left;
        }
        let (schema, cells) = left.into_parts();
        let mut tagged_schema = schema.clone();
        tagged_schema.push(TAG.to_string());
        let tagged: Vec<Vec<u32>> = cells
            .par_iter()
            .with_min_len(MIN_ROWS_PER_TASK)
            .enumerate()
            .map(|(position, row)| {
                let mut row = Vec::with_capacity(row.len() + 4);
                row.extend_from_slice(&cells[position]);
                row.push(position as u32);
                row
            })
            .collect();
        let found = Self::execute_bind_join(
            right,
            database,
            context,
            Bindings::from_parts(tagged_schema, tagged),
        );
        let Some(tag) = found.column(TAG) else {
            // The pattern dropped the tag; evaluate it on its own instead
            let right_results = Self::execute_with_ids_and_context(right, database, context);
            return Self::hash_left_join(
                Bindings::from_parts(schema, cells),
                right_results,
                condition,
                database,
            );
        };
        let (found_schema, mut found_rows) = found.into_parts();
        if !found_rows
            .windows(2)
            .all(|pair| pair[0][tag] <= pair[1][tag])
        {
            found_rows.par_sort_by_key(|row| row[tag]);
        }
        let out_schema: Vec<String> = found_schema
            .iter()
            .enumerate()
            .filter(|&(column, _)| column != tag)
            .map(|(_, name)| name.clone())
            .collect();
        let width = out_schema.len();
        let left_columns: Vec<usize> = schema
            .iter()
            .map(|name| {
                out_schema
                    .iter()
                    .position(|candidate| candidate == name)
                    .expect("a pushed-in variable stays in the output")
            })
            .collect();
        // Where each left position's matches start among the found rows
        let mut starts = vec![0usize; cells.len() + 1];
        for row in &found_rows {
            starts[row[tag] as usize + 1] += 1;
        }
        for position in 0..cells.len() {
            starts[position + 1] += starts[position];
        }
        let (found_rows, starts, left_columns) = (&found_rows, &starts, &left_columns);
        let positions: Vec<usize> = (0..cells.len()).collect();
        let rows: Vec<Vec<u32>> = positions
            .par_chunks(FILTER_LOCK_CHUNK)
            .flat_map_iter(|chunk| {
                super::expressions::with_row_test(condition, &out_schema, database, |holds| {
                    let mut rows = Vec::with_capacity(chunk.len());
                    for &position in chunk {
                        let before = rows.len();
                        for found_row in &found_rows[starts[position]..starts[position + 1]] {
                            let mut merged = Vec::with_capacity(width);
                            merged.extend_from_slice(&found_row[..tag]);
                            merged.extend_from_slice(&found_row[tag + 1..]);
                            if holds(&merged) {
                                rows.push(merged);
                            }
                        }
                        if rows.len() == before {
                            let mut alone = vec![UNBOUND; width];
                            for (column, &value) in left_columns.iter().zip(&cells[position]) {
                                alone[*column] = value;
                            }
                            rows.push(alone);
                        }
                    }
                    rows
                })
                .into_iter()
            })
            .collect();
        Bindings::from_parts(out_schema, rows)
    }

    /// `MINUS`: keeps, in order and in parallel, the left solutions no right solution removes.
    /// Right solutions binding every shared variable go in a hash set probed by key; the rest,
    /// and left solutions that leave a shared variable unbound, are checked pairwise
    fn hash_minus(left: Bindings, right: Bindings) -> Bindings {
        let layout = JoinLayout::new(left.schema(), right.schema());
        // With no variable in common, no pair shares a bound variable
        if layout.shared.is_empty() || right.is_empty() {
            return left;
        }
        let right_rows = right.cells();
        let table = JoinTable::build(right_rows, &layout.right_key);
        let layout = &layout;
        let removes = |left_row: &[u32]| match key_hash(left_row, &layout.left_key) {
            Some(hash) => table
                .probe(hash)
                .iter()
                .chain(table.unkeyed.iter())
                .any(|&position| layout.minus_removes(left_row, &right_rows[position as usize])),
            None => right_rows
                .iter()
                .any(|right_row| layout.minus_removes(left_row, right_row)),
        };
        let kept: Vec<Vec<u32>> = left
            .cells()
            .par_iter()
            .with_min_len(MIN_ROWS_PER_TASK)
            .filter(|row| !removes(row))
            .cloned()
            .collect();
        Bindings::from_parts(left.schema().to_vec(), kept)
    }

    /// `EXISTS`: binds `variable` to whether `pattern`, with each solution's values substituted
    /// in, has a solution. Every solution goes into the pattern at once, tagged with its position,
    /// so the pattern runs once and in parallel; the positions it returns are those it holds for.
    /// A pattern that drops the tag, such as a sub-select's projection, is run per solution
    fn exists_mark(
        input: Bindings,
        pattern: &PhysicalOperator,
        variable: &str,
        database: &KolibrieDB,
        context: &ExecutionContext,
    ) -> Bindings {
        const TAG: &str = " exists row";
        if input.is_empty() {
            return input;
        }
        let (schema, cells) = input.into_parts();
        let mut tagged_schema = schema.clone();
        tagged_schema.push(TAG.to_string());
        let tagged: Vec<Vec<u32>> = cells
            .par_iter()
            .with_min_len(MIN_ROWS_PER_TASK)
            .enumerate()
            .map(|(position, row)| {
                let mut row = row.clone();
                row.push(position as u32);
                row
            })
            .collect();
        let found = Self::execute_with_ids_and_input(
            pattern,
            database,
            context,
            Bindings::from_parts(tagged_schema, tagged),
        );
        let holds: Vec<bool> = match found.column(TAG) {
            Some(column) => {
                let mut holds = vec![false; cells.len()];
                for row in found.cells() {
                    holds[row[column] as usize] = true;
                }
                holds
            }
            None => cells
                .par_iter()
                .map(|row| {
                    let alone = Bindings::from_parts(schema.clone(), vec![row.clone()]);
                    !Self::execute_with_ids_and_input(pattern, database, context, alone).is_empty()
                })
                .collect(),
        };
        Self::bind_truth(
            Bindings::from_parts(schema, cells),
            variable,
            holds,
            database,
        )
    }

    /// `EXISTS` for a pattern that only matches and joins: it holds for a solution exactly when
    /// one of the pattern's own solutions, `found`, is compatible with it. Those binding every
    /// shared variable are probed by hash; the rest are checked pairwise
    fn hashed_exists_mark(
        input: Bindings,
        found: Bindings,
        variable: &str,
        database: &KolibrieDB,
    ) -> Bindings {
        if input.is_empty() {
            return input;
        }
        let layout = JoinLayout::new(input.schema(), found.schema());
        let found_rows = found.cells();
        let table = JoinTable::build(found_rows, &layout.right_key);
        let layout = &layout;
        let compatible = |row: &[u32], other: &[u32]| layout.merge(row, other).is_some();
        let holds: Vec<bool> = input
            .cells()
            .par_iter()
            .with_min_len(MIN_ROWS_PER_TASK)
            .map(|row| match key_hash(row, &layout.left_key) {
                Some(hash) => table
                    .probe(hash)
                    .iter()
                    .chain(table.unkeyed.iter())
                    .any(|&position| compatible(row, &found_rows[position as usize])),
                None => found_rows.iter().any(|other| compatible(row, other)),
            })
            .collect();
        Self::bind_truth(input, variable, holds, database)
    }

    /// `input` with `variable` bound to `xsd:boolean` true or false, row by row
    fn bind_truth(
        mut input: Bindings,
        variable: &str,
        holds: Vec<bool>,
        database: &KolibrieDB,
    ) -> Bindings {
        let truth = super::expressions::encode_values(
            vec![
                Some(Node::typed("true", XSD_BOOLEAN)),
                Some(Node::typed("false", XSD_BOOLEAN)),
            ],
            database,
        );
        input.bind_column(
            variable,
            holds
                .into_iter()
                .map(|holds| if holds { truth[0] } else { truth[1] }),
        );
        input
    }

    /// Merges string-valued Candle predictions back into id-encoded query rows
    fn merge_candle_predictions(
        mut input_results: Bindings,
        predictions: Vec<String>,
        output_variable: &str,
        database: &KolibrieDB,
    ) -> Bindings {
        let output_var = output_variable.strip_prefix('?').unwrap_or(output_variable);

        let mut dict = database.dictionary.write();
        let encoded: Vec<u32> = predictions
            .iter()
            .take(input_results.len())
            .map(|prediction| dict.encode(prediction))
            .collect();
        drop(dict);
        input_results.bind_column(output_var, encoded);

        input_results
    }
}
