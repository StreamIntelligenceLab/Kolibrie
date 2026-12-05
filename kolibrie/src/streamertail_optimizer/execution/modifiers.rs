/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Solution modifiers over dictionary ids: grouping with aggregates, `ORDER BY`, `DISTINCT` and
//! slicing (SPARQL 1.1 §18.2.4–§18.2.5)
//!
//! Grouping hashes the key ids in parallel chunks, then aggregates small groups in parallel
//! chunks of groups and each large group in parallel runs whose states merge in order, decoding
//! terms through a cache per worker; the values computed go into the dictionary in one pass.
//! Ordering evaluates the keys in parallel, reads each number once, and sorts in parallel; under
//! a `LIMIT` it selects the first rows before sorting only those. Ties keep their input order.

use super::expressions::{encode_values, StoreHost, StoreTerms};
use crate::database::KolibrieDB;
use crate::streamertail_optimizer::types::{GroupAggregate, OrderKey};
use rayon::prelude::*;
use shared::expr::aggregate::{count_rows, Accumulator};
use shared::expr::{Node, SortKey, TermCache};
use shared::terms::{Bindings, UNBOUND};
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

/// Groups or rows handled per chunk, each chunk taking the dictionary's read lock once
const MODIFIER_CHUNK: usize = 1024;

/// Runs `f` with a term cache over the store, under its read locks
fn with_terms<R>(database: &KolibrieDB, f: impl FnOnce(&TermCache<'_>) -> R) -> R {
    let dictionary = database.dictionary.read();
    let quoted = database
        .quoted_triple_store
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let terms = StoreTerms {
        dictionary: &dictionary,
        quoted: &quoted,
    };
    let cache = TermCache::new(&terms);
    f(&cache)
}

fn bare(name: &str) -> &str {
    name.strip_prefix(['?', '$']).unwrap_or(name)
}

/// Whether a column is one a query can name: not a blank node's hidden variable or a column the
/// translation adds
fn is_visible(name: &str) -> bool {
    !name.starts_with("_:") && !name.starts_with(' ')
}

/// A group this large is aggregated in parallel runs, merged in order
const PARALLEL_GROUP: usize = 4096;

/// `GROUP BY`: one row per group, of its key ids and its aggregates' values. With no keys every
/// solution is in one group, which exists even when there are none, so `COUNT(*)` of nothing is 0
pub(crate) fn group_rows(
    input: Bindings,
    keys: &[String],
    aggregates: &[GroupAggregate],
    database: &KolibrieDB,
) -> Bindings {
    let schema = input.schema().to_vec();
    let column = |name: &str| schema.iter().position(|c| c == bare(name));
    let key_columns: Vec<Option<usize>> = keys.iter().map(|key| column(key)).collect();
    let cells = input.cells();
    let mut groups = group_indices(cells, &key_columns);
    if groups.is_empty() && keys.is_empty() {
        groups.push((Vec::new(), Vec::new()));
    }
    let layout = GroupLayout {
        aggregates,
        columns: aggregates
            .iter()
            .map(|aggregate| aggregate.argument.as_deref().and_then(column))
            .collect(),
        visible: (0..schema.len())
            .filter(|&c| is_visible(&schema[c]))
            .collect(),
        cells,
    };

    // Small groups in parallel chunks of groups; each large group in parallel runs of its own
    let (large, small): (Vec<usize>, Vec<usize>) =
        (0..groups.len()).partition(|&group| groups[group].1.len() > PARALLEL_GROUP);
    let mut values: Vec<Vec<Option<Node>>> = vec![Vec::new(); groups.len()];
    // Batches of small groups holding about PARALLEL_GROUP rows each, so a few groups of a few
    // thousand rows still spread over the workers
    let mut batches: Vec<&[usize]> = Vec::new();
    let mut start = 0;
    let mut rows = 0;
    for (position, &group) in small.iter().enumerate() {
        rows += groups[group].1.len().max(1);
        if rows >= PARALLEL_GROUP {
            batches.push(&small[start..=position]);
            start = position + 1;
            rows = 0;
        }
    }
    if start < small.len() {
        batches.push(&small[start..]);
    }
    let small_values: Vec<(usize, Vec<Option<Node>>)> = batches
        .into_par_iter()
        .flat_map_iter(|chunk| {
            let done: Vec<(usize, Vec<Option<Node>>)> = with_terms(database, |terms| {
                chunk
                    .iter()
                    .map(|&group| {
                        let partials = layout.accumulate(&groups[group].1, terms);
                        (group, partials.into_iter().map(Partial::finish).collect())
                    })
                    .collect()
            });
            done.into_iter()
        })
        .collect();
    for (group, group_values) in small_values {
        values[group] = group_values;
    }
    for group in large {
        let partials = groups[group]
            .1
            .par_chunks(PARALLEL_GROUP)
            .map(|run| with_terms(database, |terms| layout.accumulate(run, terms)))
            .reduce_with(|earlier, later| {
                earlier
                    .into_iter()
                    .zip(later)
                    .map(|(earlier, later)| earlier.merge(later))
                    .collect()
            })
            .unwrap_or_default();
        values[group] = partials.into_iter().map(Partial::finish).collect();
    }
    let ids = encode_values(values.into_iter().flatten().collect(), database);

    let width = aggregates.len();
    let mut output_schema: Vec<String> = keys.iter().map(|key| bare(key).to_string()).collect();
    output_schema.extend(aggregates.iter().map(|a| bare(&a.output).to_string()));
    let rows: Vec<Vec<u32>> = groups
        .into_iter()
        .enumerate()
        .map(|(group, (mut row, _))| {
            row.extend_from_slice(&ids[group * width..(group + 1) * width]);
            row
        })
        .collect();
    Bindings::from_parts(output_schema, rows)
}

/// The rows of each distinct key, groups in first-seen order: chunks hash their rows in
/// parallel, then merge in chunk order
fn group_indices(cells: &[Vec<u32>], key_columns: &[Option<usize>]) -> Vec<(Vec<u32>, Vec<usize>)> {
    let key_of = |row: &[u32]| -> Vec<u32> {
        key_columns
            .iter()
            .map(|column| column.map_or(UNBOUND, |c| row[c]))
            .collect()
    };
    let chunks: Vec<Vec<(Vec<u32>, Vec<usize>)>> = cells
        .par_chunks(PARALLEL_GROUP)
        .enumerate()
        .map(|(chunk, rows)| {
            let offset = chunk * PARALLEL_GROUP;
            let mut index: HashMap<Vec<u32>, usize> = HashMap::new();
            let mut groups: Vec<(Vec<u32>, Vec<usize>)> = Vec::new();
            for (position, row) in rows.iter().enumerate() {
                let key = key_of(row);
                match index.get(&key) {
                    Some(&group) => groups[group].1.push(offset + position),
                    None => {
                        index.insert(key.clone(), groups.len());
                        groups.push((key, vec![offset + position]));
                    }
                }
            }
            groups
        })
        .collect();
    let mut index: HashMap<Vec<u32>, usize> = HashMap::new();
    let mut groups: Vec<(Vec<u32>, Vec<usize>)> = Vec::new();
    for chunk in chunks {
        for (key, members) in chunk {
            match index.get(&key) {
                Some(&group) => groups[group].1.extend(members),
                None => {
                    index.insert(key.clone(), groups.len());
                    groups.push((key, members));
                }
            }
        }
    }
    groups
}

/// What aggregating a run of a group's rows reads
struct GroupLayout<'g> {
    aggregates: &'g [GroupAggregate],
    /// Each aggregate's argument column
    columns: Vec<Option<usize>>,
    /// The columns a query can name, which `COUNT(DISTINCT *)` compares
    visible: Vec<usize>,
    cells: &'g [Vec<u32>],
}

impl GroupLayout<'_> {
    /// Each aggregate's state over `members`
    fn accumulate(&self, members: &[usize], terms: &TermCache<'_>) -> Vec<Partial> {
        self.aggregates
            .iter()
            .zip(&self.columns)
            .map(|(spec, &column)| {
                let mut partial = Partial::new(spec);
                for &member in members {
                    let row = &self.cells[member];
                    match &mut partial {
                        Partial::Rows(count) => *count += 1,
                        Partial::DistinctRows(seen) => {
                            seen.insert(self.visible.iter().map(|&c| row[c]).collect());
                        }
                        Partial::Values(accumulator) => {
                            match column.map(|c| row[c]).filter(|&id| id != UNBOUND) {
                                Some(id) => terms.with_node(id, |value| accumulator.add_ref(value)),
                                None => accumulator.add_ref(None),
                            }
                        }
                    }
                }
                partial
            })
            .collect()
    }
}

/// One aggregate's state over a run of a group's rows
enum Partial {
    /// `COUNT(*)`
    Rows(usize),
    /// `COUNT(DISTINCT *)`: the distinct solutions, as the query sees them
    DistinctRows(HashSet<Vec<u32>>),
    /// Any aggregate of an argument
    Values(Accumulator),
}

impl Partial {
    fn new(spec: &GroupAggregate) -> Self {
        match (&spec.argument, spec.distinct) {
            (None, false) => Partial::Rows(0),
            (None, true) => Partial::DistinctRows(HashSet::new()),
            (Some(_), _) => Partial::Values(Accumulator::new(
                spec.function,
                spec.distinct,
                spec.separator.as_deref(),
            )),
        }
    }

    fn merge(self, later: Partial) -> Partial {
        match (self, later) {
            (Partial::Rows(a), Partial::Rows(b)) => Partial::Rows(a + b),
            (Partial::DistinctRows(mut a), Partial::DistinctRows(b)) => {
                a.extend(b);
                Partial::DistinctRows(a)
            }
            (Partial::Values(a), Partial::Values(b)) => Partial::Values(a.merge(b)),
            (earlier, _) => earlier,
        }
    }

    /// The value, or `None` where the aggregate is an error
    fn finish(self) -> Option<Node> {
        match self {
            Partial::Rows(count) => Some(count_rows(count)),
            Partial::DistinctRows(seen) => Some(count_rows(seen.len())),
            Partial::Values(accumulator) => accumulator.finish().ok(),
        }
    }
}

/// `ORDER BY`: the rows in the keys' order, unbound values first, ties in input order. With a
/// `limit`, only that many first rows are wanted: they are selected, then only they are sorted
pub(crate) fn sort_rows(
    input: Bindings,
    keys: &[OrderKey],
    limit: Option<usize>,
    database: &KolibrieDB,
) -> Bindings {
    let (schema, cells) = input.into_parts();
    if keys.is_empty() {
        let rows = cells
            .into_iter()
            .take(limit.unwrap_or(usize::MAX))
            .collect();
        return Bindings::from_parts(schema, rows);
    }
    let columns: Vec<_> = keys
        .iter()
        .map(|key| key.expression.columns(&schema))
        .collect();
    let host = StoreHost { database };
    let sort_keys: Vec<Vec<Option<SortKey>>> = cells
        .par_chunks(MODIFIER_CHUNK)
        .flat_map_iter(|chunk| {
            let keys_of_chunk: Vec<Vec<Option<SortKey>>> = with_terms(database, |terms| {
                chunk
                    .iter()
                    .map(|row| {
                        keys.iter()
                            .zip(&columns)
                            .map(|(key, columns)| {
                                key.expression
                                    .evaluate(row, columns, terms, &host)
                                    .ok()
                                    .map(SortKey::new)
                            })
                            .collect()
                    })
                    .collect()
            });
            keys_of_chunk.into_iter()
        })
        .collect();

    // The row index breaks ties, which keeps the order stable whatever sort runs
    let compare =
        |&a: &usize, &b: &usize| compare_keys(&sort_keys[a], &sort_keys[b], keys).then(a.cmp(&b));
    let mut order: Vec<usize> = (0..cells.len()).collect();
    if let Some(limit) = limit.filter(|&limit| limit < order.len()) {
        if limit == 0 {
            order.clear();
        } else {
            order.select_nth_unstable_by(limit - 1, compare);
            order.truncate(limit);
        }
    }
    order.par_sort_unstable_by(compare);
    let mut cells: Vec<Option<Vec<u32>>> = cells.into_iter().map(Some).collect();
    let sorted = order
        .into_iter()
        .map(|index| cells[index].take().expect("each row is placed once"))
        .collect();
    Bindings::from_parts(schema, sorted)
}

fn compare_keys(
    left: &[Option<SortKey>],
    right: &[Option<SortKey>],
    keys: &[OrderKey],
) -> Ordering {
    for ((left, right), key) in left.iter().zip(right).zip(keys) {
        let order = match (left, right) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) => Ordering::Less,
            (Some(_), None) => Ordering::Greater,
            (Some(left), Some(right)) => left.compare(right),
        };
        let order = if key.descending {
            order.reverse()
        } else {
            order
        };
        if order != Ordering::Equal {
            return order;
        }
    }
    Ordering::Equal
}

/// `DISTINCT`: each row once, in first-seen order. Ids are terms, so equal rows are equal
/// solutions
pub(crate) fn distinct_rows(input: Bindings) -> Bindings {
    let (schema, cells) = input.into_parts();
    let keep: Vec<bool> = {
        let mut seen: HashSet<&[u32]> = HashSet::with_capacity(cells.len());
        cells
            .iter()
            .map(|row| seen.insert(row.as_slice()))
            .collect()
    };
    let rows = cells
        .into_iter()
        .zip(keep)
        .filter_map(|(row, keep)| keep.then_some(row))
        .collect();
    Bindings::from_parts(schema, rows)
}

/// `OFFSET` and `LIMIT`
pub(crate) fn slice_rows(input: Bindings, offset: usize, limit: Option<usize>) -> Bindings {
    let (schema, cells) = input.into_parts();
    let rows = cells
        .into_iter()
        .skip(offset)
        .take(limit.unwrap_or(usize::MAX))
        .collect();
    Bindings::from_parts(schema, rows)
}
