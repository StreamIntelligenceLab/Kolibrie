/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! `FILTER` and `BIND` over the store, with the shared SPARQL evaluator
//!
//! Rows are evaluated in parallel chunks. Each chunk holds the dictionary's read lock and its own
//! term cache, so a term is decoded once per chunk. `BIND` writes the terms it computes in one
//! pass under the write lock, per operator rather than per row, and only for terms the dictionary
//! does not hold yet.

use super::parallel::MIN_ROWS_PER_TASK;
use crate::database::KolibrieDB;
use rayon::prelude::*;
use shared::dictionary::Dictionary;
use shared::expr::{
    Columns, Expr, Host, Node, RowExpression, Statement, TermCache, TermDecoder, Value,
};
use shared::quoted_triple_store::{is_quoted_triple_id, QuotedTripleStore};
use shared::terms::{Bindings, UNBOUND};
use std::collections::HashMap;

/// Rows evaluated per chunk, each chunk taking the read lock once
const EXPRESSION_CHUNK: usize = 1024;

/// Decodes ids through the dictionary, and quoted-triple ids through the quoted-triple store
pub(crate) struct StoreTerms<'s> {
    pub(crate) dictionary: &'s Dictionary,
    pub(crate) quoted: &'s QuotedTripleStore,
}

impl TermDecoder for StoreTerms<'_> {
    fn node(&self, id: u32) -> Option<Node> {
        if !is_quoted_triple_id(id) {
            return self.dictionary.decode(id).map(Node::from_spelling);
        }
        let (subject, predicate, object) = self.quoted.decode(id)?;
        Some(Node::Formula(vec![Statement::new(
            self.node(subject)?,
            self.node(predicate)?,
            self.node(object)?,
        )]))
    }

    fn spelling(&self, id: u32) -> Option<&str> {
        if is_quoted_triple_id(id) {
            return None;
        }
        self.dictionary.decode(id)
    }
}

/// The store's registered functions, callable by name from any expression
pub(crate) struct StoreHost<'s> {
    pub(crate) database: &'s KolibrieDB,
}

impl Host for StoreHost<'_> {
    fn call(&self, name: &str, arguments: &[Node]) -> Option<Value> {
        let function = self.database.udf(name)?;
        // A function reads and returns terms in the store's spelling, as BIND has always passed
        // them
        let spelled: Option<Vec<String>> = arguments.iter().map(Node::spelling).collect();
        let Some(spelled) = spelled else {
            return Some(Err(shared::expr::Error));
        };
        let result = function.call(spelled.iter().map(String::as_str).collect());
        Some(Ok(Node::from_spelling(&result)))
    }
}

/// The rows that satisfy `expression`, in their order
pub(crate) fn filter_rows(
    expression: &RowExpression,
    schema: &[String],
    cells: Vec<Vec<u32>>,
    database: &KolibrieDB,
) -> Vec<Vec<u32>> {
    let columns = expression.columns(schema);
    let host = StoreHost { database };
    cells
        .into_par_iter()
        .chunks(EXPRESSION_CHUNK)
        .flat_map_iter(|chunk| {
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
            let kept: Vec<Vec<u32>> = chunk
                .into_iter()
                .filter(|row| expression.holds(row, &columns, &cache, &host))
                .collect();
            kept.into_iter()
        })
        .collect()
}

/// Runs `f` with a test of whether a row of `schema` satisfies `expression`, holding the
/// dictionary's read lock and one term cache for the call; with no expression every row passes
pub(crate) fn with_row_test<R>(
    expression: Option<&RowExpression>,
    schema: &[String],
    database: &KolibrieDB,
    f: impl FnOnce(&dyn Fn(&[u32]) -> bool) -> R,
) -> R {
    let Some(expression) = expression else {
        return f(&|_| true);
    };
    let columns = expression.columns(schema);
    let host = StoreHost { database };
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
    f(&|row| expression.holds(row, &columns, &cache, &host))
}

/// `BIND`: each solution extended with the expression's value; where the expression is an error
/// the variable stays unbound, as SPARQL's `Extend` leaves it
pub(crate) fn extend_rows(
    mut solutions: Bindings,
    variable: &str,
    expression: &RowExpression,
    database: &KolibrieDB,
) -> Bindings {
    // A bare variable copies its column: no decoding, no dictionary
    if let Expr::Var(name) = expression.expr() {
        let source = solutions.column(name);
        let ids: Vec<u32> = solutions
            .cells()
            .iter()
            .map(|row| source.map_or(UNBOUND, |column| row[column]))
            .collect();
        solutions.bind_column(variable, ids);
        return solutions;
    }
    let columns = expression.columns(solutions.schema());
    let host = StoreHost { database };
    let values = evaluate_rows(expression, solutions.cells(), &columns, &host, database);
    let ids = encode_values(values, database);
    solutions.bind_column(variable, ids);
    solutions
}

/// The value of `expression` for each row, `None` for an error
fn evaluate_rows(
    expression: &RowExpression,
    cells: &[Vec<u32>],
    columns: &Columns,
    host: &StoreHost<'_>,
    database: &KolibrieDB,
) -> Vec<Option<Node>> {
    cells
        .par_chunks(EXPRESSION_CHUNK)
        .flat_map_iter(|chunk| {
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
            let values: Vec<Option<Node>> = chunk
                .iter()
                .map(|row| expression.evaluate(row, columns, &cache, host).ok())
                .collect();
            values.into_iter()
        })
        .collect()
}

/// Dictionary ids for computed values: those the dictionary holds are looked up in parallel under
/// the read lock; the rest are added in one pass under the write lock
pub(crate) fn encode_values(values: Vec<Option<Node>>, database: &KolibrieDB) -> Vec<u32> {
    let spellings: Vec<Option<Spelled>> = values
        .into_par_iter()
        .with_min_len(MIN_ROWS_PER_TASK)
        .map(|v| v.map(spell))
        .collect();
    let mut ids: Vec<u32> = {
        let dictionary = database.dictionary.read();
        spellings
            .par_iter()
            .with_min_len(MIN_ROWS_PER_TASK)
            .map(|spelled| match spelled {
                Some(Spelled::Term(text)) => dictionary
                    .string_to_id
                    .get(text)
                    .copied()
                    .unwrap_or(UNBOUND),
                _ => UNBOUND,
            })
            .collect()
    };
    let missing: Vec<usize> = spellings
        .iter()
        .enumerate()
        .filter(|(index, spelled)| spelled.is_some() && ids[*index] == UNBOUND)
        .map(|(index, _)| index)
        .collect();
    if missing.is_empty() {
        return ids;
    }
    let mut dictionary = database.dictionary.write();
    let mut quoted = database
        .quoted_triple_store
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let mut memo: HashMap<&Spelled, u32> = HashMap::new();
    for index in missing {
        let Some(spelled) = &spellings[index] else {
            continue;
        };
        if let Some(&id) = memo.get(spelled) {
            ids[index] = id;
            continue;
        }
        let id = encode_spelled(spelled, &mut dictionary, &mut quoted).unwrap_or(UNBOUND);
        memo.insert(spelled, id);
        ids[index] = id;
    }
    ids
}

/// A computed term ready for the dictionary: a spelling, or a quoted triple of spellings
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Spelled {
    Term(String),
    Triple(Box<[Spelled; 3]>),
    /// A term the store cannot hold, such as a list
    Unstorable,
}

fn spell(node: Node) -> Spelled {
    match node {
        Node::Formula(mut statements) if statements.len() == 1 => {
            let statement = statements.pop().expect("one statement");
            Spelled::Triple(Box::new([
                spell(statement.subject),
                spell(statement.predicate),
                spell(statement.object),
            ]))
        }
        other => other.spelling().map_or(Spelled::Unstorable, Spelled::Term),
    }
}

fn encode_spelled(
    spelled: &Spelled,
    dictionary: &mut Dictionary,
    quoted: &mut QuotedTripleStore,
) -> Option<u32> {
    match spelled {
        Spelled::Term(text) => Some(dictionary.encode(text)),
        Spelled::Triple(parts) => {
            let subject = encode_spelled(&parts[0], dictionary, quoted)?;
            let predicate = encode_spelled(&parts[1], dictionary, quoted)?;
            let object = encode_spelled(&parts[2], dictionary, quoted)?;
            Some(quoted.encode(subject, predicate, object))
        }
        Spelled::Unstorable => None,
    }
}
