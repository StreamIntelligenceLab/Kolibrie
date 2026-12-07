/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! SPARQL expressions: the one evaluator Kolibrie's SPARQL engine, the N3 and SPARQL 1.2 RL
//! reasoners and the stream engine share
//!
//! - [`node`]: RDF terms as values ([`Node`]) and the vocabulary IRIs expressions use
//! - [`ast`]: the expression tree ([`Expr`])
//! - [`value`] and [`numeric`]: the numeric tower and the date and duration arithmetic
//! - [`aggregate`]: the set functions over the values of a group
//! - [`eval`]: evaluation with SPARQL's effective boolean value, three-valued errors, value
//!   equality and ordering, the §17.4 built-ins and XSD casts
//! - [`rows`]: evaluation over rows of dictionary ids, with per-thread term caches
//! - [`iri`] and [`text`]: IRI resolution, cached regular expressions and digests
//!
//! The evaluator reads variables through [`Solution`] and asks its engine for named functions
//! and `EXISTS` through [`Host`], so it depends on no store.

pub mod aggregate;
pub mod ast;
pub mod eval;
mod fast;
pub mod iri;
pub mod node;
pub mod numeric;
pub mod rows;
pub mod text;
pub mod value;

pub use ast::{BinaryOp, Expr};
pub use eval::{
    ebv, equals, evaluate, sort_order, truth, Context, Error, Host, NoHost, Operand, Solution,
    SortKey, Value,
};
pub use node::{Node, Statement};
pub use rows::{Columns, RowExpression, TermCache, TermDecoder};
