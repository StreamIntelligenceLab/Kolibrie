/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! From the parsed query to the logical plan, following SPARQL's algebra (§18.2)
//!
//! - [`expression`]: parsed expressions compiled for the shared evaluator (`shared::expr`), with
//!   prefixed names and relative IRIs resolved and aggregates and `EXISTS` numbered
//! - [`translate`]: graph patterns translated into the logical plan, with blank nodes as hidden
//!   variables and the query's base IRI and instant

pub mod expression;
pub mod translate;
