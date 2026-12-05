/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! The parsed form of an N3 document: terms, statements and formulas

pub mod srl;

pub use shared::expr::node::{
    escape_string, Node, Statement, LOG, LOG_IMPLIED_BY, LOG_IMPLIES, LOG_OUTPUT_STRING, LOG_QUERY,
    OWL_SAME_AS, RDF_TYPE, XSD_BOOLEAN, XSD_DECIMAL, XSD_DOUBLE, XSD_INTEGER,
};

/// A parsed N3 document
#[derive(Debug, Clone, Default)]
pub struct Document {
    /// The top-level statements, rules included as `log:implies` triples
    pub statements: Vec<Statement>,
    /// Prefix declarations in the order they were read
    pub prefixes: Vec<(String, String)>,
}
