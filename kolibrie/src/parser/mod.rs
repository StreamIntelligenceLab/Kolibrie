/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Parsing SPARQL, RSP-QL, and the rule and ML extensions, split by concern:
//!
//! - `lexer`: tokens (whitespace, keywords, variables, IRIs, prefixed names, literals) and the
//!   strict/lenient parse mode
//! - `terms`: RDF terms in patterns, including `[ ]`, `( )` and RDF-star quoted triples
//! - `triples`: triples blocks, blank-node property lists, collections and property paths
//! - `expressions`: the SPARQL 1.1 expression grammar, FILTER and BIND
//! - `patterns`: group graph patterns and Update quad blocks
//! - `query_forms`: the prologue, SELECT, CONSTRUCT, ASK and DESCRIBE
//! - `update`: SPARQL 1.1 Update operations and requests
//! - `checks`: static rules the grammar cannot express
//! - `request`: whole requests, strict SPARQL 1.1 or combined with Kolibrie's extensions
//! - `bodies`: the WHERE bodies and triple blocks of RULE, RSP-QL and ML clauses, read with the
//!   same grammar plus `NOT` and `WINDOW`
//! - `rule`, `ml`, `rsp`: the RULE, ML and RSP-QL extensions
//! - `convert`: turning a parsed rule into the encoded rule the reasoner runs

mod bodies;
mod checks;
mod convert;
mod expressions;
mod lexer;
mod ml;
mod patterns;
mod query_forms;
mod request;
mod rsp;
mod rule;
mod terms;
#[cfg(test)]
mod tests;
mod triples;
mod update;

pub use convert::convert_combined_rule;
pub(crate) use convert::{convert_triple_pattern, rule_filter_condition};
pub use expressions::parse_expression;
pub(crate) use expressions::sparql_builtin_name;
pub(crate) use triples::{collection_members, parse_property_path};
#[cfg(test)]
pub(crate) use expressions::parse_arithmetic_expression;
pub(crate) use expressions::parse_arithmetic_operand;
pub(crate) use request::{
    parse_combined_query_nom, parse_combined_query_with_options_nom,
    sparql_is_variable,
};
use request::{parse_sparql11_query_nom, parse_sparql11_update_nom};
use rule::parse_standalone_rule_nom;

use crate::parse_error::{ParseError, ParseResult};
use shared::query::{CombinedQuery, CombinedRule};
use std::collections::HashMap;

/// Parses one rule together with the prefixes it was declared with
pub fn parse_standalone_rule<'a>(
    input: &'a str,
) -> ParseResult<'a, (CombinedRule<'a>, HashMap<String, String>)> {
    parse_standalone_rule_nom(input).map_err(ParseError::from_nom)
}

/// Parses any supported request into the single combined AST
pub fn parse_combined_query(input: &str) -> ParseResult<'_, CombinedQuery<'_>> {
    parse_combined_query_nom(input).map_err(ParseError::from_nom)
}

/// As [`parse_combined_query`], optionally accepting the historical data aliases
pub fn parse_combined_query_with_options(
    input: &str,
    allow_data_aliases: bool,
) -> ParseResult<'_, CombinedQuery<'_>> {
    parse_combined_query_with_options_nom(input, allow_data_aliases).map_err(ParseError::from_nom)
}

/// Parses a SPARQL 1.1 query (SELECT, CONSTRUCT, ASK or DESCRIBE) exactly as the W3C grammar
/// defines it, rejecting Kolibrie's syntax extensions
///
/// # Errors
///
/// Returns where and why the input is not a SPARQL 1.1 query.
pub fn parse_sparql11_query(input: &str) -> ParseResult<'_, CombinedQuery<'_>> {
    parse_sparql11_query_nom(input).map_err(ParseError::from_nom)
}

/// Parses a SPARQL 1.1 update request, possibly empty, exactly as the W3C grammar defines it,
/// rejecting Kolibrie's syntax extensions
///
/// # Errors
///
/// Returns where and why the input is not a SPARQL 1.1 update request.
pub fn parse_sparql11_update(input: &str) -> ParseResult<'_, CombinedQuery<'_>> {
    parse_sparql11_update_nom(input).map_err(ParseError::from_nom)
}
