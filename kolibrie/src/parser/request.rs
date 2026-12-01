/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Whole requests: standard SPARQL in strict or lenient mode, and the combined parser that also
//! reads Kolibrie's RULE, RSP-QL and ML extensions

use super::lexer::{
    sparql_error, sparql_iri, sparql_numeric_literal, sparql_prefixed_name, sparql_quoted_literal,
    sparql_skip_ws, sparql_variable, sparql_whole, SparqlModeGuard,
};
use super::ml::{parse_ml_predict, parse_top_level_neural_decls};
use super::query_forms::{sparql_prologue, sparql_query_form, sparql_starts_query};
use super::rsp::{parse_register_clause, parse_retrieve_clause};
use super::rule::parse_rule;
use super::terms::{sparql_boolean, sparql_quoted_triple};
use super::update::{sparql_starts_update, sparql_update_operation, sparql_update_request};
use nom::character::complete::multispace0;
use nom::combinator::opt;
use nom::{IResult, Parser};
use shared::query::*;
use std::collections::HashMap;

/// Whether `text` is exactly one variable
pub(crate) fn sparql_is_variable(text: &str) -> bool {
    sparql_whole(text, sparql_variable)
}

/// Whether `text` is exactly one variable, literal, IRI, prefixed name or quoted triple, the
/// operands the FILTER evaluator understands
pub(crate) fn sparql_is_simple_operand(text: &str) -> bool {
    let text = text.trim();
    sparql_whole(text, sparql_variable)
        || sparql_whole(text, sparql_numeric_literal)
        || sparql_whole(text, sparql_quoted_literal)
        || sparql_whole(text, sparql_boolean)
        || sparql_whole(text, sparql_iri)
        || sparql_whole(text, sparql_prefixed_name)
        || sparql_whole(text, sparql_quoted_triple)
}

/// A request holding only standard SPARQL, with every extension field empty
pub(super) fn sparql_standard_request<'a>(
    prefixes: HashMap<String, String>,
    base: Option<&'a str>,
    sparql: Option<SparqlOperation<'a>>,
) -> CombinedQuery<'a> {
    CombinedQuery {
        prefixes,
        base,
        retrieve_clause: None,
        register_clause: None,
        model_decls: Vec::new(),
        neural_relation_decls: Vec::new(),
        train_neural_relation_decls: Vec::new(),
        rules: Vec::new(),
        ml_predict: None,
        sparql,
    }
}

/// Parses a SPARQL 1.1 query exactly as the W3C grammar defines it
pub(super) fn parse_sparql11_query_nom(input: &str) -> IResult<&str, CombinedQuery<'_>> {
    let _mode = SparqlModeGuard::enter(true);
    let mut prefixes = HashMap::new();
    let mut base = None;
    let (after_prologue, ()) = sparql_prologue(input, &mut prefixes, &mut base)?;
    if !sparql_starts_query(after_prologue) {
        return sparql_error(sparql_skip_ws(after_prologue), nom::error::ErrorKind::Alt);
    }
    let (remaining, operation) = sparql_query_form(after_prologue)?;
    let remaining = sparql_skip_ws(remaining);
    if !remaining.is_empty() {
        return sparql_error(remaining, nom::error::ErrorKind::Eof);
    }
    Ok((
        remaining,
        sparql_standard_request(prefixes, base, Some(operation)),
    ))
}

/// Parses a SPARQL 1.1 update request exactly as the W3C grammar defines it
pub(super) fn parse_sparql11_update_nom(input: &str) -> IResult<&str, CombinedQuery<'_>> {
    let _mode = SparqlModeGuard::enter(true);
    let mut prefixes = HashMap::new();
    let mut base = None;
    let (remaining, operations) = sparql_update_request(input, false, &mut prefixes, &mut base)?;
    let remaining = sparql_skip_ws(remaining);
    if !remaining.is_empty() {
        return sparql_error(remaining, nom::error::ErrorKind::Eof);
    }
    Ok((
        remaining,
        sparql_standard_request(prefixes, base, Some(sparql_update_operation(operations))),
    ))
}

/// The combined query parser parses SPARQL + explicit Kolibrie extensions
pub(crate) fn parse_combined_query_nom(input: &str) -> IResult<&str, CombinedQuery<'_>> {
    parse_combined_query_with_options_nom(input, false)
}

/// Parse through the single combined AST, optionally enabling the historical standalone
/// INSERT/DELETE DATA aliases
pub(crate) fn parse_combined_query_with_options_nom(
    input: &str,
    allow_data_aliases: bool,
) -> IResult<&str, CombinedQuery<'_>> {
    let _mode = SparqlModeGuard::enter(false);
    let mut prefixes = HashMap::new();
    let mut base = None;
    let (after_prologue, ()) = sparql_prologue(input, &mut prefixes, &mut base)?;
    let after_prologue = sparql_skip_ws(after_prologue);
    if after_prologue.is_empty() {
        return sparql_error(after_prologue, nom::error::ErrorKind::Eof);
    }

    if sparql_starts_query(after_prologue) {
        let (remaining, operation) = sparql_query_form(after_prologue)?;
        let remaining = sparql_skip_ws(remaining);
        if !remaining.is_empty() {
            return sparql_error(remaining, nom::error::ErrorKind::Eof);
        }
        return Ok((
            remaining,
            sparql_standard_request(prefixes, base, Some(operation)),
        ));
    }
    if sparql_starts_update(after_prologue) {
        let (remaining, operations) =
            sparql_update_request(after_prologue, allow_data_aliases, &mut prefixes, &mut base)?;
        let remaining = sparql_skip_ws(remaining);
        if !remaining.is_empty() {
            return sparql_error(remaining, nom::error::ErrorKind::Eof);
        }
        return Ok((
            remaining,
            sparql_standard_request(prefixes, base, Some(sparql_update_operation(operations))),
        ));
    }

    let (extension_input, retrieve_clause) = opt(parse_retrieve_clause).parse(after_prologue)?;
    let (extension_input, _) = multispace0.parse(extension_input)?;
    let (extension_input, register_clause) = opt(parse_register_clause).parse(extension_input)?;
    let (extension_input, _) = multispace0.parse(extension_input)?;
    let (extension_input, (model_decls, neural_relation_decls, train_neural_relation_decls)) =
        parse_top_level_neural_decls(extension_input)?;
    let (extension_input, _) = multispace0.parse(extension_input)?;
    let (extension_input, leading_ml_predict) = opt(parse_ml_predict).parse(extension_input)?;
    let mut extension_input = sparql_skip_ws(extension_input);
    let mut rules = Vec::new();
    loop {
        match parse_rule(extension_input) {
            Ok((remaining, mut rule)) => {
                rule.model_decls = model_decls.clone();
                rule.neural_relation_decls = neural_relation_decls.clone();
                rule.train_neural_relation_decls = train_neural_relation_decls.clone();
                rules.push(rule);
                extension_input = sparql_skip_ws(remaining);
            }
            Err(nom::Err::Error(_)) => break,
            Err(error) => return Err(error),
        }
    }
    let (extension_input, trailing_ml_predict) = opt(parse_ml_predict).parse(extension_input)?;
    if leading_ml_predict.is_some() && trailing_ml_predict.is_some() {
        return sparql_error(extension_input, nom::error::ErrorKind::Verify);
    }
    let ml_predict = leading_ml_predict.or(trailing_ml_predict);
    let extension_input = sparql_skip_ws(extension_input);

    let (remaining, sparql) = if extension_input.is_empty() {
        (extension_input, None)
    } else if sparql_starts_query(extension_input) {
        let (remaining, operation) = sparql_query_form(extension_input)?;
        (remaining, Some(operation))
    } else if sparql_starts_update(extension_input) {
        let (remaining, operations) = sparql_update_request(
            extension_input,
            allow_data_aliases,
            &mut prefixes,
            &mut base,
        )?;
        (remaining, Some(sparql_update_operation(operations)))
    } else {
        return sparql_error(extension_input, nom::error::ErrorKind::Alt);
    };
    let remaining = sparql_skip_ws(remaining);
    if !remaining.is_empty() {
        return sparql_error(remaining, nom::error::ErrorKind::Eof);
    }

    Ok((
        remaining,
        CombinedQuery {
            prefixes,
            base,
            retrieve_clause,
            register_clause,
            model_decls,
            neural_relation_decls,
            train_neural_relation_decls,
            rules,
            ml_predict,
            sparql,
        },
    ))
}
