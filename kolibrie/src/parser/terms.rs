/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! RDF terms as they appear in patterns: `a`, `[ ]`, `( )`, booleans, graph names and
//! RDF-star quoted triples

use super::lexer::{
    identifier, sparql_bare_identifier, sparql_blank_node, sparql_consumed, sparql_error,
    sparql_iri, sparql_keyword, sparql_name_character, sparql_numeric_literal,
    sparql_prefixed_name, sparql_quoted_literal, sparql_skip_ws, sparql_strict, sparql_variable,
};
use nom::branch::alt;
use nom::bytes::complete::tag;
use nom::character::complete::char;
use nom::combinator::recognize;
use nom::{IResult, Parser};
use shared::query::*;

/// An IRI in angle brackets, returned without them
pub(super) fn sparql_iri_content(input: &str) -> IResult<&str, &str> {
    sparql_iri(input).map(|(remaining, iri)| (remaining, &iri[1..iri.len() - 1]))
}

/// The name of a RULE head or an ML relation: an IRI without its brackets, a variable, a
/// prefixed name, or `a`, kept as written
pub(super) fn kolibrie_predicate(input: &str) -> IResult<&str, &str> {
    alt((
        sparql_iri_content,
        sparql_variable,
        recognize((char(':'), identifier)),
        sparql_prefixed_name,
        tag("a"),
    ))
    .parse(input)
}

/// Words that can never be a Kolibrie bare-identifier term or function name
pub(super) const SPARQL_RESERVED: &[&str] = &[
    "SELECT",
    "CONSTRUCT",
    "DESCRIBE",
    "ASK",
    "WHERE",
    "FROM",
    "NAMED",
    "OPTIONAL",
    "MINUS",
    "UNION",
    "GRAPH",
    "SERVICE",
    "FILTER",
    "BIND",
    "VALUES",
    "GROUP",
    "HAVING",
    "ORDER",
    "LIMIT",
    "OFFSET",
    "INSERT",
    "DELETE",
    "DATA",
    "WITH",
    "USING",
    "LOAD",
    "CLEAR",
    "DROP",
    "CREATE",
    "ADD",
    "MOVE",
    "COPY",
    "NOT",
    "IN",
    "EXISTS",
    "UNDEF",
    "AS",
    "BY",
    "DEFAULT",
    "ALL",
    "SILENT",
    "INTO",
    "TO",
    "PREFIX",
    "BASE",
    "DISTINCT",
    "REDUCED",
    "ASC",
    "DESC",
    "SEPARATOR",
];

/// A Kolibrie bare identifier (`Alice`), accepted only outside strict mode and never a keyword
pub(super) fn sparql_lenient_identifier(input: &str) -> IResult<&str, &str> {
    if sparql_strict() {
        return sparql_error(input, nom::error::ErrorKind::Tag);
    }
    let (remaining, name) = sparql_bare_identifier(input)?;
    if SPARQL_RESERVED
        .iter()
        .any(|keyword| keyword.eq_ignore_ascii_case(name))
    {
        return sparql_error(input, nom::error::ErrorKind::Tag);
    }
    Ok((remaining, name))
}

/// `[ ]`: an anonymous blank node
pub(super) fn sparql_anon(input: &str) -> IResult<&str, &str> {
    let start = sparql_skip_ws(input);
    let Some(inner) = start.strip_prefix('[') else {
        return sparql_error(start, nom::error::ErrorKind::Char);
    };
    let Some(remaining) = sparql_skip_ws(inner).strip_prefix(']') else {
        return sparql_error(inner, nom::error::ErrorKind::Char);
    };
    Ok((remaining, sparql_consumed(start, remaining)))
}

/// `( )`: the empty list, `rdf:nil`
pub(super) fn sparql_nil(input: &str) -> IResult<&str, &str> {
    let start = sparql_skip_ws(input);
    let Some(inner) = start.strip_prefix('(') else {
        return sparql_error(start, nom::error::ErrorKind::Char);
    };
    let Some(remaining) = sparql_skip_ws(inner).strip_prefix(')') else {
        return sparql_error(inner, nom::error::ErrorKind::Char);
    };
    Ok((remaining, sparql_consumed(start, remaining)))
}

pub(super) fn sparql_boolean(input: &str) -> IResult<&str, &str> {
    alt((
        |input| sparql_keyword(input, "true"),
        |input| sparql_keyword(input, "false"),
    ))
    .parse(input)
}

/// The keyword `a`, standing for `rdf:type`
pub(super) fn sparql_a(input: &str) -> IResult<&str, &str> {
    let start = sparql_skip_ws(input);
    if let Some(remaining) = start.strip_prefix('a') {
        if !remaining.chars().next().is_some_and(sparql_name_character) {
            return Ok((remaining, &start[..1]));
        }
    }
    sparql_error(start, nom::error::ErrorKind::Tag)
}

pub(super) fn sparql_iri_or_prefixed(input: &str) -> IResult<&str, &str> {
    alt((sparql_iri, sparql_prefixed_name)).parse(input)
}

pub(super) fn sparql_graph_name(input: &str) -> IResult<&str, &str> {
    alt((sparql_variable, sparql_iri, sparql_prefixed_name)).parse(input)
}

/// The subject of an RDF-star quoted triple, which cannot be a literal
pub(super) fn sparql_star_subject(input: &str) -> IResult<&str, &str> {
    alt((
        sparql_quoted_triple,
        sparql_variable,
        sparql_iri,
        sparql_blank_node,
        sparql_prefixed_name,
        sparql_lenient_identifier,
    ))
    .parse(input)
}

/// The object of an RDF-star quoted triple
pub(super) fn sparql_star_object(input: &str) -> IResult<&str, &str> {
    alt((
        sparql_quoted_triple,
        sparql_variable,
        sparql_iri,
        sparql_blank_node,
        sparql_quoted_literal,
        sparql_numeric_literal,
        sparql_boolean,
        sparql_prefixed_name,
        sparql_lenient_identifier,
    ))
    .parse(input)
}

pub(super) fn sparql_quoted_triple_parts(input: &str) -> IResult<&str, LexicalTriplePattern<'_>> {
    let input = sparql_skip_ws(input);
    if sparql_strict() {
        return sparql_error(input, nom::error::ErrorKind::Tag);
    }
    let Some(input) = input.strip_prefix("<<") else {
        return sparql_error(input, nom::error::ErrorKind::Tag);
    };
    let (input, subject) = sparql_star_subject(input)?;
    let (input, predicate) = sparql_predicate_term(input)?;
    let (input, object) = sparql_star_object(input)?;
    let input = sparql_skip_ws(input);
    let Some(remaining) = input.strip_prefix(">>") else {
        return sparql_error(input, nom::error::ErrorKind::Tag);
    };
    Ok((remaining, (subject, predicate, object)))
}

/// Parses an RDF-star quoted triple recursively and returns its complete raw source slice
pub(super) fn sparql_quoted_triple(input: &str) -> IResult<&str, &str> {
    let input = sparql_skip_ws(input);
    let (remaining, _) = sparql_quoted_triple_parts(input)?;
    Ok((remaining, sparql_consumed(input, remaining)))
}

/// A simple predicate: a variable, an IRI, a prefixed name, or `a`
pub(super) fn sparql_predicate_term(input: &str) -> IResult<&str, &str> {
    alt((sparql_variable, sparql_iri, sparql_a, sparql_prefixed_name)).parse(input)
}

/// `VarOrTerm`: a variable or a single RDF term
pub(super) fn sparql_var_or_term(input: &str) -> IResult<&str, &str> {
    alt((
        sparql_quoted_triple,
        sparql_variable,
        sparql_iri,
        sparql_quoted_literal,
        sparql_numeric_literal,
        sparql_boolean,
        sparql_blank_node,
        sparql_anon,
        sparql_nil,
        sparql_prefixed_name,
        sparql_lenient_identifier,
    ))
    .parse(input)
}
