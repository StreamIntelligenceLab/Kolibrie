/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! The WHERE bodies, triple templates and pattern blocks of RULE, RSP-QL, RETRIEVE and ML
//! clauses, read with the SPARQL grammar plus the `NOT` and `WINDOW` extensions
//!
//! The rule, stream and ML engines read terms in their own spelling: an IRI without its angle
//! brackets, a plain literal without its quotes (any language tag or datatype dropped), and `a` as
//! the full `rdf:type` IRI. Every triple these parsers return is spelled that way, except inside
//! `WINDOW name { ... }`, whose group graph pattern keeps SPARQL spelling for the RSP engine.

use super::expressions::{sparql_bind_clause, sparql_filter_clause};
use super::lexer::{
    sparql_bare_identifier, sparql_char, sparql_error, sparql_keyword, sparql_prefixed_name,
    sparql_skip_ws,
};
use super::patterns::{parse_group_graph_pattern, sparql_subquery, sparql_values_clause};
use super::triples::{sparql_triples_same_subject, SparqlTriples};
use nom::IResult;
use shared::query::{LexicalTriplePattern, WhereClause, WindowBlock};

const RDF_TYPE: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";

/// The text inside a quoted literal, without its quotes, language tag or datatype
fn kolibrie_literal_content(term: &str) -> Option<&str> {
    let quote = term
        .chars()
        .next()
        .filter(|quote| matches!(quote, '"' | '\''))?;
    let long_quote = quote.to_string().repeat(3);
    if let Some(rest) = term.strip_prefix(long_quote.as_str()) {
        return rest.find(long_quote.as_str()).map(|end| &rest[..end]);
    }
    let mut escaped = false;
    for (offset, character) in term[1..].char_indices() {
        if escaped {
            escaped = false;
        } else if character == '\\' {
            escaped = true;
        } else if character == quote {
            return Some(&term[1..1 + offset]);
        }
    }
    None
}

/// A term in the spelling the rule, stream and ML engines read
fn kolibrie_term(term: &str, predicate: bool) -> &str {
    if predicate && term == "a" {
        return RDF_TYPE;
    }
    if term.starts_with('<') && !term.starts_with("<<") && term.ends_with('>') {
        return &term[1..term.len() - 1];
    }
    match kolibrie_literal_content(term) {
        // A plain literal whose bare text would read as an IRI or blank node keeps its quotes,
        // as the dictionary spells it (`shared::rdf_term::spell_literal`)
        Some(content)
            if term.starts_with('"')
                && term.ends_with('"')
                && !content.contains('\\')
                && shared::rdf_term::plain_needs_quotes(content) =>
        {
            term
        }
        Some(content) => content,
        None => term,
    }
}

/// One triples-same-subject statement, with `;` and `,` expanded and every term respelled
///
/// Property paths, `[ ]` blank nodes and `( )` collections are refused: these engines match plain
/// triples only.
pub(super) fn kolibrie_triples_statement(
    input: &str,
) -> IResult<&str, Vec<LexicalTriplePattern<'_>>> {
    let mut out = SparqlTriples::default();
    let (remaining, ()) = sparql_triples_same_subject(input, false, &mut out)?;
    let mut triples = Vec::with_capacity(out.plain.len());
    for (subject, predicate, object) in out.plain {
        for term in [subject, predicate, object] {
            if term.starts_with(['[', '(']) {
                return sparql_error(term, nom::error::ErrorKind::Verify);
            }
        }
        triples.push((
            kolibrie_term(subject, false),
            kolibrie_term(predicate, true),
            kolibrie_term(object, false),
        ));
    }
    Ok((remaining, triples))
}

/// `{ ... }`: triples statements, each optionally followed by `.`
pub(super) fn kolibrie_triples_block(input: &str) -> IResult<&str, Vec<LexicalTriplePattern<'_>>> {
    let (mut input, _) = sparql_char(input, '{')?;
    let mut triples = Vec::new();
    loop {
        input = sparql_skip_ws(input);
        if let Some(remaining) = input.strip_prefix('}') {
            return Ok((remaining, triples));
        }
        let (remaining, statement) = kolibrie_triples_statement(input)?;
        triples.extend(statement);
        input = sparql_skip_ws(remaining);
        if let Some(after_dot) = input.strip_prefix('.') {
            input = after_dot;
        }
    }
}

/// The triples and the `WINDOW` blocks of a rule's `CONSTRUCT` template
type ConstructTemplate<'a> = (Vec<LexicalTriplePattern<'a>>, Vec<WindowBlock<'a>>);

/// `CONSTRUCT { ... }`: a rule's conclusion, whose `WINDOW name { ... }` blocks name the window
/// their facts go into
pub(super) fn kolibrie_construct_template(input: &str) -> IResult<&str, ConstructTemplate<'_>> {
    let (input, _) = sparql_keyword(input, "CONSTRUCT")?;
    let (mut input, _) = sparql_char(input, '{')?;
    let mut triples = Vec::new();
    let mut window_blocks = Vec::new();
    loop {
        input = sparql_skip_ws(input);
        if let Some(remaining) = input.strip_prefix('}') {
            return Ok((remaining, (triples, window_blocks)));
        }
        input = if sparql_keyword(input, "WINDOW").is_ok() {
            let (remaining, window_block) = kolibrie_window_block(input)?;
            window_blocks.push(window_block);
            remaining
        } else {
            let (remaining, statement) = kolibrie_triples_statement(input)?;
            triples.extend(statement);
            remaining
        };
        let after_ws = sparql_skip_ws(input);
        if let Some(after_dot) = after_ws.strip_prefix('.') {
            input = after_dot;
        }
    }
}

/// `WINDOW name { ... }`: a group graph pattern scoped to one named window
///
/// The pattern keeps SPARQL spelling, as the RSP engine reads it.
fn kolibrie_window_block(input: &str) -> IResult<&str, WindowBlock<'_>> {
    let (input, _) = sparql_keyword(input, "WINDOW")?;
    let (input, window_name) =
        sparql_prefixed_name(input).or_else(|_| sparql_bare_identifier(input))?;
    let (input, pattern) = parse_group_graph_pattern(input)?;
    Ok((
        input,
        WindowBlock {
            window_name,
            pattern,
        },
    ))
}

/// `WHERE { ... }` of a RULE, REGISTER or ML clause
///
/// Accepts triples, `FILTER`, `BIND` of a function call, `VALUES`, sub-`SELECT`, and Kolibrie's
/// `NOT <triples>` and `WINDOW name { ... }`, each optionally followed by `.`.
pub(super) fn kolibrie_where_clause(input: &str) -> IResult<&str, WhereClause<'_>> {
    let (input, _) = sparql_keyword(input, "WHERE")?;
    let (mut input, _) = sparql_char(input, '{')?;
    let mut clause = WhereClause::default();
    loop {
        input = sparql_skip_ws(input);
        if let Some(remaining) = input.strip_prefix('}') {
            return Ok((remaining, clause));
        }

        input = if sparql_keyword(input, "WINDOW").is_ok() {
            let (remaining, window_block) = kolibrie_window_block(input)?;
            clause.window_blocks.push(window_block);
            remaining
        } else if let Ok((after_not, _)) = sparql_keyword(input, "NOT") {
            let (remaining, triples) = kolibrie_triples_statement(after_not)?;
            clause.negated_patterns.extend(triples);
            remaining
        } else if sparql_keyword(input, "FILTER").is_ok() {
            let (remaining, filter) = sparql_filter_clause(input)?;
            clause.filters.push(filter);
            remaining
        } else if sparql_keyword(input, "BIND").is_ok() {
            let (remaining, bind) = sparql_bind_clause(input)?;
            clause.binds.push(bind);
            remaining
        } else if sparql_keyword(input, "VALUES").is_ok() {
            let (remaining, values) = sparql_values_clause(input)?;
            clause.values = Some(values);
            remaining
        } else if input.starts_with('{') {
            let (remaining, subquery) = sparql_subquery(input)?;
            clause.subqueries.push(subquery);
            remaining
        } else {
            let (remaining, triples) = kolibrie_triples_statement(input)?;
            clause.patterns.extend(triples);
            remaining
        };

        let after_ws = sparql_skip_ws(input);
        if let Some(after_dot) = after_ws.strip_prefix('.') {
            input = after_dot;
        }
    }
}
