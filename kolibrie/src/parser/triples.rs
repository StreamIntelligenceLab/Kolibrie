/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Triples blocks: predicate-object lists, blank-node property lists, collections and
//! property paths

use super::lexer::{
    sparql_char, sparql_consumed, sparql_error, sparql_iri, sparql_prefixed_name, sparql_skip_ws,
    sparql_variable, sparql_varname_char,
};
use super::terms::{sparql_a, sparql_anon, sparql_nil, sparql_var_or_term};
use nom::branch::alt;
use nom::{IResult, Parser};
use shared::query::*;

/// Triples collected while parsing a triples block, split by whether the predicate is a path
#[derive(Default)]
pub(super) struct SparqlTriples<'a> {
    pub(super) plain: Vec<LexicalTriplePattern<'a>>,
    pub(super) paths: Vec<LexicalTriplePattern<'a>>,
}

impl<'a> SparqlTriples<'a> {
    fn push(&mut self, triple: LexicalTriplePattern<'a>, path: bool) {
        if path {
            self.paths.push(triple);
        } else {
            self.plain.push(triple);
        }
    }

    fn mark(&self) -> (usize, usize) {
        (self.plain.len(), self.paths.len())
    }

    fn reset(&mut self, (plain, paths): (usize, usize)) {
        self.plain.truncate(plain);
        self.paths.truncate(paths);
    }
}

/// A graph node: a term, a blank-node property list or a collection; nested triples go to `out`
pub(super) fn sparql_graph_node<'a>(
    input: &'a str,
    paths: bool,
    out: &mut SparqlTriples<'a>,
) -> IResult<&'a str, &'a str> {
    let start = sparql_skip_ws(input);
    if let Some(after_open) = start.strip_prefix('[') {
        if let Ok(parsed) = sparql_anon(start) {
            return Ok(parsed);
        }
        let (remaining, pairs) = sparql_property_list(after_open, paths, out)?;
        let Some(remaining) = sparql_skip_ws(remaining).strip_prefix(']') else {
            return sparql_error(remaining, nom::error::ErrorKind::Char);
        };
        let node = sparql_consumed(start, remaining);
        for (verb, object, is_path) in pairs {
            out.push((node, verb, object), is_path);
        }
        return Ok((remaining, node));
    }
    if let Some(after_open) = start.strip_prefix('(') {
        if let Ok(parsed) = sparql_nil(start) {
            return Ok(parsed);
        }
        let mut remaining = after_open;
        loop {
            let after_ws = sparql_skip_ws(remaining);
            if let Some(after_close) = after_ws.strip_prefix(')') {
                return Ok((after_close, sparql_consumed(start, after_close)));
            }
            let (next, _) = sparql_graph_node(after_ws, paths, out)?;
            remaining = next;
        }
    }
    sparql_var_or_term(start)
}

/// A verb: a variable, or a property path (`paths`) or simple predicate otherwise; the flag says
/// whether it is a path other than a single IRI
pub(super) fn sparql_verb(input: &str, paths: bool) -> IResult<&str, (&str, bool)> {
    if let Ok((remaining, variable)) = sparql_variable(input) {
        return Ok((remaining, (variable, false)));
    }
    if paths {
        return sparql_path(input);
    }
    alt((sparql_iri, sparql_a, sparql_prefixed_name))
        .parse(input)
        .map(|(remaining, verb)| (remaining, (verb, false)))
}

/// `PropertyListNotEmpty`: verb–object-list pairs separated by `;`, with `,` object lists
pub(super) fn sparql_property_list<'a>(
    input: &'a str,
    paths: bool,
    out: &mut SparqlTriples<'a>,
) -> IResult<&'a str, Vec<(&'a str, &'a str, bool)>> {
    let (mut input, (mut verb, mut is_path)) = sparql_verb(input, paths)?;
    let mut pairs = Vec::new();
    loop {
        loop {
            let (remaining, object) = sparql_graph_node(input, paths, out)?;
            pairs.push((verb, object, is_path));
            input = remaining;
            match sparql_skip_ws(input).strip_prefix(',') {
                Some(remaining) => input = remaining,
                None => break,
            }
        }
        let mut saw_semicolon = false;
        while let Some(remaining) = sparql_skip_ws(input).strip_prefix(';') {
            input = remaining;
            saw_semicolon = true;
        }
        if !saw_semicolon {
            break;
        }
        match sparql_verb(input, paths) {
            Ok((remaining, (next_verb, next_is_path))) => {
                verb = next_verb;
                is_path = next_is_path;
                input = remaining;
            }
            Err(nom::Err::Error(_)) => break,
            Err(error) => return Err(error),
        }
    }
    Ok((input, pairs))
}

/// One triples-same-subject statement, with `;`, `,`, `[ ]` and `( )` expanded into `out`
pub(super) fn sparql_triples_same_subject<'a>(
    input: &'a str,
    paths: bool,
    out: &mut SparqlTriples<'a>,
) -> IResult<&'a str, ()> {
    let start = sparql_skip_ws(input);
    let mark = out.mark();
    let node_subject = (start.starts_with('[') && sparql_anon(start).is_err())
        || (start.starts_with('(') && sparql_nil(start).is_err());
    let result = sparql_triples_same_subject_inner(start, paths, node_subject, out);
    if result.is_err() {
        out.reset(mark);
    }
    result
}

pub(super) fn sparql_triples_same_subject_inner<'a>(
    start: &'a str,
    paths: bool,
    node_subject: bool,
    out: &mut SparqlTriples<'a>,
) -> IResult<&'a str, ()> {
    let (remaining, subject) = if node_subject {
        sparql_graph_node(start, paths, out)?
    } else {
        sparql_var_or_term(start)?
    };
    match sparql_property_list(remaining, paths, out) {
        Ok((remaining, pairs)) => {
            for (verb, object, is_path) in pairs {
                out.push((subject, verb, object), is_path);
            }
            Ok((remaining, ()))
        }
        Err(nom::Err::Error(error)) if node_subject => {
            if sparql_verb(remaining, paths).is_ok() {
                return Err(nom::Err::Error(error));
            }
            if subject.starts_with('(') {
                out.push((subject, "", ""), false);
            }
            Ok((remaining, ()))
        }
        Err(error) => Err(error),
    }
}

/// A property path, returning its source text and whether it is more than a single IRI or `a`
pub(super) fn sparql_path(input: &str) -> IResult<&str, (&str, bool)> {
    let start = sparql_skip_ws(input);
    let (mut remaining, mut complex) = sparql_path_sequence(start)?;
    while let Some(after_bar) = sparql_skip_ws(remaining).strip_prefix('|') {
        let (next, _) = sparql_path_sequence(after_bar)?;
        remaining = next;
        complex = true;
    }
    Ok((remaining, (sparql_consumed(start, remaining), complex)))
}

pub(super) fn sparql_path_sequence(input: &str) -> IResult<&str, bool> {
    let (mut remaining, mut complex) = sparql_path_elt_or_inverse(input)?;
    while let Some(after_slash) = sparql_skip_ws(remaining).strip_prefix('/') {
        let (next, _) = sparql_path_elt_or_inverse(after_slash)?;
        remaining = next;
        complex = true;
    }
    Ok((remaining, complex))
}

pub(super) fn sparql_path_elt_or_inverse(input: &str) -> IResult<&str, bool> {
    let start = sparql_skip_ws(input);
    if let Some(after_caret) = start.strip_prefix('^') {
        let (remaining, _) = sparql_path_elt(after_caret)?;
        return Ok((remaining, true));
    }
    sparql_path_elt(start)
}

pub(super) fn sparql_path_elt(input: &str) -> IResult<&str, bool> {
    let (remaining, complex) = sparql_path_primary(input)?;
    let after_ws = sparql_skip_ws(remaining);
    let mut characters = after_ws.chars();
    let has_modifier = match characters.next() {
        Some('*') => true,
        // `?x` is a variable, not the `?` modifier followed by `x`
        Some('?') => !characters.next().is_some_and(sparql_varname_char),
        // `+1` is a number, not the `+` modifier followed by `1`
        Some('+') => !characters
            .next()
            .is_some_and(|next| next.is_ascii_digit() || next == '.'),
        _ => false,
    };
    if has_modifier {
        Ok((&after_ws[1..], true))
    } else {
        Ok((remaining, complex))
    }
}

pub(super) fn sparql_path_primary(input: &str) -> IResult<&str, bool> {
    let start = sparql_skip_ws(input);
    if let Some(after_bang) = start.strip_prefix('!') {
        let (remaining, ()) = sparql_path_negated_set(after_bang)?;
        return Ok((remaining, true));
    }
    if let Some(after_open) = start.strip_prefix('(') {
        let (remaining, _) = sparql_path(after_open)?;
        let (remaining, _) = sparql_char(remaining, ')')?;
        return Ok((remaining, true));
    }
    alt((sparql_iri, sparql_a, sparql_prefixed_name))
        .parse(start)
        .map(|(remaining, _)| (remaining, false))
}

pub(super) fn sparql_path_one_in_set(input: &str) -> IResult<&str, ()> {
    let start = sparql_skip_ws(input);
    let start = start.strip_prefix('^').unwrap_or(start);
    alt((sparql_iri, sparql_a, sparql_prefixed_name))
        .parse(start)
        .map(|(remaining, _)| (remaining, ()))
}

pub(super) fn sparql_path_negated_set(input: &str) -> IResult<&str, ()> {
    let start = sparql_skip_ws(input);
    let Some(after_open) = start.strip_prefix('(') else {
        return sparql_path_one_in_set(start);
    };
    if let Some(remaining) = sparql_skip_ws(after_open).strip_prefix(')') {
        return Ok((remaining, ()));
    }
    let (mut remaining, ()) = sparql_path_one_in_set(after_open)?;
    while let Some(after_bar) = sparql_skip_ws(remaining).strip_prefix('|') {
        let (next, ()) = sparql_path_one_in_set(after_bar)?;
        remaining = next;
    }
    let (remaining, _) = sparql_char(remaining, ')')?;
    Ok((remaining, ()))
}

/// The triples of a `TriplesTemplate` (no paths), up to but not including the closing `}`
pub(super) fn sparql_triples_template(input: &str) -> IResult<&str, Vec<LexicalTriplePattern<'_>>> {
    let mut input = input;
    let mut out = SparqlTriples::default();
    let mut needs_dot = false;
    loop {
        let after_ws = sparql_skip_ws(input);
        if after_ws.is_empty() || after_ws.starts_with('}') {
            return Ok((after_ws, out.plain));
        }
        if needs_dot {
            return sparql_error(after_ws, nom::error::ErrorKind::Char);
        }
        let (remaining, ()) = sparql_triples_same_subject(after_ws, false, &mut out)?;
        match sparql_skip_ws(remaining).strip_prefix('.') {
            Some(after_dot) => {
                input = after_dot;
                needs_dot = false;
            }
            None => {
                input = remaining;
                needs_dot = true;
            }
        }
    }
}
