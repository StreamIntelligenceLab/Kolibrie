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
        let (remaining, pairs) = sparql_property_list(after_open, paths, None, out)?;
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

/// The members of a collection `( … )` as the parser read them, in order
///
/// Each member is a slice of `collection`, so a `[ … ]` member is the very slice the triples of
/// its property list name as their subject, and a translation can tell one blank node from
/// another by where it was written.
pub(crate) fn collection_members(collection: &str) -> Vec<&str> {
    let mut members = Vec::new();
    let Some(mut remaining) = sparql_skip_ws(collection).strip_prefix('(') else {
        return members;
    };
    // The members' own triples were collected when the query was parsed
    let mut already_collected = SparqlTriples::default();
    loop {
        let after_ws = sparql_skip_ws(remaining);
        if after_ws.is_empty() || after_ws.starts_with(')') {
            return members;
        }
        match sparql_graph_node(after_ws, true, &mut already_collected) {
            Ok((next, member)) => {
                members.push(member);
                remaining = next;
            }
            Err(_) => return members,
        }
    }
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
///
/// With a `subject`, its triples go straight to `out` and no pairs are returned.
pub(super) fn sparql_property_list<'a>(
    input: &'a str,
    paths: bool,
    subject: Option<&'a str>,
    out: &mut SparqlTriples<'a>,
) -> IResult<&'a str, Vec<(&'a str, &'a str, bool)>> {
    let (mut input, (mut verb, mut is_path)) = sparql_verb(input, paths)?;
    let mut pairs = Vec::new();
    loop {
        loop {
            let (remaining, object) = sparql_graph_node(input, paths, out)?;
            match subject {
                Some(subject) => out.push((subject, verb, object), is_path),
                None => pairs.push((verb, object, is_path)),
            }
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
    if !node_subject {
        // The caller drops what was pushed if this fails
        let (remaining, subject) = sparql_var_or_term(start)?;
        let (remaining, _) = sparql_property_list(remaining, paths, Some(subject), out)?;
        return Ok((remaining, ()));
    }
    let (remaining, subject) = sparql_graph_node(start, paths, out)?;
    match sparql_property_list(remaining, paths, None, out) {
        Ok((remaining, pairs)) => {
            for (verb, object, is_path) in pairs {
                out.push((subject, verb, object), is_path);
            }
            Ok((remaining, ()))
        }
        Err(nom::Err::Error(error)) => {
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
    let (remaining, path) = sparql_path_tree(start)?;
    let complex = !matches!(path, PropertyPath::Predicate(_));
    Ok((remaining, (sparql_consumed(start, remaining), complex)))
}

/// The tree of a property path's source text, as kept by [`GroupGraphPattern::Path`]
pub(crate) fn parse_property_path(text: &str) -> Result<PropertyPath<'_>, String> {
    match sparql_path_tree(text) {
        Ok((remaining, path)) if sparql_skip_ws(remaining).is_empty() => Ok(path),
        _ => Err(format!("not a property path: {text}")),
    }
}

/// `PathAlternative`: sequences separated by `|`
pub(super) fn sparql_path_tree(input: &str) -> IResult<&str, PropertyPath<'_>> {
    let (mut remaining, first) = sparql_path_sequence(input)?;
    if !sparql_skip_ws(remaining).starts_with('|') {
        return Ok((remaining, first));
    }
    let mut alternatives = vec![first];
    while let Some(after_bar) = sparql_skip_ws(remaining).strip_prefix('|') {
        let (next, path) = sparql_path_sequence(after_bar)?;
        alternatives.push(path);
        remaining = next;
    }
    Ok((
        remaining,
        single_or(alternatives, PropertyPath::Alternative),
    ))
}

/// One path, or the paths combined
fn single_or<'a>(
    mut paths: Vec<PropertyPath<'a>>,
    combine: fn(Vec<PropertyPath<'a>>) -> PropertyPath<'a>,
) -> PropertyPath<'a> {
    if paths.len() == 1 {
        paths.pop().expect("one path")
    } else {
        combine(paths)
    }
}

/// `PathSequence`: elements separated by `/`
pub(super) fn sparql_path_sequence(input: &str) -> IResult<&str, PropertyPath<'_>> {
    let (mut remaining, first) = sparql_path_elt_or_inverse(input)?;
    if !sparql_skip_ws(remaining).starts_with('/') {
        return Ok((remaining, first));
    }
    let mut steps = vec![first];
    while let Some(after_slash) = sparql_skip_ws(remaining).strip_prefix('/') {
        let (next, path) = sparql_path_elt_or_inverse(after_slash)?;
        steps.push(path);
        remaining = next;
    }
    Ok((remaining, single_or(steps, PropertyPath::Sequence)))
}

/// `PathEltOrInverse`: an element, or `^` and an element
pub(super) fn sparql_path_elt_or_inverse(input: &str) -> IResult<&str, PropertyPath<'_>> {
    let start = sparql_skip_ws(input);
    if let Some(after_caret) = start.strip_prefix('^') {
        let (remaining, path) = sparql_path_elt(after_caret)?;
        return Ok((remaining, PropertyPath::Inverse(Box::new(path))));
    }
    sparql_path_elt(start)
}

/// `PathElt`: a primary with an optional `*`, `+` or `?`
pub(super) fn sparql_path_elt<'a>(input: &'a str) -> IResult<&'a str, PropertyPath<'a>> {
    let (remaining, path) = sparql_path_primary(input)?;
    let after_ws = sparql_skip_ws(remaining);
    let mut characters = after_ws.chars();
    let modifier: Option<fn(Box<PropertyPath<'a>>) -> PropertyPath<'a>> = match characters.next() {
        Some('*') => Some(PropertyPath::ZeroOrMore),
        // `?x` is a variable, not the `?` modifier followed by `x`
        Some('?') if !characters.next().is_some_and(sparql_varname_char) => {
            Some(PropertyPath::ZeroOrOne)
        }
        // `+1` is a number, not the `+` modifier followed by `1`
        Some('+')
            if !characters
                .next()
                .is_some_and(|next| next.is_ascii_digit() || next == '.') =>
        {
            Some(PropertyPath::OneOrMore)
        }
        _ => None,
    };
    match modifier {
        Some(modifier) => Ok((&after_ws[1..], modifier(Box::new(path)))),
        None => Ok((remaining, path)),
    }
}

/// `PathPrimary`: a predicate, `!` and a negated set, or a bracketed path
pub(super) fn sparql_path_primary(input: &str) -> IResult<&str, PropertyPath<'_>> {
    let start = sparql_skip_ws(input);
    if let Some(after_bang) = start.strip_prefix('!') {
        let (remaining, set) = sparql_path_negated_set(after_bang)?;
        return Ok((remaining, PropertyPath::Negated(set)));
    }
    if let Some(after_open) = start.strip_prefix('(') {
        let (remaining, path) = sparql_path_tree(after_open)?;
        let (remaining, _) = sparql_char(remaining, ')')?;
        return Ok((remaining, path));
    }
    alt((sparql_iri, sparql_a, sparql_prefixed_name))
        .parse(start)
        .map(|(remaining, predicate)| (remaining, PropertyPath::Predicate(predicate)))
}

/// `PathOneInPropertySet`: a predicate, possibly written inverse
pub(super) fn sparql_path_one_in_set(input: &str) -> IResult<&str, (&str, bool)> {
    let start = sparql_skip_ws(input);
    let (start, inverse) = match start.strip_prefix('^') {
        Some(after_caret) => (sparql_skip_ws(after_caret), true),
        None => (start, false),
    };
    alt((sparql_iri, sparql_a, sparql_prefixed_name))
        .parse(start)
        .map(|(remaining, predicate)| (remaining, (predicate, inverse)))
}

/// `PathNegatedPropertySet`: one entry, or entries separated by `|` in brackets
pub(super) fn sparql_path_negated_set(input: &str) -> IResult<&str, Vec<(&str, bool)>> {
    let start = sparql_skip_ws(input);
    let Some(after_open) = start.strip_prefix('(') else {
        return sparql_path_one_in_set(start).map(|(remaining, entry)| (remaining, vec![entry]));
    };
    if let Some(remaining) = sparql_skip_ws(after_open).strip_prefix(')') {
        return Ok((remaining, Vec::new()));
    }
    let (mut remaining, first) = sparql_path_one_in_set(after_open)?;
    let mut set = vec![first];
    while let Some(after_bar) = sparql_skip_ws(remaining).strip_prefix('|') {
        let (next, entry) = sparql_path_one_in_set(after_bar)?;
        set.push(entry);
        remaining = next;
    }
    let (remaining, _) = sparql_char(remaining, ')')?;
    Ok((remaining, set))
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
