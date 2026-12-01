/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! RSP-QL clauses: stream types, windows, sync policies and `RETRIEVE`

use super::bodies::{kolibrie_triples_block, kolibrie_where_clause};
use super::lexer::{identifier, sparql_keyword, sparql_variable};
use super::query_forms::{sparql_projection_items, SparqlProjectionItem};
use super::terms::sparql_iri_content;
use nom::branch::alt;
use nom::bytes::complete::{tag, take_while1};
use nom::character::complete::char;
use nom::character::complete::{multispace0, multispace1};
use nom::combinator::{opt, recognize};
use nom::multi::many1;
use nom::sequence::{delimited, preceded};
use nom::{IResult, Parser};
use shared::query::*;
use std::time::Duration;

/// An output stream operator: `RSTREAM`, `ISTREAM`, `DSTREAM` or a custom name
pub(crate) fn parse_stream_type_nom(input: &str) -> IResult<&str, StreamType<'_>> {
    let (input, _) = multispace0.parse(input)?;
    let (input, stream_type) = alt((
        tag("RSTREAM").map(|_| StreamType::RStream),
        tag("ISTREAM").map(|_| StreamType::IStream),
        tag("DSTREAM").map(|_| StreamType::DStream),
        identifier.map(|s| StreamType::Custom(s)),
    ))
    .parse(input)?;
    Ok((input, stream_type))
}

/// A window's width, slide and reporting behaviour
pub(crate) fn parse_window_spec_nom(input: &str) -> IResult<&str, WindowSpec<'_>> {
    let (input, _) = multispace0.parse(input)?;
    let (input, _) = char('[').parse(input)?;
    let (input, _) = multispace0.parse(input)?;

    let (input, window_type) = alt((
        tag("RANGE").map(|_| WindowType::Range),
        tag("TUMBLING").map(|_| WindowType::Tumbling),
        tag("SLIDING").map(|_| WindowType::Sliding),
    ))
    .parse(input)?;

    let (input, _) = multispace1.parse(input)?;

    let (input, width_str) = alt((
        recognize((
            tag("PT"),
            take_while1(|c: char| c.is_digit(10)),
            alt((char('S'), char('M'), char('H'))),
        )),
        take_while1(|c: char| c.is_digit(10)),
    ))
    .parse(input)?;

    let width = parse_duration_to_seconds(width_str);

    let (input, slide) = opt(preceded(
        (multispace1, tag("STEP"), multispace1),
        alt((
            recognize((
                tag("PT"),
                take_while1(|c: char| c.is_digit(10)),
                alt((char('S'), char('M'), char('H'))),
            )),
            take_while1(|c: char| c.is_digit(10)),
        )),
    ))
    .parse(input)?;

    let slide = slide.map(parse_duration_to_seconds);

    let (input, report_strategy) = opt(preceded(
        (multispace1, tag("REPORT"), multispace1),
        alt((
            tag("ON_WINDOW_CLOSE"),
            tag("ON_CONTENT_CHANGE"),
            tag("NON_EMPTY_CONTENT"),
            tag("PERIODIC"),
        )),
    ))
    .parse(input)?;

    let (input, tick) = opt(preceded(
        (multispace1, tag("TICK"), multispace1),
        alt((tag("TIME_DRIVEN"), tag("TUPLE_DRIVEN"), tag("BATCH_DRIVEN"))),
    ))
    .parse(input)?;

    let (input, _) = multispace0.parse(input)?;
    let (input, _) = char(']').parse(input)?;

    Ok((
        input,
        WindowSpec {
            window_type,
            width,
            slide,
            report_strategy,
            tick,
        },
    ))
}

/// Parse a duration string used in WITH POLICY clauses
pub(super) fn parse_policy_duration(input: &str) -> IResult<&str, Duration> {
    alt((parse_policy_duration_iso, parse_policy_duration_numeric)).parse(input)
}

pub(super) fn parse_policy_duration_iso(input: &str) -> IResult<&str, Duration> {
    let (input, dur_str) = recognize((
        tag("PT"),
        take_while1(|c: char| c.is_ascii_digit()),
        alt((char('S'), char('M'), char('H'))),
    ))
    .parse(input)?;
    let secs = parse_duration_to_seconds(dur_str) as u64;
    Ok((input, Duration::from_secs(secs)))
}

pub(super) fn parse_policy_duration_numeric(input: &str) -> IResult<&str, Duration> {
    let (input, num_str) = take_while1(|c: char| c.is_ascii_digit()).parse(input)?;
    let (input, suffix) = opt(alt((tag("ms"), tag("s")))).parse(input)?;
    let num: u64 = num_str.parse().unwrap_or(0);
    let dur = match suffix {
        Some("ms") => Duration::from_millis(num),
        _ => Duration::from_secs(num),
    };
    Ok((input, dur))
}

/// Parse the policy name / spec after `WITH POLICY`
pub(super) fn parse_sync_policy(input: &str) -> IResult<&str, SyncPolicy> {
    alt((
        parse_sync_policy_steal,
        parse_sync_policy_wait,
        parse_sync_policy_timeout,
    ))
    .parse(input)
}

pub(super) fn parse_from_named_window_policy(input: &str) -> IResult<&str, SyncPolicy> {
    let (input, _) = multispace0.parse(input)?;
    let (input, _) = tag("WITH").parse(input)?;
    let (input, _) = multispace1.parse(input)?;
    let (input, _) = tag("POLICY").parse(input)?;
    let (input, _) = multispace1.parse(input)?;
    parse_sync_policy(input)
}

pub(super) fn parse_sync_policy_steal(input: &str) -> IResult<&str, SyncPolicy> {
    let (input, _) = tag("steal").parse(input)?;
    Ok((input, SyncPolicy::Steal))
}

pub(super) fn parse_sync_policy_wait(input: &str) -> IResult<&str, SyncPolicy> {
    let (input, _) = tag("wait").parse(input)?;
    Ok((input, SyncPolicy::Wait))
}

pub(super) fn parse_sync_policy_timeout(input: &str) -> IResult<&str, SyncPolicy> {
    let (input, _) = char('(').parse(input)?;
    let (input, _) = multispace0.parse(input)?;
    let (input, _) = tag("timeout").parse(input)?;
    let (input, _) = multispace0.parse(input)?;
    let (input, _) = char('=').parse(input)?;
    let (input, _) = multispace0.parse(input)?;
    let (input, duration) = parse_policy_duration(input)?;
    let (input, _) = multispace0.parse(input)?;
    let (input, _) = char(',').parse(input)?;
    let (input, _) = multispace0.parse(input)?;
    let (input, _) = tag("fallback").parse(input)?;
    let (input, _) = multispace0.parse(input)?;
    let (input, _) = char('=').parse(input)?;
    let (input, _) = multispace0.parse(input)?;
    let (input, fallback) = alt((parse_fallback_steal, parse_fallback_drop)).parse(input)?;
    let (input, _) = multispace0.parse(input)?;
    let (input, _) = char(')').parse(input)?;
    Ok((input, SyncPolicy::Timeout { duration, fallback }))
}

pub(super) fn parse_fallback_steal(input: &str) -> IResult<&str, Fallback> {
    let (input, _) = tag("steal").parse(input)?;
    Ok((input, Fallback::Steal))
}

pub(super) fn parse_fallback_drop(input: &str) -> IResult<&str, Fallback> {
    let (input, _) = tag("drop").parse(input)?;
    Ok((input, Fallback::Drop))
}

pub(super) fn parse_duration_to_seconds(duration: &str) -> usize {
    if duration.starts_with("PT") && duration.len() > 2 {
        let time_part = &duration[2..];
        if let Some(num_end) = time_part.chars().position(|c| !c.is_digit(10)) {
            if let Ok(num) = time_part[..num_end].parse::<usize>() {
                match time_part.chars().nth(num_end) {
                    Some('S') => num,
                    Some('M') => num * 60,
                    Some('H') => num * 3600,
                    _ => num,
                }
            } else {
                1
            }
        } else {
            1
        }
    } else {
        duration.parse::<usize>().unwrap_or(1)
    }
}

/// A `FROM NAMED WINDOW` clause binding one window over one stream
pub(crate) fn parse_from_named_window_nom(input: &str) -> IResult<&str, WindowClause<'_>> {
    let (input, _) = multispace0.parse(input)?;
    let (input, _) = tag("FROM").parse(input)?;
    let (input, _) = multispace1.parse(input)?;
    let (input, _) = tag("NAMED").parse(input)?;
    let (input, _) = multispace1.parse(input)?;
    let (input, _) = tag("WINDOW").parse(input)?;
    let (input, _) = multispace1.parse(input)?;

    let (input, window_iri) = alt((
        delimited(char('<'), take_while1(|c| c != '>'), char('>')),
        recognize((char(':'), identifier)),
        sparql_variable,
        identifier,
    ))
    .parse(input)?;

    let (input, _) = multispace1.parse(input)?;
    let (input, _) = tag("ON").parse(input)?;
    let (input, _) = multispace1.parse(input)?;

    let (input, stream_iri) = alt((
        delimited(char('<'), take_while1(|c| c != '>'), char('>')),
        sparql_variable,
        recognize((char(':'), identifier)),
        identifier,
    ))
    .parse(input)?;

    let (input, _) = multispace1.parse(input)?;

    let (input, window_spec) = parse_window_spec_nom(input)?;

    let (input, policy) = opt(parse_from_named_window_policy).parse(input)?;

    Ok((
        input,
        WindowClause {
            window_iri,
            stream_iri,
            window_spec,
            policy,
        },
    ))
}

/// `SOME` or `EVERY` in a `RETRIEVE` clause
pub(crate) fn parse_retrieve_mode(input: &str) -> IResult<&str, RetrieveMode> {
    let (input, _) = multispace0.parse(input)?;
    let (input, mode) = alt((
        tag("SOME").map(|_| RetrieveMode::Some),
        tag("EVERY").map(|_| RetrieveMode::Every),
    ))
    .parse(input)?;
    Ok((input, mode))
}

/// `LATENT` or `ACTIVE` in a `RETRIEVE` clause
pub(crate) fn parse_stream_state(input: &str) -> IResult<&str, StreamState> {
    let (input, _) = multispace0.parse(input)?;
    let (input, state) = alt((
        tag("LATENT").map(|_| StreamState::Latent),
        tag("ACTIVE").map(|_| StreamState::Active),
    ))
    .parse(input)?;
    Ok((input, state))
}

/// A `RETRIEVE` clause discovering streams from a catalogue
pub(crate) fn parse_retrieve_clause(input: &str) -> IResult<&str, RetrieveClause<'_>> {
    let (input, _) = multispace0.parse(input)?;
    let (input, _) = tag("RETRIEVE").parse(input)?;
    let (input, _) = multispace1.parse(input)?;

    let (input, mode) = parse_retrieve_mode(input)?;
    let (input, _) = multispace1.parse(input)?;

    let (input, state) = parse_stream_state(input)?;
    let (input, _) = multispace1.parse(input)?;

    let (input, _) = tag("STREAM").parse(input)?;
    let (input, _) = multispace1.parse(input)?;

    let (input, var) = sparql_variable(input)?;
    let (input, _) = multispace1.parse(input)?;

    let (input, _) = tag("FROM").parse(input)?;
    let (input, _) = multispace1.parse(input)?;

    let (input, iri) = sparql_iri_content(input)?;
    let (input, _) = multispace1.parse(input)?;

    let (input, _) = tag("WITH").parse(input)?;
    let (input, graph_pattern) = kolibrie_triples_block(input)?;

    Ok((
        input,
        RetrieveClause {
            mode,
            state,
            variable: var,
            from_iri: iri,
            graph_pattern,
        },
    ))
}

/// A `SELECT` projection, as `(kind, variable, alias)` triples where `kind` is `"VAR"` or an
/// aggregate's uppercase name
pub(super) fn parse_select(input: &str) -> IResult<&str, Vec<SparqlProjectionItem<'_>>> {
    let (mut input, _) = sparql_keyword(input, "SELECT")?;
    if let Ok((remaining, _)) = sparql_keyword(input, "DISTINCT") {
        input = remaining;
    }
    sparql_projection_items(input)
}

/// A `REGISTER` clause declaring a standing query over streams
pub(super) fn parse_register_clause(input: &str) -> IResult<&str, RegisterClause<'_>> {
    let (input, _) = multispace0.parse(input)?;
    let (input, _) = tag("REGISTER").parse(input)?;
    let (input, _) = multispace1.parse(input)?;

    let (input, stream_type) = parse_stream_type_nom(input)?;
    let (input, _) = multispace1.parse(input)?;

    let (input, output_iri) = sparql_iri_content(input)?;
    let (input, _) = multispace1.parse(input)?;

    let (input, _) = tag("AS").parse(input)?;
    let (input, _) = multispace0.parse(input)?;

    let (input, variables) = parse_select(input)?;
    let (input, _) = multispace0.parse(input)?;

    let (input, window_clause) =
        many1(preceded(multispace0, parse_from_named_window_nom)).parse(input)?;
    let (input, _) = multispace0.parse(input)?;

    let (
        input,
        WhereClause {
            patterns,
            filters,
            values: values_clause,
            binds,
            subqueries,
            window_blocks,
            ..
        },
    ) = kolibrie_where_clause(input)?;

    Ok((
        input,
        RegisterClause {
            stream_type,
            output_stream_iri: output_iri,
            query: RSPQLSelectQuery {
                variables,
                window_clause,
                where_clause: (patterns, filters, values_clause, binds, subqueries),
                window_blocks,
            },
        },
    ))
}
