/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! SPARQL 1.1 Update: every operation and `;`-separated requests

use super::checks::{sparql_check_blank_labels, sparql_check_update_labels, SparqlBlankScope};
use super::lexer::{
    sparql_error, sparql_failure, sparql_keyword, sparql_skip_ws, sparql_starts_keyword,
};
use super::patterns::{
    parse_group_graph_pattern, sparql_quad_block, sparql_quads_first_blank_node,
    sparql_quads_first_variable, sparql_quads_to_group,
};
use super::query_forms::sparql_prologue;
use super::terms::sparql_iri_or_prefixed;
use nom::IResult;
use shared::query::*;
use std::collections::HashMap;

pub(super) const SPARQL_UPDATE_KEYWORDS: &[&str] = &[
    "INSERT", "DELETE", "LOAD", "CLEAR", "DROP", "CREATE", "ADD", "MOVE", "COPY", "WITH",
];

pub(super) fn sparql_starts_update(input: &str) -> bool {
    SPARQL_UPDATE_KEYWORDS
        .iter()
        .any(|keyword| sparql_starts_keyword(input, keyword))
}

pub(super) fn sparql_silent(input: &str) -> (&str, bool) {
    match sparql_keyword(input, "SILENT") {
        Ok((remaining, _)) => (remaining, true),
        Err(_) => (input, false),
    }
}

/// `GRAPH iri`
pub(super) fn sparql_graph_ref(input: &str) -> IResult<&str, &str> {
    let (input, _) = sparql_keyword(input, "GRAPH")?;
    sparql_iri_or_prefixed(input)
}

/// `GraphRefAll`: `GRAPH iri`, `DEFAULT`, `NAMED` or `ALL`
pub(super) fn sparql_graph_ref_all(input: &str) -> IResult<&str, GraphTarget<'_>> {
    if let Ok((remaining, _)) = sparql_keyword(input, "DEFAULT") {
        return Ok((remaining, GraphTarget::Default));
    }
    if let Ok((remaining, _)) = sparql_keyword(input, "NAMED") {
        return Ok((remaining, GraphTarget::Named));
    }
    if let Ok((remaining, _)) = sparql_keyword(input, "ALL") {
        return Ok((remaining, GraphTarget::All));
    }
    sparql_graph_ref(input).map(|(remaining, graph)| (remaining, GraphTarget::Graph(graph)))
}

/// `GraphOrDefault`: `DEFAULT` or `GRAPH? iri`
pub(super) fn sparql_graph_or_default(input: &str) -> IResult<&str, GraphTarget<'_>> {
    if let Ok((remaining, _)) = sparql_keyword(input, "DEFAULT") {
        return Ok((remaining, GraphTarget::Default));
    }
    let input = match sparql_keyword(input, "GRAPH") {
        Ok((remaining, _)) => remaining,
        Err(_) => input,
    };
    sparql_iri_or_prefixed(input).map(|(remaining, graph)| (remaining, GraphTarget::Graph(graph)))
}

/// `INSERT { ... }`, `DELETE { ... }` templates, `USING` clauses and the `WHERE` pattern
pub(super) fn sparql_modify<'a>(
    input: &'a str,
    with: Option<&'a str>,
    allow_data_aliases: bool,
) -> IResult<&'a str, UpdateOperation<'a>> {
    let mut input = input;
    let mut delete = None;
    let mut insert = None;
    if let Ok((after_delete, _)) = sparql_keyword(input, "DELETE") {
        let (remaining, template) = sparql_quad_block(after_delete)?;
        if let Some(offending) = sparql_quads_first_blank_node(&template) {
            return sparql_failure(offending);
        }
        if allow_data_aliases && with.is_none() && sparql_skip_ws(remaining).is_empty() {
            if let Some(offending) = sparql_quads_first_variable(&template) {
                return sparql_failure(offending);
            }
            return Ok((
                remaining,
                UpdateOperation::DeleteData(DeleteClause { quads: template }),
            ));
        }
        delete = Some(DeleteClause { quads: template });
        input = remaining;
    }
    if let Ok((after_insert, _)) = sparql_keyword(input, "INSERT") {
        let (remaining, template) = sparql_quad_block(after_insert)?;
        if allow_data_aliases
            && with.is_none()
            && delete.is_none()
            && sparql_skip_ws(remaining).is_empty()
        {
            if let Some(offending) = sparql_quads_first_variable(&template) {
                return sparql_failure(offending);
            }
            return Ok((
                remaining,
                UpdateOperation::InsertData(InsertClause { quads: template }),
            ));
        }
        insert = Some(InsertClause { quads: template });
        input = remaining;
    }
    if delete.is_none() && insert.is_none() {
        return sparql_error(input, nom::error::ErrorKind::Tag);
    }

    let mut using = Vec::new();
    let mut using_named = Vec::new();
    while let Ok((after_using, _)) = sparql_keyword(input, "USING") {
        if let Ok((after_named, _)) = sparql_keyword(after_using, "NAMED") {
            let (remaining, graph) = sparql_iri_or_prefixed(after_named)?;
            using_named.push(graph);
            input = remaining;
        } else {
            let (remaining, graph) = sparql_iri_or_prefixed(after_using)?;
            using.push(graph);
            input = remaining;
        }
    }

    let (after_where, _) = sparql_keyword(input, "WHERE")?;
    let (remaining, where_pattern) = parse_group_graph_pattern(after_where)?;
    sparql_check_blank_labels(&where_pattern, &mut SparqlBlankScope::default())?;
    if with.is_some() || !using.is_empty() || !using_named.is_empty() {
        return Ok((
            remaining,
            UpdateOperation::Modify {
                with,
                using,
                using_named,
                delete,
                insert,
                where_pattern,
            },
        ));
    }
    let operation = match (delete, insert) {
        (Some(delete), Some(insert)) => UpdateOperation::DeleteInsertWhere {
            delete,
            insert,
            where_pattern,
        },
        (Some(delete), None) => UpdateOperation::DeleteWhere {
            delete,
            where_pattern,
        },
        (None, Some(insert)) => UpdateOperation::InsertWhere {
            insert,
            where_pattern,
        },
        (None, None) => unreachable!("checked above"),
    };
    Ok((remaining, operation))
}

/// `Update1`: one update operation
pub(super) fn sparql_update_core(
    input: &str,
    allow_data_aliases: bool,
) -> IResult<&str, UpdateOperation<'_>> {
    if let Ok((after, _)) = sparql_keyword(input, "LOAD") {
        let (after, silent) = sparql_silent(after);
        let (mut remaining, source) = sparql_iri_or_prefixed(after)?;
        let mut into = None;
        if let Ok((after_into, _)) = sparql_keyword(remaining, "INTO") {
            let (after_graph, graph) = sparql_graph_ref(after_into)?;
            into = Some(graph);
            remaining = after_graph;
        }
        return Ok((
            remaining,
            UpdateOperation::Load {
                silent,
                source,
                into,
            },
        ));
    }
    for keyword in ["CLEAR", "DROP"] {
        if let Ok((after, _)) = sparql_keyword(input, keyword) {
            let (after, silent) = sparql_silent(after);
            let (remaining, target) = sparql_graph_ref_all(after)?;
            let operation = if keyword == "CLEAR" {
                UpdateOperation::Clear { silent, target }
            } else {
                UpdateOperation::Drop { silent, target }
            };
            return Ok((remaining, operation));
        }
    }
    if let Ok((after, _)) = sparql_keyword(input, "CREATE") {
        let (after, silent) = sparql_silent(after);
        let (remaining, graph) = sparql_graph_ref(after)?;
        return Ok((remaining, UpdateOperation::Create { silent, graph }));
    }
    for keyword in ["ADD", "MOVE", "COPY"] {
        if let Ok((after, _)) = sparql_keyword(input, keyword) {
            let (after, silent) = sparql_silent(after);
            let (after_from, from) = sparql_graph_or_default(after)?;
            let (after_to, _) = sparql_keyword(after_from, "TO")?;
            let (remaining, to) = sparql_graph_or_default(after_to)?;
            let operation = match keyword {
                "ADD" => UpdateOperation::Add { silent, from, to },
                "MOVE" => UpdateOperation::Move { silent, from, to },
                _ => UpdateOperation::Copy { silent, from, to },
            };
            return Ok((remaining, operation));
        }
    }
    if let Ok((after_with, _)) = sparql_keyword(input, "WITH") {
        let (after_graph, graph) = sparql_iri_or_prefixed(after_with)?;
        return sparql_modify(after_graph, Some(graph), allow_data_aliases);
    }
    if let Ok((after_insert, _)) = sparql_keyword(input, "INSERT") {
        if let Ok((after_data, _)) = sparql_keyword(after_insert, "DATA") {
            let (remaining, quads) = sparql_quad_block(after_data)?;
            if let Some(offending) = sparql_quads_first_variable(&quads) {
                return sparql_failure(offending);
            }
            return Ok((
                remaining,
                UpdateOperation::InsertData(InsertClause { quads }),
            ));
        }
        return sparql_modify(input, None, allow_data_aliases);
    }
    let (after_delete, _) = sparql_keyword(input, "DELETE")?;
    if let Ok((after_data, _)) = sparql_keyword(after_delete, "DATA") {
        let (remaining, quads) = sparql_quad_block(after_data)?;
        if let Some(offending) =
            sparql_quads_first_variable(&quads).or_else(|| sparql_quads_first_blank_node(&quads))
        {
            return sparql_failure(offending);
        }
        return Ok((
            remaining,
            UpdateOperation::DeleteData(DeleteClause { quads }),
        ));
    }
    if let Ok((after_where, _)) = sparql_keyword(after_delete, "WHERE") {
        let (remaining, template) = sparql_quad_block(after_where)?;
        if let Some(offending) = sparql_quads_first_blank_node(&template) {
            return sparql_failure(offending);
        }
        let where_pattern = sparql_quads_to_group(&template);
        return Ok((
            remaining,
            UpdateOperation::DeleteWhereShorthand {
                delete: DeleteClause { quads: template },
                where_pattern,
            },
        ));
    }
    sparql_modify(input, None, allow_data_aliases)
}

/// `Update`: operations separated by `;`, each optionally preceded by a prologue
pub(super) fn sparql_update_request<'a>(
    input: &'a str,
    allow_data_aliases: bool,
    prefixes: &mut HashMap<String, String>,
    base: &mut Option<&'a str>,
) -> IResult<&'a str, Vec<UpdateOperation<'a>>> {
    let mut operations = Vec::new();
    let mut input = input;
    loop {
        let (remaining, ()) = sparql_prologue(input, prefixes, base)?;
        input = sparql_skip_ws(remaining);
        if input.is_empty() {
            break;
        }
        let (remaining, operation) = sparql_update_core(input, allow_data_aliases)?;
        operations.push(operation);
        input = remaining;
        match sparql_skip_ws(input).strip_prefix(';') {
            Some(after_separator) => input = after_separator,
            None => break,
        }
    }
    sparql_check_update_labels(&operations)?;
    Ok((input, operations))
}

pub(super) fn sparql_update_operation(
    mut operations: Vec<UpdateOperation<'_>>,
) -> SparqlOperation<'_> {
    if operations.len() == 1 {
        SparqlOperation::Update(operations.pop().expect("one operation"))
    } else {
        SparqlOperation::UpdateSequence(operations)
    }
}
