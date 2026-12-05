/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Building a logical plan from a parsed query

use super::algebra::expression::{compile as compile_expression, filter_tree, Prologue};
use super::algebra::translate::Translator;
use super::operators::{LogicalOperator, PhysicalOperator};
use super::types::Condition;
use crate::database::KolibrieDB;
use shared::dataset_index::{GraphTerm, QuadPattern};
use shared::query::{FilterExpression, GroupGraphPattern, SubQuery, ValuesClause};
use shared::terms::{Term, TriplePattern};
use std::collections::HashMap;

/// Extracts a quad pattern from a physical operator if it's a scan operation
pub fn extract_pattern(op: &PhysicalOperator) -> Option<&QuadPattern> {
    match op {
        PhysicalOperator::TableScan { pattern } | PhysicalOperator::IndexScan { pattern } => {
            Some(pattern)
        }
        PhysicalOperator::Filter { input, .. } => extract_pattern(input),
        _ => None,
    }
}

/// Checks if a pattern contains a specific variable
pub fn pattern_contains_variable(pattern: &TriplePattern, var: &str) -> bool {
    matches!(&pattern.0, Term::Variable(v) if v == var)
        || matches!(&pattern.1, Term::Variable(v) if v == var)
        || matches!(&pattern.2, Term::Variable(v) if v == var)
}

/// Estimates the selectivity of an operator for optimization purposes
#[deprecated(
    since = "0.3.0",
    note = "use CostEstimator::estimate_cost; this returns fictional constants"
)]
pub fn estimate_operator_selectivity(op: &LogicalOperator, _database: &KolibrieDB) -> u64 {
    match op {
        LogicalOperator::Unit => 0,
        LogicalOperator::Scan { pattern } => {
            let triple = (
                pattern.subject.clone(),
                pattern.predicate.clone(),
                pattern.object.clone(),
            );
            let bound_count = count_bound_terms(&triple);

            match bound_count {
                3 => 1,
                2 => 2,
                1 => 3,
                0 => 4,
                _ => 5,
            }
        }
        LogicalOperator::Path { .. } => 5,
        LogicalOperator::Union { branches } => branches
            .iter()
            .map(|branch| estimate_operator_selectivity(branch, _database))
            .sum(),
        LogicalOperator::Graph { input, .. } => estimate_operator_selectivity(input, _database),
        LogicalOperator::Selection { predicate, .. } => {
            estimate_operator_selectivity(predicate, _database) + 10
        }
        LogicalOperator::Join { left, right }
        | LogicalOperator::LeftJoin { left, right, .. }
        | LogicalOperator::Minus { left, right }
        | LogicalOperator::ExistsMark {
            input: left,
            pattern: right,
            ..
        } => {
            let left_sel = estimate_operator_selectivity(left, _database);
            let right_sel = estimate_operator_selectivity(right, _database);
            left_sel + right_sel + 5
        }
        LogicalOperator::Projection { predicate, .. } => {
            estimate_operator_selectivity(predicate, _database) + 1
        }
        LogicalOperator::Buffer { .. } => 10000,
        LogicalOperator::Group { input: inner, .. }
        | LogicalOperator::OrderBy { input: inner, .. }
        | LogicalOperator::Distinct { input: inner }
        | LogicalOperator::Slice { input: inner, .. } => {
            estimate_operator_selectivity(inner, _database) + 15
        }
        LogicalOperator::Bind { input, .. } | LogicalOperator::Extend { input, .. } => {
            estimate_operator_selectivity(input, _database) + 2
        }
        LogicalOperator::Values { values, .. } => values.len() as u64,
        LogicalOperator::MLPredict {
            input,
            input_variables,
            ..
        } => {
            let base_selectivity = estimate_operator_selectivity(input, _database);
            let ml_overhead = 50 + (input_variables.len() as u64 * 10);
            base_selectivity + ml_overhead
        }
    }
}

/// Counts the number of bound terms (constants) in a triple pattern
fn count_bound_terms(pattern: &TriplePattern) -> usize {
    let mut count = 0;

    if matches!(&pattern.0, Term::Constant(_)) {
        count += 1;
    }
    if matches!(&pattern.1, Term::Constant(_)) {
        count += 1;
    }
    if matches!(&pattern.2, Term::Constant(_)) {
        count += 1;
    }

    count
}

/// Builds a logical plan from a pattern's parts, as one group: the `VALUES` table, the triples,
/// the `BIND`s, then the `FILTER`s over all of them, as SPARQL scopes a group's filters; then the
/// projection, when `variables` names one
pub fn build_logical_plan<'a>(
    variables: Vec<(&str, &str)>,
    patterns: Vec<(&'a str, &'a str, &'a str)>,
    filters: Vec<FilterExpression<'a>>,
    prefixes: &HashMap<String, String>,
    database: &mut KolibrieDB,
    binds: &[(&'a str, Vec<&'a str>, &'a str)],
    values_clause: Option<&ValuesClause<'a>>,
) -> LogicalOperator {
    let mut parts = Vec::new();
    if let Some(values) = values_clause {
        parts.push(GroupGraphPattern::Values(values.clone()));
    }
    if !patterns.is_empty() {
        parts.push(GroupGraphPattern::Bgp(patterns));
    }
    parts.extend(binds.iter().cloned().map(GroupGraphPattern::Bind));
    parts.extend(filters.into_iter().map(GroupGraphPattern::Filter));
    let plan = Translator::new(prefixes, None, database)
        .pattern(&GroupGraphPattern::Join(parts), &GraphTerm::Default)
        // Only a VALUES term that is not a constant fails here; it matches nothing, as before
        .unwrap_or_else(|_| LogicalOperator::values(Vec::new(), Vec::new()));
    if variables.is_empty() {
        return plan;
    }
    let names = variables.into_iter().map(|(_, v)| v.to_string()).collect();
    LogicalOperator::projection(plan, names)
}

/// Compiles one lexical SPARQL term into Kolibrie's existing execution term
pub fn compile_term(
    term_str: &str,
    prefixes: &HashMap<String, String>,
    database: &mut KolibrieDB,
) -> Term {
    let trimmed = term_str.trim();
    if trimmed.starts_with("<<") && trimmed.ends_with(">>") {
        let inner = trimmed[2..trimmed.len() - 2].trim();
        let (s_str, p_str, o_str) = KolibrieDB::split_quoted_triple_content(inner);
        let s_term = compile_term(&s_str, prefixes, database);
        let p_term = if p_str.trim() == "a" {
            compile_term(
                "<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>",
                prefixes,
                database,
            )
        } else {
            compile_term(&p_str, prefixes, database)
        };
        let o_term = compile_term(&o_str, prefixes, database);

        if let (Term::Constant(s_id), Term::Constant(p_id), Term::Constant(o_id)) =
            (&s_term, &p_term, &o_term)
        {
            let mut qt = database.quoted_triple_store.write().unwrap();
            let qt_id = qt.encode(*s_id, *p_id, *o_id);
            Term::Constant(qt_id)
        } else {
            Term::QuotedTriple(Box::new((s_term, p_term, o_term)))
        }
    } else if trimmed.starts_with('?') || trimmed.starts_with('$') {
        Term::Variable(trimmed.to_string())
    } else {
        let resolved = stored_literal(trimmed, prefixes, database)
            .unwrap_or_else(|| resolve_sparql_lexical_value(trimmed, prefixes, database));
        let mut dict = database.dictionary.write();
        Term::Constant(dict.encode(&resolved))
    }
}

/// A typed, language-tagged, numeric or boolean literal constant spelled as the store keeps it
fn stored_literal(
    term: &str,
    prefixes: &HashMap<String, String>,
    database: &KolibrieDB,
) -> Option<String> {
    use shared::rdf_term::{canonicalise_literal, spell_literal};
    let spelled = if let Some(quote) = term.chars().next().filter(|c| matches!(c, '"' | '\'')) {
        // Neither a language tag nor a datatype IRI holds a quote, so the literal ends at the last
        let close = term.rfind(quote)?;
        let suffix = term[close + 1..].trim();
        let lexical = literal_lexical_value(&term[..=close]);
        if let Some(tag) = suffix.strip_prefix('@') {
            spell_literal(&lexical, None, Some(tag))
        } else if let Some(datatype) = suffix.strip_prefix("^^") {
            let datatype = resolve_sparql_lexical_value(datatype, prefixes, database);
            spell_literal(&lexical, Some(&datatype), None)
        } else {
            return None;
        }
    } else {
        return shared::rdf_term::bare_literal(term);
    };
    Some(canonicalise_literal(&spelled).unwrap_or(spelled))
}

/// Expands one lexical SPARQL constant to its stored form
pub(crate) fn resolve_sparql_lexical_value(
    value: &str,
    prefixes: &HashMap<String, String>,
    database: &KolibrieDB,
) -> String {
    let trimmed = value.trim();
    if trimmed.starts_with('<') && trimmed.ends_with('>') && !trimmed.starts_with("<<") {
        unescape_sparql_iri(&trimmed[1..trimmed.len() - 1])
    } else if trimmed.starts_with(['"', '\'']) {
        literal_lexical_value(trimmed)
    } else if trimmed.starts_with("_:") {
        trimmed.to_string()
    } else {
        let expanded = database.resolve_query_term(trimmed, prefixes);
        unescape_sparql_iri(&expanded)
    }
}

fn unescape_sparql_iri(value: &str) -> String {
    let mut result = String::with_capacity(value.len());
    let mut index = 0usize;
    while index < value.len() {
        let tail = &value[index..];
        let character = tail.chars().next().expect("valid UTF-8 boundary");
        if character != '\\' {
            result.push(character);
            index += character.len_utf8();
            continue;
        }

        let escape = &tail[1..];
        let Some(escaped) = escape.chars().next() else {
            result.push('\\');
            break;
        };
        if matches!(escaped, 'u' | 'U') {
            let digits = if escaped == 'u' { 4 } else { 8 };
            let hexadecimal = &escape[escaped.len_utf8()..];
            if hexadecimal.len() >= digits {
                if let Ok(codepoint) = u32::from_str_radix(&hexadecimal[..digits], 16) {
                    if let Some(decoded) = char::from_u32(codepoint) {
                        result.push(decoded);
                        index += 1 + escaped.len_utf8() + digits;
                        continue;
                    }
                }
            }
        }

        result.push(escaped);
        index += 1 + escaped.len_utf8();
    }
    result
}

/// Returns the lexical content of a quoted literal, honoring escape sequences
fn literal_lexical_value(literal: &str) -> String {
    let Some(quote) = literal
        .chars()
        .next()
        .filter(|quote| matches!(quote, '"' | '\''))
    else {
        return literal.to_string();
    };
    let delimiter_len = if literal.starts_with(&quote.to_string().repeat(3)) {
        3
    } else {
        1
    };
    let delimiter = quote.to_string().repeat(delimiter_len);
    let mut value = String::new();
    let mut index = delimiter_len;
    while index < literal.len() {
        let tail = &literal[index..];
        if tail.starts_with(&delimiter) {
            break;
        }
        let character = tail.chars().next().expect("valid UTF-8 boundary");
        match character {
            '\\' => {
                let escape = &tail[1..];
                let Some(escaped) = escape.chars().next() else {
                    value.push('\\');
                    break;
                };
                match escaped {
                    't' => value.push('\t'),
                    'b' => value.push('\u{8}'),
                    'n' => value.push('\n'),
                    'r' => value.push('\r'),
                    'f' => value.push('\u{C}'),
                    '"' => value.push('"'),
                    '\'' => value.push('\''),
                    '\\' => value.push('\\'),
                    'u' | 'U' => {
                        let digits = if escaped == 'u' { 4 } else { 8 };
                        let hexadecimal = &escape[escaped.len_utf8()..];
                        if hexadecimal.len() >= digits {
                            if let Ok(codepoint) = u32::from_str_radix(&hexadecimal[..digits], 16) {
                                if let Some(decoded) = char::from_u32(codepoint) {
                                    value.push(decoded);
                                    index += 1 + escaped.len_utf8() + digits;
                                    continue;
                                }
                            }
                        }
                        value.push('\\');
                        value.push(escaped);
                    }
                    other => {
                        value.push('\\');
                        value.push(other);
                    }
                }
                index += 1 + escaped.len_utf8();
            }
            other => {
                value.push(other);
                index += other.len_utf8();
            }
        }
    }
    value
}

/// Compiles a lexical triple through the same lowering path SELECT uses
pub fn compile_triple(
    pattern: (&str, &str, &str),
    prefixes: &HashMap<String, String>,
    database: &mut KolibrieDB,
) -> TriplePattern {
    (
        compile_term(pattern.0, prefixes, database),
        if pattern.1.trim() == "a" {
            compile_term(
                "<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>",
                prefixes,
                database,
            )
        } else {
            compile_term(pattern.1, prefixes, database)
        },
        compile_term(pattern.2, prefixes, database),
    )
}

/// Compiles a graph selector using the same prefix and dictionary lowering as a term
pub fn compile_graph_term(
    graph: &str,
    prefixes: &HashMap<String, String>,
    database: &mut KolibrieDB,
) -> Result<GraphTerm, String> {
    match compile_term(graph, prefixes, database) {
        Term::Variable(variable) => Ok(GraphTerm::Variable(variable)),
        Term::Constant(graph) => Ok(GraphTerm::Named(graph)),
        Term::QuotedTriple(_) => Err("a GRAPH name must be an IRI or variable".to_string()),
    }
}

/// Translates a graph pattern into a logical plan, with no base IRI
pub fn build_logical_plan_from_group(
    pattern: &GroupGraphPattern<'_>,
    prefixes: &HashMap<String, String>,
    database: &mut KolibrieDB,
) -> Result<LogicalOperator, String> {
    Translator::new(prefixes, None, database).pattern(pattern, &GraphTerm::Default)
}

/// The instant `NOW()` returns throughout one query, as `xsd:dateTime` text
pub(crate) fn query_instant() -> String {
    shared::expr::numeric::utc_now()
}

/// The SPARQL keyword naming a graph-pattern form, for error messages
pub(crate) fn pattern_feature_name(pattern: &GroupGraphPattern<'_>) -> &'static str {
    match pattern {
        GroupGraphPattern::Unit | GroupGraphPattern::Join(_) => "a group graph pattern",
        GroupGraphPattern::Bgp(_) => "a basic graph pattern",
        GroupGraphPattern::Union(_) => "UNION",
        GroupGraphPattern::Graph { .. } => "GRAPH",
        GroupGraphPattern::Filter(_) => "FILTER",
        GroupGraphPattern::Bind(_) | GroupGraphPattern::BindExpression { .. } => {
            "BIND of a general expression"
        }
        GroupGraphPattern::Values(_) => "VALUES",
        GroupGraphPattern::SubQuery(_) => "a sub-select",
        GroupGraphPattern::Optional(_) => "OPTIONAL",
        GroupGraphPattern::Minus(_) => "MINUS",
        GroupGraphPattern::Service { .. } => "SERVICE",
        GroupGraphPattern::Path(_) => "a property path",
    }
}

pub(crate) fn append_join(left: LogicalOperator, right: LogicalOperator) -> LogicalOperator {
    if matches!(left, LogicalOperator::Unit) {
        right
    } else if matches!(right, LogicalOperator::Unit) {
        left
    } else {
        LogicalOperator::join(left, right)
    }
}

/// Translates a sub-select into a logical plan, with no base IRI
pub fn build_logical_plan_from_subquery(
    subquery: &SubQuery,
    prefixes: &HashMap<String, String>,
    database: &mut KolibrieDB,
) -> Result<LogicalOperator, String> {
    Translator::new(prefixes, None, database).select(&subquery.query, &GraphTerm::Default)
}

/// Resolves a URI with prefixes
#[cfg(test)]
fn resolve_with_prefixes(uri: &str, prefixes: &HashMap<String, String>) -> String {
    if let Some(colon_pos) = uri.find(':') {
        let (prefix, suffix) = uri.split_at(colon_pos);
        if let Some(base_uri) = prefixes.get(prefix) {
            format!("{}{}", base_uri, &suffix[1..])
        } else {
            uri.to_string()
        }
    } else {
        uri.to_string()
    }
}

/// A SPARQL group's `FILTER`, evaluated by the shared evaluator; a filter it cannot compile yet
/// (`EXISTS`) keeps the older condition, which `check_supported` refuses before execution
pub(crate) fn group_filter_condition(
    filter: &FilterExpression<'_>,
    prefixes: &HashMap<String, String>,
    now: &str,
    database: &KolibrieDB,
) -> Condition {
    match row_expression_of_filter(filter, prefixes, now) {
        Ok(expression) => Condition {
            expression: shared::condition::ConditionExpression::Sparql(Box::new(expression)),
        },
        Err(_) => convert_filter_to_condition(filter, prefixes, database),
    }
}

/// A filter compiled for row evaluation, or why it cannot be
pub(crate) fn row_expression_of_filter(
    filter: &FilterExpression<'_>,
    prefixes: &HashMap<String, String>,
    now: &str,
) -> Result<shared::expr::RowExpression, String> {
    let tree = filter_tree(filter).map_err(|e| e.to_string())?;
    row_expression(&tree, prefixes, now)
}

/// An expression compiled for row evaluation: no `EXISTS` and no aggregate, which the engine
/// does not yet evaluate inside expressions
pub(crate) fn row_expression(
    tree: &shared::query::Expression<'_>,
    prefixes: &HashMap<String, String>,
    now: &str,
) -> Result<shared::expr::RowExpression, String> {
    let prologue = Prologue {
        prefixes,
        base: None,
    };
    let compiled = compile_expression(tree, prologue, 0).map_err(|e| e.to_string())?;
    if !compiled.patterns.is_empty() {
        return Err("EXISTS is parsed but not yet executed".to_string());
    }
    if !compiled.aggregates.is_empty() {
        return Err("an aggregate is allowed only in a projection, HAVING or ORDER BY".to_string());
    }
    Ok(shared::expr::RowExpression::new(
        compiled.expr,
        None,
        now.to_string(),
    ))
}

/// Converts a FilterExpression to a Condition
pub(crate) fn convert_filter_to_condition(
    filter: &FilterExpression,
    prefixes: &HashMap<String, String>,
    database: &KolibrieDB,
) -> Condition {
    super::types::condition_from_filter_with_resolver(filter, |value| {
        resolve_sparql_lexical_value(value, prefixes, database)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use shared::terms::Term;

    #[test]
    fn test_pattern_contains_variable() {
        let pattern = (
            Term::Variable("s".to_string()),
            Term::Constant(1),
            Term::Variable("o".to_string()),
        );

        assert!(pattern_contains_variable(&pattern, "s"));
        assert!(pattern_contains_variable(&pattern, "o"));
        assert!(!pattern_contains_variable(&pattern, "p"));
    }

    #[test]
    fn test_count_bound_terms() {
        let pattern1 = (
            Term::Variable("s".to_string()),
            Term::Variable("p".to_string()),
            Term::Variable("o".to_string()),
        );
        assert_eq!(count_bound_terms(&pattern1), 0);

        let pattern2 = (
            Term::Constant(1),
            Term::Variable("p".to_string()),
            Term::Constant(2),
        );
        assert_eq!(count_bound_terms(&pattern2), 2);

        let pattern3 = (Term::Constant(1), Term::Constant(2), Term::Constant(3));
        assert_eq!(count_bound_terms(&pattern3), 3);
    }

    #[test]
    fn test_resolve_with_prefixes() {
        let mut prefixes = HashMap::new();
        prefixes.insert("ex".to_string(), "http://example.org/".to_string());

        let resolved = resolve_with_prefixes("ex:test", &prefixes);
        assert_eq!(resolved, "http://example.org/test");

        let unresolved = resolve_with_prefixes("http://other.org/test", &prefixes);
        assert_eq!(unresolved, "http://other.org/test");
    }

    #[test]
    fn graph_scope_is_lowered_onto_child_scans() {
        let mut database = KolibrieDB::new();
        let prefixes = HashMap::new();
        let pattern = GroupGraphPattern::Graph {
            name: "?g",
            pattern: Box::new(GroupGraphPattern::Bgp(vec![("?s", "?p", "?o")])),
        };

        let plan = build_logical_plan_from_group(&pattern, &prefixes, &mut database).unwrap();

        let LogicalOperator::Graph { input, graph } = plan else {
            panic!("expected GRAPH logical operator");
        };
        assert_eq!(graph, GraphTerm::Variable("?g".to_string()));
        let LogicalOperator::Scan { pattern } = *input else {
            panic!("expected graph-scoped scan");
        };
        assert_eq!(
            pattern.graph,
            GraphTerm::Variable("?g".to_string()),
            "the optimizer must see the same graph scope as execution"
        );
    }

    #[test]
    fn nested_graph_scope_overrides_the_outer_scan_scope() {
        let mut database = KolibrieDB::new();
        let prefixes = HashMap::new();
        let pattern = GroupGraphPattern::Graph {
            name: "?outer",
            pattern: Box::new(GroupGraphPattern::Graph {
                name: "<http://example.com/inner>",
                pattern: Box::new(GroupGraphPattern::Bgp(vec![("?s", "?p", "?o")])),
            }),
        };

        let plan = build_logical_plan_from_group(&pattern, &prefixes, &mut database).unwrap();

        let LogicalOperator::Graph {
            input: outer_input, ..
        } = plan
        else {
            panic!("expected outer GRAPH");
        };
        let LogicalOperator::Graph {
            input: inner_input,
            graph: GraphTerm::Named(inner_graph),
        } = *outer_input
        else {
            panic!("expected nested fixed GRAPH");
        };
        let LogicalOperator::Scan { pattern } = *inner_input else {
            panic!("expected nested graph scan");
        };
        assert_eq!(pattern.graph, GraphTerm::Named(inner_graph));
    }
}
