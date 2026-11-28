/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Cross-window rules as written, with quoted graphs naming their window, lowered to the
//! window-annotated predicates SDS+ reasoning runs on

use super::CROSS_WINDOW_STATIC_IRI;
use crate::parser::{convert_triple_pattern, parse_combined_query, rule_filter_condition};
use datalog::cross_window_sds::annotate_predicate;
use n3::syntax::{Node, Statement, LOG_IMPLIES};
use shared::query::{FilterExpression, GroupGraphPattern, LexicalTriplePattern, WindowBlock};
use shared::rdf_term::spell_literal;
use shared::rule::{check_rule_safety, Rule};
use shared::term_encoder::SharedTerms;
use shared::terms::{Term, TriplePattern};
use std::collections::HashMap;

/// The predicate tying a quoted graph to the window its triples are in
pub(crate) const WINDOW_PREDICATE: &str = "urn:kolibrie:window";

/// What a window name with the empty prefix resolves to when the query does not declare `:`
const UNDECLARED_DEFAULT_PREFIX: &str = "urn:kolibrie:window-name:";

const N3_BUILTIN_NAMESPACE: &str = "http://www.w3.org/2000/10/swap/";

/// The windows of a query that rules can name, by the IRI each name resolves to
#[derive(Debug, Clone)]
pub(crate) struct RuleWindows {
    by_iri: HashMap<String, String>,
    names: Vec<String>,
    prefixes: HashMap<String, String>,
}

impl RuleWindows {
    /// The windows named `names` in a query declaring `prefixes`
    pub(crate) fn new(names: Vec<String>, prefixes: HashMap<String, String>) -> Self {
        let by_iri = names
            .iter()
            .map(|name| (resolve_name(name, &prefixes), name.clone()))
            .collect();
        Self {
            by_iri,
            names,
            prefixes,
        }
    }

    /// The windows of an RSP-QL query, or none when it does not parse
    pub(crate) fn of_query(query: &str) -> Self {
        let Ok((_, parsed)) = parse_combined_query(query) else {
            return Self::new(Vec::new(), HashMap::new());
        };
        let names = parsed
            .register_clause
            .iter()
            .flat_map(|register| &register.query.window_clause)
            .map(|window| window.window_iri.to_string())
            .collect();
        Self::new(names, parsed.prefixes)
    }

    /// The query's name for the window `iri` resolves to
    fn window(&self, iri: &str) -> Result<&str, String> {
        self.by_iri.get(iri).map(String::as_str).ok_or_else(|| {
            format!(
                "<{iri}> names no window of the query, whose windows are {}; a rule names a \
                 window as the query does, with the query's prefixes",
                self.names.join(", ")
            )
        })
    }

    /// The query's prefixes as N3 declarations, so rules resolve names as the query does
    fn n3_preamble(&self) -> String {
        let mut preamble = String::new();
        if !self.prefixes.contains_key("") {
            preamble.push_str(&format!("@prefix : <{UNDECLARED_DEFAULT_PREFIX}> .\n"));
        }
        for (prefix, iri) in &self.prefixes {
            preamble.push_str(&format!("@prefix {prefix}: <{iri}> .\n"));
        }
        preamble
    }

    /// Rejects a predicate written in the removed `<WINDOW_IRIpredicate>` form
    fn reject_run_together(&self, predicate: &str) -> Result<(), String> {
        let run_together = predicate.starts_with(CROSS_WINDOW_STATIC_IRI)
            || self.names.iter().any(|name| {
                predicate
                    .strip_prefix(name.as_str())
                    .is_some_and(|rest| rest.contains(':'))
            });
        if run_together {
            return Err(format!(
                "<{predicate}> joins a window name and a predicate, which is no longer read; \
                 write {{ ?s <predicate> ?o }} <{WINDOW_PREDICATE}> :window for a window, \
                 and a plain triple for static data"
            ));
        }
        Ok(())
    }
}

/// A window name as the query wrote it, resolved against its prefixes
fn resolve_name(name: &str, prefixes: &HashMap<String, String>) -> String {
    if let Some((prefix, local)) = name.split_once(':') {
        if let Some(iri) = prefixes.get(prefix) {
            return format!("{iri}{local}");
        }
        if prefix.is_empty() {
            return format!("{UNDECLARED_DEFAULT_PREFIX}{local}");
        }
    }
    name.to_string()
}

/// Parses N3 `text` after the query's prefixes, accepting a last rule without its closing `.`
fn parse_n3(text: &str, windows: &RuleWindows) -> Result<Vec<Statement>, String> {
    let document = format!("{}{text}", windows.n3_preamble());
    n3::parse_document(&document, None)
        .or_else(|error| n3::parse_document(&format!("{document} ."), None).map_err(|_| error))
        .map(|document| document.statements)
        .map_err(|error| format!("cross-window N3 rules: {error}"))
}

fn is_window_statement(statement: &Statement) -> bool {
    statement.predicate == Node::Iri(WINDOW_PREDICATE.to_string())
}

fn rule_graphs(statement: &Statement) -> Option<(&[Statement], &[Statement])> {
    match (&statement.subject, &statement.predicate, &statement.object) {
        (Node::Formula(body), Node::Iri(iri), Node::Formula(head)) if iri == LOG_IMPLIES => {
            Some((body, head))
        }
        _ => None,
    }
}

/// Whether N3 `text` holds a rule with a quoted graph naming a window; an error when it uses the
/// removed run-together predicates
pub(crate) fn n3_reads_windows(text: &str, windows: &RuleWindows) -> Result<bool, String> {
    if text.trim().is_empty() {
        return Ok(false);
    }
    let Ok(statements) = parse_n3(text, windows) else {
        return Ok(false);
    };
    let mut reads_windows = false;
    for (body, head) in statements.iter().filter_map(rule_graphs) {
        for statement in body.iter().chain(head) {
            if let Node::Iri(predicate) = &statement.predicate {
                windows.reject_run_together(predicate)?;
            }
            reads_windows |= is_window_statement(statement);
        }
    }
    Ok(reads_windows)
}

/// Lowers N3 cross-window rules: triples in a graph `{ … } <urn:kolibrie:window> :w` are in
/// window `:w`, and any other triple is static data, or a fact derived for other rules only
pub(crate) fn lower_n3_rules(
    text: &str,
    windows: &RuleWindows,
    dict: &SharedTerms,
) -> Result<Vec<Rule>, String> {
    let mut rules = Vec::new();
    for statement in parse_n3(text, windows)? {
        let (body, head) = rule_graphs(&statement).ok_or_else(|| {
            "cross-window N3 rules hold only { … } => { … } rules, not facts".to_string()
        })?;
        let rule = Rule {
            premise: lower_graph(body, windows, dict)?,
            negative_premise: Vec::new(),
            filters: Vec::new(),
            conclusion: lower_graph(head, windows, dict)?,
        };
        check_rule_safety(&rule).map_err(|error| format!("cross-window rule: {error}"))?;
        rules.push(rule);
    }
    if rules.is_empty() {
        return Err("cross-window N3 rules hold no rule".to_string());
    }
    Ok(rules)
}

fn lower_graph(
    statements: &[Statement],
    windows: &RuleWindows,
    dict: &SharedTerms,
) -> Result<Vec<TriplePattern>, String> {
    let mut patterns = Vec::new();
    for statement in statements {
        if !is_window_statement(statement) {
            patterns.push(lower_triple(
                statement,
                CROSS_WINDOW_STATIC_IRI,
                windows,
                dict,
            )?);
            continue;
        }
        let (Node::Formula(inner), Node::Iri(window)) = (&statement.subject, &statement.object)
        else {
            return Err(format!(
                "<{WINDOW_PREDICATE}> takes a quoted graph and a window name, as in \
                 {{ ?s <predicate> ?o }} <{WINDOW_PREDICATE}> :window"
            ));
        };
        let window = windows.window(window)?;
        for triple in inner {
            if is_window_statement(triple) {
                return Err(format!(
                    "a window's graph cannot hold another <{WINDOW_PREDICATE}> graph"
                ));
            }
            patterns.push(lower_triple(triple, window, windows, dict)?);
        }
    }
    Ok(patterns)
}

fn lower_triple(
    statement: &Statement,
    component: &str,
    windows: &RuleWindows,
    dict: &SharedTerms,
) -> Result<TriplePattern, String> {
    let Node::Iri(predicate) = &statement.predicate else {
        return Err(format!(
            "a cross-window rule's predicate must be an IRI, not {:?}",
            statement.predicate
        ));
    };
    windows.reject_run_together(predicate)?;
    if predicate.starts_with(N3_BUILTIN_NAMESPACE) {
        return Err(format!(
            "<{predicate}> is an N3 built-in, which cross-window rules do not evaluate"
        ));
    }
    Ok((
        lower_term(&statement.subject, dict)?,
        Term::Constant(dict.encode(&annotate_predicate(component, predicate))),
        lower_term(&statement.object, dict)?,
    ))
}

fn lower_term(node: &Node, dict: &SharedTerms) -> Result<Term, String> {
    match node {
        Node::Var(name) => Ok(Term::Variable(name.clone())),
        Node::Iri(iri) => Ok(Term::Constant(dict.encode(iri))),
        Node::Literal {
            lexical,
            datatype,
            language,
        } => Ok(Term::Constant(dict.encode(&spell_literal(
            lexical,
            datatype.as_deref(),
            language.as_deref(),
        )))),
        other => Err(format!(
            "cross-window rules take variables, IRIs and literals, not {other:?}"
        )),
    }
}

/// Whether SPARQL `rule` has a `WINDOW` block in its `WHERE` or its `CONSTRUCT`
pub(crate) fn sparql_reads_windows(rule: &str) -> bool {
    let Ok((_, query)) = parse_combined_query(rule) else {
        return false;
    };
    let Ok(Some(rule)) = query.single_rule() else {
        return false;
    };
    !rule.window_blocks.is_empty() || !rule.conclusion_window_blocks.is_empty()
}

/// Lowers a SPARQL cross-window rule: triples in a `WINDOW :w { … }` block are in window `:w`,
/// and any other triple is static data, or a fact derived for other rules only
pub(crate) fn lower_sparql_rule(
    text: &str,
    windows: &RuleWindows,
    dict: &SharedTerms,
) -> Result<Rule, String> {
    let (_, query) =
        parse_combined_query(text).map_err(|error| format!("cross-window SPARQL rule: {error}"))?;
    let rule = query
        .single_rule()?
        .ok_or_else(|| "cross-window SPARQL rule: no RULE found".to_string())?;
    let (patterns, filters, values, binds, subqueries) = &rule.body;
    if !rule.negated_body.is_empty()
        || values.is_some()
        || !binds.is_empty()
        || !subqueries.is_empty()
        || rule.ml_predict.is_some()
        || rule.prob_annotation.is_some()
        || !rule.window_clause.is_empty()
    {
        return Err(
            "cross-window SPARQL rules take triples, FILTERs and WINDOW blocks, \
                    not NOT, VALUES, BIND, subqueries, ML.PREDICT, PROB or FROM NAMED WINDOW"
                .to_string(),
        );
    }
    let mut prefixes = windows.prefixes.clone();
    prefixes.extend(query.prefixes.clone());

    let mut premise = Vec::new();
    let mut conditions: Vec<&FilterExpression> = filters.iter().collect();
    for triple in patterns {
        premise.push(lower_sparql_triple(
            *triple,
            CROSS_WINDOW_STATIC_IRI,
            &prefixes,
            dict,
        )?);
    }
    for block in &rule.window_blocks {
        let window = windows.window(&resolve_name(block.window_name, &prefixes))?;
        let mut triples = Vec::new();
        flatten_window_block(&block.pattern, &mut triples, &mut conditions)?;
        for triple in triples {
            premise.push(lower_sparql_triple(triple, window, &prefixes, dict)?);
        }
    }

    let mut conclusion = Vec::new();
    for triple in &rule.conclusion {
        conclusion.push(lower_sparql_triple(
            *triple,
            CROSS_WINDOW_STATIC_IRI,
            &prefixes,
            dict,
        )?);
    }
    for block in &rule.conclusion_window_blocks {
        conclusion.extend(lower_conclusion_block(block, windows, &prefixes, dict)?);
    }

    let rule = Rule {
        premise,
        negative_premise: Vec::new(),
        filters: conditions
            .into_iter()
            .map(|filter| rule_filter_condition(filter, &prefixes))
            .collect(),
        conclusion,
    };
    check_rule_safety(&rule).map_err(|error| format!("cross-window rule: {error}"))?;
    Ok(rule)
}

fn lower_conclusion_block(
    block: &WindowBlock<'_>,
    windows: &RuleWindows,
    prefixes: &HashMap<String, String>,
    dict: &SharedTerms,
) -> Result<Vec<TriplePattern>, String> {
    let window = windows.window(&resolve_name(block.window_name, prefixes))?;
    let mut triples = Vec::new();
    let mut conditions = Vec::new();
    flatten_window_block(&block.pattern, &mut triples, &mut conditions)?;
    if !conditions.is_empty() {
        return Err("a CONSTRUCT WINDOW block takes triples only".to_string());
    }
    triples
        .into_iter()
        .map(|triple| lower_sparql_triple(triple, window, prefixes, dict))
        .collect()
}

/// The triples and FILTERs of a rule's `WINDOW` block, which may hold nothing else
fn flatten_window_block<'q, 'a>(
    pattern: &'q GroupGraphPattern<'a>,
    triples: &mut Vec<LexicalTriplePattern<'a>>,
    conditions: &mut Vec<&'q FilterExpression<'a>>,
) -> Result<(), String> {
    match pattern {
        GroupGraphPattern::Unit => {}
        GroupGraphPattern::Bgp(patterns) => triples.extend(patterns.iter().copied()),
        GroupGraphPattern::Join(parts) => {
            for part in parts {
                flatten_window_block(part, triples, conditions)?;
            }
        }
        GroupGraphPattern::Filter(filter) => conditions.push(filter),
        _ => {
            return Err(
                "a rule's WINDOW block takes triples and FILTERs, not UNION, GRAPH, BIND, \
                 VALUES or subqueries"
                    .to_string(),
            )
        }
    }
    Ok(())
}

fn lower_sparql_triple(
    triple: LexicalTriplePattern<'_>,
    component: &str,
    prefixes: &HashMap<String, String>,
    dict: &SharedTerms,
) -> Result<TriplePattern, String> {
    let mut terms = dict.write();
    let (subject, predicate, object) = convert_triple_pattern(triple, &mut terms, prefixes);
    let Term::Constant(id) = predicate else {
        return Err(format!(
            "a cross-window rule's predicate must be an IRI, not {}",
            triple.1
        ));
    };
    let iri = terms.decode(id).unwrap_or_default().to_string();
    let annotated = terms.encode(&annotate_predicate(component, &iri));
    Ok((subject, Term::Constant(annotated), object))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn windows() -> RuleWindows {
        RuleWindows::new(vec![":w1".to_string(), ":w2".to_string()], HashMap::new())
    }

    fn predicate(dict: &SharedTerms, term: &Term) -> String {
        let Term::Constant(id) = term else {
            panic!("{term:?} is not a constant")
        };
        dict.decode(*id).unwrap()
    }

    #[test]
    fn quoted_graphs_name_windows_and_plain_triples_are_static() {
        let dict = SharedTerms::new();
        let rules = lower_n3_rules(
            "{ { ?x <http://ex/p> ?y } <urn:kolibrie:window> :w1 .
               { ?y <http://ex/p> ?z } <urn:kolibrie:window> :w2 .
               ?z <http://ex/in> \"room\" }
             => { { ?x <http://ex/p> ?z } <urn:kolibrie:window> :w1 }",
            &windows(),
            &dict,
        )
        .unwrap();
        let premise: Vec<String> = rules[0]
            .premise
            .iter()
            .map(|(_, p, _)| predicate(&dict, p))
            .collect();
        assert_eq!(
            premise,
            [
                ":w1http://ex/p",
                ":w2http://ex/p",
                "urn:kolibrie:static:http://ex/in"
            ]
        );
        assert_eq!(
            predicate(&dict, &rules[0].conclusion[0].1),
            ":w1http://ex/p"
        );
    }

    #[test]
    fn window_names_resolve_with_the_querys_prefixes() {
        let prefixes = HashMap::from([("ex".to_string(), "http://ex/".to_string())]);
        let windows = RuleWindows::new(vec!["ex:w1".to_string()], prefixes);
        let dict = SharedTerms::new();
        let rules = lower_n3_rules(
            "{ { ?x ex:p ?y } <urn:kolibrie:window> <http://ex/w1> }
             => { { ?y ex:q ?x } <urn:kolibrie:window> ex:w1 }",
            &windows,
            &dict,
        )
        .unwrap();
        assert_eq!(predicate(&dict, &rules[0].premise[0].1), "ex:w1http://ex/p");
    }

    #[test]
    fn an_unknown_window_is_an_error() {
        let error = lower_n3_rules(
            "{ { ?x <http://ex/p> ?y } <urn:kolibrie:window> :w9 } => { ?x <http://ex/q> ?y }",
            &windows(),
            &SharedTerms::new(),
        )
        .unwrap_err();
        assert!(error.contains(":w1, :w2"), "{error}");
    }

    #[test]
    fn a_rule_document_can_redeclare_a_query_prefix() {
        let error = lower_n3_rules(
            "@prefix : <http://ex/> .
             { { ?x :p ?y } <urn:kolibrie:window> :w1 } => { ?x :q ?y } .",
            &windows(),
            &SharedTerms::new(),
        )
        .unwrap_err();
        assert!(error.contains("<http://ex/w1> names no window"), "{error}");
    }

    #[test]
    fn run_together_predicates_are_rejected() {
        let rules = "{ ?s <:w1http://ex/p> ?o } => { ?s <:w1http://ex/q> ?o }";
        let error = n3_reads_windows(rules, &windows()).unwrap_err();
        assert!(error.contains("no longer read"), "{error}");
    }

    #[test]
    fn sparql_window_blocks_name_windows_and_plain_triples_are_static() {
        let dict = SharedTerms::new();
        let rule = lower_sparql_rule(
            "PREFIX ex: <http://ex/>
             RULE :R :- CONSTRUCT { WINDOW :w1 { ?x ex:p ?z . } ?x ex:seen ?z . }
             WHERE { WINDOW :w1 { ?x ex:p ?y . } WINDOW :w2 { ?y ex:p ?z . FILTER(?z != ex:a) }
                     ?z ex:in ex:room . }",
            &windows(),
            &dict,
        )
        .unwrap();
        let premise: Vec<String> = rule
            .premise
            .iter()
            .map(|(_, p, _)| predicate(&dict, p))
            .collect();
        assert_eq!(
            premise,
            [
                "urn:kolibrie:static:http://ex/in",
                ":w1http://ex/p",
                ":w2http://ex/p"
            ]
        );
        let conclusion: Vec<String> = rule
            .conclusion
            .iter()
            .map(|(_, p, _)| predicate(&dict, p))
            .collect();
        assert_eq!(
            conclusion,
            ["urn:kolibrie:static:http://ex/seen", ":w1http://ex/p"]
        );
        assert_eq!(rule.filters.len(), 1);
    }

    #[test]
    fn sparql_rules_without_window_blocks_are_per_window_rules() {
        assert!(!sparql_reads_windows(
            "RULE :R :- CONSTRUCT { ?s <http://ex/q> ?o . } WHERE { ?s <http://ex/p> ?o . }"
        ));
        assert!(sparql_reads_windows(
            "RULE :R :- CONSTRUCT { ?s <http://ex/q> ?o . } WHERE { WINDOW :w1 { ?s <http://ex/p> ?o . } }"
        ));
    }

    #[test]
    fn a_sparql_window_block_with_union_is_an_error() {
        let error = lower_sparql_rule(
            "RULE :R :- CONSTRUCT { ?s <http://ex/q> ?o . }
             WHERE { WINDOW :w1 { { ?s <http://ex/p> ?o . } UNION { ?s <http://ex/r> ?o . } } }",
            &windows(),
            &SharedTerms::new(),
        )
        .unwrap_err();
        assert!(error.contains("triples and FILTERs"), "{error}");
    }

    #[test]
    fn rules_without_window_graphs_are_per_window_rules() {
        let rules = "{ ?s <http://ex/p> ?o } => { ?s <http://ex/q> ?o }";
        assert!(!n3_reads_windows(rules, &windows()).unwrap());
    }
}
