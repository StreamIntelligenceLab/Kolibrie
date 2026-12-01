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
use n3::srl::analyze::{chain_strata, stratify};
use n3::srl::windows::place_in_windows;
use n3::srl::{RuleSet, Stratification};
use n3::syntax::srl::Element;
use n3::syntax::{Document, Node, Statement, LOG, LOG_IMPLIED_BY, LOG_IMPLIES, LOG_QUERY};
use n3::N3Error;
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

    /// Each window's component, the prefix of its annotated predicates, with the IRI its name
    /// resolves to, and the static data's prefix with no window, for writing proofs
    pub(crate) fn proof_graphs(&self) -> Vec<(String, Option<String>)> {
        self.by_iri
            .iter()
            .map(|(iri, name)| (name.clone(), Some(iri.clone())))
            .chain([(CROSS_WINDOW_STATIC_IRI.to_string(), None)])
            .collect()
    }

    /// Whether `iri` is what one of the query's window names resolves to
    fn is_window(&self, iri: &str) -> bool {
        self.by_iri.contains_key(iri)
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

    /// The query's prefixes as SPARQL 1.2 RL declarations, so rules resolve names as the query
    /// does
    fn srl_preamble(&self) -> String {
        let mut preamble = String::new();
        if !self.prefixes.contains_key("") {
            preamble.push_str(&format!("PREFIX : <{UNDECLARED_DEFAULT_PREFIX}>\n"));
        }
        for (prefix, iri) in &self.prefixes {
            preamble.push_str(&format!("PREFIX {prefix}: <{iri}>\n"));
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

/// Whether N3 `text` holds a rule reading a window, through a quoted graph naming one or a
/// scoped built-in whose scope is one; an error when it uses the removed run-together predicates
pub(crate) fn n3_reads_windows(text: &str, windows: &RuleWindows) -> Result<bool, String> {
    if text.trim().is_empty() {
        return Ok(false);
    }
    let Ok(statements) = parse_n3(text, windows) else {
        return Ok(false);
    };
    let mut reads_windows = false;
    for (body, head) in statements.iter().filter_map(rule_graphs) {
        reads_windows |= graph_reads_windows(body, windows)?;
        reads_windows |= graph_reads_windows(head, windows)?;
    }
    Ok(reads_windows)
}

fn graph_reads_windows(statements: &[Statement], windows: &RuleWindows) -> Result<bool, String> {
    let mut reads_windows = false;
    for statement in statements {
        if let Node::Iri(predicate) = &statement.predicate {
            windows.reject_run_together(predicate)?;
            if let Some(op) = ScopedClause::of(predicate) {
                reads_windows |=
                    matches!(op.scope(statement), Node::Iri(iri) if windows.is_window(iri));
            }
        }
        reads_windows |= is_window_statement(statement);
        for node in [&statement.subject, &statement.object] {
            reads_windows |= node_reads_windows(node, windows)?;
        }
    }
    Ok(reads_windows)
}

fn node_reads_windows(node: &Node, windows: &RuleWindows) -> Result<bool, String> {
    match node {
        Node::Formula(statements) => graph_reads_windows(statements, windows),
        Node::List(items) => {
            let mut reads_windows = false;
            for item in items {
                reads_windows |= node_reads_windows(item, windows)?;
            }
            Ok(reads_windows)
        }
        _ => Ok(false),
    }
}

/// Cross-window N3 rules, lowered for the reasoning that can evaluate them
pub(crate) enum LoweredN3 {
    /// Plain Datalog, which expiration-time reasoning can maintain across reports
    Datalog(Vec<Rule>),
    /// Rules with N3 built-ins, such as negation or aggregation, which the N3 reasoner derives
    /// again from scratch on every report
    FromScratch {
        /// The rules over window-annotated predicates
        document: Document,
        /// The first construct that needs reasoning from scratch, for error messages
        reason: String,
    },
}

/// Lowers N3 cross-window rules to Datalog when they are plain joins, and otherwise to an N3
/// document over window-annotated predicates
pub(crate) fn lower_n3(
    text: &str,
    windows: &RuleWindows,
    dict: &SharedTerms,
) -> Result<LoweredN3, String> {
    let statements = parse_n3(text, windows)?;
    let Some(reason) = statements
        .iter()
        .filter_map(rule_graphs)
        .find_map(|(body, head)| from_scratch_reason(body).or_else(|| from_scratch_reason(head)))
    else {
        return lower_n3_statements(&statements, windows, dict).map(LoweredN3::Datalog);
    };
    let mut rules = Vec::new();
    for statement in &statements {
        let (body, head) = rule_graphs(statement).ok_or_else(|| {
            "cross-window N3 rules hold only { … } => { … } rules, not facts".to_string()
        })?;
        rules.push(Statement {
            subject: Node::Formula(rewrite_graph(body, CROSS_WINDOW_STATIC_IRI, windows)?),
            predicate: Node::Iri(LOG_IMPLIES.to_string()),
            object: Node::Formula(rewrite_graph(head, CROSS_WINDOW_STATIC_IRI, windows)?),
        });
    }
    Ok(LoweredN3::FromScratch {
        document: Document {
            statements: rules,
            prefixes: Vec::new(),
        },
        reason,
    })
}

/// What in a rule graph Datalog cannot express, so its rule is derived from scratch
fn from_scratch_reason(statements: &[Statement]) -> Option<String> {
    for statement in statements {
        if is_window_statement(statement) {
            if let Node::Formula(inner) = &statement.subject {
                if let Some(reason) = from_scratch_reason(inner) {
                    return Some(reason);
                }
            }
            continue;
        }
        if let Node::Iri(predicate) = &statement.predicate {
            if predicate.starts_with(N3_BUILTIN_NAMESPACE) {
                return Some(match predicate.strip_prefix(LOG) {
                    Some("notIncludes") => "negation, log:notIncludes".to_string(),
                    Some("collectAllIn") => "aggregation, log:collectAllIn".to_string(),
                    _ => format!("the N3 built-in <{predicate}>"),
                });
            }
        }
        for node in [&statement.subject, &statement.object] {
            let kind = match node {
                Node::Blank(_) => "a blank node",
                Node::List(_) => "a list",
                Node::Formula(_) => "a quoted formula",
                _ => continue,
            };
            return Some(kind.to_string());
        }
    }
    None
}

/// A `log:` built-in that matches a clause against a scope, and where its arguments are
#[derive(Clone, Copy)]
enum ScopedClause {
    /// `scope log:includes clause` and `scope log:notIncludes clause`
    Includes,
    /// `( template clause result ) log:collectAllIn scope`
    CollectAllIn,
    /// `( condition goal ) log:forAllIn scope`
    ForAllIn,
}

impl ScopedClause {
    fn of(predicate: &str) -> Option<Self> {
        match predicate.strip_prefix(LOG)? {
            "includes" | "notIncludes" => Some(ScopedClause::Includes),
            "collectAllIn" => Some(ScopedClause::CollectAllIn),
            "forAllIn" => Some(ScopedClause::ForAllIn),
            _ => None,
        }
    }

    fn scope(self, statement: &Statement) -> &Node {
        match self {
            ScopedClause::Includes => &statement.subject,
            ScopedClause::CollectAllIn | ScopedClause::ForAllIn => &statement.object,
        }
    }
}

/// A rule graph with each triple's predicate annotated with the component it reads: its window
/// for a triple in a window graph, and `component` for any other
fn rewrite_graph(
    statements: &[Statement],
    component: &str,
    windows: &RuleWindows,
) -> Result<Vec<Statement>, String> {
    let mut rewritten = Vec::new();
    for statement in statements {
        if !is_window_statement(statement) {
            rewritten.push(rewrite_statement(statement, component, windows)?);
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
            rewritten.push(rewrite_statement(triple, window, windows)?);
        }
    }
    Ok(rewritten)
}

/// A triple read in `component`; a scoped built-in reads its clause in the window its scope
/// names, and a built-in that reads no graph is left as written
fn rewrite_statement(
    statement: &Statement,
    component: &str,
    windows: &RuleWindows,
) -> Result<Statement, String> {
    let Node::Iri(predicate) = &statement.predicate else {
        return Err(format!(
            "a cross-window rule's predicate must be an IRI, not {:?}",
            statement.predicate
        ));
    };
    windows.reject_run_together(predicate)?;
    if !predicate.starts_with(N3_BUILTIN_NAMESPACE) {
        return Ok(Statement {
            subject: statement.subject.clone(),
            predicate: Node::Iri(annotate_predicate(component, predicate)),
            object: statement.object.clone(),
        });
    }
    if [LOG_IMPLIES, LOG_IMPLIED_BY, LOG_QUERY].contains(&predicate.as_str()) {
        return Err(format!(
            "<{predicate}> inside a cross-window rule: cross-window rules are forward rules, \
             {{ … }} => {{ … }}, at the top of the document"
        ));
    }
    let Some(op) = ScopedClause::of(predicate) else {
        return Ok(statement.clone());
    };
    // A quoted formula as the scope is the graph matched, so its clause stays as written
    let clause_component = match op.scope(statement) {
        Node::Formula(_) => return Ok(statement.clone()),
        Node::Iri(iri) => {
            if !windows.is_window(iri) {
                return Err(format!(
                    "<{iri}> as the scope of <{predicate}> names no window of the query; the \
                     scope is a window, a variable for the rule's own facts, or a quoted formula"
                ));
            }
            windows.window(iri)?
        }
        _ => component,
    };
    let clause = |node: &Node| -> Result<Node, String> {
        match node {
            Node::Formula(clause) => Ok(Node::Formula(rewrite_graph(
                clause,
                clause_component,
                windows,
            )?)),
            other => Ok(other.clone()),
        }
    };
    let mut rewritten = statement.clone();
    match op {
        ScopedClause::Includes => rewritten.object = clause(&statement.object)?,
        ScopedClause::CollectAllIn | ScopedClause::ForAllIn => {
            if let Node::List(items) = &statement.subject {
                let clauses = match op {
                    ScopedClause::CollectAllIn => 1..2,
                    _ => 0..items.len(),
                };
                let mut items = items.clone();
                for item in &mut items[clauses] {
                    *item = clause(item)?;
                }
                rewritten.subject = Node::List(items);
            }
        }
    }
    Ok(rewritten)
}

/// Lowers N3 cross-window rules: triples in a graph `{ … } <urn:kolibrie:window> :w` are in
/// window `:w`, and any other triple is static data, or a fact derived for other rules only
#[cfg(test)]
pub(crate) fn lower_n3_rules(
    text: &str,
    windows: &RuleWindows,
    dict: &SharedTerms,
) -> Result<Vec<Rule>, String> {
    lower_n3_statements(&parse_n3(text, windows)?, windows, dict)
}

fn lower_n3_statements(
    statements: &[Statement],
    windows: &RuleWindows,
    dict: &SharedTerms,
) -> Result<Vec<Rule>, String> {
    let mut rules = Vec::new();
    for statement in statements {
        let (body, head) = rule_graphs(statement).ok_or_else(|| {
            "cross-window N3 rules hold only { … } => { … } rules, not facts".to_string()
        })?;
        let rule = Rule {
            premise: lower_graph(body, windows, dict)?,
            negative_premise: Vec::new(),
            builtins: Vec::new(),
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
        builtins: Vec::new(),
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

/// Parses a SPARQL 1.2 RL rule set after the query's prefixes, `WINDOW` blocks included
pub(crate) fn parse_srl(text: &str, windows: &RuleWindows) -> Result<RuleSet, String> {
    n3::srl::parse_ruleset_with_windows(&format!("{}{text}", windows.srl_preamble()), None)
        .map_err(|error| format!("SPARQL 1.2 RL rules: {error}"))
}

/// Cross-window SPARQL 1.2 RL rules, lowered for the reasoning that can evaluate them
pub(crate) enum LoweredSrl {
    /// Rules of triple patterns only, which expiration-time reasoning can maintain across reports
    Datalog(Vec<Rule>),
    /// Rules with constructs such as negation or aggregation, which the SPARQL 1.2 RL engine
    /// evaluates again from scratch on every report
    FromScratch {
        /// The rules, each triple's predicate annotated with its window or static data
        rules: RuleSet,
        /// The first construct that needs reasoning from scratch, for error messages
        reason: String,
    },
}

/// Lowers cross-window SPARQL 1.2 RL rules: triples in a `WINDOW :w { … }` block are in window
/// `:w`, and any other triple is static data, or a fact derived for other rules only
pub(crate) fn lower_srl(
    set: &RuleSet,
    stratification: Stratification,
    windows: &RuleWindows,
    dict: &SharedTerms,
    proofs: bool,
) -> Result<LoweredSrl, String> {
    n3::srl::wellformed::check(set).map_err(|error| format!("SPARQL 1.2 RL rules: {error}"))?;
    // Only the SPARQL 1.2 RL engine writes proofs, so asking for them keeps the rules there
    let reason = srl_from_scratch_reason(set).or_else(|| {
        proofs.then(|| "proofs, which only the SPARQL 1.2 RL engine writes".to_string())
    });
    if let Some(reason) = reason {
        let rules = place_in_windows(set, &mut |window, predicate| {
            windows
                .reject_run_together(predicate)
                .map_err(N3Error::Unsupported)?;
            let component = match window {
                Some(iri) => windows.window(iri).map_err(N3Error::Unsupported)?,
                None => CROSS_WINDOW_STATIC_IRI,
            };
            Ok(annotate_predicate(component, predicate))
        })
        .map_err(|error| format!("SPARQL 1.2 RL rules: {error}"))?;
        // Refused here rather than on every report; windows tell triples apart as predicates do
        match stratification {
            Stratification::Spec => stratify(&rules).map(|_| ()),
            Stratification::Chains => chain_strata(&rules).map(|_| ()),
        }
        .map_err(|error| format!("SPARQL 1.2 RL rules: {error}"))?;
        return Ok(LoweredSrl::FromScratch { rules, reason });
    }
    let mut rules = Vec::new();
    for rule in &set.rules {
        let mut body = Vec::new();
        srl_graph(&rule.body, &mut body);
        let mut head: Vec<Statement> = rule.head.clone();
        for block in &rule.head_windows {
            head.push(window_statement(&block.window, block.triples.clone()));
        }
        let rule = Rule {
            premise: lower_graph(&body, windows, dict)?,
            negative_premise: Vec::new(),
            builtins: Vec::new(),
            filters: Vec::new(),
            conclusion: lower_graph(&head, windows, dict)?,
        };
        check_rule_safety(&rule).map_err(|error| format!("cross-window rule: {error}"))?;
        rules.push(rule);
    }
    if rules.is_empty() {
        return Err("SPARQL 1.2 RL rules hold no rule".to_string());
    }
    Ok(LoweredSrl::Datalog(rules))
}

/// The first construct of a rule set that expiration-time reasoning cannot maintain: one that
/// reads what is absent (negation, aggregation, the base graph alone), computes values (filters,
/// assignments), makes new terms (blank nodes or triple terms in a head), or adds facts (DATA)
fn srl_from_scratch_reason(set: &RuleSet) -> Option<String> {
    fn in_body(elements: &[Element]) -> Option<String> {
        elements.iter().find_map(|element| match element {
            Element::Triples(block) => block
                .triples
                .iter()
                .any(has_triple_term)
                .then(|| "a triple term".to_string()),
            Element::Filter(_) => Some("FILTER".to_string()),
            Element::Negation(_) => Some("negation, NOT".to_string()),
            Element::Assign { .. } => Some("assignment, SET".to_string()),
            Element::Group(_) => Some("aggregation, GROUP".to_string()),
            Element::Window { elements, .. } => in_body(elements),
        })
    }
    fn in_head(triples: &[Statement]) -> Option<String> {
        triples.iter().find_map(|t| {
            if has_triple_term(t) {
                return Some("a triple term in a rule head".to_string());
            }
            [&t.subject, &t.object]
                .into_iter()
                .any(|node| matches!(node, Node::Blank(_)))
                .then(|| "a blank node in a rule head".to_string())
        })
    }
    if !set.data.is_empty() {
        return Some("a DATA block".to_string());
    }
    set.rules.iter().find_map(|rule| {
        if rule.ground {
            return Some("WHERE GROUND".to_string());
        }
        in_body(&rule.body)
            .or_else(|| in_head(&rule.head))
            .or_else(|| rule.head_windows.iter().find_map(|b| in_head(&b.triples)))
    })
}

fn has_triple_term(statement: &Statement) -> bool {
    [&statement.subject, &statement.predicate, &statement.object]
        .into_iter()
        .any(|node| matches!(node, Node::Formula(_)))
}

/// A rule body of triples and `WINDOW` blocks in the graph form N3 cross-window rules take, its
/// blank nodes as the variables they are in a body
fn srl_graph(elements: &[Element], out: &mut Vec<Statement>) {
    for element in elements {
        match element {
            Element::Triples(block) => out.extend(block.triples.iter().map(blank_as_variable)),
            Element::Window { window, elements } => {
                let mut inner = Vec::new();
                srl_graph(elements, &mut inner);
                out.push(window_statement(window, inner));
            }
            _ => {}
        }
    }
}

fn window_statement(window: &str, triples: Vec<Statement>) -> Statement {
    Statement::new(
        Node::Formula(triples),
        Node::Iri(WINDOW_PREDICATE.to_string()),
        Node::Iri(window.to_string()),
    )
}

fn blank_as_variable(statement: &Statement) -> Statement {
    let node = |n: &Node| match n {
        Node::Blank(label) => Node::Var(format!("_:{label}")),
        other => other.clone(),
    };
    Statement::new(
        node(&statement.subject),
        statement.predicate.clone(),
        node(&statement.object),
    )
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

    const LOG_PREFIX: &str = "@prefix log: <http://www.w3.org/2000/10/swap/log#> .\n";

    /// The predicates of a rewritten rule graph, with the clause of a scoped built-in inline
    fn predicates(statements: &[Statement]) -> Vec<String> {
        let mut found = Vec::new();
        for statement in statements {
            if let Node::Iri(predicate) = &statement.predicate {
                found.push(predicate.clone());
            }
            for node in [&statement.subject, &statement.object] {
                match node {
                    Node::Formula(inner) => found.extend(predicates(inner)),
                    Node::List(items) => {
                        for item in items {
                            if let Node::Formula(inner) = item {
                                found.extend(predicates(inner));
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
        found
    }

    fn rewritten(rules: &str) -> (Vec<String>, Vec<String>, String) {
        let lowered = lower_n3(
            &format!("{LOG_PREFIX}{rules}"),
            &windows(),
            &SharedTerms::new(),
        )
        .unwrap();
        let LoweredN3::FromScratch { document, reason } = lowered else {
            panic!("{rules} lowers to Datalog")
        };
        let (body, head) = rule_graphs(&document.statements[0]).unwrap();
        (predicates(body), predicates(head), reason)
    }

    #[test]
    fn a_negation_reads_the_window_its_scope_names() {
        let (body, head, reason) = rewritten(
            "{ { ?t <http://ex/used> ?j } <urn:kolibrie:window> :w1 .
               :w2 log:notIncludes { ?t <http://ex/read> ?r } .
               ?t <http://ex/line> ?l }
             => { { ?t <http://ex/stale> true } <urn:kolibrie:window> :w1 . ?t <http://ex/seen> true }",
        );
        assert_eq!(
            body,
            [
                ":w1http://ex/used",
                "http://www.w3.org/2000/10/swap/log#notIncludes",
                ":w2http://ex/read",
                "urn:kolibrie:static:http://ex/line"
            ]
        );
        assert_eq!(
            head,
            [":w1http://ex/stale", "urn:kolibrie:static:http://ex/seen"]
        );
        assert!(reason.contains("negation"), "{reason}");
    }

    #[test]
    fn a_window_graph_in_a_clause_reads_that_window_and_other_clause_triples_are_static() {
        let (body, _, _) = rewritten(
            "{ { ?t <http://ex/used> ?j } <urn:kolibrie:window> :w1 .
               ?scope log:notIncludes { { ?t <http://ex/read> ?r } <urn:kolibrie:window> :w2 .
                                        ?t <http://ex/exempt> true } }
             => { { ?t <http://ex/stale> true } <urn:kolibrie:window> :w1 }",
        );
        assert_eq!(
            body,
            [
                ":w1http://ex/used",
                "http://www.w3.org/2000/10/swap/log#notIncludes",
                ":w2http://ex/read",
                "urn:kolibrie:static:http://ex/exempt"
            ]
        );
    }

    #[test]
    fn an_aggregation_reads_the_window_its_scope_names() {
        let (body, _, reason) = rewritten(
            "{ ( ?d { ?x <http://ex/delay> ?d } ?ds ) log:collectAllIn :w2 }
             => { { <http://ex/all> <http://ex/delays> ?ds } <urn:kolibrie:window> :w1 }",
        );
        assert_eq!(
            body,
            [
                "http://www.w3.org/2000/10/swap/log#collectAllIn",
                ":w2http://ex/delay"
            ]
        );
        assert!(reason.contains("aggregation"), "{reason}");
    }

    #[test]
    fn a_window_read_only_as_a_scope_makes_the_rules_cross_window() {
        let rules = format!(
            "{LOG_PREFIX}{{ ?t <http://ex/used> ?j . :w2 log:notIncludes {{ ?t <http://ex/read> ?r }} }}
             => {{ ?t <http://ex/stale> true }}"
        );
        assert!(n3_reads_windows(&rules, &windows()).unwrap());
    }
}
