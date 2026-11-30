/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Rule dependencies and the SPARQL 1.2 RL stratification of a rule set

use crate::error::N3Error;
use crate::syntax::srl::{Element, Rule, RuleSet};
use crate::syntax::{Node, Statement};
use std::collections::HashMap;

/// One layer of a stratified rule set, by rule index
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Stratum {
    /// The run-once rules, each evaluated once when the layer starts
    pub once: Vec<usize>,
    /// The other rules, evaluated until they derive nothing new
    pub general: Vec<usize>,
}

/// A dependency of one rule on another
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Dependency {
    /// The rule whose output the dependent rule's body reads
    pub on: usize,
    /// Whether the other rule must finish first, as through negation or aggregation
    pub closed: bool,
}

/// Whether a rule runs once per stratum: it assigns, groups, or its head makes blank nodes
/// or triple terms with variables
pub fn run_once(rule: &Rule) -> bool {
    fn makes_terms(node: &Node) -> bool {
        match node {
            Node::Blank(_) => true,
            Node::Formula(statements) => statements
                .iter()
                .any(|s| statement_nodes(s).any(|n| matches!(n, Node::Var(_)) || makes_terms(n))),
            _ => false,
        }
    }
    rule.body
        .iter()
        .any(|e| matches!(e, Element::Assign { .. } | Element::Group(_)))
        || rule
            .head
            .iter()
            .any(|s| statement_nodes(s).any(makes_terms))
}

fn statement_nodes(statement: &Statement) -> impl Iterator<Item = &Node> {
    [&statement.subject, &statement.predicate, &statement.object].into_iter()
}

/// The patterns a rule's body reads, each with whether it reads through negation or a group
fn body_patterns(rule: &Rule) -> Vec<(&Statement, bool)> {
    let mut out = Vec::new();
    if rule.ground {
        return out;
    }
    for element in &rule.body {
        match element {
            Element::Triples(block) => out.extend(block.triples.iter().map(|t| (t, false))),
            Element::Negation(negation) if !negation.ground => {
                for inner in &negation.elements {
                    if let Element::Triples(block) = inner {
                        out.extend(block.triples.iter().map(|t| (t, true)));
                    }
                }
            }
            Element::Group(group) => {
                for inner in &group.pattern {
                    if let Element::Triples(block) = inner {
                        out.extend(block.triples.iter().map(|t| (t, true)));
                    }
                }
            }
            _ => {}
        }
    }
    out
}

/// Each rule's dependencies, closed overriding open on the same edge
pub fn dependencies(set: &RuleSet) -> Vec<Vec<Dependency>> {
    dependencies_with(set, true)
}

/// Each rule's dependencies; a run-once rule's are all closed when `run_once_closes` is set
fn dependencies_with(set: &RuleSet, run_once_closes: bool) -> Vec<Vec<Dependency>> {
    set.rules
        .iter()
        .map(|rule| {
            let once = run_once_closes && run_once(rule);
            let mut edges: Vec<Dependency> = Vec::new();
            for (pattern, closed) in body_patterns(rule) {
                for (index, other) in set.rules.iter().enumerate() {
                    if !other.head.iter().any(|head| can_generate(head, pattern)) {
                        continue;
                    }
                    let closed = closed || once;
                    match edges.iter_mut().find(|e| e.on == index) {
                        Some(edge) => edge.closed |= closed,
                        None => edges.push(Dependency { on: index, closed }),
                    }
                }
            }
            edges
        })
        .collect()
}

/// How rule sets are stratified
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Stratification {
    /// The SPARQL 1.2 RL algorithm: a closed dependency, through negation, a group or a
    /// run-once rule, never lies on a cycle
    #[default]
    Spec,
    /// Chain stratification, which also accepts a cycle through negation or a group when no
    /// chain of rule applications can make the negated pattern hold; head blank nodes are then
    /// Skolem terms of their firing, and rules run once their rank is reached
    Chains,
}

/// Each rule's rank for [`Stratification::Chains`]: closed dependencies through negation and
/// groups, else chain stratification
///
/// # Errors
/// Returns [`N3Error::Unstratifiable`] when neither ranks the rule set
pub fn chain_strata(set: &RuleSet) -> Result<Vec<usize>, N3Error> {
    super::windows::refuse_windows(set)?;
    if let Ok(levels) = levels(set, &dependencies_with(set, false)) {
        return Ok(levels);
    }
    super::chains::chain_ranks(set).ok_or_else(|| {
        N3Error::Unstratifiable(
            "a chain of rule applications can make a rule's own negated pattern hold".into(),
        )
    })
}

/// Splits a rule set into strata, as the SPARQL 1.2 RL stratification algorithm does
///
/// # Errors
/// Returns [`N3Error::Unstratifiable`] when a closed dependency is recursive
pub fn stratify(set: &RuleSet) -> Result<Vec<Stratum>, N3Error> {
    super::windows::refuse_windows(set)?;
    let level = levels(set, &dependencies(set))?;
    let top = level.iter().copied().max().unwrap_or(0);
    let mut strata = vec![Stratum::default(); top + 1];
    for (index, rule) in set.rules.iter().enumerate() {
        let stratum = &mut strata[level[index]];
        if run_once(rule) {
            stratum.once.push(index);
        } else {
            stratum.general.push(index);
        }
    }
    strata.retain(|s| !s.once.is_empty() || !s.general.is_empty());
    Ok(strata)
}

/// Each rule's stratum number under the edge constraints of the specification's algorithm
fn levels(set: &RuleSet, edges: &[Vec<Dependency>]) -> Result<Vec<usize>, N3Error> {
    let count = set.rules.len();
    let limit = count + 1;
    let mut level = vec![0usize; count];
    let mut changed = true;
    while changed {
        changed = false;
        for (from, dependencies) in edges.iter().enumerate() {
            for edge in dependencies {
                let needed = level[edge.on] + usize::from(edge.closed);
                if level[from] < needed {
                    if needed > limit {
                        let name = |i: usize| {
                            set.rules[i]
                                .name
                                .clone()
                                .unwrap_or_else(|| format!("rule {}", i + 1))
                        };
                        return Err(N3Error::Unstratifiable(format!(
                            "{} depends recursively, through negation, a group or a run-once \
                             rule, on {}",
                            name(from),
                            name(edge.on)
                        )));
                    }
                    level[from] = needed;
                    changed = true;
                }
            }
        }
    }
    Ok(level)
}

/// A term with the side it came from, so a head and a body name their variables apart
#[derive(Clone, PartialEq, Eq, Hash)]
enum Side {
    Head,
    Body,
}

/// Whether a head template triple could produce a triple the body pattern matches
pub fn can_generate(head: &Statement, pattern: &Statement) -> bool {
    let mut bound = HashMap::new();
    statement_nodes(head)
        .zip(statement_nodes(pattern))
        .all(|(h, b)| unify((h, Side::Head), (b, Side::Body), &mut bound))
}

type Bindings<'a> = HashMap<(Side, &'a str), (&'a Node, Side)>;

/// Whether the variables of a pattern position can take a value that matches the head's
fn unify<'a>(head: (&'a Node, Side), body: (&'a Node, Side), bound: &mut Bindings<'a>) -> bool {
    let resolve = |term: (&'a Node, Side), bound: &Bindings<'a>| {
        let mut term = term;
        while let Some(name) = variable(term.0, &term.1) {
            match bound.get(&(term.1.clone(), name)) {
                Some(next) => term = next.clone(),
                None => break,
            }
        }
        term
    };
    let (a, b) = (resolve(head, bound), resolve(body, bound));
    if a.0 == b.0 && a.1 == b.1 {
        return true;
    }
    if let Some(name) = variable(a.0, &a.1) {
        bound.insert((a.1.clone(), name), b);
        return true;
    }
    if let Some(name) = variable(b.0, &b.1) {
        bound.insert((b.1.clone(), name), a);
        return true;
    }
    match (a.0, b.0) {
        (Node::Formula(x), Node::Formula(y)) if x.len() == 1 && y.len() == 1 => {
            statement_nodes(&x[0])
                .zip(statement_nodes(&y[0]))
                .all(|(p, q)| unify((p, a.1.clone()), (q, b.1.clone()), bound))
        }
        // A blank node the head makes is fresh, so only a variable matches it
        (Node::Blank(_), _) | (_, Node::Blank(_)) => false,
        (x, y) => x == y,
    }
}

/// The name of a term that matches anything: a variable, or a blank node in a body
fn variable<'a>(node: &'a Node, side: &Side) -> Option<&'a str> {
    match (node, side) {
        (Node::Var(name), _) => Some(name),
        (Node::Blank(label), Side::Body) => Some(label),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::srl::parse_ruleset;

    fn strata(rules: &str) -> Result<Vec<Stratum>, N3Error> {
        let text = format!("PREFIX : <http://example/> {rules}");
        stratify(&parse_ruleset(&text, None).expect("parses"))
    }

    #[test]
    fn negation_puts_a_rule_above_the_one_it_negates() {
        let layers = strata(
            "RULE { :x :q 1 } WHERE { NOT { ?a :level0 123 } }
             RULE { :x :level0 123 } WHERE { :x1 :data 123 }",
        )
        .expect("stratifies");
        assert_eq!(layers.len(), 2);
        assert_eq!(layers[0].general, vec![1]);
        assert_eq!(layers[1].general, vec![0]);
    }

    #[test]
    fn repeated_variables_must_agree() {
        let pattern = |text: &str| {
            let set =
                parse_ruleset(&format!("PREFIX : <http://example/> {text}"), None).expect("parses");
            let Element::Triples(block) = &set.rules[0].body[0] else {
                panic!("triples");
            };
            (set.rules[0].head[0].clone(), block.triples[0].clone())
        };
        let (head, body) = pattern("RULE { :a :p :b } WHERE { ?x :p ?x }");
        assert!(!can_generate(&head, &body));
        let (head, body) = pattern("RULE { :a :p :a } WHERE { ?x :p ?x }");
        assert!(can_generate(&head, &body));
    }

    #[test]
    fn a_run_once_rule_reading_itself_does_not_stratify() {
        assert!(matches!(
            strata("RULE { [] :q \"Rule\" } WHERE { ?s :q ?o }"),
            Err(N3Error::Unstratifiable(_))
        ));
        assert!(strata("RULE { [] :q \"Rule\" } WHERE { ?s :z ?o }").is_ok());
    }
}
