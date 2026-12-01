/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Chain stratification: ranks for rule sets whose negations or groups lie on a dependency
//! cycle, after Küchenmeister, Ivliev, Arndt and Krötzsch, "Stratified Negation in RDF Rules:
//! A Correct Approach" (ISWC 2026)
//!
//! A rule set ranks when no chain of rule applications starting at a rule with a negation or a
//! group can make one of its own negated patterns hold. A chain is followed with its variables
//! frozen as constants and closed under the plain Datalog rules. Each check errs toward more
//! chains, so a rule set accepted here is chain-stratified.

use crate::syntax::srl::{Element, Rule, RuleSet};
use crate::syntax::{Node, Statement};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

/// Most chain states the analysis explores before it gives up and rejects the rule set
const MAX_STATES: usize = 4096;
/// Most facts one state's closure may hold before the analysis rejects the rule set
const MAX_FACTS: usize = 2048;

/// A term of the analysis: a constant, a variable, a frozen variable, or a compound term
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Term {
    Const(Node),
    Var(String),
    Frozen(String),
    /// A Skolem term for a head blank node, or `<<( s p o )>>` named `<<>>`
    Compound(String, Vec<Term>),
}

/// A triple pattern over the evaluation graph, or over the base graph when `base` is set
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct Fact {
    base: bool,
    terms: [Term; 3],
}

#[derive(Debug, Clone)]
struct ChainRule {
    id: usize,
    positive: Vec<Fact>,
    negated: Vec<Vec<Fact>>,
    heads: Vec<Fact>,
    /// No negation or group
    datalog: bool,
    /// No filter, assignment, negation or group, so its closure is exact
    pure: bool,
}

/// Why the analysis gives no ranks
enum Stop {
    Rejected,
}

type Env = HashMap<String, Term>;

/// Each rule's rank under chain stratification, or `None` when the rule set is not
/// chain-stratified as far as this analysis can tell
pub(crate) fn chain_ranks(set: &RuleSet) -> Option<Vec<usize>> {
    let rules: Vec<ChainRule> = set
        .rules
        .iter()
        .enumerate()
        .map(|(id, rule)| chain_rule(id, rule))
        .collect();
    let mut analysis = Analysis {
        rules: &rules,
        datalog: rules
            .iter()
            .filter(|r| r.datalog && r.pure)
            .cloned()
            .collect(),
        serial: 0,
    };
    analysis
        .edges()
        .ok()
        .and_then(|edges| ranks(&rules, &edges))
}

/// The ranks: the longest path of chain edges above the Datalog rules, `None` on a cycle
fn ranks(rules: &[ChainRule], edges: &BTreeMap<usize, BTreeSet<usize>>) -> Option<Vec<usize>> {
    fn rank(
        id: usize,
        rules: &[ChainRule],
        edges: &BTreeMap<usize, BTreeSet<usize>>,
        done: &mut HashMap<usize, usize>,
        visiting: &mut HashSet<usize>,
    ) -> Option<usize> {
        if let Some(&r) = done.get(&id) {
            return Some(r);
        }
        if rules[id].datalog {
            return Some(0);
        }
        if !visiting.insert(id) {
            return None;
        }
        let mut value = 1;
        for (&from, targets) in edges {
            if targets.contains(&id) {
                value = value.max(rank(from, rules, edges, done, visiting)? + 1);
            }
        }
        visiting.remove(&id);
        done.insert(id, value);
        Some(value)
    }
    let mut done = HashMap::new();
    let mut visiting = HashSet::new();
    (0..rules.len())
        .map(|id| rank(id, rules, edges, &mut done, &mut visiting))
        .collect()
}

/// A rule as the analysis reads it
fn chain_rule(id: usize, rule: &Rule) -> ChainRule {
    let mut bound = BTreeSet::new();
    let mut positive = Vec::new();
    let mut negated = Vec::new();
    let mut pure = true;
    for element in &rule.body {
        match element {
            Element::Triples(block) => {
                for statement in &block.triples {
                    collect_vars(statement, &mut bound);
                    positive.push(fact(statement, rule.ground, None));
                }
            }
            Element::Filter(_) => pure = false,
            Element::Assign { var, .. } => {
                bound.insert(var.clone());
                pure = false;
            }
            Element::Negation(negation) => {
                let ground = rule.ground || negation.ground;
                let group: Vec<Fact> = triples(&negation.elements)
                    .map(|s| fact(s, ground, None))
                    .collect();
                if !group.is_empty() {
                    negated.push(group);
                }
                pure = false;
            }
            // Rule sets reach the analysis with their WINDOW blocks placed
            Element::Window { .. } => {}
            Element::Group(group) => {
                bound.extend(group.keys.iter().cloned());
                bound.extend(group.aggregates.iter().map(|a| a.var.clone()));
                let pattern: Vec<Fact> = triples(&group.pattern)
                    .map(|s| fact(s, rule.ground, None))
                    .collect();
                if !pattern.is_empty() {
                    negated.push(pattern);
                }
                pure = false;
            }
        }
    }
    let skolem: Vec<Term> = bound.into_iter().map(Term::Var).collect();
    let heads = rule
        .head
        .iter()
        .map(|s| fact(s, false, Some((id, &skolem))))
        .collect();
    ChainRule {
        id,
        datalog: negated.is_empty(),
        positive,
        negated,
        heads,
        pure,
    }
}

fn triples(elements: &[Element]) -> impl Iterator<Item = &Statement> {
    elements.iter().flat_map(|e| match e {
        Element::Triples(block) => block.triples.iter(),
        _ => [].iter(),
    })
}

fn collect_vars(statement: &Statement, out: &mut BTreeSet<String>) {
    super::vars::statement_vars(statement, out);
    for node in [&statement.subject, &statement.predicate, &statement.object] {
        blank_vars(node, out);
    }
}

fn blank_vars(node: &Node, out: &mut BTreeSet<String>) {
    match node {
        Node::Blank(label) => {
            out.insert(format!("_:{label}"));
        }
        Node::Formula(statements) => statements.iter().for_each(|s| collect_vars(s, out)),
        _ => {}
    }
}

/// A statement as a fact; `skolem` names the rule and its bound variables when it is a head,
/// whose blank nodes become Skolem terms of them
fn fact(statement: &Statement, base: bool, skolem: Option<(usize, &[Term])>) -> Fact {
    Fact {
        base,
        terms: [&statement.subject, &statement.predicate, &statement.object]
            .map(|n| term(n, skolem)),
    }
}

fn term(node: &Node, skolem: Option<(usize, &[Term])>) -> Term {
    match node {
        Node::Var(name) => Term::Var(name.clone()),
        Node::Blank(label) => match skolem {
            Some((rule, args)) => Term::Compound(format!("sk{rule}:{label}"), args.to_vec()),
            None => Term::Var(format!("_:{label}")),
        },
        Node::Formula(statements) if statements.len() == 1 => {
            let s = &statements[0];
            Term::Compound(
                "<<>>".to_string(),
                vec![
                    term(&s.subject, skolem),
                    term(&s.predicate, skolem),
                    term(&s.object, skolem),
                ],
            )
        }
        other => Term::Const(other.clone()),
    }
}

fn resolve(term: &Term, env: &Env) -> Term {
    match term {
        Term::Var(name) => match env.get(name) {
            Some(bound) => resolve(bound, env),
            None => term.clone(),
        },
        Term::Compound(name, args) => {
            Term::Compound(name.clone(), args.iter().map(|a| resolve(a, env)).collect())
        }
        other => other.clone(),
    }
}

fn unify(a: &Term, b: &Term, env: &mut Env) -> bool {
    let (a, b) = (resolve(a, env), resolve(b, env));
    match (&a, &b) {
        _ if a == b => true,
        (Term::Var(name), other) | (other, Term::Var(name)) => {
            env.insert(name.clone(), other.clone());
            true
        }
        (Term::Compound(f, xs), Term::Compound(g, ys)) => {
            f == g && xs.len() == ys.len() && xs.iter().zip(ys).all(|(x, y)| unify(x, y, env))
        }
        _ => false,
    }
}

fn unify_fact(a: &Fact, b: &Fact, env: &mut Env) -> bool {
    a.base == b.base && a.terms.iter().zip(&b.terms).all(|(x, y)| unify(x, y, env))
}

fn map_fact(fact: &Fact, f: &mut impl FnMut(&Term) -> Term) -> Fact {
    Fact {
        base: fact.base,
        terms: [f(&fact.terms[0]), f(&fact.terms[1]), f(&fact.terms[2])],
    }
}

fn resolve_fact(fact: &Fact, env: &Env) -> Fact {
    map_fact(fact, &mut |t| resolve(t, env))
}

/// A term with its variables frozen as constants, each name frozen once
fn freeze(term: &Term, names: &mut HashMap<String, Term>) -> Term {
    match term {
        Term::Var(name) => {
            let next = names.len();
            names
                .entry(name.clone())
                .or_insert_with(|| Term::Frozen(format!("f{next}")))
                .clone()
        }
        Term::Compound(f, args) => {
            Term::Compound(f.clone(), args.iter().map(|a| freeze(a, names)).collect())
        }
        other => other.clone(),
    }
}

/// A term with the variables `names` froze frozen and the others left free
fn freeze_bound(term: &Term, names: &HashMap<String, Term>) -> Term {
    match term {
        Term::Var(name) => names.get(name).cloned().unwrap_or_else(|| term.clone()),
        Term::Compound(f, args) => Term::Compound(
            f.clone(),
            args.iter().map(|a| freeze_bound(a, names)).collect(),
        ),
        other => other.clone(),
    }
}

fn thaw(term: &Term) -> Term {
    match term {
        Term::Frozen(name) => Term::Var(format!("~{name}")),
        Term::Compound(f, args) => Term::Compound(f.clone(), args.iter().map(thaw).collect()),
        other => other.clone(),
    }
}

fn frozen_names(term: &Term, out: &mut Vec<String>) {
    match term {
        Term::Frozen(name) if !out.contains(name) => out.push(name.clone()),
        Term::Compound(_, args) => args.iter().for_each(|a| frozen_names(a, out)),
        _ => {}
    }
}

fn has_var(term: &Term) -> bool {
    match term {
        Term::Var(_) => true,
        Term::Compound(_, args) => args.iter().any(has_var),
        _ => false,
    }
}

/// Calls `found` with every environment under which all `goals` match `facts`, until it
/// returns true; whether it did
fn matches(
    goals: &[Fact],
    facts: &[Fact],
    env: &Env,
    found: &mut impl FnMut(&Env) -> bool,
) -> bool {
    let Some((goal, rest)) = goals.split_first() else {
        return found(env);
    };
    facts.iter().any(|fact| {
        let mut extended = env.clone();
        unify_fact(goal, fact, &mut extended) && matches(rest, facts, &extended, found)
    })
}

fn holds(goals: &[Fact], facts: &[Fact]) -> bool {
    matches(goals, facts, &Env::new(), &mut |_| true)
}

/// One state of a chain: the last rule's heads, the facts of the chain's closure that mention
/// only their variables, which of those the chain caused, and a label naming it up to renaming
#[derive(Debug, Clone)]
struct State {
    facts: Vec<Fact>,
    added: Vec<bool>,
    label: String,
}

struct Analysis<'a> {
    rules: &'a [ChainRule],
    datalog: Vec<ChainRule>,
    serial: usize,
}

impl Analysis<'_> {
    /// A rule with its variables renamed apart from every other instance
    fn renamed(&mut self, rule: &ChainRule) -> ChainRule {
        self.serial += 1;
        let suffix = format!("#{}", self.serial);
        fn rename(t: &Term, suffix: &str) -> Term {
            match t {
                Term::Var(name) => Term::Var(format!("{name}{suffix}")),
                Term::Compound(f, args) => {
                    Term::Compound(f.clone(), args.iter().map(|a| rename(a, suffix)).collect())
                }
                other => other.clone(),
            }
        }
        let mut r = |f: &Fact| map_fact(f, &mut |t| rename(t, &suffix));
        ChainRule {
            positive: rule.positive.iter().map(&mut r).collect(),
            negated: rule
                .negated
                .iter()
                .map(|g| g.iter().map(&mut r).collect())
                .collect(),
            heads: rule.heads.iter().map(&mut r).collect(),
            ..rule.clone()
        }
    }

    /// The closure of frozen facts under the pure Datalog rules
    fn closure(&mut self, facts: Vec<Fact>) -> Result<Vec<Fact>, Stop> {
        let mut known: Vec<Fact> = Vec::new();
        let mut seen: HashSet<Fact> = HashSet::new();
        for fact in facts {
            if seen.insert(fact.clone()) {
                known.push(fact);
            }
        }
        let datalog = self.datalog.clone();
        let mut changed = true;
        while changed {
            changed = false;
            for rule in &datalog {
                let fresh = self.renamed(rule);
                let mut derived = Vec::new();
                matches(&fresh.positive, &known, &Env::new(), &mut |env| {
                    for head in &fresh.heads {
                        let fact = resolve_fact(head, env);
                        if !fact.terms.iter().any(has_var) {
                            derived.push(fact);
                        }
                    }
                    false
                });
                for fact in derived {
                    if seen.insert(fact.clone()) {
                        known.push(fact);
                        changed = true;
                        if known.len() > MAX_FACTS {
                            return Err(Stop::Rejected);
                        }
                    }
                }
            }
        }
        Ok(known)
    }

    /// A chain state after `rule`, applied as `instance`, whose `conditions` hold independently
    /// of the chain and which the chain gave the `caused` facts
    fn state(
        &mut self,
        rule: &ChainRule,
        instance: &ChainRule,
        conditions: &[Fact],
        caused: &[Fact],
    ) -> Result<State, Stop> {
        let mut names = HashMap::new();
        let independent: Vec<Fact> = conditions
            .iter()
            .map(|f| map_fact(f, &mut |t| freeze(t, &mut names)))
            .collect();
        let base: HashSet<Fact> = self.closure(independent.clone())?.into_iter().collect();
        let heads: Vec<Fact> = instance
            .heads
            .iter()
            .map(|f| map_fact(f, &mut |t| freeze(t, &mut names)))
            .collect();
        let mut all = independent;
        all.extend(
            caused
                .iter()
                .map(|f| map_fact(f, &mut |t| freeze(t, &mut names))),
        );
        all.extend(heads.iter().cloned());
        let facts = self.closure(all)?;
        let mut keep = Vec::new();
        for head in &heads {
            head.terms.iter().for_each(|t| frozen_names(t, &mut keep));
        }
        let kept: Vec<Fact> = facts
            .into_iter()
            .filter(|f| {
                let mut names = Vec::new();
                f.terms.iter().for_each(|t| frozen_names(t, &mut names));
                names.iter().all(|n| keep.contains(n))
            })
            .collect();
        let added: Vec<bool> = kept.iter().map(|f| !base.contains(f)).collect();
        let order: HashMap<&String, String> = keep
            .iter()
            .enumerate()
            .map(|(i, n)| (n, format!("V{i}")))
            .collect();
        fn canonical(t: &Term, order: &HashMap<&String, String>) -> Term {
            match t {
                Term::Frozen(n) => Term::Frozen(order.get(n).cloned().unwrap_or_else(|| n.clone())),
                Term::Compound(f, args) => Term::Compound(
                    f.clone(),
                    args.iter().map(|a| canonical(a, order)).collect(),
                ),
                other => other.clone(),
            }
        }
        let facts: Vec<Fact> = kept
            .iter()
            .map(|f| map_fact(f, &mut |t| canonical(t, &order)))
            .collect();
        let heads: Vec<Fact> = heads
            .iter()
            .map(|f| map_fact(f, &mut |t| canonical(t, &order)))
            .collect();
        let mut texts: Vec<String> = facts
            .iter()
            .zip(&added)
            .map(|(f, a)| format!("{}{f:?}", if *a { "+" } else { "" }))
            .collect();
        texts.sort();
        Ok(State {
            label: format!("{}|{heads:?}|{}", rule.id, texts.join(",")),
            facts,
            added,
        })
    }

    /// The chain states one application of `next` extends `state` to
    fn extensions(&mut self, state: &State, next: &ChainRule) -> Result<Vec<State>, Stop> {
        let facts: Vec<Fact> = state.facts.iter().map(|f| map_fact(f, &mut thaw)).collect();
        let added: Vec<Fact> = facts
            .iter()
            .zip(&state.added)
            .filter(|(_, a)| **a)
            .map(|(f, _)| f.clone())
            .collect();
        let mut out = Vec::new();
        for position in 0..next.positive.len() {
            for head in &added {
                let instance = self.renamed(next);
                let mut env = Env::new();
                if !unify_fact(&instance.positive[position], head, &mut env) {
                    continue;
                }
                let r = |f: &Fact| resolve_fact(f, &env);
                let mut body: Vec<Fact> = facts.iter().map(r).collect();
                body.extend(instance.positive.iter().map(r));
                let caused: Vec<Fact> = added.iter().map(r).collect();
                let caused_set: HashSet<&Fact> = caused.iter().collect();
                let mut conditions: Vec<Fact> = facts
                    .iter()
                    .zip(&state.added)
                    .filter(|(_, a)| !**a)
                    .map(|(f, _)| r(f))
                    .collect();
                conditions.extend(
                    instance
                        .positive
                        .iter()
                        .map(r)
                        .filter(|g| !caused_set.contains(g)),
                );
                let applied = ChainRule {
                    positive: instance.positive.iter().map(r).collect(),
                    negated: instance
                        .negated
                        .iter()
                        .map(|g| g.iter().map(r).collect())
                        .collect(),
                    heads: instance.heads.iter().map(r).collect(),
                    ..instance.clone()
                };
                let mut names = HashMap::new();
                let frozen: Vec<Fact> = body
                    .iter()
                    .map(|f| map_fact(f, &mut |t| freeze(t, &mut names)))
                    .collect();
                self.closure(frozen)?;
                let pattern = |f: &Fact| map_fact(f, &mut |t| freeze_bound(t, &names));
                let before: Vec<Fact> = body.iter().map(pattern).collect();
                let heads: Vec<Fact> = applied.heads.iter().map(pattern).collect();
                if holds(&heads, &before) {
                    continue;
                }
                if applied
                    .negated
                    .iter()
                    .any(|g| holds(&g.iter().map(pattern).collect::<Vec<_>>(), &before))
                {
                    continue;
                }
                out.push(self.state(next, &applied, &conditions, &caused)?);
            }
        }
        Ok(out)
    }

    /// Whether a fact the state added can make a negated pattern of `target` hold
    fn disables(&mut self, state: &State, target: &ChainRule) -> bool {
        let added: Vec<Fact> = state
            .facts
            .iter()
            .zip(&state.added)
            .filter(|(_, a)| **a)
            .map(|(f, _)| map_fact(f, &mut thaw))
            .collect();
        for (group, patterns) in target.negated.iter().enumerate() {
            for position in 0..patterns.len() {
                for head in &added {
                    let instance = self.renamed(target);
                    // SPARQL 1.2 RL has no constraint rules, so no closure contradicts a match
                    if unify_fact(&instance.negated[group][position], head, &mut Env::new()) {
                        return true;
                    }
                }
            }
        }
        false
    }

    /// The chain edges: from each rule with a negation or group to the rules it can disable
    fn edges(&mut self) -> Result<BTreeMap<usize, BTreeSet<usize>>, Stop> {
        let rules = self.rules;
        let negating: Vec<&ChainRule> = rules.iter().filter(|r| !r.negated.is_empty()).collect();
        let mut edges: BTreeMap<usize, BTreeSet<usize>> = BTreeMap::new();
        let mut states = 0;
        for start in rules.iter().filter(|r| !r.datalog) {
            let instance = self.renamed(start);
            let first = self.state(start, &instance, &instance.positive, &[])?;
            let mut seen: HashSet<String> = HashSet::new();
            let mut pending = vec![first];
            while let Some(state) = pending.pop() {
                if !seen.insert(state.label.clone()) {
                    continue;
                }
                states += 1;
                if states > MAX_STATES {
                    return Err(Stop::Rejected);
                }
                for target in &negating {
                    let known = edges.get(&start.id).is_some_and(|t| t.contains(&target.id));
                    if known || !self.disables(&state, target) {
                        continue;
                    }
                    edges.entry(start.id).or_default().insert(target.id);
                    if reaches(&edges, target.id, start.id) {
                        return Err(Stop::Rejected);
                    }
                }
                for next in rules.iter().filter(|r| !r.heads.is_empty()) {
                    for extended in self.extensions(&state, next)? {
                        if !seen.contains(&extended.label) {
                            pending.push(extended);
                        }
                    }
                }
            }
        }
        Ok(edges)
    }
}

/// Whether the edges lead from one rule to another, or back to itself
fn reaches(edges: &BTreeMap<usize, BTreeSet<usize>>, from: usize, to: usize) -> bool {
    let mut pending = vec![from];
    let mut seen = HashSet::new();
    while let Some(id) = pending.pop() {
        if id == to {
            return true;
        }
        if seen.insert(id) {
            pending.extend(edges.get(&id).into_iter().flatten());
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::srl::parse_ruleset;

    fn ranks_of(rules: &str) -> Option<Vec<usize>> {
        let text = format!("PREFIX : <http://example/> {rules}");
        chain_ranks(&parse_ruleset(&text, None).expect("parses"))
    }

    #[test]
    fn a_rule_that_cannot_disable_itself_ranks() {
        // Classic stratification rejects this: the variable-predicate head reaches the negation
        assert_eq!(
            ranks_of(
                "RULE { ?x :status :open } WHERE { ?x a :Ticket NOT { ?x :status :closed } }
                 RULE { ?x ?p ?o } WHERE { ?x :copy ?y . ?y ?p ?o }"
            ),
            Some(vec![1, 0])
        );
    }

    #[test]
    fn a_rule_that_disables_itself_does_not() {
        assert_eq!(
            ranks_of("RULE { ?s :p \"ABC\" } WHERE { ?s :data \"\" . NOT { ?s :p \"ABC\" } }"),
            None
        );
    }
}
