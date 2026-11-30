/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! The well-formedness conditions of SPARQL 1.2 RL rules: variable scope and reuse

use super::vars::{expr_vars, statement_vars};
use crate::error::N3Error;
use crate::syntax::srl::{Element, Group, Rule, RuleSet};
use std::collections::BTreeSet;

type Vars = BTreeSet<String>;

/// Checks every rule of a rule set
///
/// # Errors
/// Returns [`N3Error::NotWellFormed`] naming the first rule and condition that fails
pub fn check(set: &RuleSet) -> Result<(), N3Error> {
    set.rules.iter().enumerate().try_for_each(|(index, rule)| {
        check_rule(rule).map_err(|reason| {
            let name = rule
                .name
                .clone()
                .unwrap_or_else(|| format!("rule {}", index + 1));
            N3Error::NotWellFormed(format!("{name}: {reason}"))
        })
    })
}

/// The variables in scope, and those in use: in scope now or local to an element before
struct Scope {
    in_scope: Vars,
    in_use: Vars,
}

fn check_rule(rule: &Rule) -> Result<(), String> {
    let mut scope = Scope {
        in_scope: Vars::new(),
        in_use: Vars::new(),
    };
    let mut labels = Vec::new();
    walk(&rule.body, &mut scope, &mut labels)?;
    let mut head = Vars::new();
    rule.head.iter().for_each(|s| statement_vars(s, &mut head));
    if let Some(var) = head.difference(&scope.in_scope).next() {
        return Err(format!(
            "the head uses ?{var}, which the body does not bind"
        ));
    }
    Ok(())
}

/// Checks elements in order, updating `scope`; `labels` collects each triple block's blank
/// node labels, which no other block may spell
fn walk(
    elements: &[Element],
    scope: &mut Scope,
    labels: &mut Vec<BTreeSet<String>>,
) -> Result<(), String> {
    for element in elements {
        match element {
            Element::Triples(block) => {
                let own: BTreeSet<String> = block.labels.iter().cloned().collect();
                if let Some(label) = labels.iter().find_map(|l| l.intersection(&own).next()) {
                    return Err(format!("blank node _:{label} spans two triple blocks"));
                }
                labels.push(own);
                let mut vars = Vars::new();
                block
                    .triples
                    .iter()
                    .for_each(|s| statement_vars(s, &mut vars));
                if let Some(var) = vars
                    .iter()
                    .find(|v| scope.in_use.contains(*v) && !scope.in_scope.contains(*v))
                {
                    return Err(format!("?{var} is local to an earlier NOT or GROUP"));
                }
                scope.in_scope.extend(vars.iter().cloned());
                scope.in_use.extend(vars);
            }
            Element::Filter(expr) => {
                let mut vars = Vars::new();
                expr_vars(expr, &mut vars);
                if let Some(var) = vars.difference(&scope.in_scope).next() {
                    return Err(format!("FILTER uses ?{var}, which is not in scope"));
                }
            }
            Element::Assign { var, expr } => {
                let mut vars = Vars::new();
                expr_vars(expr, &mut vars);
                if let Some(read) = vars.difference(&scope.in_scope).next() {
                    return Err(format!("SET reads ?{read}, which is not in scope"));
                }
                if scope.in_use.contains(var) {
                    return Err(format!("SET assigns ?{var}, which is already in use"));
                }
                scope.in_scope.insert(var.clone());
                scope.in_use.insert(var.clone());
            }
            Element::Negation(negation) => {
                let mut inner = Scope {
                    in_scope: scope.in_scope.clone(),
                    in_use: scope.in_use.clone(),
                };
                walk(&negation.elements, &mut inner, labels)?;
                scope.in_use = inner.in_use;
            }
            Element::Group(group) => check_group(group, scope, labels)?,
            // A window only says where its elements are read, so scope runs through it
            Element::Window { elements, .. } => walk(elements, scope, labels)?,
        }
    }
    Ok(())
}

fn check_group(
    group: &Group,
    scope: &mut Scope,
    labels: &mut Vec<BTreeSet<String>>,
) -> Result<(), String> {
    let keys: Vars = group.keys.iter().cloned().collect();
    let mut inner = Scope {
        in_scope: scope.in_scope.intersection(&keys).cloned().collect(),
        in_use: scope.in_use.clone(),
    };
    walk(&group.pattern, &mut inner, labels)?;
    if let Some(key) = keys.difference(&inner.in_scope).next() {
        return Err(format!(
            "GROUP BY ?{key}, which is bound neither before nor in it"
        ));
    }
    let mut assigned = Vars::new();
    for aggregate in &group.aggregates {
        if inner.in_use.contains(&aggregate.var) || !assigned.insert(aggregate.var.clone()) {
            return Err(format!(
                "the aggregation assigns ?{}, which is already in use",
                aggregate.var
            ));
        }
        if let Some(argument) = &aggregate.argument {
            if !inner.in_scope.contains(argument) {
                return Err(format!(
                    "the aggregation reads ?{argument}, which the group pattern does not bind"
                ));
            }
        }
    }
    scope.in_use = inner.in_use;
    scope.in_use.extend(assigned.iter().cloned());
    scope.in_scope.extend(keys);
    scope.in_scope.extend(assigned);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::srl::parse_ruleset;

    fn well_formed(body: &str) -> bool {
        let text = format!("PREFIX : <http://example/> {body}");
        check(&parse_ruleset(&text, None).expect("parses")).is_ok()
    }

    #[test]
    fn negation_variables_stay_local() {
        assert!(well_formed(
            "RULE { ?s :r ?z } WHERE { ?s :p 1 . NOT { ?s :q ?y } ?s :t ?z }"
        ));
        assert!(!well_formed(
            "RULE { ?s :r 1 } WHERE { ?s :p 1 . NOT { ?s :q ?y } ?y :t 2 }"
        ));
    }

    #[test]
    fn a_group_sees_only_its_keys() {
        assert!(well_formed(
            "RULE { ?x :n ?c } WHERE { ?x :w ?v GROUP BY ?x ?v { ?v :m ?z } [ ?c := COUNT(*) ] }"
        ));
        assert!(!well_formed(
            "RULE { ?x :n ?c } WHERE { ?x :w ?v GROUP BY ?x { ?x :m ?v } [ ?c := COUNT(*) ] }"
        ));
    }

    #[test]
    fn a_blank_node_label_stays_in_one_block() {
        assert!(well_formed("RULE {} WHERE { ?s :p1 _:b . _:b :p2 ?o }"));
        assert!(!well_formed(
            "RULE {} WHERE { ?s :p _:b NOT { _:b :q ?o } }"
        ));
    }
}
