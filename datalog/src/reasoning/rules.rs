//! Matching rule premises against facts, and joining the bindings that result

use crate::reasoning::Reasoner;
use shared::dictionary::Dictionary;
use shared::join_algorithm::perform_hash_join_for_rules;
pub use shared::pattern::{construct_triple, matches_rule_pattern};
use shared::rule::{Condition, Rule};
use shared::terms::{Bindings, TriplePattern};
use shared::triple::Triple;
use std::collections::{BTreeMap, HashMap, HashSet};

/// Given a rule, a set of all facts, and a set of "changed" facts (delta)
pub fn join_rule(rule: &Rule, all_facts: &HashSet<Triple>, delta: &HashSet<Triple>) -> Bindings {
    let n = rule.premise.len();
    let mut results = Bindings::empty();

    for i in 0..n {
        for fact in delta.iter() {
            let mut binding = HashMap::new();
            if matches_rule_pattern(&rule.premise[i], fact, &mut binding) {
                let joined = join_remaining(rule, i, all_facts, binding);
                results.extend(joined);
            }
        }
    }
    results
}

/// The order to join `premises` in, starting from `first`: each next premise is the one sharing
/// the most variables with those already joined, so no join is a cross product while a connected
/// premise remains; ties keep the written order
pub fn join_order(premises: &[TriplePattern], first: usize) -> Vec<usize> {
    let mut order = Vec::with_capacity(premises.len());
    if first >= premises.len() {
        return order;
    }
    let mut bound: HashSet<&str> = shared::rule::pattern_variables(&premises[first]).collect();
    order.push(first);
    let mut remaining: Vec<usize> = (0..premises.len()).filter(|&i| i != first).collect();
    while !remaining.is_empty() {
        let shared = |i: usize| {
            shared::rule::pattern_variables(&premises[i])
                .filter(|v| bound.contains(v))
                .count()
        };
        let (position, _) = remaining
            .iter()
            .enumerate()
            .fold((0, 0), |best, (position, &i)| {
                let count = shared(i);
                if count > best.1 {
                    (position, count)
                } else {
                    best
                }
            });
        let next = remaining.remove(position);
        bound.extend(shared::rule::pattern_variables(&premises[next]));
        order.push(next);
    }
    order
}

/// Given a rule, a set of all facts, and a binding that matches some premise
pub fn join_remaining(
    rule: &Rule,
    changed_idx: usize,
    all_facts: &HashSet<Triple>,
    binding: HashMap<String, u32>,
) -> Bindings {
    let mut results = Bindings::from(vec![binding]);

    for j in join_order(&rule.premise, changed_idx).into_iter().skip(1) {
        let mut new_results = Bindings::empty();
        for partial_binding in results.into_iter() {
            for fact in all_facts.iter() {
                let mut b = partial_binding.clone();
                if matches_rule_pattern(&rule.premise[j], fact, &mut b) {
                    new_results.push(b);
                }
            }
        }
        results = new_results;
        if results.is_empty() {
            break;
        }
    }
    results
}

/// Tests a candidate binding against a rule's filters, with SPARQL FILTER semantics
pub fn evaluate_filters(
    bindings: &HashMap<String, u32>,
    filters: &[Condition],
    dict: &Dictionary,
) -> bool {
    filters
        .iter()
        .all(|filter| filter.evaluate_with_bound_ids(bindings, dict))
}

/// Extends each binding with the ways one premise can match the facts
pub fn join_premise_with_hash_join(
    premise: &TriplePattern,
    all_facts: &[Triple],
    current_bindings: Vec<BTreeMap<String, String>>,
    dict: &Dictionary,
) -> Vec<BTreeMap<String, String>> {
    perform_hash_join_for_rules(premise, all_facts, &dict, current_bindings)
}

impl Reasoner {
    /// Add a dynamic rule to the graph
    pub fn add_rule(&mut self, rule: Rule) {
        self.try_add_rule(rule).expect("rule safety check failed");
    }

    /// Add a dynamic rule to the graph, returning `Err` if it violates safety
    pub fn try_add_rule(&mut self, rule: Rule) -> Result<(), String> {
        shared::rule::check_rule_safety(&rule)?;
        let rule_id = self.rules.len();
        self.rules.push(rule.clone());
        for prem in &rule.premise {
            self.rule_index.insert_premise_pattern(prem, rule_id);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::join_order;
    use shared::terms::{Term, TriplePattern};

    fn atom(s: &str, p: u32, o: &str) -> TriplePattern {
        let term = |name: &str| Term::Variable(name.to_string());
        (term(s), Term::Constant(p), term(o))
    }

    #[test]
    fn each_premise_joins_on_a_variable_already_bound() {
        // ?road speed ?s . ?lot near ?road . ?lot occupancy ?o
        let premises = [
            atom("road", 1, "s"),
            atom("lot", 2, "road"),
            atom("lot", 3, "o"),
        ];
        assert_eq!(join_order(&premises, 0), [0, 1, 2]);
        assert_eq!(
            join_order(&premises, 2),
            [2, 1, 0],
            "from occupancy, near shares ?lot and speed shares nothing yet"
        );
        assert_eq!(
            join_order(&premises, 1),
            [1, 0, 2],
            "ties keep written order"
        );
    }

    #[test]
    fn a_disconnected_premise_comes_last() {
        let premises = [atom("a", 1, "b"), atom("x", 2, "y"), atom("b", 3, "c")];
        assert_eq!(join_order(&premises, 0), [0, 2, 1]);
    }
}
