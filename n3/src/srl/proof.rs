/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Proofs of what a SPARQL 1.2 RL run infers, in the `pe:` proof vocabulary N3 proofs use, with
//! the evidence negation, grouping, assignment and filters rest on
//!
//! Every inferred triple is a claim, and every triple a step uses gets a step of its own: a rule
//! step names the rule, the solution it fired with and the triples it matched; an input triple is
//! a fact with its source. What `pe:` has no term for is written in the `srlp:` vocabulary: a
//! negated pattern under the step's solution, which held no match when the rule ran; a group's
//! members and aggregates; an assignment's value; a filter that held; and the rule's stratum.
//! Groups and negations read only what lower strata derived, so the proof re-evaluates a group
//! on the final graph to list its members.

use super::engine::{Compiled, ProvedRun, SrlReasoner, Step};
use super::output::{write_node, write_statement};
use crate::reasoner::instantiate;
use crate::rules::Atom;
use crate::syntax::srl::{Element, Rule};
use crate::syntax::{escape_string, Node, Statement};
use shared::terms::Binding;
use shared::triple::Triple;
use std::collections::{HashMap, HashSet};

/// The proof vocabulary N3 proofs use
const PE: &str = "https://eyereasoner.github.io/pe#";
/// Kolibrie's terms for the evidence SPARQL 1.2 RL steps add
const SRLP: &str = "urn:kolibrie:srl-proof#";

/// Writes terms with blank nodes named alike across the whole proof
struct Writer<'a> {
    reasoner: &'a SrlReasoner,
    names: HashMap<String, usize>,
}

impl Writer<'_> {
    fn node(&mut self, node: &Node) -> String {
        let mut out = String::new();
        write_node(node, &mut self.names, &mut out);
        out
    }

    fn triple(&mut self, triple: &Triple) -> String {
        let mut out = String::new();
        write_statement(
            &self.reasoner.store.statement(triple),
            &mut self.names,
            &mut out,
        );
        out
    }

    fn formula(&mut self, triples: &[Triple]) -> String {
        let inner: Vec<String> = triples.iter().map(|t| self.triple(t)).collect();
        format!("{{ {} . }}", inner.join(" . "))
    }

    /// A pattern with the solution's values in place of the variables it binds
    fn pattern(&mut self, statements: &[Statement], binding: &Binding) -> String {
        let substitute = |node: &Node| -> Node {
            let name = match node {
                Node::Var(name) => name.clone(),
                Node::Blank(label) => format!("_:{label}"),
                other => return other.clone(),
            };
            match binding.get(&name) {
                Some(&id) => self.reasoner.store.node(id),
                None => node.clone(),
            }
        };
        let rendered: Vec<Statement> = statements
            .iter()
            .map(|s| {
                Statement::new(
                    substitute(&s.subject),
                    substitute(&s.predicate),
                    substitute(&s.object),
                )
            })
            .collect();
        let inner: Vec<String> = rendered
            .iter()
            .map(|s| {
                let mut out = String::new();
                write_statement(s, &mut self.names, &mut out);
                out
            })
            .collect();
        format!("{{ {} . }}", inner.join(" . "))
    }
}

impl SrlReasoner {
    /// A `pe:` proof of what the last run inferred: the claims, then one step for every triple
    /// they rest on
    ///
    /// [`SrlReasoner::enable_proofs`] must have been called before loading; without it, or before
    /// any run, the proof holds the claims alone.
    pub fn proof(&mut self) -> String {
        let claims = self.inferred.clone();
        let Some(proved) = self.proofs.as_mut().and_then(|p| p.run.take()) else {
            let mut writer = Writer {
                reasoner: self,
                names: HashMap::new(),
            };
            let lines: Vec<String> = claims.iter().map(|t| writer.triple(t) + " .").collect();
            return format!("@prefix pe: <{PE}> .\n\n{}\n", lines.join("\n"));
        };
        let mut steps = Vec::new();
        let mut done = HashSet::new();
        let mut stack: Vec<Triple> = claims.iter().rev().cloned().collect();
        let mut names = HashMap::new();
        while let Some(triple) = stack.pop() {
            if !done.insert(triple.clone()) {
                continue;
            }
            let (text, uses) = self.step(&triple, &proved, &mut names);
            steps.push(text);
            stack.extend(uses.into_iter().rev());
        }
        let mut writer = Writer {
            reasoner: self,
            names,
        };
        let claim_lines: Vec<String> = claims.iter().map(|t| writer.triple(t) + " .").collect();
        if let Some(proofs) = self.proofs.as_mut() {
            proofs.run = Some(proved);
        }
        format!(
            "@prefix pe: <{PE}> .\n@prefix srlp: <{SRLP}> .\n\n{}\n\n{}",
            claim_lines.join("\n"),
            steps.join("\n")
        )
    }

    /// The step for one triple, and the triples it uses
    fn step(
        &mut self,
        triple: &Triple,
        proved: &ProvedRun,
        names: &mut HashMap<String, usize>,
    ) -> (String, Vec<Triple>) {
        let derivation = self
            .proofs
            .as_ref()
            .and_then(|p| p.derivations.get(triple).cloned());
        if let Some((rule, binding)) = derivation {
            return self.rule_step(triple, rule, &binding, proved, names);
        }
        let source = self.proofs.as_ref().map_or_else(
            || "the base graph".to_string(),
            |p| {
                if p.data.contains(triple) && !p.labels.contains_key(triple) {
                    "the rule set's DATA blocks".to_string()
                } else {
                    p.labels
                        .get(triple)
                        .cloned()
                        .unwrap_or_else(|| p.source_label.clone())
                }
            },
        );
        let mut writer = Writer {
            reasoner: self,
            names: std::mem::take(names),
        };
        let text = format!(
            "{}\n  pe:fact \"{}\".\n",
            writer.formula(std::slice::from_ref(triple)),
            escape_string(&source)
        );
        *names = writer.names;
        (text, Vec::new())
    }

    fn rule_step(
        &mut self,
        triple: &Triple,
        index: usize,
        binding: &Binding,
        proved: &ProvedRun,
        names: &mut HashMap<String, usize>,
    ) -> (String, Vec<Triple>) {
        let rule = &proved.set.rules[index];
        let compiled = &proved.rules[index];
        let mut uses = Vec::new();
        let mut evidence = Vec::new();
        self.evidence(
            rule,
            compiled,
            binding,
            proved,
            &mut uses,
            &mut evidence,
            names,
        );
        let mut writer = Writer {
            reasoner: self,
            names: std::mem::take(names),
        };
        let mut text = format!(
            "{}\n  pe:rule {}",
            writer.formula(std::slice::from_ref(triple)),
            index + 1
        );
        if let Some(name) = &rule.name {
            text.push_str(&format!(";\n  srlp:ruleName <{name}>"));
        }
        text.push_str(&format!(";\n  srlp:stratum {}", proved.strata[index]));
        let mut bound: Vec<(&String, &u32)> = binding
            .iter()
            .filter(|(name, _)| !name.starts_with("_:"))
            .collect();
        bound.sort();
        if !bound.is_empty() {
            let pairs: Vec<String> = bound
                .into_iter()
                .map(|(name, &id)| {
                    let value = writer.node(&writer.reasoner.store.node(id));
                    format!("[ pe:var \"{}\"; pe:value {value} ]", escape_string(name))
                })
                .collect();
            text.push_str(";\n  pe:binding\n    ");
            text.push_str(&pairs.join(",\n    "));
        }
        let used: Vec<String> = uses
            .iter()
            .map(|t| writer.formula(std::slice::from_ref(t)))
            .collect();
        if !used.is_empty() {
            text.push_str(";\n  pe:uses\n    ");
            text.push_str(&used.join(",\n    "));
        }
        for line in evidence {
            text.push_str(";\n  ");
            text.push_str(&line);
        }
        text.push_str(".\n");
        *names = writer.names;
        let mut needed = uses;
        needed.extend(self.group_members_used(rule, compiled, binding, proved));
        (text, needed)
    }

    /// The triples a rule's triple blocks matched under `binding`, and the evidence lines for its
    /// filters, assignments, negations and groups, in the order the rule writes them
    #[allow(clippy::too_many_arguments)]
    fn evidence(
        &mut self,
        rule: &Rule,
        compiled: &Compiled,
        binding: &Binding,
        proved: &ProvedRun,
        uses: &mut Vec<Triple>,
        evidence: &mut Vec<String>,
        names: &mut HashMap<String, usize>,
    ) {
        for (element, step) in rule.body.iter().zip(&compiled.steps) {
            match (element, step) {
                (Element::Triples(_), Step::Match(atoms)) => {
                    uses.extend(self.ground_atoms(atoms, binding));
                }
                (Element::Filter(expr), _) => evidence.push(format!(
                    "srlp:filter \"{}\"",
                    escape_string(&filter_text(expr))
                )),
                (Element::Assign { var, expr }, _) => {
                    let mut writer = Writer {
                        reasoner: self,
                        names: std::mem::take(names),
                    };
                    let value = binding
                        .get(var)
                        .map(|&id| writer.node(&writer.reasoner.store.node(id)))
                        .unwrap_or_else(|| "\"unbound\"".to_string());
                    *names = writer.names;
                    evidence.push(format!(
                        "srlp:assigns [ pe:var \"{}\"; srlp:expression \"{}\"; pe:value {value} ]",
                        escape_string(var),
                        escape_string(&expr.to_string())
                    ));
                }
                (Element::Negation(negation), _) => {
                    let mut writer = Writer {
                        reasoner: self,
                        names: std::mem::take(names),
                    };
                    let mut parts = Vec::new();
                    let triples: Vec<Statement> = negation
                        .elements
                        .iter()
                        .flat_map(|e| match e {
                            Element::Triples(block) => block.triples.clone(),
                            _ => Vec::new(),
                        })
                        .collect();
                    parts.push(format!(
                        "srlp:pattern {}",
                        writer.pattern(&triples, binding)
                    ));
                    for inner in &negation.elements {
                        if let Element::Filter(expr) = inner {
                            parts.push(format!(
                                "srlp:filter \"{}\"",
                                escape_string(&filter_text(expr))
                            ));
                        }
                    }
                    if negation.ground || rule.ground {
                        parts.push("srlp:graph srlp:baseGraph".to_string());
                    }
                    *names = writer.names;
                    evidence.push(format!("srlp:negation [ {} ]", parts.join("; ")));
                }
                (Element::Group(group), Step::Group { steps, .. }) => {
                    let rows = self.group_rows(&group.keys, steps, binding, rule.ground, proved);
                    let member_triples: Vec<Vec<Triple>> = rows
                        .iter()
                        .map(|row| self.ground_group(steps, row))
                        .collect();
                    let mut writer = Writer {
                        reasoner: self,
                        names: std::mem::take(names),
                    };
                    let mut parts = Vec::new();
                    if !group.keys.is_empty() {
                        let keys: Vec<String> = group
                            .keys
                            .iter()
                            .map(|k| format!("\"{}\"", escape_string(k)))
                            .collect();
                        parts.push(format!("srlp:by ({})", keys.join(" ")));
                    }
                    let members: Vec<String> = member_triples
                        .iter()
                        .map(|triples| writer.formula(triples))
                        .collect();
                    if !members.is_empty() {
                        parts.push(format!("srlp:member\n      {}", members.join(",\n      ")));
                    }
                    for aggregate in &group.aggregates {
                        let value = binding
                            .get(&aggregate.var)
                            .map(|&id| writer.node(&writer.reasoner.store.node(id)))
                            .unwrap_or_else(|| "\"unbound\"".to_string());
                        let argument = match &aggregate.argument {
                            Some(var) => format!("?{var}"),
                            None => "*".to_string(),
                        };
                        let distinct = if aggregate.distinct { "DISTINCT " } else { "" };
                        parts.push(format!(
                            "srlp:aggregate [ pe:var \"{}\"; srlp:function \"{}({distinct}{argument})\"; pe:value {value} ]",
                            escape_string(&aggregate.var),
                            aggregate.function
                        ));
                    }
                    *names = writer.names;
                    evidence.push(format!("srlp:group [ {} ]", parts.join(";\n    ")));
                }
                _ => {}
            }
        }
    }

    /// The triples group members matched, which the step uses and so must justify
    fn group_members_used(
        &mut self,
        rule: &Rule,
        compiled: &Compiled,
        binding: &Binding,
        proved: &ProvedRun,
    ) -> Vec<Triple> {
        let mut used = Vec::new();
        for (element, step) in rule.body.iter().zip(&compiled.steps) {
            if let (Element::Group(group), Step::Group { steps, .. }) = (element, step) {
                for row in self.group_rows(&group.keys, steps, binding, rule.ground, proved) {
                    used.extend(self.ground_group(steps, &row));
                }
            }
        }
        used
    }

    /// The group pattern's solutions in the group of `binding`'s key values
    fn group_rows(
        &mut self,
        keys: &[String],
        steps: &[Step],
        binding: &Binding,
        ground: bool,
        proved: &ProvedRun,
    ) -> Vec<Binding> {
        let restricted: Binding = keys
            .iter()
            .filter_map(|k| binding.get(k).map(|&v| (k.clone(), v)))
            .collect();
        self.run_steps(steps, ground, vec![restricted], None, &proved.run)
            .into_iter()
            .filter(|row| keys.iter().all(|k| row.get(k) == binding.get(k)))
            .collect()
    }

    /// The triples a group pattern's triple blocks matched under one of its solutions
    fn ground_group(&mut self, steps: &[Step], row: &Binding) -> Vec<Triple> {
        let mut triples = Vec::new();
        for step in steps {
            if let Step::Match(atoms) = step {
                triples.extend(self.ground_atoms(atoms, row));
            }
        }
        triples
    }

    /// Body atoms with every variable bound, as the triples they matched
    fn ground_atoms(&mut self, atoms: &[Atom], binding: &Binding) -> Vec<Triple> {
        // Body atoms hold no existentials, so nothing is minted
        let mut fresh = 0;
        let mut witnesses = HashMap::new();
        atoms
            .iter()
            .filter_map(|atom| {
                let mut at = |p| {
                    instantiate(
                        &mut self.store,
                        &mut fresh,
                        "_:kolibrie-srl-proof-",
                        p,
                        binding,
                        &mut witnesses,
                    )
                };
                Some(Triple {
                    subject: at(&atom.subject)?,
                    predicate: at(&atom.predicate)?,
                    object: at(&atom.object)?,
                })
            })
            .collect()
    }
}

/// A FILTER as SPARQL writes it, without doubling the brackets of an operation
fn filter_text(expr: &crate::syntax::srl::Expr) -> String {
    let text = expr.to_string();
    if text.starts_with('(') {
        format!("FILTER{text}")
    } else {
        format!("FILTER({text})")
    }
}

#[cfg(test)]
mod tests {
    use crate::srl::{parse_ruleset, parse_turtle, SrlReasoner};

    const RULES: &str = "PREFIX : <http://example/>
        DATA { :d a :Person }
        RULE { ?x :anc ?y } WHERE { ?x :parent ?y }
        RULE { ?x :anc ?z } WHERE { ?x :parent/:anc ?z }
        RULE { ?x a :Root } WHERE { ?x a :Person NOT { ?x :parent ?p } }
        RULE { ?x :ancestors ?n } WHERE { ?x a :Person GROUP BY ?x { ?x :anc ?a } [ ?n := COUNT(*) ] }
        RULE { ?x :rank ?r } WHERE { ?x :ancestors ?n FILTER(?n > 0) SET(?r := ?n * 10) }";
    const DATA: &str = "PREFIX : <http://example/>
        :a :parent :b . :b :parent :c . :a a :Person . :b a :Person . :c a :Person .";

    fn proof(enable: bool) -> String {
        let mut reasoner = SrlReasoner::new();
        if enable {
            reasoner.enable_proofs();
            reasoner.set_source_label("family.ttl");
        }
        reasoner
            .load(&parse_turtle(DATA, None).expect("data"))
            .expect("loads");
        reasoner
            .infer(&parse_ruleset(RULES, None).expect("rules"))
            .expect("infers");
        reasoner.proof()
    }

    #[test]
    fn every_claim_has_a_step_down_to_the_facts() {
        let proof = proof(true);
        let document = crate::parse_document(&proof, None).expect("a proof is N3");
        let steps = document
            .statements
            .iter()
            .filter(|s| matches!(&s.subject, crate::syntax::Node::Formula(_)))
            .filter(|s| {
                s.predicate.to_string().contains("pe#rule")
                    || s.predicate.to_string().contains("pe#fact")
            })
            .count();
        // 10 claims, each a step, plus a fact step for every input triple they rest on
        assert!(steps >= 10, "{proof}");
        assert!(proof.contains("pe:fact \"family.ttl\""), "{proof}");
        assert!(
            proof.contains("pe:fact \"the rule set's DATA blocks\""),
            "{proof}"
        );
        assert!(!proof.contains("pe:unproven"), "{proof}");
    }

    #[test]
    fn negation_groups_assignments_and_filters_have_their_evidence() {
        let proof = proof(true);
        assert!(
            proof.contains("srlp:negation [ srlp:pattern { <http://example/c> <http://example/parent> ?p . } ]"),
            "{proof}"
        );
        assert!(proof.contains("srlp:function \"COUNT(*)\""), "{proof}");
        assert!(
            proof.contains("{ <http://example/a> <http://example/anc> <http://example/c> . }"),
            "a group member is listed: {proof}"
        );
        assert!(proof.contains("srlp:filter \"FILTER(?n > 0)\""), "{proof}");
        assert!(proof.contains("srlp:expression \"(?n * 10)\""), "{proof}");
        assert!(proof.contains("srlp:stratum 2"), "{proof}");
    }

    #[test]
    fn without_proofs_enabled_only_the_claims_are_written() {
        let proof = proof(false);
        assert!(!proof.contains("pe:rule"), "{proof}");
        assert!(proof.contains("<http://example/rank>"), "{proof}");
    }
}
