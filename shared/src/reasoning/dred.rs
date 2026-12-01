/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Delete-and-rederive maintenance of a stratified materialisation under base fact changes
//!
//! Monotone strata are maintained by the Backward/Forward algorithm of Motik, Nenov, Piro and
//! Horrocks (AAAI 2015): a fact that may have lost a derivation is deleted only once a backward
//! search finds no other, so deletions stop where alternative derivations exist.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;

use crate::id_hash::TermBuildHasher;
use crate::triple::Triple;

/// A set of triples hashed with the id hasher
pub type TripleSet = HashSet<Triple, TermBuildHasher>;

/// A rule engine whose materialisation [`Dred`] maintains
///
/// The engine owns the fact store and evaluates its own rules over it. Strata are numbered from
/// zero and evaluated in that order; a stratum's rules read only facts that its own stratum or a
/// lower one can derive.
pub trait DredEngine {
    /// Number of strata
    fn strata(&self) -> usize;

    /// Whether a stratum's rules are monotone, so delete-and-rederive applies to them
    ///
    /// A stratum with negation, aggregation, assignments, rules without a body atom, or anything
    /// else whose conclusions can disappear when facts are added is recomputed instead.
    fn is_monotone(&self, stratum: usize) -> bool;

    /// Whether a change to `fact` can change what a stratum derives
    fn affected_by(&self, stratum: usize, fact: &Triple) -> bool;

    /// Whether a stratum also reads the base facts on their own, so that a base change leaving
    /// the store as it was still changes what it derives; such a stratum is recomputed then
    fn reads_base(&self, _stratum: usize) -> bool {
        false
    }

    /// Every conclusion of a monotone stratum's rules with at least one body atom matched in
    /// `delta` and the others in the store
    fn fire_seeded(&mut self, stratum: usize, delta: &[Triple]) -> Vec<Triple>;

    /// The body facts of every instance of a monotone stratum's rules that concludes `fact` from
    /// facts now in the store
    fn derivations(&mut self, stratum: usize, fact: &Triple) -> Vec<Vec<Triple>>;

    /// Saturates a stratum over the store, inserting what it derives, and returns every
    /// conclusion its rules reach, including those already stored
    fn recompute(&mut self, stratum: usize) -> Vec<Triple>;

    /// Whether the store holds `fact`
    fn contains(&self, fact: &Triple) -> bool;

    /// Adds `fact` to the store, returning whether it was new
    fn insert(&mut self, fact: &Triple) -> bool;

    /// Takes `fact` out of the store, returning whether it was there
    fn remove(&mut self, fact: &Triple) -> bool;
}

/// What one maintenance step changed in the store
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Change {
    /// Facts the store now holds that it did not before
    pub added: Vec<Triple>,
    /// Facts the store held before and no longer does
    pub removed: Vec<Triple>,
}

/// Net additions and removals, where a fact taken out and put back cancels
#[derive(Default)]
struct Net {
    added: TripleSet,
    removed: TripleSet,
}

impl Net {
    fn add(&mut self, fact: &Triple) {
        if !self.removed.remove(fact) {
            self.added.insert(fact.clone());
        }
    }

    fn remove(&mut self, fact: &Triple) {
        if !self.added.remove(fact) {
            self.removed.insert(fact.clone());
        }
    }

    fn touches(&self, engine: &impl DredEngine, stratum: usize) -> bool {
        self.added
            .iter()
            .chain(self.removed.iter())
            .any(|fact| engine.affected_by(stratum, fact))
    }

    fn into_change(self) -> Change {
        let mut added: Vec<Triple> = self.added.into_iter().collect();
        let mut removed: Vec<Triple> = self.removed.into_iter().collect();
        added.sort();
        removed.sort();
        Change { added, removed }
    }
}

/// The base facts and which strata derive each stored fact, kept beside an engine's store
///
/// The store holds exactly the base facts and the facts some stratum derives.
#[derive(Debug, Clone)]
pub struct Dred {
    base: TripleSet,
    owners: HashMap<Triple, Vec<usize>, TermBuildHasher>,
    /// How many facts each stratum derives
    owned: Vec<usize>,
    cutoff_share: f64,
    cutoff_floor: usize,
}

impl Default for Dred {
    fn default() -> Self {
        Dred {
            base: TripleSet::default(),
            owners: HashMap::default(),
            owned: Vec::new(),
            cutoff_share: 0.5,
            cutoff_floor: 64,
        }
    }
}

impl Dred {
    /// Materialises `base` from scratch, stratum by stratum
    pub fn load(engine: &mut impl DredEngine, base: impl IntoIterator<Item = Triple>) -> Self {
        let mut dred = Dred::default();
        for fact in base {
            engine.insert(&fact);
            dred.base.insert(fact);
        }
        for stratum in 0..engine.strata() {
            for fact in engine.recompute(stratum) {
                dred.own(&fact, stratum);
            }
        }
        dred
    }

    /// Sets when a stratum is recomputed instead: once deletions reach more than `share` of the
    /// facts it derives, and more than `floor` facts; half and 64 unless set
    pub fn set_overdeletion_cutoff(&mut self, share: f64, floor: usize) {
        self.cutoff_share = share;
        self.cutoff_floor = floor;
    }

    /// The base facts
    pub fn base(&self) -> &TripleSet {
        &self.base
    }

    /// Whether `fact` is a base fact
    pub fn is_base(&self, fact: &Triple) -> bool {
        self.base.contains(fact)
    }

    /// Whether some stratum derives `fact`
    pub fn is_derived(&self, fact: &Triple) -> bool {
        self.owners.contains_key(fact)
    }

    /// Every fact the store holds: the base facts and the derived ones
    pub fn facts(&self) -> TripleSet {
        let mut facts = self.base.clone();
        facts.extend(self.owners.keys().cloned());
        facts
    }

    /// Derived facts that are not also base facts
    pub fn derived_only(&self) -> TripleSet {
        self.owners
            .keys()
            .filter(|fact| !self.base.contains(*fact))
            .cloned()
            .collect()
    }

    /// Removes `deletions` from and adds `insertions` to the base facts, then brings every
    /// stratum up to date; a fact in both lists stays a base fact
    pub fn maintain(
        &mut self,
        engine: &mut impl DredEngine,
        insertions: &[Triple],
        deletions: &[Triple],
    ) -> Change {
        let mut net = Net::default();
        let mut suspects = vec![TripleSet::default(); engine.strata()];
        let mut rebased = TripleSet::default();
        let inserted: TripleSet = insertions.iter().cloned().collect();
        for fact in deletions {
            if inserted.contains(fact) || !self.base.remove(fact) {
                continue;
            }
            rebased.insert(fact.clone());
            match self.owners.get(fact) {
                Some(owners) => {
                    for owner in owners {
                        suspects[*owner].insert(fact.clone());
                    }
                }
                None => {
                    if engine.remove(fact) {
                        net.remove(fact);
                    }
                }
            }
        }
        for fact in insertions {
            if self.base.insert(fact.clone()) {
                rebased.insert(fact.clone());
                if engine.insert(fact) {
                    net.add(fact);
                }
            }
        }
        for stratum in 0..suspects.len() {
            let own = std::mem::take(&mut suspects[stratum]);
            let base_read = engine.reads_base(stratum)
                && rebased.iter().any(|fact| engine.affected_by(stratum, fact));
            if own.is_empty() && !base_read && !net.touches(engine, stratum) {
                continue;
            }
            if engine.is_monotone(stratum) && !base_read {
                self.backward_forward(engine, stratum, own, &mut suspects, &mut net);
            } else {
                self.recompute(engine, stratum, &mut suspects, &mut net);
            }
        }
        net.into_change()
    }

    fn own(&mut self, fact: &Triple, stratum: usize) -> bool {
        let owners = self.owners.entry(fact.clone()).or_default();
        if owners.contains(&stratum) {
            return false;
        }
        owners.push(stratum);
        if self.owned.len() <= stratum {
            self.owned.resize(stratum + 1, 0);
        }
        self.owned[stratum] += 1;
        true
    }

    fn owned_by(&self, fact: &Triple, stratum: usize) -> bool {
        self.owners
            .get(fact)
            .is_some_and(|owners| owners.contains(&stratum))
    }

    /// Whether `fact` stays in the store whatever this stratum decides: it is a base fact, or a
    /// lower stratum, already brought up to date, derives it
    fn stays(&self, fact: &Triple, stratum: usize) -> bool {
        self.base.contains(fact)
            || self
                .owners
                .get(fact)
                .is_some_and(|owners| owners.iter().any(|owner| *owner < stratum))
    }

    /// Drops a stratum's claim on `fact`, returning whether nothing keeps it in the store; a
    /// higher stratum that also claims it must check that claim again, as it may rest on this one
    fn disown(&mut self, fact: &Triple, stratum: usize, suspects: &mut [TripleSet]) -> bool {
        let Some(owners) = self.owners.get_mut(fact) else {
            return false;
        };
        let before = owners.len();
        owners.retain(|owner| *owner != stratum);
        if owners.len() < before {
            self.owned[stratum] -= 1;
        }
        if owners.is_empty() {
            self.owners.remove(fact);
            return !self.base.contains(fact);
        }
        for owner in owners.iter().filter(|owner| **owner > stratum) {
            suspects[*owner].insert(fact.clone());
        }
        false
    }

    /// Whether `fact` is one this stratum must prove again before relying on it: it derives the
    /// fact, and nothing else keeps it
    fn needs_proof(&self, fact: &Triple, stratum: usize) -> bool {
        self.owned_by(fact, stratum) && !self.stays(fact, stratum)
    }

    /// Brings a monotone stratum up to date: deletes what lost every derivation, found by
    /// backward search from what may have lost one, then derives forward from what was added
    fn backward_forward(
        &mut self,
        engine: &mut impl DredEngine,
        stratum: usize,
        own: TripleSet,
        suspects: &mut [TripleSet],
        net: &mut Net,
    ) {
        let owned = self.owned.get(stratum).copied().unwrap_or(0);
        let limit = ((owned as f64 * self.cutoff_share) as usize).max(self.cutoff_floor);
        let removed: Vec<Triple> = net.removed.iter().cloned().collect();
        let restored: Vec<Triple> = removed
            .iter()
            .filter(|fact| engine.insert(fact))
            .cloned()
            .collect();
        let mut queue: VecDeque<Triple> = engine.fire_seeded(stratum, &removed).into();
        for fact in &restored {
            engine.remove(fact);
        }
        queue.extend(own);

        let mut proof = Proof::default();
        let mut gone = Vec::new();
        while let Some(fact) = queue.pop_front() {
            if proof.deleted.contains(&fact) || !self.needs_proof(&fact, stratum) {
                continue;
            }
            self.check(engine, stratum, &fact, &mut proof);
            if proof.proved.contains(&fact) {
                continue;
            }
            queue.extend(engine.fire_seeded(stratum, std::slice::from_ref(&fact)));
            if self.disown(&fact, stratum, suspects) && engine.remove(&fact) {
                gone.push(fact.clone());
            }
            proof.failed.remove(&fact);
            proof.deleted.insert(fact);
            if proof.deleted.len() > limit {
                break;
            }
        }
        for fact in &gone {
            net.remove(fact);
        }
        if proof.deleted.len() > limit {
            self.recompute(engine, stratum, suspects, net);
            return;
        }

        let mut seed: Vec<Triple> = net.added.iter().cloned().collect();
        while !seed.is_empty() {
            let mut next = Vec::new();
            for fact in engine.fire_seeded(stratum, &seed) {
                self.own(&fact, stratum);
                if engine.insert(&fact) {
                    net.add(&fact);
                    next.push(fact);
                }
            }
            seed = next;
        }
    }

    /// Searches backward for a derivation of `fact` from facts that need no proof or are proved,
    /// proving it and what it completes when one is found; a fact checked before is not searched
    /// again
    fn check(
        &mut self,
        engine: &mut impl DredEngine,
        stratum: usize,
        fact: &Triple,
        proof: &mut Proof,
    ) {
        if !proof.checked.insert(fact.clone()) {
            return;
        }
        let mut stack = vec![Search::new(fact.clone(), engine.derivations(stratum, fact))];
        while let Some(search) = stack.last_mut() {
            if proof.proved.contains(&search.fact) {
                stack.pop();
                continue;
            }
            if search.instance == search.bodies.len() {
                // A derivation passed over while a premise was still being searched may hold now
                let holds = search.bodies.iter().any(|body| {
                    body.iter().all(|premise| {
                        proof.proved.contains(premise) || !self.needs_proof(premise, stratum)
                    })
                });
                let fact = search.fact.clone();
                stack.pop();
                if holds {
                    self.saturate(engine, stratum, fact, proof);
                } else {
                    proof.failed.insert(fact);
                }
                continue;
            }
            let body = &search.bodies[search.instance];
            if search.premise == body.len() {
                if search.holds {
                    let proved = search.fact.clone();
                    stack.pop();
                    self.saturate(engine, stratum, proved, proof);
                } else {
                    search.instance += 1;
                    search.premise = 0;
                    search.holds = true;
                }
                continue;
            }
            // Every premise is searched even once the derivation fails, so a later proof can
            // complete it
            let premise = &body[search.premise];
            if proof.proved.contains(premise) || !self.needs_proof(premise, stratum) {
                search.premise += 1;
                continue;
            }
            if !proof.checked.insert(premise.clone()) {
                search.holds &= proof.proved.contains(premise);
                search.premise += 1;
                continue;
            }
            let premise = premise.clone();
            let bodies = engine.derivations(stratum, &premise);
            stack.push(Search::new(premise, bodies));
        }
    }

    /// Proves `fact`, then every failed fact that a derivation now proves in turn
    fn saturate(
        &mut self,
        engine: &mut impl DredEngine,
        stratum: usize,
        fact: Triple,
        proof: &mut Proof,
    ) {
        let mut queue = vec![fact];
        while let Some(fact) = queue.pop() {
            proof.failed.remove(&fact);
            if !proof.proved.insert(fact.clone()) || proof.failed.is_empty() {
                continue;
            }
            for next in engine.fire_seeded(stratum, std::slice::from_ref(&fact)) {
                if !proof.failed.contains(&next) {
                    continue;
                }
                let derived = engine.derivations(stratum, &next).iter().any(|body| {
                    body.iter().all(|premise| {
                        proof.proved.contains(premise) || !self.needs_proof(premise, stratum)
                    })
                });
                if derived {
                    queue.push(next);
                }
            }
        }
    }

    fn recompute(
        &mut self,
        engine: &mut impl DredEngine,
        stratum: usize,
        suspects: &mut [TripleSet],
        net: &mut Net,
    ) {
        let previous: Vec<Triple> = self
            .owners
            .iter()
            .filter(|(_, owners)| owners.contains(&stratum))
            .map(|(fact, _)| fact.clone())
            .collect();
        let mut withdrawn = TripleSet::default();
        for fact in &previous {
            let sole = self
                .owners
                .get(fact)
                .is_some_and(|owners| owners.len() == 1);
            if sole && !self.base.contains(fact) && engine.remove(fact) {
                withdrawn.insert(fact.clone());
            }
        }
        let present_before =
            |dred: &Dred, fact: &Triple| dred.base.contains(fact) || dred.owners.contains_key(fact);

        let concluded: TripleSet = engine.recompute(stratum).into_iter().collect();
        for fact in &concluded {
            let was_present = withdrawn.remove(fact) || present_before(self, fact);
            self.own(fact, stratum);
            if !was_present {
                net.add(fact);
            }
        }
        for fact in previous {
            if !concluded.contains(&fact) {
                self.disown(&fact, stratum, suspects);
            }
        }
        for fact in withdrawn {
            net.remove(&fact);
        }
    }
}

/// What a Backward/Forward pass has learned: the facts it searched a derivation for, and those
/// it found one for
#[derive(Default)]
struct Proof {
    checked: TripleSet,
    proved: TripleSet,
    /// Checked facts found to have no derivation and taken out, which nothing can prove again
    deleted: TripleSet,
    /// Checked facts whose search ended without a derivation, which a later proof may complete
    failed: TripleSet,
}

/// One fact on the backward search stack, with the derivations left to try
struct Search {
    fact: Triple,
    bodies: Vec<Vec<Triple>>,
    instance: usize,
    premise: usize,
    /// Whether every premise of the current derivation seen so far is proved or needs no proof
    holds: bool,
}

impl Search {
    fn new(fact: Triple, bodies: Vec<Vec<Triple>>) -> Self {
        Search {
            fact,
            bodies,
            instance: 0,
            premise: 0,
            holds: true,
        }
    }
}

/// How a maintained materialisation differs from one computed from scratch
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mismatch {
    /// Facts the fresh materialisation has and the maintained one lacks
    pub missing: Vec<Triple>,
    /// Facts the maintained materialisation has and the fresh one lacks
    pub extra: Vec<Triple>,
}

impl Mismatch {
    /// The difference between a maintained and a fresh materialisation, if there is one
    pub fn between(maintained: &TripleSet, fresh: &TripleSet) -> Option<Mismatch> {
        let mut missing: Vec<Triple> = fresh.difference(maintained).cloned().collect();
        let mut extra: Vec<Triple> = maintained.difference(fresh).cloned().collect();
        if missing.is_empty() && extra.is_empty() {
            return None;
        }
        missing.sort();
        extra.sort();
        Some(Mismatch { missing, extra })
    }
}

impl fmt::Display for Mismatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let show = |triples: &[Triple]| {
            triples
                .iter()
                .map(|t| format!("({} {} {})", t.subject, t.predicate, t.object))
                .collect::<Vec<_>>()
                .join(" ")
        };
        write!(
            f,
            "missing [{}], extra [{}]",
            show(&self.missing),
            show(&self.extra)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A propositional rule: every `positive` atom holds and no `negative` atom does
    struct Rule {
        positive: Vec<u32>,
        negative: Vec<u32>,
        head: u32,
    }

    /// Atoms are triples `(atom, 0, 0)`; stratum `i` holds `strata[i]`
    struct Toy {
        strata: Vec<Vec<Rule>>,
        store: TripleSet,
    }

    fn atom(id: u32) -> Triple {
        Triple {
            subject: id,
            predicate: 0,
            object: 0,
        }
    }

    fn rule(positive: &[u32], negative: &[u32], head: u32) -> Rule {
        Rule {
            positive: positive.to_vec(),
            negative: negative.to_vec(),
            head,
        }
    }

    impl Toy {
        fn new(strata: Vec<Vec<Rule>>) -> Self {
            Toy {
                strata,
                store: TripleSet::default(),
            }
        }

        fn holds(&self, rule: &Rule) -> bool {
            rule.positive.iter().all(|a| self.store.contains(&atom(*a)))
                && rule
                    .negative
                    .iter()
                    .all(|a| !self.store.contains(&atom(*a)))
        }
    }

    impl DredEngine for Toy {
        fn strata(&self) -> usize {
            self.strata.len()
        }

        fn is_monotone(&self, stratum: usize) -> bool {
            self.strata[stratum]
                .iter()
                .all(|r| r.negative.is_empty() && !r.positive.is_empty())
        }

        fn affected_by(&self, stratum: usize, fact: &Triple) -> bool {
            self.strata[stratum].iter().any(|r| {
                r.positive
                    .iter()
                    .chain(r.negative.iter())
                    .any(|a| *a == fact.subject)
            })
        }

        fn fire_seeded(&mut self, stratum: usize, delta: &[Triple]) -> Vec<Triple> {
            let seeds: TripleSet = delta.iter().cloned().collect();
            self.strata[stratum]
                .iter()
                .filter(|r| r.positive.iter().any(|a| seeds.contains(&atom(*a))))
                .filter(|r| self.holds(r))
                .map(|r| atom(r.head))
                .collect()
        }

        fn derivations(&mut self, stratum: usize, fact: &Triple) -> Vec<Vec<Triple>> {
            self.strata[stratum]
                .iter()
                .filter(|r| atom(r.head) == *fact && self.holds(r))
                .map(|r| r.positive.iter().map(|a| atom(*a)).collect())
                .collect()
        }

        fn recompute(&mut self, stratum: usize) -> Vec<Triple> {
            let mut concluded = TripleSet::default();
            loop {
                let fired: Vec<Triple> = self.strata[stratum]
                    .iter()
                    .filter(|r| self.holds(r))
                    .map(|r| atom(r.head))
                    .collect();
                let before = concluded.len();
                for fact in fired {
                    self.store.insert(fact.clone());
                    concluded.insert(fact);
                }
                if concluded.len() == before {
                    return concluded.into_iter().collect();
                }
            }
        }

        fn contains(&self, fact: &Triple) -> bool {
            self.store.contains(fact)
        }

        fn insert(&mut self, fact: &Triple) -> bool {
            self.store.insert(fact.clone())
        }

        fn remove(&mut self, fact: &Triple) -> bool {
            self.store.remove(fact)
        }
    }

    type Program = fn() -> Vec<Vec<Rule>>;

    /// Applies each step, checking after every one against a fresh run on the same base
    fn check_each_step(program: Program, initial: &[u32], steps: &[(&[u32], &[u32])]) {
        check_each_step_with(program, initial, steps, None);
    }

    /// As [`check_each_step`], with the overdeletion cutoff set when given
    fn check_each_step_with(
        program: Program,
        initial: &[u32],
        steps: &[(&[u32], &[u32])],
        cutoff: Option<(f64, usize)>,
    ) {
        let mut engine = Toy::new(program());
        let mut dred = Dred::load(&mut engine, initial.iter().map(|a| atom(*a)));
        if let Some((share, floor)) = cutoff {
            dred.set_overdeletion_cutoff(share, floor);
        }
        for (number, (insert, delete)) in steps.iter().enumerate() {
            let insert: Vec<Triple> = insert.iter().map(|a| atom(*a)).collect();
            let delete: Vec<Triple> = delete.iter().map(|a| atom(*a)).collect();
            dred.maintain(&mut engine, &insert, &delete);
            let mut fresh_engine = Toy::new(program());
            let fresh = Dred::load(&mut fresh_engine, dred.base().iter().cloned());
            assert_eq!(
                engine.store,
                dred.facts(),
                "step {number}: store and ownership"
            );
            if let Some(mismatch) = Mismatch::between(&engine.store, &fresh_engine.store) {
                panic!("step {number} (+{insert:?} -{delete:?}): {mismatch}");
            }
            assert_eq!(
                fresh.facts(),
                fresh_engine.store,
                "step {number}: fresh run"
            );
        }
    }

    fn diamond() -> Vec<Vec<Rule>> {
        vec![vec![
            rule(&[1], &[], 2),
            rule(&[1], &[], 3),
            rule(&[2], &[], 4),
            rule(&[3], &[], 4),
        ]]
    }

    fn cycle() -> Vec<Vec<Rule>> {
        vec![vec![
            rule(&[1], &[], 2),
            rule(&[2], &[], 3),
            rule(&[3], &[], 2),
            rule(&[3], &[], 1),
        ]]
    }

    fn negation() -> Vec<Vec<Rule>> {
        vec![
            vec![rule(&[1], &[], 2), rule(&[2], &[], 3)],
            vec![rule(&[4], &[3], 5), rule(&[5], &[], 6)],
            vec![rule(&[6], &[], 7), rule(&[7], &[], 8)],
        ]
    }

    #[test]
    fn a_fact_with_another_derivation_survives_a_deletion() {
        check_each_step(
            diamond,
            &[1],
            &[(&[2], &[]), (&[], &[1]), (&[], &[2]), (&[1], &[])],
        );
    }

    #[test]
    fn a_cycle_does_not_keep_itself_alive() {
        check_each_step(
            cycle,
            &[1],
            &[(&[], &[1]), (&[2], &[]), (&[], &[2]), (&[1], &[1])],
        );
    }

    #[test]
    fn a_deleted_base_fact_that_is_also_derived_goes_when_its_derivation_rests_on_it() {
        check_each_step(cycle, &[1, 3], &[(&[], &[3]), (&[], &[1])]);
    }

    #[test]
    fn deleting_a_negated_fact_adds_conclusions_above_it() {
        check_each_step(
            negation,
            &[1, 4],
            &[
                (&[], &[1]),
                (&[1], &[]),
                (&[], &[4]),
                (&[4], &[1]),
                (&[3], &[]),
            ],
        );
    }

    fn layered() -> Vec<Vec<Rule>> {
        vec![
            vec![
                rule(&[1], &[], 2),
                rule(&[2, 3], &[], 4),
                rule(&[4], &[], 1),
                rule(&[5], &[], 3),
                rule(&[4], &[], 6),
            ],
            vec![rule(&[6], &[7], 8), rule(&[1], &[8], 9)],
            vec![
                rule(&[9], &[], 10),
                rule(&[10], &[], 9),
                rule(&[8, 2], &[], 10),
            ],
        ]
    }

    /// Atom 3 is derived by strata 0, 2 and 3; each stratum reads only what it or lower ones derive
    fn shared_heads() -> Vec<Vec<Rule>> {
        vec![
            vec![rule(&[1], &[], 2), rule(&[2], &[], 3)],
            vec![rule(&[4], &[2], 5), rule(&[5], &[], 6)],
            vec![rule(&[], &[6], 3), rule(&[], &[6], 7)],
            vec![
                rule(&[3], &[], 8),
                rule(&[8], &[], 3),
                rule(&[7, 8], &[], 9),
                rule(&[9], &[], 3),
            ],
            vec![rule(&[3], &[7], 11), rule(&[9], &[10], 12)],
        ]
    }

    /// Random recursive programs, many derivations per atom and cycles among them, so a backward
    /// search meets premises it is still searching and ones it gave up on
    #[test]
    fn random_recursive_programs_match_a_fresh_run_after_every_step() {
        thread_local! {
            static PROGRAM: std::cell::RefCell<Vec<(Vec<u32>, u32)>> = Default::default();
        }
        fn program() -> Vec<Vec<Rule>> {
            PROGRAM.with(|p| {
                vec![p
                    .borrow()
                    .iter()
                    .map(|(body, head)| rule(body, &[], *head))
                    .collect()]
            })
        }
        for seed in 1..=300u64 {
            let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
            let mut next = move |bound: u64| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state % bound) as u32
            };
            let rules: Vec<(Vec<u32>, u32)> = (0..14)
                .map(|_| {
                    let body = (0..1 + next(2)).map(|_| 1 + next(8)).collect();
                    (body, 1 + next(8))
                })
                .collect();
            PROGRAM.with(|p| *p.borrow_mut() = rules);
            let steps: Vec<(Vec<u32>, Vec<u32>)> = (0..40)
                .map(|_| {
                    let insert = (0..next(3)).map(|_| 1 + next(8)).collect();
                    let delete = (0..next(3)).map(|_| 1 + next(8)).collect();
                    (insert, delete)
                })
                .collect();
            let steps: Vec<(&[u32], &[u32])> = steps
                .iter()
                .map(|(i, d)| (i.as_slice(), d.as_slice()))
                .collect();
            let initial: Vec<u32> = (1..=8).filter(|_| next(2) == 0).collect();
            check_each_step_with(program, &initial, &steps, Some((f64::INFINITY, usize::MAX)));
        }
    }

    #[test]
    fn random_changes_match_a_fresh_run_after_every_step() {
        for program in [layered as Program, shared_heads] {
            for seed in 1..=40u64 {
                let mut state = seed.wrapping_mul(0x2545_f491_4f6c_dd1d);
                let mut next = move |bound: u64| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    (state % bound) as u32
                };
                let steps: Vec<(Vec<u32>, Vec<u32>)> = (0..150)
                    .map(|_| {
                        let insert = (0..next(4)).map(|_| 1 + next(12)).collect();
                        let delete = (0..next(4)).map(|_| 1 + next(12)).collect();
                        (insert, delete)
                    })
                    .collect();
                let steps: Vec<(&[u32], &[u32])> = steps
                    .iter()
                    .map(|(i, d)| (i.as_slice(), d.as_slice()))
                    .collect();
                for cutoff in [None, Some((0.0, 0)), Some((f64::INFINITY, usize::MAX))] {
                    check_each_step_with(program, &[1, 3, 7], &steps, cutoff);
                }
            }
        }
    }
}
