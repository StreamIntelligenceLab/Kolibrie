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
//! Monotone strata are maintained by the Forward/Backward/Forward algorithm of Motik, Nenov, Piro
//! and Horrocks ("Maintenance of datalog materialisations revisited", AIJ 2019): a fact that may
//! have lost a derivation is deleted only once a backward search finds no other, so deletions stop
//! where alternative derivations exist; a search over budget is given up, and the fact deleted and
//! rederived as delete and rederive would.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::ops::ControlFlow;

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

    /// Whether a stratum's rules are monotone in what the stratum itself derives, so
    /// Forward/Backward/Forward applies to them
    ///
    /// Negation is allowed when what it reads comes from lower strata or the base facts only;
    /// [`DredEngine::fire_negated`] then seeds rules on changes to it. A stratum with aggregation,
    /// assignments, rules without a body atom, or anything else whose conclusions can disappear
    /// when facts are added is recomputed instead.
    fn is_monotone(&self, stratum: usize) -> bool;

    /// Whether a change to `fact` can change what a stratum derives
    fn affected_by(&self, stratum: usize, fact: &Triple) -> bool;

    /// Whether some rule of a stratum reads what a rule of the stratum concludes; a stratum that
    /// does not can have its derivations counted
    fn is_recursive(&self, _stratum: usize) -> bool {
        true
    }

    /// For a monotone stratum without recursion, after `added` entered the store and `removed`
    /// left it, one conclusion for each distinct rule instance that fires now and did not, and
    /// one for each that fired and does not, or `None` when the engine does not count instances
    ///
    /// [`with_old_store`] shows the store as it was. An instance with a body fact in `added` did
    /// not fire before, and one with a body fact in `removed` does not fire now; one found only
    /// through a negated pattern must be checked in the other state too.
    fn count_changes(
        &mut self,
        _stratum: usize,
        _added: &[Triple],
        _removed: &[Triple],
    ) -> Option<(Vec<Triple>, Vec<Triple>)> {
        None
    }

    /// One conclusion for each instance of a monotone stratum's rules that fires over the store,
    /// without storing any, or `None` when the engine does not count instances
    fn instances(&mut self, _stratum: usize) -> Option<Vec<Triple>> {
        None
    }

    /// Whether a stratum also reads the base facts on their own, so that a base change leaving
    /// the store as it was still changes what it derives; such a stratum is recomputed then
    fn reads_base(&self, _stratum: usize) -> bool {
        false
    }

    /// Every conclusion of a monotone stratum's rules with at least one body atom matched in
    /// `delta` and the others in the store
    fn fire_seeded(&mut self, stratum: usize, delta: &[Triple]) -> Vec<Triple>;

    /// The conclusions of a stratum's rule instances where a negated pattern matches a fact in
    /// `delta` and the positive premises are matched in the store
    ///
    /// With `checked`, every negation is evaluated over the store as it is, so the result is
    /// exactly what newly fires after `delta` left the store. Without it negations are not
    /// evaluated at all, which over-approximates what stopped firing after `delta` entered it.
    fn fire_negated(&mut self, _stratum: usize, _delta: &[Triple], _checked: bool) -> Vec<Triple> {
        Vec::new()
    }

    /// Calls `visit` with the body facts of each instance of a monotone stratum's `rules` that
    /// concludes `fact` from facts now in the store, one at a time, stopping once `visit` breaks
    fn derivations(
        &mut self,
        stratum: usize,
        fact: &Triple,
        rules: Rules,
        visit: &mut dyn FnMut(&[Triple]) -> ControlFlow<()>,
    ) -> ControlFlow<()>;

    /// Saturates a stratum over the store, inserting what it derives, and returns every
    /// conclusion its rules reach, including those already stored
    fn recompute(&mut self, stratum: usize) -> Vec<Triple>;

    /// Brings a stratum that is not monotone up to date without recomputing it, after `added`
    /// entered the store and `removed` left it, by recomputing only the groups of its
    /// aggregates those facts can change
    ///
    /// Returns what the stratum now concludes that it did not, and what it no longer concludes,
    /// without touching the store; `None` has the stratum recomputed instead. Only a stratum
    /// that reads nothing it derives itself can be maintained this way.
    fn maintain_groups(
        &mut self,
        _stratum: usize,
        _added: &[Triple],
        _removed: &[Triple],
    ) -> Option<Change> {
        None
    }

    /// Whether the store holds `fact`
    fn contains(&self, fact: &Triple) -> bool;

    /// Adds `fact` to the store, returning whether it was new
    fn insert(&mut self, fact: &Triple) -> bool;

    /// Takes `fact` out of the store, returning whether it was there
    fn remove(&mut self, fact: &Triple) -> bool;
}

/// Runs `inspect` over the store as it was before `added` entered it and `removed` left it, then
/// puts the store back
pub fn with_old_store<E: DredEngine + ?Sized, R>(
    engine: &mut E,
    added: &[Triple],
    removed: &[Triple],
    inspect: impl FnOnce(&mut E) -> R,
) -> R {
    let restored: Vec<&Triple> = removed.iter().filter(|fact| engine.insert(fact)).collect();
    let hidden: Vec<&Triple> = added.iter().filter(|fact| engine.remove(fact)).collect();
    let result = inspect(engine);
    for fact in hidden {
        engine.insert(fact);
    }
    for fact in restored {
        engine.remove(fact);
    }
    result
}

/// Which rules of a stratum [`DredEngine::derivations`] looks at
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rules {
    /// Every rule of the stratum
    All,
    /// Rules with a body atom that a rule of the same stratum can conclude
    Recursive,
    /// Rules whose body reads only what lower strata or the base facts hold
    Nonrecursive,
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
    owners: HashMap<Triple, Vec<Owner>, TermBuildHasher>,
    /// How many facts each stratum derives
    owned: Vec<usize>,
    /// Whether each stratum's derivations are counted, in each owner's count of what it derives
    counted: Vec<bool>,
    cutoff_share: f64,
    cutoff_floor: usize,
    backward_budget: Option<usize>,
}

/// A stratum's claim on a fact
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Owner {
    stratum: usize,
    /// How many of the stratum's rule instances conclude the fact, when the stratum counts them
    count: u32,
}

impl Default for Dred {
    fn default() -> Self {
        Dred {
            base: TripleSet::default(),
            owners: HashMap::default(),
            owned: Vec::new(),
            counted: Vec::new(),
            cutoff_share: 0.5,
            cutoff_floor: 64,
            backward_budget: None,
        }
    }
}

impl Dred {
    /// Materialises `base` from scratch, stratum by stratum
    pub fn load(engine: &mut impl DredEngine, base: impl IntoIterator<Item = Triple>) -> Self {
        Dred::load_counting(engine, base, false)
    }

    /// As [`Dred::load`], and with `counting` set, keeps for each monotone stratum without
    /// recursion how many rule instances conclude each fact, so that it is maintained by counting
    /// rather than by searching for other derivations
    pub fn load_counting(
        engine: &mut impl DredEngine,
        base: impl IntoIterator<Item = Triple>,
        counting: bool,
    ) -> Self {
        let mut dred = Dred::default();
        for fact in base {
            engine.insert(&fact);
            dred.base.insert(fact);
        }
        dred.counted = vec![false; engine.strata()];
        for stratum in 0..engine.strata() {
            let countable = counting
                && engine.is_monotone(stratum)
                && !engine.is_recursive(stratum)
                && !engine.reads_base(stratum);
            if let Some(instances) = countable.then(|| engine.instances(stratum)).flatten() {
                dred.counted[stratum] = true;
                for fact in instances {
                    dred.count_up(&fact, stratum);
                    engine.insert(&fact);
                }
                continue;
            }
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

    /// Gives up the backward search for a fact with more than `budget` recursive derivations,
    /// leaving it to be deleted and rederived in one step instead; `None`, the default, searches
    /// every fact in full
    pub fn set_backward_budget(&mut self, budget: Option<usize>) {
        self.backward_budget = budget;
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
                        suspects[owner.stratum].insert(fact.clone());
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
            // Counted claims rest on lower strata alone, so suspects need no check
            if self.counted.get(stratum) == Some(&true)
                && self.count(engine, stratum, &mut suspects, &mut net)
            {
                continue;
            }
            if engine.is_monotone(stratum) && !base_read {
                self.forward_backward_forward(engine, stratum, own, &mut suspects, &mut net);
            } else if base_read || !self.regroup(engine, stratum, &mut suspects, &mut net) {
                self.recompute(engine, stratum, &mut suspects, &mut net);
            }
        }
        net.into_change()
    }

    fn own(&mut self, fact: &Triple, stratum: usize) -> bool {
        let owners = self.owners.entry(fact.clone()).or_default();
        if owners.iter().any(|owner| owner.stratum == stratum) {
            return false;
        }
        owners.push(Owner { stratum, count: 0 });
        if self.owned.len() <= stratum {
            self.owned.resize(stratum + 1, 0);
        }
        self.owned[stratum] += 1;
        true
    }

    fn owned_by(&self, fact: &Triple, stratum: usize) -> bool {
        self.owners
            .get(fact)
            .is_some_and(|owners| owners.iter().any(|owner| owner.stratum == stratum))
    }

    /// Counts one more instance of a stratum concluding `fact`, returning whether the stratum
    /// claims it now and did not
    fn count_up(&mut self, fact: &Triple, stratum: usize) -> bool {
        let owners = self.owners.entry(fact.clone()).or_default();
        if let Some(owner) = owners.iter_mut().find(|owner| owner.stratum == stratum) {
            owner.count += 1;
            return false;
        }
        owners.push(Owner { stratum, count: 1 });
        if self.owned.len() <= stratum {
            self.owned.resize(stratum + 1, 0);
        }
        self.owned[stratum] += 1;
        true
    }

    /// Counts one instance fewer; at none the stratum drops its claim as [`Dred::disown`] does,
    /// returning whether nothing keeps the fact
    fn count_down(&mut self, fact: &Triple, stratum: usize, suspects: &mut [TripleSet]) -> bool {
        let Some(owner) = self
            .owners
            .get_mut(fact)
            .and_then(|owners| owners.iter_mut().find(|owner| owner.stratum == stratum))
        else {
            return false;
        };
        owner.count = owner.count.saturating_sub(1);
        owner.count == 0 && self.disown(fact, stratum, suspects)
    }

    /// Whether `fact` stays in the store whatever this stratum decides: it is a base fact, or a
    /// lower stratum, already brought up to date, derives it
    fn stays(&self, fact: &Triple, stratum: usize) -> bool {
        self.base.contains(fact)
            || self
                .owners
                .get(fact)
                .is_some_and(|owners| owners.iter().any(|owner| owner.stratum < stratum))
    }

    /// Drops a stratum's claim on `fact`, returning whether nothing keeps it in the store; a
    /// higher stratum that also claims it must check that claim again, as it may rest on this one
    fn disown(&mut self, fact: &Triple, stratum: usize, suspects: &mut [TripleSet]) -> bool {
        let Some(owners) = self.owners.get_mut(fact) else {
            return false;
        };
        let before = owners.len();
        owners.retain(|owner| owner.stratum != stratum);
        if owners.len() < before {
            self.owned[stratum] -= 1;
        }
        if owners.is_empty() {
            self.owners.remove(fact);
            return !self.base.contains(fact);
        }
        for owner in owners.iter().filter(|owner| owner.stratum > stratum) {
            suspects[owner.stratum].insert(fact.clone());
        }
        false
    }

    /// Whether `fact` is one this stratum must prove again before relying on it: it derives the
    /// fact, and nothing else keeps it
    fn needs_proof(&self, fact: &Triple, stratum: usize) -> bool {
        self.owned_by(fact, stratum) && !self.stays(fact, stratum)
    }

    /// Brings a monotone stratum up to date by the Forward/Backward/Forward algorithm: deletion
    /// spreads forward in rounds from what was removed, each fact deleted only when a backward
    /// search finds no other derivation; facts whose search was given up are rederived in one
    /// step if they can be, and insertion spreads forward from what was added
    fn forward_backward_forward(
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
        let mut candidates = engine.fire_seeded(stratum, &removed);
        // A fact that entered the store may block, through a negation, an instance that fired
        let added: Vec<Triple> = net.added.iter().cloned().collect();
        candidates.extend(engine.fire_negated(stratum, &added, false));
        for fact in &restored {
            engine.remove(fact);
        }
        candidates.extend(own);

        let mut proof = Proof::default();
        let mut gone = Vec::new();
        while !candidates.is_empty() && proof.deleted.len() <= limit {
            let mut round = Vec::new();
            let mut pending = TripleSet::default();
            for fact in candidates {
                if proof.deleted.contains(&fact)
                    || pending.contains(&fact)
                    || !self.needs_proof(&fact, stratum)
                {
                    continue;
                }
                self.check(engine, stratum, &fact, &mut proof, &pending);
                if !proof.proved.contains(&fact) {
                    pending.insert(fact.clone());
                    round.push(fact);
                }
            }
            if round.is_empty() {
                break;
            }
            candidates = engine.fire_seeded(stratum, &round);
            for fact in round {
                if self.disown(&fact, stratum, suspects) && engine.remove(&fact) {
                    gone.push(fact.clone());
                }
                proof.failed.remove(&fact);
                proof.deleted.insert(fact);
            }
        }
        for fact in &gone {
            net.remove(fact);
        }
        if proof.deleted.len() > limit {
            self.recompute(engine, stratum, suspects, net);
            return;
        }

        // A deleted fact whose search was given up may still hold: it comes back when it was
        // proved after all, or when one rule instance over what survives derives it
        let mut seed: Vec<Triple> = net.added.iter().cloned().collect();
        // A fact that left the store may unblock, through a negation, an instance that now fires
        let removed: Vec<Triple> = net.removed.iter().cloned().collect();
        for fact in engine.fire_negated(stratum, &removed, true) {
            self.own(&fact, stratum);
            if engine.insert(&fact) {
                net.add(&fact);
                seed.push(fact);
            }
        }
        let given_up: Vec<Triple> = proof
            .deleted
            .intersection(&proof.blocked)
            .cloned()
            .collect();
        for fact in given_up {
            let holds = proof.proved.contains(&fact)
                || engine
                    .derivations(stratum, &fact, Rules::All, &mut |_| ControlFlow::Break(()))
                    .is_break();
            if holds {
                self.own(&fact, stratum);
                if engine.insert(&fact) {
                    net.add(&fact);
                    seed.push(fact);
                }
            }
        }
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
    /// proving it and what it completes when one is found; each fact is searched at most once,
    /// and a search given up leaves the fact blocked, its status unknown
    fn check(
        &mut self,
        engine: &mut impl DredEngine,
        stratum: usize,
        fact: &Triple,
        proof: &mut Proof,
        pending: &TripleSet,
    ) {
        if proof.checked.contains(fact) || proof.blocked.contains(fact) {
            return;
        }
        let Some(search) = self.open(engine, stratum, fact, proof, pending) else {
            return;
        };
        let mut stack = vec![search];
        while let Some(search) = stack.last_mut() {
            if proof.proved.contains(&search.fact) {
                stack.pop();
                continue;
            }
            if search.instance == search.bodies.len() {
                // A derivation passed over while a premise was still being searched may hold now
                let holds = search
                    .bodies
                    .iter()
                    .any(|body| self.body_holds(body, stratum, proof));
                let Some(search) = stack.pop() else { break };
                if holds {
                    self.saturate(stratum, search.fact, proof);
                } else if search.blocked {
                    proof.blocked.insert(search.fact);
                } else {
                    self.fail(stratum, search, proof);
                }
                continue;
            }
            let body = &search.bodies[search.instance];
            if search.premise == body.len() {
                if search.holds {
                    let proved = search.fact.clone();
                    stack.pop();
                    self.saturate(stratum, proved, proof);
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
            if self.premise_holds(premise, stratum, proof) {
                search.premise += 1;
                continue;
            }
            if proof.checked.contains(premise) || proof.blocked.contains(premise) {
                search.holds = false;
                search.blocked |= proof.blocked.contains(premise);
                search.premise += 1;
                continue;
            }
            let premise = premise.clone();
            if let Some(search) = self.open(engine, stratum, &premise, proof, pending) {
                stack.push(search);
            }
        }
    }

    /// Starts the search for `fact`: gives it up as blocked when it has more recursive
    /// derivations than the budget allows, proves it at once when a nonrecursive rule derives it
    /// or a recursive derivation already holds, and otherwise returns its recursive derivations
    /// that use nothing pending deletion
    fn open(
        &mut self,
        engine: &mut impl DredEngine,
        stratum: usize,
        fact: &Triple,
        proof: &mut Proof,
        pending: &TripleSet,
    ) -> Option<Search> {
        if let Some(budget) = self.backward_budget {
            let mut seen = 0;
            let over = engine
                .derivations(stratum, fact, Rules::Recursive, &mut |_| {
                    seen += 1;
                    if seen > budget {
                        ControlFlow::Break(())
                    } else {
                        ControlFlow::Continue(())
                    }
                })
                .is_break();
            if over {
                proof.blocked.insert(fact.clone());
                return None;
            }
        }
        proof.checked.insert(fact.clone());
        let mut bodies = Vec::new();
        let derived = engine
            .derivations(stratum, fact, Rules::Nonrecursive, &mut |_| {
                ControlFlow::Break(())
            })
            .is_break()
            || engine
                .derivations(stratum, fact, Rules::Recursive, &mut |body| {
                    if self.body_holds(body, stratum, proof) {
                        return ControlFlow::Break(());
                    }
                    let usable = !body.iter().any(|premise| {
                        pending.contains(premise) && !proof.blocked.contains(premise)
                    });
                    if usable {
                        bodies.push(body.to_vec());
                    }
                    ControlFlow::Continue(())
                })
                .is_break();
        if derived {
            self.saturate(stratum, fact.clone(), proof);
            return None;
        }
        Some(Search::new(fact.clone(), bodies))
    }

    /// Proves `fact`, then every failed fact that a derivation now proves in turn
    ///
    /// The store only shrinks while deletion runs, so a failed fact's derivations are among those
    /// its search saw; only the failed facts waiting on a newly proved fact are looked at again.
    fn saturate(&self, stratum: usize, fact: Triple, proof: &mut Proof) {
        let mut queue = vec![fact];
        while let Some(fact) = queue.pop() {
            proof.failed.remove(&fact);
            if !proof.proved.insert(fact.clone()) {
                continue;
            }
            for next in proof.waiting.remove(&fact).unwrap_or_default() {
                let completed = proof.failed.get(&next).is_some_and(|bodies| {
                    bodies
                        .iter()
                        .any(|body| self.body_holds(body, stratum, proof))
                });
                if completed {
                    queue.push(next);
                }
            }
        }
    }

    /// Records that `search` found no derivation, and which facts a later proof of could
    /// complete one
    fn fail(&self, stratum: usize, search: Search, proof: &mut Proof) {
        for body in &search.bodies {
            for premise in body {
                if !self.premise_holds(premise, stratum, proof) {
                    let waiting = proof.waiting.entry(premise.clone()).or_default();
                    if waiting.last() != Some(&search.fact) {
                        waiting.push(search.fact.clone());
                    }
                }
            }
        }
        proof.failed.insert(search.fact, search.bodies);
    }

    /// Whether a premise is still in the store and either proved or in need of no proof
    fn premise_holds(&self, premise: &Triple, stratum: usize, proof: &Proof) -> bool {
        !proof.deleted.contains(premise)
            && (proof.proved.contains(premise) || !self.needs_proof(premise, stratum))
    }

    fn body_holds(&self, body: &[Triple], stratum: usize, proof: &Proof) -> bool {
        body.iter()
            .all(|premise| self.premise_holds(premise, stratum, proof))
    }

    /// Brings a counted stratum up to date, returning whether the engine could count
    fn count(
        &mut self,
        engine: &mut impl DredEngine,
        stratum: usize,
        suspects: &mut [TripleSet],
        net: &mut Net,
    ) -> bool {
        let read = |facts: &TripleSet| -> Vec<Triple> {
            facts
                .iter()
                .filter(|fact| engine.affected_by(stratum, fact))
                .cloned()
                .collect()
        };
        let (added, removed) = (read(&net.added), read(&net.removed));
        let Some((started, stopped)) = engine.count_changes(stratum, &added, &removed) else {
            self.counted[stratum] = false;
            return false;
        };
        // Counting up first leaves a fact that one instance replaces with another in the store
        for fact in started {
            if self.count_up(&fact, stratum) && engine.insert(&fact) {
                net.add(&fact);
            }
        }
        for fact in stopped {
            if self.count_down(&fact, stratum, suspects) && engine.remove(&fact) {
                net.remove(&fact);
            }
        }
        true
    }

    /// Brings a stratum up to date group by group when the engine can, returning whether it did
    ///
    /// Its suspects need no check: the stratum reads nothing it derives, so its claims rest on
    /// lower strata alone, and the engine's groups already say which still hold.
    fn regroup(
        &mut self,
        engine: &mut impl DredEngine,
        stratum: usize,
        suspects: &mut [TripleSet],
        net: &mut Net,
    ) -> bool {
        let added: Vec<Triple> = net.added.iter().cloned().collect();
        let removed: Vec<Triple> = net.removed.iter().cloned().collect();
        let Some(change) = engine.maintain_groups(stratum, &added, &removed) else {
            return false;
        };
        for fact in change.removed {
            if self.disown(&fact, stratum, suspects) && engine.remove(&fact) {
                net.remove(&fact);
            }
        }
        for fact in change.added {
            self.own(&fact, stratum);
            if engine.insert(&fact) {
                net.add(&fact);
            }
        }
        true
    }

    fn recompute(
        &mut self,
        engine: &mut impl DredEngine,
        stratum: usize,
        suspects: &mut [TripleSet],
        net: &mut Net,
    ) {
        // A recomputed stratum's claims carry no count, so it is no longer counted
        if let Some(counted) = self.counted.get_mut(stratum) {
            *counted = false;
        }
        let previous: Vec<Triple> = self
            .owners
            .iter()
            .filter(|(_, owners)| owners.iter().any(|owner| owner.stratum == stratum))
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
    /// Checked facts whose search ended without a derivation, with the derivations it saw, which
    /// a later proof may complete
    failed: HashMap<Triple, Vec<Vec<Triple>>, TermBuildHasher>,
    /// For each unproved premise of a failed fact's derivation, the failed facts it could complete
    waiting: HashMap<Triple, Vec<Triple>, TermBuildHasher>,
    /// Facts whose search was given up, or rested on one that was, so their status is unknown
    blocked: TripleSet,
}

/// One fact on the backward search stack, with the derivations left to try
struct Search {
    fact: Triple,
    bodies: Vec<Vec<Triple>>,
    instance: usize,
    premise: usize,
    /// Whether every premise of the current derivation seen so far is proved or needs no proof
    holds: bool,
    /// Whether a premise searched for this fact was given up and left unproved
    blocked: bool,
}

impl Search {
    fn new(fact: Triple, bodies: Vec<Vec<Triple>>) -> Self {
        Search {
            fact,
            bodies,
            instance: 0,
            premise: 0,
            holds: true,
            blocked: false,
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
        /// Whether strata with negation are maintained rather than recomputed
        maintains_negation: bool,
        /// Whether strata that do not read themselves are maintained by
        /// [`DredEngine::maintain_groups`], each its own single group
        maintains_groups: bool,
        /// What each stratum concluded when last brought up to date
        concluded: Vec<TripleSet>,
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
        fn new(strata: Vec<Vec<Rule>>, maintains_negation: bool, maintains_groups: bool) -> Self {
            Toy {
                concluded: vec![TripleSet::default(); strata.len()],
                strata,
                store: TripleSet::default(),
                maintains_negation,
                maintains_groups,
            }
        }

        /// The head of each rule, its only instance, that holds and has a positive atom in
        /// `positive` or a negative one in `negated`
        fn touched(&self, stratum: usize, positive: &[Triple], negated: &[Triple]) -> Vec<Triple> {
            let touches =
                |atoms: &[u32], facts: &[Triple]| atoms.iter().any(|a| facts.contains(&atom(*a)));
            self.strata[stratum]
                .iter()
                .filter(|r| touches(&r.positive, positive) || touches(&r.negative, negated))
                .filter(|r| self.holds(r))
                .map(|r| atom(r.head))
                .collect()
        }

        fn reads_itself(&self, stratum: usize) -> bool {
            let rules = &self.strata[stratum];
            rules.iter().any(|r| {
                r.positive
                    .iter()
                    .chain(&r.negative)
                    .any(|a| rules.iter().any(|h| h.head == *a))
            })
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
            // Negation is maintained only when it reads nothing this stratum derives
            let rules = &self.strata[stratum];
            let negates_own = rules.iter().any(|r| {
                r.negative
                    .iter()
                    .any(|a| rules.iter().any(|h| h.head == *a))
            });
            rules.iter().all(|r| {
                (r.negative.is_empty() || self.maintains_negation && !negates_own)
                    && !r.positive.is_empty()
            })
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

        fn fire_negated(&mut self, stratum: usize, delta: &[Triple], checked: bool) -> Vec<Triple> {
            let seeds: TripleSet = delta.iter().cloned().collect();
            self.strata[stratum]
                .iter()
                .filter(|r| r.negative.iter().any(|a| seeds.contains(&atom(*a))))
                .filter(|r| {
                    if checked {
                        self.holds(r)
                    } else {
                        r.positive.iter().all(|a| self.store.contains(&atom(*a)))
                    }
                })
                .map(|r| atom(r.head))
                .collect()
        }

        fn derivations(
            &mut self,
            stratum: usize,
            fact: &Triple,
            rules: Rules,
            visit: &mut dyn FnMut(&[Triple]) -> ControlFlow<()>,
        ) -> ControlFlow<()> {
            let heads: Vec<u32> = self.strata[stratum].iter().map(|r| r.head).collect();
            for rule in &self.strata[stratum] {
                let recursive = rule.positive.iter().any(|a| heads.contains(a));
                let wanted = match rules {
                    Rules::All => true,
                    Rules::Recursive => recursive,
                    Rules::Nonrecursive => !recursive,
                };
                if wanted && atom(rule.head) == *fact && self.holds(rule) {
                    let body: Vec<Triple> = rule.positive.iter().map(|a| atom(*a)).collect();
                    visit(&body)?;
                }
            }
            ControlFlow::Continue(())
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
                    self.concluded[stratum] = concluded.clone();
                    return concluded.into_iter().collect();
                }
            }
        }

        fn is_recursive(&self, stratum: usize) -> bool {
            let rules = &self.strata[stratum];
            rules.iter().any(|r| {
                r.positive
                    .iter()
                    .any(|a| rules.iter().any(|h| h.head == *a))
            })
        }

        fn count_changes(
            &mut self,
            stratum: usize,
            added: &[Triple],
            removed: &[Triple],
        ) -> Option<(Vec<Triple>, Vec<Triple>)> {
            // A negated atom matching a changed fact decides the instance, so no check is needed
            let started = self.touched(stratum, added, removed);
            let stopped = with_old_store(self, added, removed, |toy| {
                toy.touched(stratum, removed, added)
            });
            Some((started, stopped))
        }

        fn instances(&mut self, stratum: usize) -> Option<Vec<Triple>> {
            Some(
                self.strata[stratum]
                    .iter()
                    .filter(|r| self.holds(r))
                    .map(|r| atom(r.head))
                    .collect(),
            )
        }

        fn maintain_groups(
            &mut self,
            stratum: usize,
            _added: &[Triple],
            _removed: &[Triple],
        ) -> Option<Change> {
            if !self.maintains_groups || self.reads_itself(stratum) {
                return None;
            }
            let now: TripleSet = self.strata[stratum]
                .iter()
                .filter(|r| self.holds(r))
                .map(|r| atom(r.head))
                .collect();
            let before = std::mem::replace(&mut self.concluded[stratum], now.clone());
            Some(Change {
                added: now.difference(&before).cloned().collect(),
                removed: before.difference(&now).cloned().collect(),
            })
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

    /// As [`check_each_step`], with the deletion cutoff and the backward budget set as given
    fn check_each_step_with(
        program: Program,
        initial: &[u32],
        steps: &[(&[u32], &[u32])],
        cutoff: Option<(f64, usize)>,
    ) {
        for budget in [None, Some(1), Some(0)] {
            for maintains_negation in [true, false] {
                for maintains_groups in [true, false] {
                    for counting in [true, false] {
                        let engine = || Toy::new(program(), maintains_negation, maintains_groups);
                        let settings = (cutoff, budget, counting);
                        check_each_step_budget(program, &engine, initial, steps, settings);
                    }
                }
            }
        }
    }

    fn check_each_step_budget(
        program: Program,
        engine: &dyn Fn() -> Toy,
        initial: &[u32],
        steps: &[(&[u32], &[u32])],
        (cutoff, budget, counting): (Option<(f64, usize)>, Option<usize>, bool),
    ) {
        let mut engine = engine();
        let mut dred = Dred::load_counting(&mut engine, initial.iter().map(|a| atom(*a)), counting);
        if let Some((share, floor)) = cutoff {
            dred.set_overdeletion_cutoff(share, floor);
        }
        dred.set_backward_budget(budget);
        for (number, (insert, delete)) in steps.iter().enumerate() {
            let insert: Vec<Triple> = insert.iter().map(|a| atom(*a)).collect();
            let delete: Vec<Triple> = delete.iter().map(|a| atom(*a)).collect();
            dred.maintain(&mut engine, &insert, &delete);
            let mut fresh_engine = Toy::new(program(), false, false);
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
        for seed in 1..=1500u64 {
            let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
            let mut next = move |bound: u64| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state % bound) as u32
            };
            let atoms = 5 + next(6) as u64;
            let rules: Vec<(Vec<u32>, u32)> = (0..8 + next(14))
                .map(|_| {
                    let body = (0..1 + next(3)).map(|_| 1 + next(atoms)).collect();
                    (body, 1 + next(atoms))
                })
                .collect();
            PROGRAM.with(|p| *p.borrow_mut() = rules);
            let steps: Vec<(Vec<u32>, Vec<u32>)> = (0..40)
                .map(|_| {
                    let insert = (0..next(3)).map(|_| 1 + next(atoms)).collect();
                    let delete = (0..next(3)).map(|_| 1 + next(atoms)).collect();
                    (insert, delete)
                })
                .collect();
            let steps: Vec<(&[u32], &[u32])> = steps
                .iter()
                .map(|(i, d)| (i.as_slice(), d.as_slice()))
                .collect();
            let initial: Vec<u32> = (1..=atoms as u32).filter(|_| next(2) == 0).collect();
            check_each_step_with(program, &initial, &steps, Some((f64::INFINITY, usize::MAX)));
        }
    }

    /// Random stratified programs: each stratum's rules are recursive among themselves and negate
    /// only atoms that lower strata derive or that no stratum derives
    #[test]
    fn random_stratified_negation_matches_a_fresh_run_after_every_step() {
        thread_local! {
            static PROGRAM: std::cell::RefCell<Vec<Vec<(Vec<u32>, Vec<u32>, u32)>>> =
                Default::default();
        }
        fn program() -> Vec<Vec<Rule>> {
            PROGRAM.with(|p| {
                p.borrow()
                    .iter()
                    .map(|stratum| {
                        stratum
                            .iter()
                            .map(|(positive, negative, head)| rule(positive, negative, *head))
                            .collect()
                    })
                    .collect()
            })
        }
        for seed in 1..=600u64 {
            let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
            let mut next = move |bound: u64| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state % bound) as u32
            };
            // Atoms 1..=4 only ever come from the base; stratum i concludes 5 + 4i ..= 8 + 4i
            let strata = 2 + next(3);
            let mut generated = Vec::new();
            for stratum in 0..strata {
                let below = 4 + 4 * stratum;
                let here = below + 4;
                let rules = (0..3 + next(5))
                    .map(|_| {
                        let positive = (0..1 + next(2)).map(|_| 1 + next(here as u64)).collect();
                        let negative = (0..next(3)).map(|_| 1 + next(below as u64)).collect();
                        (positive, negative, below + 1 + next(4))
                    })
                    .collect();
                generated.push(rules);
            }
            PROGRAM.with(|p| *p.borrow_mut() = generated);
            let atoms = 4 + 4 * strata as u64;
            let steps: Vec<(Vec<u32>, Vec<u32>)> = (0..30)
                .map(|_| {
                    let insert = (0..next(3)).map(|_| 1 + next(atoms)).collect();
                    let delete = (0..next(3)).map(|_| 1 + next(atoms)).collect();
                    (insert, delete)
                })
                .collect();
            let steps: Vec<(&[u32], &[u32])> = steps
                .iter()
                .map(|(i, d)| (i.as_slice(), d.as_slice()))
                .collect();
            let initial: Vec<u32> = (1..=atoms as u32).filter(|_| next(2) == 0).collect();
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
