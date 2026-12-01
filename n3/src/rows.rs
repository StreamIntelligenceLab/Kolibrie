/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Joins for rules that are plain Datalog, with each solution a row of ids instead of a map

use crate::matcher::{Delta, Sequence, Vocabulary};
use crate::rules::{Atom, N3Rule, PTerm};
use shared::dataset_index::{DatasetIndex, GraphId};
use shared::id_hash::TermBuildHasher;
use shared::triple::Triple;
use std::collections::HashSet;
use std::ops::ControlFlow;

/// A slot of a row that holds no value yet
const UNBOUND: u32 = u32::MAX;

/// One position of a compiled atom
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Slot {
    Const(u32),
    Var(usize),
}

/// A rule whose premises are all looked up and whose conclusion only copies values, compiled so
/// a solution is a row with one column per variable
#[derive(Debug)]
pub(crate) struct RowPlan {
    width: usize,
    /// Each column's variable name
    names: Vec<String>,
    body: Vec<[Slot; 3]>,
    /// Each conclusion atom, `None` where it names a variable no premise binds
    head: Vec<Option<[Slot; 3]>>,
}

impl RowPlan {
    /// The plan for `rule`, or `None` when it needs more than lookups and copying: a built-in,
    /// a list or formula pattern, a witness, a test of the whole graph, rule data, or list triples
    pub(crate) fn compile(rule: &N3Rule, vocabulary: &Vocabulary) -> Option<Self> {
        if rule.body.is_empty()
            || rule.deferred
            || rule.fuse
            || rule.has_existentials
            || rule.unquote.is_some()
            || !rule.universal.is_empty()
        {
            return None;
        }
        let special = [vocabulary.implies, vocabulary.first, vocabulary.rest];
        let mut names: Vec<String> = Vec::new();
        let mut body = Vec::with_capacity(rule.body.len());
        for atom in &rule.body {
            if atom.builtin.is_some() || atom.flat.is_none() {
                return None;
            }
            if matches!(atom.predicate, PTerm::Const(id) if special.contains(&Some(id))) {
                return None;
            }
            body.push(slots(atom, &mut names)?);
        }
        let width = names.len();
        // A conclusion variable no premise binds gets a column past the row, and its atom is
        // left out, as the general path leaves it out.
        let mut head = Vec::with_capacity(rule.head.len());
        for atom in &rule.head {
            let compiled = slots(atom, &mut names)?;
            let within = compiled
                .iter()
                .all(|slot| !matches!(slot, Slot::Var(i) if *i >= width));
            head.push(within.then_some(compiled));
        }
        names.truncate(width);
        Some(RowPlan {
            width,
            names,
            body,
            head,
        })
    }

    /// A row as a binding of its variables
    pub(crate) fn binding(&self, row: &[u32]) -> shared::terms::Binding {
        self.names
            .iter()
            .cloned()
            .zip(row.iter().copied())
            .collect()
    }

    /// The column holding a variable, if a premise binds it
    pub(crate) fn column(&self, name: &str) -> Option<usize> {
        self.names.iter().position(|n| n == name)
    }

    /// The partial rows under which some conclusion atom gives `fact`
    pub(crate) fn rows_concluding(&self, fact: &Triple) -> Vec<Vec<u32>> {
        let empty = vec![UNBOUND; self.width];
        self.head
            .iter()
            .flatten()
            .filter_map(|atom| matched(atom, fact, &empty))
            .collect()
    }

    /// Whether a conclusion of this plan could match a premise of `other`
    pub(crate) fn feeds(&self, other: &RowPlan) -> bool {
        let fits = |a: &Slot, b: &Slot| match (a, b) {
            (Slot::Const(x), Slot::Const(y)) => x == y,
            _ => true,
        };
        self.head.iter().flatten().any(|head| {
            other
                .body
                .iter()
                .any(|body| head.iter().zip(body).all(|(a, b)| fits(a, b)))
        })
    }

    /// The premise triples one solution matched, in the order the body writes them
    pub(crate) fn premises(&self, row: &[u32]) -> Vec<Triple> {
        let value = |slot: Slot| match slot {
            Slot::Const(id) => id,
            Slot::Var(i) => row[i],
        };
        self.body
            .iter()
            .map(|[s, p, o]| Triple {
                subject: value(*s),
                predicate: value(*p),
                object: value(*o),
            })
            .collect()
    }

    /// The conclusion triples one solution gives, in the order the conclusion writes them
    pub(crate) fn conclusion(&self, row: &[u32]) -> Vec<Triple> {
        let value = |slot: Slot| match slot {
            Slot::Const(id) => id,
            Slot::Var(i) => row[i],
        };
        self.head
            .iter()
            .flatten()
            .map(|[s, p, o]| Triple {
                subject: value(*s),
                predicate: value(*p),
                object: value(*o),
            })
            .collect()
    }
}

/// An atom's positions as slots, numbering each variable by first occurrence; `None` for any
/// other kind of position
fn slots(atom: &Atom, names: &mut Vec<String>) -> Option<[Slot; 3]> {
    let mut slot = |position: &PTerm| -> Option<Slot> {
        match position {
            PTerm::Const(id) => Some(Slot::Const(*id)),
            PTerm::Var(name) => Some(Slot::Var(
                names.iter().position(|n| n == name).unwrap_or_else(|| {
                    names.push(name.clone());
                    names.len() - 1
                }),
            )),
            _ => None,
        }
    };
    Some([
        slot(&atom.subject)?,
        slot(&atom.predicate)?,
        slot(&atom.object)?,
    ])
}

/// What a row join reads: the store, and the position each fact was added at
pub(crate) struct RowJoin<'a> {
    pub(crate) facts: &'a DatasetIndex,
    pub(crate) sequence: &'a Sequence,
    /// Whether each lookup's facts are joined in the order they were added, which the N3
    /// reasoner's collection built-ins depend on; otherwise in the index's own order
    pub(crate) ordered: bool,
}

impl RowJoin<'_> {
    /// Every solution of `plan` that uses at least one delta fact, or all of them when `full`,
    /// in the order the general join finds them: each once when the join is ordered
    pub(crate) fn solutions(&self, plan: &RowPlan, delta: Delta<'_>, full: bool) -> Vec<Vec<u32>> {
        let starts: Vec<Option<usize>> = if full {
            vec![None]
        } else {
            (0..plan.body.len()).map(Some).collect()
        };
        // One join finds each row once; only rows found from two seeds need removing, and an
        // unordered join leaves them, since a repeated row only concludes what is already known
        if starts.len() == 1 || !self.ordered {
            return starts
                .into_iter()
                .flat_map(|start| self.solve(plan, start.map(|i| (i, delta))))
                .collect();
        }
        let mut seen: HashSet<Vec<u32>, TermBuildHasher> = HashSet::default();
        let mut out = Vec::new();
        for start in starts {
            for row in self.solve(plan, start.map(|i| (i, delta))) {
                if seen.insert(row.clone()) {
                    out.push(row);
                }
            }
        }
        out
    }

    /// Calls `visit` with each solution of `plan` that extends `row`, a row with some columns
    /// already bound, joining depth first so that a break stops the join at once
    pub(crate) fn each_extending(
        &self,
        plan: &RowPlan,
        row: Vec<u32>,
        visit: &mut dyn FnMut(&[u32]) -> ControlFlow<()>,
    ) -> ControlFlow<()> {
        let mut bound: Vec<bool> = row.iter().map(|&value| value != UNBOUND).collect();
        let mut remaining: Vec<usize> = (0..plan.body.len()).collect();
        let mut order = Vec::with_capacity(remaining.len());
        while !remaining.is_empty() {
            let next = remaining.remove(most_bound(plan, &remaining, &bound));
            mark(&plan.body[next], &mut bound);
            order.push(next);
        }
        self.depth_first(plan, &order, row, visit)
    }

    fn depth_first(
        &self,
        plan: &RowPlan,
        order: &[usize],
        row: Vec<u32>,
        visit: &mut dyn FnMut(&[u32]) -> ControlFlow<()>,
    ) -> ControlFlow<()> {
        let Some((&next, rest)) = order.split_first() else {
            return visit(&row);
        };
        for row in self.extend(&plan.body[next], self.facts, vec![row]) {
            self.depth_first(plan, rest, row, visit)?;
        }
        ControlFlow::Continue(())
    }

    fn solve(&self, plan: &RowPlan, seed: Option<(usize, Delta<'_>)>) -> Vec<Vec<u32>> {
        let mut remaining: Vec<usize> = (0..plan.body.len()).collect();
        let mut bound = vec![false; plan.width];
        let mut rows = vec![vec![UNBOUND; plan.width]];
        if let Some((first, delta)) = seed {
            remaining.retain(|&i| i != first);
            let atom = &plan.body[first];
            let constants = atom.map(|slot| match slot {
                Slot::Const(id) => Some(id),
                Slot::Var(_) => None,
            });
            rows = scan(atom, delta.matching(constants), rows);
            mark(atom, &mut bound);
        }
        while !remaining.is_empty() && !rows.is_empty() {
            let next = remaining.remove(most_bound(plan, &remaining, &bound));
            let atom = &plan.body[next];
            rows = self.extend(atom, self.facts, rows);
            mark(atom, &mut bound);
        }
        rows
    }

    /// Extends each row by every fact of `index` the atom matches, the facts in the order added
    fn extend(&self, atom: &[Slot; 3], index: &DatasetIndex, rows: Vec<Vec<u32>>) -> Vec<Vec<u32>> {
        let mut out = Vec::new();
        for row in rows {
            let key = |slot: Slot| match slot {
                Slot::Const(id) => Some(id),
                Slot::Var(i) => (row[i] != UNBOUND).then_some(row[i]),
            };
            let (s, p, o) = (key(atom[0]), key(atom[1]), key(atom[2]));
            if !self.ordered {
                index.for_each_match(GraphId::Default, s, p, o, |fact| {
                    if let Some(extended) = matched(atom, &fact, &row) {
                        out.push(extended);
                    }
                });
                continue;
            }
            let mut candidates = index.query(s, p, o);
            if candidates.len() > 1 {
                candidates.sort_by_cached_key(|t| {
                    (
                        self.sequence.get(t).copied().unwrap_or(usize::MAX),
                        t.clone(),
                    )
                });
            }
            for fact in &candidates {
                if let Some(extended) = matched(atom, fact, &row) {
                    out.push(extended);
                }
            }
        }
        out
    }
}

/// Extends each row by every fact of `facts` the atom matches, in their order
fn scan(atom: &[Slot; 3], facts: &[Triple], rows: Vec<Vec<u32>>) -> Vec<Vec<u32>> {
    let mut out = Vec::new();
    for row in rows {
        for fact in facts {
            if let Some(extended) = matched(atom, fact, &row) {
                out.push(extended);
            }
        }
    }
    out
}

/// `row` extended by `fact` under `atom`, or `None` if they disagree
fn matched(atom: &[Slot; 3], fact: &Triple, row: &[u32]) -> Option<Vec<u32>> {
    let mut extended: Option<Vec<u32>> = None;
    for (slot, id) in atom.iter().zip([fact.subject, fact.predicate, fact.object]) {
        match *slot {
            Slot::Const(c) if c != id => return None,
            Slot::Const(_) => {}
            Slot::Var(i) => {
                let current = extended.as_ref().map_or(row[i], |e| e[i]);
                if current == UNBOUND {
                    extended.get_or_insert_with(|| row.to_vec())[i] = id;
                } else if current != id {
                    return None;
                }
            }
        }
    }
    Some(extended.unwrap_or_else(|| row.to_vec()))
}

/// The position in `remaining` of the premise with the most fixed slots, the earliest on a tie,
/// as the general join picks
fn most_bound(plan: &RowPlan, remaining: &[usize], bound: &[bool]) -> usize {
    remaining
        .iter()
        .enumerate()
        .min_by_key(|(position, &i)| {
            let fixed = plan.body[i]
                .iter()
                .filter(|slot| match slot {
                    Slot::Const(_) => true,
                    Slot::Var(v) => bound[*v],
                })
                .count();
            (std::cmp::Reverse(fixed), *position)
        })
        .map(|(position, _)| position)
        .unwrap_or(0)
}

fn mark(atom: &[Slot; 3], bound: &mut [bool]) {
    for slot in atom {
        if let Slot::Var(i) = slot {
            bound[*i] = true;
        }
    }
}
