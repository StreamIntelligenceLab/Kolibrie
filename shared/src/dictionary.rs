/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

use crate::quoted_triple_store::{is_quoted_triple_id, QuotedTripleStore, QUOTED_TRIPLE_ID_BIT};
use crate::triple::Triple;
use std::collections::{HashMap, VecDeque};

/// Interns RDF terms to `u32` ids, and decodes them back
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Dictionary {
    /// Term text to id
    pub string_to_id: HashMap<String, u32>,
    /// Id back to term text, kept in step with `string_to_id`
    pub id_to_string: HashMap<u32, String>,
    /// The next id to hand out
    pub next_id: u32,
    stream_slots: Vec<StreamSlot>,
    stream_free: VecDeque<(u32, u64)>,
    reuse_before: u64,
}

/// What a stream id currently holds
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StreamSlot {
    Transient { last_seen: u64, pending: u32 },
    Pinned,
    Free,
}

impl Dictionary {
    /// An empty dictionary, assigning ids from 0
    pub fn new() -> Self {
        Dictionary {
            string_to_id: HashMap::new(),
            id_to_string: HashMap::new(),
            next_id: 0,
            stream_slots: Vec::new(),
            stream_free: VecDeque::new(),
            reuse_before: 0,
        }
    }

    /// The id of an already-interned `value`, interning nothing
    pub fn lookup(&self, value: &str) -> Option<u32> {
        self.string_to_id.get(value).copied()
    }

    /// Returns `value`'s id, interning it if this is the first time it is seen
    pub fn encode(&mut self, value: &str) -> u32 {
        if let Some(&id) = self.string_to_id.get(value) {
            self.pin(id);
            id
        } else {
            assert!(
                self.next_id < self.stream_floor(),
                "Dictionary ID space exhausted: next_id {} would collide with the stream or \
                 quoted triple ID range",
                self.next_id
            );
            let id = self.next_id;
            self.string_to_id.insert(value.to_string(), id);
            self.id_to_string.insert(id, value.to_string());
            self.next_id += 1;
            id
        }
    }

    /// Returns `value`'s id, interning it as a stream term that [`Self::sweep`] may reclaim once
    /// every occurrence encoded this way has arrived through [`Self::touch`] and left the windows
    pub fn encode_transient(&mut self, value: &str) -> u32 {
        if let Some(&id) = self.string_to_id.get(value) {
            if let Some(StreamSlot::Transient { pending, .. }) = self.stream_slot_mut(id) {
                *pending = pending.saturating_add(1);
            }
            return id;
        }
        let id = match self.reusable_stream_id() {
            Some(id) => id,
            None => {
                let floor = self.stream_floor();
                assert!(
                    floor > self.next_id,
                    "Dictionary ID space exhausted: stream id {} would collide with next_id {}",
                    floor.wrapping_sub(1),
                    self.next_id
                );
                self.stream_slots.push(StreamSlot::Free);
                floor - 1
            }
        };
        let slot = Self::slot_index(id);
        self.stream_slots[slot] = StreamSlot::Transient {
            last_seen: 0,
            pending: 1,
        };
        self.string_to_id.insert(value.to_string(), id);
        self.id_to_string.insert(id, value.to_string());
        id
    }

    /// Records that an occurrence of a stream term arrived at `stamp`
    pub fn touch(&mut self, id: u32, stamp: u64) {
        if let Some(StreamSlot::Transient { last_seen, pending }) = self.stream_slot_mut(id) {
            *last_seen = (*last_seen).max(stamp);
            *pending = pending.saturating_sub(1);
        }
    }

    /// Keeps a stream term for good, for when something outside the stream holds its id
    pub fn pin(&mut self, id: u32) {
        if let Some(slot @ StreamSlot::Transient { .. }) = self.stream_slot_mut(id) {
            *slot = StreamSlot::Pinned;
        }
    }

    /// Frees every stream term with no occurrence still to arrive, last seen before `cutoff`,
    /// that `is_live` rejects, returning how many were freed; a freed id is reused only once the
    /// cutoff has moved `quarantine` past the sweep that freed it
    pub fn sweep(
        &mut self,
        cutoff: u64,
        quarantine: u64,
        mut is_live: impl FnMut(u32) -> bool,
    ) -> usize {
        self.reuse_before = self.reuse_before.max(cutoff.saturating_sub(quarantine));
        let freed_at = self
            .stream_free
            .back()
            .map_or(cutoff, |&(_, last)| last.max(cutoff));
        let mut freed = 0;
        for slot in 0..self.stream_slots.len() {
            let StreamSlot::Transient { last_seen, pending } = self.stream_slots[slot] else {
                continue;
            };
            let id = QUOTED_TRIPLE_ID_BIT - 1 - slot as u32;
            if pending > 0 || last_seen >= cutoff || is_live(id) {
                continue;
            }
            if let Some(text) = self.id_to_string.remove(&id) {
                self.string_to_id.remove(&text);
            }
            self.stream_slots[slot] = StreamSlot::Free;
            self.stream_free.push_back((id, freed_at));
            freed += 1;
        }
        freed
    }

    /// Takes the oldest freed stream id whose quarantine is over and that a merge has not since
    /// filled
    fn reusable_stream_id(&mut self) -> Option<u32> {
        while let Some(&(id, freed_at)) = self.stream_free.front() {
            if freed_at > self.reuse_before {
                return None;
            }
            self.stream_free.pop_front();
            if self.stream_slot(id) == Some(&StreamSlot::Free) {
                return Some(id);
            }
        }
        None
    }

    /// The lowest stream id handed out so far, or `QUOTED_TRIPLE_ID_BIT` before the first
    fn stream_floor(&self) -> u32 {
        QUOTED_TRIPLE_ID_BIT - self.stream_slots.len() as u32
    }

    fn slot_index(id: u32) -> usize {
        (QUOTED_TRIPLE_ID_BIT - 1 - id) as usize
    }

    fn stream_slot(&self, id: u32) -> Option<&StreamSlot> {
        if id < self.stream_floor() || id >= QUOTED_TRIPLE_ID_BIT {
            return None;
        }
        self.stream_slots.get(Self::slot_index(id))
    }

    fn stream_slot_mut(&mut self, id: u32) -> Option<&mut StreamSlot> {
        if id < self.stream_floor() || id >= QUOTED_TRIPLE_ID_BIT {
            return None;
        }
        self.stream_slots.get_mut(Self::slot_index(id))
    }

    /// The term text for `id`, or `None` if this dictionary never assigned it
    pub fn decode(&self, id: u32) -> Option<&str> {
        self.id_to_string.get(&id).map(|s| s.as_str())
    }

    /// Renders `triple` as N-Triples, substituting `unknown` for any id this dictionary cannot
    /// resolve
    pub fn decode_triple(&self, triple: &Triple) -> String {
        let s = self.decode(triple.subject).unwrap_or("unknown");
        let p = self.decode(triple.predicate).unwrap_or("unknown");
        let o = self.decode(triple.object).unwrap_or("unknown");
        format!("{} {} {} .", s, p, o)
    }

    /// Decode a term ID that may be either a regular dictionary ID or a quoted triple ID
    pub fn decode_term(&self, id: u32, qt_store: &QuotedTripleStore) -> Option<String> {
        if is_quoted_triple_id(id) {
            let (s, p, o) = qt_store.decode(id)?;
            let s_str = self.decode_term(s, qt_store)?;
            let p_str = self.decode_term(p, qt_store)?;
            let o_str = self.decode_term(o, qt_store)?;
            Some(format!("<< {} {} {} >>", s_str, p_str, o_str))
        } else {
            self.decode(id).map(|s| s.to_string())
        }
    }

    /// Decode a triple, handling quoted triple IDs in any position
    pub fn decode_triple_star(&self, triple: &Triple, qt_store: &QuotedTripleStore) -> String {
        let s = self
            .decode_term(triple.subject, qt_store)
            .unwrap_or_else(|| "unknown".to_string());
        let p = self
            .decode_term(triple.predicate, qt_store)
            .unwrap_or_else(|| "unknown".to_string());
        let o = self
            .decode_term(triple.object, qt_store)
            .unwrap_or_else(|| "unknown".to_string());
        format!("{} {} {} .", s, p, o)
    }

    /// Folds `other`'s entries in, keeping this dictionary's mapping wherever both have one, and
    /// advances `next_id` past both; stream terms taken from `other` are pinned
    pub fn merge(&mut self, other: &Dictionary) {
        for (key, value) in other.string_to_id.iter() {
            self.string_to_id.entry(key.clone()).or_insert(*value);
        }
        for (key, value) in other.id_to_string.iter() {
            self.id_to_string.entry(*key).or_insert(value.clone());
        }
        self.next_id = self.next_id.max(other.next_id);
        if other.stream_slots.len() > self.stream_slots.len() {
            self.stream_slots
                .resize(other.stream_slots.len(), StreamSlot::Free);
        }
        for (slot, state) in other.stream_slots.iter().enumerate() {
            if *state != StreamSlot::Free && self.stream_slots[slot] == StreamSlot::Free {
                self.stream_slots[slot] = StreamSlot::Pinned;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn panic_message(f: impl FnOnce() + std::panic::UnwindSafe) -> String {
        let hook = std::panic::take_hook();
        std::panic::set_hook(Box::new(|_| {}));
        let caught = std::panic::catch_unwind(f);
        std::panic::set_hook(hook);
        let payload = caught.expect_err("expected a panic");
        payload
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| payload.downcast_ref::<&str>().map(|s| s.to_string()))
            .unwrap_or_default()
    }

    /// Encodes `value` as a stream term and records it arriving at `ts`
    fn arrive(dictionary: &mut Dictionary, value: &str, ts: u64) -> u32 {
        let id = dictionary.encode_transient(value);
        dictionary.touch(id, ts);
        id
    }

    #[test]
    fn stream_ids_grow_down_from_the_quoted_triple_range_and_decode() {
        let mut dictionary = Dictionary::new();
        let static_id = dictionary.encode("urn:static");
        let first = dictionary.encode_transient("urn:event1");
        let second = dictionary.encode_transient("urn:event2");
        assert_eq!(static_id, 0);
        assert_eq!(first, QUOTED_TRIPLE_ID_BIT - 1);
        assert_eq!(second, QUOTED_TRIPLE_ID_BIT - 2);
        assert_eq!(dictionary.decode(second), Some("urn:event2"));
        assert_eq!(dictionary.encode("urn:next-static"), 1);
    }

    #[test]
    fn a_sweep_frees_stream_terms_last_seen_before_the_cutoff() {
        let mut dictionary = Dictionary::new();
        let old = arrive(&mut dictionary, "urn:old", 10);
        let recent = arrive(&mut dictionary, "urn:recent", 95);

        assert_eq!(dictionary.sweep(80, 20, |_| false), 1);
        assert_eq!(dictionary.decode(old), None);
        assert!(!dictionary.string_to_id.contains_key("urn:old"));
        assert_eq!(dictionary.decode(recent), Some("urn:recent"));
    }

    #[test]
    fn a_sweep_keeps_static_pinned_and_live_terms() {
        let mut dictionary = Dictionary::new();
        let static_id = dictionary.encode("urn:static");
        let promoted = arrive(&mut dictionary, "urn:also-in-a-rule", 0);
        assert_eq!(dictionary.encode("urn:also-in-a-rule"), promoted);
        let still_held = arrive(&mut dictionary, "urn:still-in-a-window", 0);

        assert_eq!(dictionary.sweep(1_000, 10, |id| id == still_held), 0);
        assert_eq!(dictionary.decode(static_id), Some("urn:static"));
        assert_eq!(dictionary.decode(promoted), Some("urn:also-in-a-rule"));
        assert_eq!(dictionary.stream_slot(promoted), Some(&StreamSlot::Pinned));
        assert_eq!(dictionary.decode(still_held), Some("urn:still-in-a-window"));
    }

    #[test]
    fn a_term_parsed_but_not_yet_arrived_is_kept() {
        let mut dictionary = Dictionary::new();
        let waiting = dictionary.encode_transient("urn:in-a-parsed-batch");
        assert_eq!(dictionary.sweep(1_000, 10, |_| false), 0);

        dictionary.encode_transient("urn:in-a-parsed-batch");
        dictionary.touch(waiting, 0);
        assert_eq!(
            dictionary.sweep(2_000, 10, |_| false),
            0,
            "a second parsed occurrence is still to arrive"
        );
        dictionary.touch(waiting, 0);
        assert_eq!(dictionary.sweep(3_000, 10, |_| false), 1);
    }

    #[test]
    fn a_freed_id_is_reused_only_after_the_quarantine() {
        let mut dictionary = Dictionary::new();
        let freed = arrive(&mut dictionary, "urn:gone", 0);
        assert_eq!(dictionary.sweep(100, 50, |_| false), 1);

        let during_quarantine = arrive(&mut dictionary, "urn:fresh", 120);
        assert_ne!(during_quarantine, freed);

        dictionary.sweep(150, 50, |_| false);
        assert_eq!(dictionary.encode_transient("urn:after-quarantine"), freed);
        assert_eq!(dictionary.decode(freed), Some("urn:after-quarantine"));
    }

    #[test]
    fn a_bounded_stream_keeps_the_dictionary_bounded() {
        let mut dictionary = Dictionary::new();
        dictionary.encode("urn:predicate");
        let window = 100;
        for ts in 0..100_000u64 {
            arrive(&mut dictionary, &format!("urn:event{ts}"), ts);
            if ts % window == 0 {
                dictionary.sweep(ts.saturating_sub(window), window, |_| false);
            }
        }
        assert!(
            dictionary.id_to_string.len() < 4 * window as usize,
            "{} terms kept",
            dictionary.id_to_string.len()
        );
        assert!(QUOTED_TRIPLE_ID_BIT - dictionary.stream_floor() < 4 * window as u32);
    }

    #[test]
    fn the_static_and_stream_regions_refuse_to_meet() {
        let mut dictionary = Dictionary::new();
        dictionary.next_id = QUOTED_TRIPLE_ID_BIT - 2;
        dictionary.encode_transient("urn:stream");
        dictionary.encode("urn:last-static");
        let mut full = dictionary.clone();
        let message = panic_message(move || {
            full.encode("urn:one-too-many");
        });
        assert!(message.contains("ID space exhausted"), "{message}");
        let message = panic_message(move || {
            dictionary.encode_transient("urn:one-too-many");
        });
        assert!(message.contains("ID space exhausted"), "{message}");
    }

    #[test]
    fn merging_a_stream_term_pins_it() {
        let mut other = Dictionary::new();
        let id = arrive(&mut other, "urn:event", 0);
        let mut dictionary = Dictionary::new();
        dictionary.merge(&other);
        assert_eq!(dictionary.decode(id), Some("urn:event"));
        assert_eq!(dictionary.sweep(1_000, 1, |_| false), 0);
        assert_ne!(dictionary.encode_transient("urn:another"), id);
    }
}
