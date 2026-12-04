/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Frees stream terms from the dictionary once no window can still hold them

use shared::term_encoder::SharedTerms;
use shared::triple::Triple;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// How far one window's thread has got through the reports its window sent
#[derive(Debug)]
pub(crate) struct WindowProgress {
    width: usize,
    sent: AtomicUsize,
    processed: AtomicUsize,
    processed_until: AtomicUsize,
}

impl WindowProgress {
    /// Progress of a window of `width`, before any report
    pub(crate) fn new(width: usize) -> Self {
        WindowProgress {
            width,
            sent: AtomicUsize::new(0),
            processed: AtomicUsize::new(0),
            processed_until: AtomicUsize::new(0),
        }
    }

    /// Counts a report the window sent to its thread
    pub(crate) fn sent(&self) {
        self.sent.fetch_add(1, Ordering::SeqCst);
    }

    /// Counts a report the thread finished, whose content describes instants up to `valid_at`
    pub(crate) fn processed(&self, valid_at: usize) {
        self.processed_until.fetch_max(valid_at, Ordering::SeqCst);
        self.processed.fetch_add(1, Ordering::SeqCst);
    }

    /// The earliest instant an item in a report sent but not yet processed can carry, or `None`
    /// when every report sent has been processed
    fn in_flight_from(&self) -> Option<usize> {
        if self.processed.load(Ordering::SeqCst) == self.sent.load(Ordering::SeqCst) {
            return None;
        }
        Some((self.processed_until.load(Ordering::SeqCst) + 1).saturating_sub(self.width))
    }
}

/// Stamps stream terms as they arrive and decides when a sweep is due
#[derive(Debug)]
pub(crate) struct TermReclaimer {
    terms: SharedTerms,
    quarantine: u64,
    sweep_every: usize,
    ingested: usize,
    last_cutoff: usize,
    in_flight: Vec<Arc<WindowProgress>>,
}

impl TermReclaimer {
    /// A reclaimer over windows of the given `(width, slide)` sizes; `in_flight` tracks the
    /// window threads, empty when reports are processed as they are sent
    pub(crate) fn new(
        terms: SharedTerms,
        sizes: impl IntoIterator<Item = (usize, usize)>,
        in_flight: Vec<Arc<WindowProgress>>,
    ) -> Self {
        let (mut widest, mut longest_slide, mut shortest_slide) = (0, 0, usize::MAX);
        for (width, slide) in sizes {
            widest = widest.max(width);
            longest_slide = longest_slide.max(slide);
            shortest_slide = shortest_slide.min(slide);
        }
        TermReclaimer {
            terms,
            quarantine: (widest + longest_slide) as u64,
            sweep_every: shortest_slide.max(1),
            ingested: 0,
            last_cutoff: 0,
            in_flight,
        }
    }

    /// Records that `triple` arrived at `ts`
    pub(crate) fn observe(&mut self, triple: &Triple, ts: usize) {
        self.ingested = self.ingested.max(ts);
        let mut dictionary = self.terms.write();
        for id in [triple.subject, triple.predicate, triple.object] {
            dictionary.touch(id, ts as u64);
        }
    }

    /// Records that the stream's clock reached `ts`
    pub(crate) fn advance(&mut self, ts: usize) {
        self.ingested = self.ingested.max(ts);
    }

    /// Keeps `triple`'s terms for good, for a triple held outside the windows
    pub(crate) fn pin(&self, triple: &Triple) {
        let mut dictionary = self.terms.write();
        for id in [triple.subject, triple.predicate, triple.object] {
            dictionary.pin(id);
        }
    }

    /// The cutoff a sweep should use, if one is due, given the earliest instant each window's
    /// buffer still holds items from
    pub(crate) fn due(&self, held: impl IntoIterator<Item = Option<usize>>) -> Option<usize> {
        let cutoff = held
            .into_iter()
            .chain(self.in_flight.iter().map(|window| window.in_flight_from()))
            .flatten()
            .min()
            .unwrap_or(self.ingested + 1);
        (cutoff >= self.last_cutoff + self.sweep_every).then_some(cutoff)
    }

    /// Frees the terms last seen before `cutoff` that `is_live` rejects, returning how many
    pub(crate) fn sweep(&mut self, cutoff: usize, is_live: impl FnMut(u32) -> bool) -> usize {
        self.last_cutoff = cutoff;
        self.terms
            .write()
            .sweep(cutoff as u64, self.quarantine, is_live)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_oldest_held_item_bounds_the_cutoff() {
        let mut reclaimer = TermReclaimer::new(SharedTerms::new(), [(10, 5), (10, 5)], vec![]);
        reclaimer.advance(100);
        assert_eq!(reclaimer.due([None, None]), Some(101));
        assert_eq!(
            reclaimer.due([Some(95), Some(20)]),
            Some(20),
            "a quiet window still holds items from 20"
        );
    }

    #[test]
    fn an_unprocessed_report_holds_back_the_cutoff() {
        let window = Arc::new(WindowProgress::new(10));
        let mut reclaimer = TermReclaimer::new(SharedTerms::new(), [(10, 5)], vec![window.clone()]);
        reclaimer.advance(100);
        assert_eq!(reclaimer.due([None]), Some(101));

        window.sent();
        assert_eq!(
            reclaimer.due([None]),
            None,
            "nothing processed yet, so nothing is settled"
        );
        window.processed(59);
        assert_eq!(reclaimer.due([None]), Some(101));

        window.sent();
        window.sent();
        window.processed(79);
        assert_eq!(
            reclaimer.due([None]),
            Some(70),
            "a report after the one valid at 79 holds items from 70 on"
        );
    }

    #[test]
    fn a_sweep_waits_for_the_shortest_slide() {
        let mut reclaimer = TermReclaimer::new(SharedTerms::new(), [(10, 5), (20, 2)], vec![]);
        reclaimer.advance(10);
        let cutoff = reclaimer
            .due([None, None])
            .expect("due after the first slide");
        reclaimer.sweep(cutoff, |_| false);
        reclaimer.advance(11);
        assert_eq!(reclaimer.due([None, None]), None);
        reclaimer.advance(12);
        assert_eq!(reclaimer.due([None, None]), Some(13));
    }
}
