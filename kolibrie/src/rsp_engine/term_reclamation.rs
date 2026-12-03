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
#[derive(Debug, Default)]
pub(crate) struct WindowProgress {
    sent: AtomicUsize,
    processed: AtomicUsize,
    processed_until: AtomicUsize,
}

impl WindowProgress {
    /// Counts a report the window sent to its thread
    pub(crate) fn sent(&self) {
        self.sent.fetch_add(1, Ordering::SeqCst);
    }

    /// Counts a report the thread finished, whose content describes instants up to `valid_at`
    pub(crate) fn processed(&self, valid_at: usize) {
        self.processed_until.fetch_max(valid_at, Ordering::SeqCst);
        self.processed.fetch_add(1, Ordering::SeqCst);
    }

    /// The latest instant no unprocessed report of this window can describe items before, given
    /// the stream has reached `ingested`
    fn settled_until(&self, ingested: usize) -> usize {
        if self.processed.load(Ordering::SeqCst) == self.sent.load(Ordering::SeqCst) {
            ingested
        } else {
            self.processed_until.load(Ordering::SeqCst).min(ingested)
        }
    }
}

/// Stamps stream terms as they arrive and decides when a sweep is due
#[derive(Debug)]
pub(crate) struct TermReclaimer {
    terms: SharedTerms,
    horizon: u64,
    sweep_every: usize,
    ingested: usize,
    last_sweep: usize,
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
            horizon: (widest + longest_slide) as u64,
            sweep_every: shortest_slide.max(1),
            ingested: 0,
            last_sweep: 0,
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

    /// The instant a sweep should run at, if one is due
    pub(crate) fn due(&self) -> Option<usize> {
        let now = self
            .in_flight
            .iter()
            .map(|window| window.settled_until(self.ingested))
            .min()
            .unwrap_or(self.ingested);
        (now >= self.last_sweep + self.sweep_every).then_some(now)
    }

    /// Frees the terms last seen a horizon before `now` that `is_live` rejects, returning how many
    pub(crate) fn sweep(&mut self, now: usize, is_live: impl FnMut(u32) -> bool) -> usize {
        self.last_sweep = now;
        self.terms.write().sweep(now as u64, self.horizon, is_live)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unprocessed_report_holds_back_the_sweep() {
        let window = Arc::new(WindowProgress::default());
        let mut reclaimer = TermReclaimer::new(SharedTerms::new(), [(10, 5)], vec![window.clone()]);
        reclaimer.advance(100);
        assert_eq!(reclaimer.due(), Some(100));

        window.sent();
        assert_eq!(
            reclaimer.due(),
            None,
            "nothing processed yet, so nothing is settled"
        );
        window.processed(60);
        assert_eq!(reclaimer.due(), Some(100));

        window.sent();
        window.sent();
        window.processed(80);
        assert_eq!(
            reclaimer.due(),
            Some(80),
            "one report is still in flight after 80"
        );
    }

    #[test]
    fn a_sweep_waits_for_the_shortest_slide() {
        let mut reclaimer = TermReclaimer::new(SharedTerms::new(), [(10, 5), (20, 2)], vec![]);
        reclaimer.advance(10);
        let now = reclaimer.due().expect("due after the first slide");
        reclaimer.sweep(now, |_| false);
        reclaimer.advance(11);
        assert_eq!(reclaimer.due(), None);
        reclaimer.advance(12);
        assert_eq!(reclaimer.due(), Some(12));
    }
}
