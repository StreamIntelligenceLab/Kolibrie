/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Window reports taken in the order of the instants they describe, so no report is joined after a
//! later one of its window

use super::WindowResult;
use std::collections::{HashMap, HashSet, VecDeque};

/// Each window's reports not yet joined, oldest first, the latest instant already settled, and the
/// windows that reported since the last join
#[derive(Debug, Default)]
pub(crate) struct PeriodBuffer {
    pending: HashMap<String, VecDeque<WindowResult>>,
    settled: Option<u64>,
    fired: HashSet<String>,
}

/// The reports taken up to one instant, and whether every window has reported since the last join
#[derive(Debug)]
pub(crate) struct Period {
    pub(crate) reports: Vec<WindowResult>,
    pub(crate) complete: bool,
}

impl PeriodBuffer {
    /// Holds a report until its instant is settled
    pub(crate) fn push(&mut self, report: WindowResult) {
        self.pending
            .entry(report.window_iri.clone())
            .or_default()
            .push_back(report);
    }

    /// Whether no report is held
    pub(crate) fn is_empty(&self) -> bool {
        self.pending.values().all(VecDeque::is_empty)
    }

    /// Reports for instants already settled, which arrived after the instant was settled
    pub(crate) fn take_late(&mut self) -> Vec<WindowResult> {
        let late = match self.settled {
            Some(settled) => self.take_through(settled),
            None => Vec::new(),
        };
        self.fired
            .extend(late.iter().map(|report| report.window_iri.clone()));
        late
    }

    /// Starts a new round of waiting for every window, as after a join
    pub(crate) fn restart(&mut self) {
        self.fired.clear();
    }

    /// The earliest held instant, once every one of `windows` windows holds a report
    pub(crate) fn ready(&self, windows: usize) -> Option<u64> {
        let fronts: Vec<u64> = self
            .pending
            .values()
            .filter_map(|queue| queue.front().map(|report| report.valid_at))
            .collect();
        (fronts.len() == windows).then(|| fronts.into_iter().min())?
    }

    /// The earliest held instant, whichever windows hold reports
    pub(crate) fn earliest(&self) -> Option<u64> {
        self.pending
            .values()
            .filter_map(|queue| queue.front().map(|report| report.valid_at))
            .min()
    }

    /// Settles `instant`: takes every report up to it, and says whether all `windows` windows have
    /// reported since the last join, starting a new round when they have
    pub(crate) fn settle(&mut self, instant: u64, windows: usize) -> Period {
        let reports = self.take_through(instant);
        self.fired
            .extend(reports.iter().map(|report| report.window_iri.clone()));
        self.settled = Some(self.settled.map_or(instant, |s| s.max(instant)));
        let complete = self.fired.len() == windows;
        if complete {
            self.restart();
        }
        Period { reports, complete }
    }

    fn take_through(&mut self, instant: u64) -> Vec<WindowResult> {
        let mut taken = Vec::new();
        for queue in self.pending.values_mut() {
            while queue
                .front()
                .is_some_and(|report| report.valid_at <= instant)
            {
                taken.extend(queue.pop_front());
            }
        }
        taken.sort_by_key(|report| report.valid_at);
        taken
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use shared::terms::TextBindings;

    fn report(window: &str, valid_at: u64) -> WindowResult {
        WindowResult {
            window_iri: window.to_string(),
            results: TextBindings::new(),
            timestamp: valid_at as usize,
            raw_triples: Vec::new(),
            valid_at,
        }
    }

    #[test]
    fn a_window_reporting_ahead_waits_for_the_others() {
        let mut buffer = PeriodBuffer::default();
        buffer.push(report("w1", 9));
        buffer.push(report("w1", 19));
        assert_eq!(buffer.ready(2), None);
        buffer.push(report("w2", 9));
        assert_eq!(buffer.ready(2), Some(9));
        let period = buffer.settle(9, 2);
        assert!(period.complete);
        assert_eq!(period.reports.len(), 2);
        assert_eq!(buffer.ready(2), None, "w1's later report waits for w2");
        buffer.push(report("w2", 19));
        assert_eq!(buffer.ready(2), Some(19));
        assert!(buffer.settle(19, 2).complete);
        assert!(buffer.is_empty());
    }

    #[test]
    fn every_window_must_report_again_after_a_join() {
        let mut buffer = PeriodBuffer::default();
        buffer.push(report("w1", 9));
        buffer.push(report("w1", 19));
        buffer.push(report("w2", 29));
        assert_eq!(buffer.ready(2), Some(9));
        assert!(!buffer.settle(9, 2).complete, "w2 has not reported yet");
        assert_eq!(buffer.ready(2), Some(19));
        assert!(!buffer.settle(19, 2).complete);
        assert_eq!(buffer.earliest(), Some(29));
        assert!(buffer.settle(29, 2).complete);
        buffer.push(report("w1", 39));
        assert!(!buffer.settle(39, 2).complete, "w2 has not reported since");
    }

    #[test]
    fn a_report_for_a_settled_instant_is_late() {
        let mut buffer = PeriodBuffer::default();
        buffer.push(report("w1", 9));
        assert_eq!(buffer.earliest(), Some(9));
        assert!(!buffer.settle(9, 2).complete);
        buffer.push(report("w2", 9));
        assert_eq!(buffer.take_late().len(), 1);
        assert!(buffer.is_empty());
    }
}
