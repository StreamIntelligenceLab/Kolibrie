/*
 * Copyright © 2025 Volodymyr Khadzhaia
 * Copyright © 2025 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! S2R: cutting a stream into finite relations

#[cfg(not(test))]
use log::{debug, warn};
use shared::hybrid::{EventKey, SeedId};
use std::collections::hash_map::{IntoKeys, Keys};
use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt::Debug;
use std::hash::Hash;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::{channel, Sender};
#[cfg(test)]
use std::sync::{Arc, Mutex};
#[cfg(test)]
use std::thread;
use std::{f64, mem};
#[cfg(test)]
use std::{println as warn, println as debug};

/// When a window reports its content downstream
#[derive(Clone, Debug)]
pub enum ReportStrategy {
    /// Only when the window holds something
    NonEmptyContent,
    /// Only when the content differs from the last report
    OnContentChange,
    /// Only once the window's close time has passed
    OnWindowClose,
    /// Every `n` time units, regardless of content; RSP-QL's `PERIODIC` takes the window's STEP
    Periodic(usize),
}
impl Default for ReportStrategy {
    fn default() -> Self {
        ReportStrategy::OnWindowClose
    }
}
/// What makes the window's clock advance
#[derive(Clone, Debug)]
pub enum Tick {
    /// Time advances with the clock
    TimeDriven,
    /// Time advances only as tuples arrive
    TupleDriven,
    /// Time advances per batch of arrivals
    BatchDriven,
}
impl Default for Tick {
    fn default() -> Self {
        Tick::TimeDriven
    }
}

/// The set of [`ReportStrategy`] conditions a window must satisfy to fire
#[derive(Debug)]
pub struct Report<I>
where
    I: Eq + PartialEq + Clone + Debug + Hash + Send,
{
    strategies: Vec<ReportStrategy>,
    last_change: ContentContainer<I>,
}

impl<I> Report<I>
where
    I: Eq + PartialEq + Clone + Debug + Hash + Send,
{
    /// A report with no strategies, which reports unconditionally — the `all` over an empty set is
    /// true
    pub fn new() -> Report<I> {
        Report {
            strategies: Vec::new(),
            last_change: ContentContainer::new(),
        }
    }
    /// Adds a condition
    pub fn add(&mut self, strategy: ReportStrategy) {
        self.strategies.push(strategy);
    }
    /// Whether every condition holds for this window and content
    pub fn report(&self, window: &Window, content: &ContentContainer<I>, ts: usize) -> bool {
        self.strategies.iter().all(|strategy| match strategy {
            ReportStrategy::NonEmptyContent => content.len() > 0,
            ReportStrategy::OnContentChange => !content.same_items(&self.last_change),
            ReportStrategy::OnWindowClose => window.close <= ts,
            ReportStrategy::Periodic(period) => *period > 0 && ts % period == 0,
        })
    }
    /// Records that `content` was reported, for the next `OnContentChange` comparison
    fn reported(&mut self, content: &ContentContainer<I>) {
        if self
            .strategies
            .iter()
            .any(|strategy| matches!(strategy, ReportStrategy::OnContentChange))
        {
            self.last_change = content.clone();
        }
    }
    /// Whether every window closing at once reports, oldest first, rather than only the latest
    fn reports_every_closed_window(&self) -> bool {
        self.strategies
            .iter()
            .any(|strategy| matches!(strategy, ReportStrategy::OnWindowClose))
    }
}

/// One window's extent, half-open as `[open, close)`
#[derive(Eq, Hash, PartialEq, Debug, Clone)]
pub struct Window {
    open: usize,
    close: usize,
}

/// One arrival of an uncertain item, carrying the seed identity it was registered under
#[derive(Eq, PartialEq, Clone, Debug)]
pub struct ProbabilisticOccurrence<I> {
    /// The item itself
    pub item: I,
    /// Which arrival this was
    pub event: EventKey,
    /// The seed registered for that arrival
    pub seed_id: SeedId,
}

/// A window's content: the items in it and when each was last seen
#[derive(Eq, PartialEq, Clone, Debug)]
pub struct ContentContainer<I>
where
    I: Eq + PartialEq + Clone + Debug + Hash + Send,
{
    elements: HashMap<I, usize>,
    deterministic_items: HashSet<I>,
    probabilistic_occurrences: Vec<ProbabilisticOccurrence<I>>,
    last_timestamp_changed: usize,
    valid_at: usize,
    origin: String,
}

impl<I> ContentContainer<I>
where
    I: Eq + PartialEq + Clone + Debug + Hash + Send,
{
    fn new() -> ContentContainer<I> {
        ContentContainer {
            elements: HashMap::new(),
            deterministic_items: HashSet::new(),
            probabilistic_occurrences: Vec::new(),
            last_timestamp_changed: 0,
            valid_at: 0,
            origin: String::default(),
        }
    }
    fn new_with_origin(origin: &str) -> ContentContainer<I> {
        ContentContainer {
            elements: HashMap::new(),
            deterministic_items: HashSet::new(),
            probabilistic_occurrences: Vec::new(),
            last_timestamp_changed: 0,
            valid_at: 0,
            origin: origin.to_string(),
        }
    }
    /// Whether both hold the same items, whatever the timestamps they were last seen at
    fn same_items(&self, other: &ContentContainer<I>) -> bool {
        self.elements.len() == other.elements.len()
            && self
                .elements
                .keys()
                .all(|item| other.elements.contains_key(item))
            && self.probabilistic_occurrences == other.probabilistic_occurrences
    }
    /// Number of distinct items, counting an item re-added at several timestamps once
    pub fn len(&self) -> usize {
        self.elements.len()
    }
    fn add(&mut self, triple: I, ts: usize) {
        self.deterministic_items.insert(triple.clone());
        self.add_element(triple, ts);
    }
    fn add_element(&mut self, triple: I, ts: usize) {
        self.elements
            .entry(triple)
            .and_modify(|last_ts| *last_ts = (*last_ts).max(ts))
            .or_insert(ts);
        self.last_timestamp_changed = self.last_timestamp_changed.max(ts);
    }
    fn add_probabilistic(&mut self, occurrence: ProbabilisticOccurrence<I>) {
        self.add_element(occurrence.item.clone(), occurrence.event.event_time);
        if !self
            .probabilistic_occurrences
            .iter()
            .any(|existing| existing.seed_id == occurrence.seed_id)
        {
            self.probabilistic_occurrences.push(occurrence);
        }
    }
    /// Latest timestamp of any addition, whatever order the items were added in
    pub fn get_last_timestamp_changed(&self) -> usize {
        self.last_timestamp_changed
    }

    /// The latest instant this content describes: the last instant inside a closed window, or
    /// the window's current time for a flush, and never before its latest item
    pub fn valid_at(&self) -> usize {
        self.valid_at.max(self.last_timestamp_changed)
    }

    /// The items, without their timestamps
    pub fn iter(&self) -> Keys<'_, I, usize> {
        self.elements.keys()
    }
    /// The items paired with the last timestamp each was seen at
    pub fn iter_with_timestamps(&self) -> impl Iterator<Item = (&I, usize)> {
        self.elements.iter().map(|(item, ts)| (item, *ts))
    }
    /// The uncertain arrivals in this window, with their seed identities
    pub fn probabilistic_occurrences(&self) -> &[ProbabilisticOccurrence<I>] {
        &self.probabilistic_occurrences
    }
    /// Whether `item` arrived as a certain fact rather than a probabilistic one
    pub fn is_deterministic(&self, item: &I) -> bool {
        self.deterministic_items.contains(item)
    }
    /// Consumes the container, yielding its items
    pub fn into_iter(mut self) -> IntoKeys<I, usize> {
        let map = mem::take(&mut self.elements);
        map.into_keys()
    }
}

/// A sliding window over a stream: the S2R implementation
pub struct CSPARQLWindow<I>
where
    I: Eq + PartialEq + Clone + Debug + Hash + Send,
{
    width: usize,
    slide: usize,
    t_0: usize,
    active_windows: HashMap<Window, ContentContainer<I>>,
    report: Report<I>,
    tick: Tick,
    app_time: usize,
    consumer: Option<Sender<ContentContainer<I>>>,
    call_back: Option<Box<dyn FnMut(ContentContainer<I>) -> () + Send + 'static>>,
    uri: String,
}

impl<I> Debug for CSPARQLWindow<I>
where
    I: Eq + PartialEq + Clone + Debug + Hash + Send,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CSPARQLWindow")
            .field("uri", &self.uri)
            .field("width", &self.width)
            .field("slide", &self.slide)
            .field("t_0", &self.t_0)
            .field("app_time", &self.app_time)
            .field("active_windows", &self.active_windows.len())
            .field("tick", &self.tick)
            .field("has_consumer", &self.consumer.is_some())
            .field("has_callback", &self.call_back.is_some())
            .finish_non_exhaustive()
    }
}

impl<I> CSPARQLWindow<I>
where
    I: Eq + PartialEq + Clone + Debug + Hash + Send,
{
    /// A window of `width`, advancing by `slide`
    pub fn new(
        width: usize,
        slide: usize,
        report: Report<I>,
        tick: Tick,
        uri: String,
    ) -> CSPARQLWindow<I> {
        CSPARQLWindow {
            slide,
            width,
            t_0: 0,
            app_time: 0,
            report,
            consumer: None,
            active_windows: HashMap::new(),
            tick,
            call_back: None,
            uri,
        }
    }
    /// The earliest instant an item this window still holds can carry, or `None` when it holds
    /// none
    pub(crate) fn holds_items_from(&self) -> Option<usize> {
        self.active_windows
            .iter()
            .filter(|(_, content)| content.len() > 0)
            .map(|(window, _)| window.open)
            .min()
    }
    /// Adds a certain item at `ts`, to every active window whose extent contains it
    pub fn add_to_window(&mut self, event_item: I, ts: usize) {
        // Fire first: a window opened at `ts` that already closes by `ts` can only report empty
        self.fire_due(ts);
        self.scope(&ts);
        self.evict_and_insert(ts, |content| content.add(event_item.clone(), ts));
    }
    /// Adds an uncertain arrival, preserving its seed identity across every overlapping window it
    /// lands in
    pub fn add_probabilistic_to_window(&mut self, occurrence: ProbabilisticOccurrence<I>) {
        let event_time = occurrence.event.event_time;
        self.fire_due(event_time);
        self.scope(&event_time);
        self.evict_and_insert(event_time, |content| {
            content.add_probabilistic(occurrence.clone())
        });
    }
    /// Declares that no item older than `ts` will arrive: every window that closes by `ts` reports
    /// now and is evicted, and a silent stream opens and reports its empty window
    pub fn advance_time(&mut self, ts: usize) {
        let any_due = self
            .active_windows
            .iter()
            .any(|(window, content)| self.report.report(window, content, ts));
        if !any_due && ts > self.app_time && ts > 0 {
            let last = ts - 1;
            let before: HashSet<Window> = self.active_windows.keys().cloned().collect();
            self.scope(&last);
            // At a slide boundary `scope` also reopens the window ending there, already evicted
            self.active_windows.retain(|window, _| {
                before.contains(window) || (window.open <= last && last < window.close)
            });
        }
        self.fire_due(ts);
        self.app_time = self.app_time.max(ts);
        self.active_windows.retain(|window, _| ts < window.close);
    }
    /// Reports the windows whose strategies hold at `ts`, judged on their content before any item
    /// at `ts` is added
    fn fire_due(&mut self, ts: usize) {
        if !matches!(self.tick, Tick::TimeDriven) || ts <= self.app_time {
            return;
        }
        let mut due: Vec<Window> = self
            .active_windows
            .iter()
            .filter(|(window, content)| self.report.report(window, content, ts))
            .map(|(window, _)| window.clone())
            .collect();
        if due.is_empty() {
            return;
        }
        due.sort_by_key(|window| (window.close, window.open));
        if !self.report.reports_every_closed_window() {
            due.drain(..due.len() - 1);
        }
        self.app_time = ts;
        for window in due {
            let Some(mut content) = self.active_windows.get(&window).cloned() else {
                continue;
            };
            // Windows are half-open, so the last instant inside one is just before it closes
            content.valid_at = window.close.saturating_sub(1);
            debug!("Window triggers! {:?}", window);
            self.report.reported(&content);
            if let Some(sender) = &self.consumer {
                if let Err(e) = sender.send(content.clone()) {
                    warn!("Failed to send window content to consumer: {:?}", e);
                }
            }
            if let Some(call_back) = &mut self.call_back {
                (call_back)(content);
            }
        }
    }
    /// Drops every window whose extent excludes `ts` and adds to the rest in place
    fn evict_and_insert(&mut self, ts: usize, mut add: impl FnMut(&mut ContentContainer<I>)) {
        self.active_windows
            .retain(|window, _| window.open <= ts && ts < window.close);
        for content in self.active_windows.values_mut() {
            add(content);
        }
    }
    fn scope(&mut self, event_time: &usize) {
        let _temp = (*event_time as f64 - self.t_0 as f64).abs();
        let _temp = ((*event_time as f64 - self.t_0 as f64).abs() / (self.slide as f64)).ceil();
        let c_sup = ((*event_time as f64 - self.t_0 as f64).abs() / (self.slide as f64)).ceil()
            * self.slide as f64;
        let mut o_i = c_sup - self.width as f64;
        debug!(
            "Calculating the Windows to Open. First one opens at [{:?}] and closes at [{:?}]",
            o_i, c_sup
        );
        loop {
            debug!(
                "Computing Window [{:?},{:?}) if absent",
                o_i,
                (o_i + self.width as f64)
            );
            let window = Window {
                open: o_i as usize,
                close: (o_i + self.width as f64) as usize,
            };
            if let None = self.active_windows.get(&window) {
                self.active_windows
                    .insert(window, ContentContainer::new_with_origin(&self.uri));
            }
            o_i += self.slide as f64;
            if o_i > *event_time as f64 {
                break;
            }
        }
    }
    /// Returns a channel receiving this window's reports
    pub fn register(&mut self) -> Receiver<ContentContainer<I>> {
        let (send, recv) = channel::<ContentContainer<I>>();
        self.consumer.replace(send);
        recv
    }
    /// Installs a callback invoked on each report, as an alternative to [`Self::register`]
    pub fn register_callback(
        &mut self,
        function: Box<dyn FnMut(ContentContainer<I>) -> () + Send + 'static>,
    ) {
        self.call_back.replace(function);
    }
    /// Reports the merged content of every active window immediately, ignoring the report
    /// strategies
    pub fn flush(&mut self) {
        let mut merged = ContentContainer::new_with_origin(&self.uri);
        for content in self.active_windows.values() {
            for occurrence in content.probabilistic_occurrences() {
                merged.add_probabilistic(occurrence.clone());
            }
            for (item, ts) in content.iter_with_timestamps() {
                if content.is_deterministic(item) {
                    merged.add(item.clone(), ts);
                }
            }
        }

        merged.valid_at = self.app_time;
        if merged.len() > 0 {
            if let Some(call_back) = &mut self.call_back {
                (call_back)(merged.clone());
            }
            if let Some(sender) = &self.consumer {
                let _ = sender.send(merged);
            }
        }
    }
    /// Drops the output channel, so the receiver sees the stream end
    pub fn stop(&mut self) {
        self.consumer.take();
    }
}

#[cfg(test)]
struct ConsumerInner<I>
where
    I: Eq + PartialEq + Clone + Debug + Hash + Send,
{
    data: Mutex<Vec<ContentContainer<I>>>,
}

#[cfg(test)]
struct Consumer<I>
where
    I: Eq + PartialEq + Clone + Debug + Hash + Send,
{
    inner: Arc<ConsumerInner<I>>,
}

#[cfg(test)]
impl<I> Consumer<I>
where
    I: Eq + PartialEq + Clone + Debug + Hash + Send + 'static,
{
    fn new() -> Consumer<I> {
        Consumer {
            inner: Arc::new(ConsumerInner {
                data: Mutex::new(Vec::new()),
            }),
        }
    }
    fn start(&self, receiver: Receiver<ContentContainer<I>>) {
        let consumer_temp = self.inner.clone();
        thread::spawn(move || loop {
            match receiver.recv() {
                Ok(content) => {
                    debug!("Found graph {:?}", content);
                    consumer_temp.data.lock().unwrap().push(content);
                }
                Err(_) => {
                    debug!("Shutting down!");
                    break;
                }
            }
        });
    }
    fn len(&self) -> usize {
        self.inner.data.lock().unwrap().len()
    }
}

/// A triple as it travels through a window, in decoded text form
pub type WindowTriple = shared::rdf_term::TermTriple;
#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    #[test]
    fn test_window() {
        let mut report = Report::new();
        report.add(ReportStrategy::OnWindowClose);
        let mut window = CSPARQLWindow {
            width: 10,
            slide: 2,
            app_time: 0,
            t_0: 0,
            active_windows: HashMap::new(),
            report,
            tick: Tick::TimeDriven,
            consumer: None,
            call_back: None,
            uri: "test_window".to_string(),
        };
        let receiver = window.register();
        let consumer = Consumer::new();
        consumer.start(receiver);

        for i in 0..10 {
            let triple = WindowTriple {
                subject: format!("s{}", i),
                predicate: "p".to_string(),
                object: "o".to_string(),
            };
            window.add_to_window(triple, i);
        }

        window.stop();
        thread::sleep(Duration::from_secs(1));
        assert_eq!(4, consumer.len());
    }
    #[test]
    fn test_window_with_call_back() {
        let mut report = Report::new();
        report.add(ReportStrategy::OnWindowClose);
        let mut window = CSPARQLWindow {
            width: 10,
            slide: 2,
            app_time: 0,
            t_0: 0,
            active_windows: HashMap::new(),
            report,
            tick: Tick::TimeDriven,
            consumer: None,
            call_back: None,
            uri: "test_window".to_string(),
        };
        let recieved_data = Arc::new(Mutex::new(Vec::new()));
        let data_clone = Arc::clone(&recieved_data);
        let call_back = move |content| {
            println!("Content: {:?}", content);
            recieved_data.lock().unwrap().push(content);
        };
        window.register_callback(Box::new(call_back));

        for i in 0..10 {
            let triple = WindowTriple {
                subject: format!("s{}", i),
                predicate: "p".to_string(),
                object: "o".to_string(),
            };
            window.add_to_window(triple, i);
        }

        window.stop();
        assert_eq!(4, data_clone.lock().unwrap().len());
    }

    fn triple(subject: &str) -> WindowTriple {
        WindowTriple {
            subject: subject.to_string(),
            predicate: "p".to_string(),
            object: "o".to_string(),
        }
    }

    /// A window over `strategy` that records each report as its sorted subjects
    fn recording_window(
        width: usize,
        slide: usize,
        strategy: ReportStrategy,
    ) -> (CSPARQLWindow<WindowTriple>, Arc<Mutex<Vec<Vec<String>>>>) {
        let mut report = Report::new();
        report.add(strategy);
        let mut window =
            CSPARQLWindow::new(width, slide, report, Tick::TimeDriven, "w".to_string());
        let reports = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&reports);
        window.register_callback(Box::new(move |content: ContentContainer<WindowTriple>| {
            let mut subjects: Vec<String> = content.iter().map(|t| t.subject.clone()).collect();
            subjects.sort();
            sink.lock().unwrap().push(subjects);
        }));
        (window, reports)
    }

    #[test]
    fn an_earlier_item_added_last_keeps_the_latest_timestamp() {
        let mut content = ContentContainer::new();
        content.add(triple("late"), 5);
        content.add(triple("early"), 3);
        assert_eq!(content.get_last_timestamp_changed(), 5);
    }

    #[test]
    fn every_window_closed_by_a_jump_reports_oldest_first() {
        let (mut window, reports) = recording_window(4, 2, ReportStrategy::OnWindowClose);
        window.add_to_window(triple("a"), 3);
        window.add_to_window(triple("b"), 5);
        window.add_to_window(triple("c"), 20);
        assert_eq!(
            *reports.lock().unwrap(),
            vec![vec!["a"], vec!["a", "b"], vec!["b"]]
        );
    }

    #[test]
    fn advance_time_closes_windows_without_a_later_item() {
        let (mut window, reports) = recording_window(2, 2, ReportStrategy::OnWindowClose);
        window.add_to_window(triple("a"), 0);
        window.add_to_window(triple("b"), 1);
        assert!(reports.lock().unwrap().is_empty());
        window.advance_time(2);
        assert_eq!(*reports.lock().unwrap(), vec![vec!["a", "b"]]);
        window.add_to_window(triple("c"), 3);
        assert_eq!(reports.lock().unwrap().len(), 1);
    }

    #[test]
    fn advance_time_reports_a_window_no_item_reached() {
        let (mut window, reports) = recording_window(2, 2, ReportStrategy::OnWindowClose);
        window.advance_time(2);
        assert_eq!(*reports.lock().unwrap(), vec![Vec::<&str>::new()]);
        let (mut quiet, reports) = recording_window(2, 2, ReportStrategy::NonEmptyContent);
        quiet.advance_time(2);
        assert!(reports.lock().unwrap().is_empty());
    }

    #[test]
    fn on_content_change_reports_only_a_change() {
        let (mut window, reports) = recording_window(10, 10, ReportStrategy::OnContentChange);
        window.add_to_window(triple("a"), 1);
        window.add_to_window(triple("a"), 2); // reports {a}: new to the reporter
        window.add_to_window(triple("a"), 3); // still {a}: no report
        window.add_to_window(triple("b"), 4); // still {a} before b lands: no report
        window.add_to_window(triple("b"), 5); // {a, b}: a change
        assert_eq!(*reports.lock().unwrap(), vec![vec!["a"], vec!["a", "b"]]);
    }
}
