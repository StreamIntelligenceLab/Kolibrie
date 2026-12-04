/*
 * Copyright © 2025 Volodymyr Kadzhaia
 * Copyright © 2025 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at [https://mozilla.org/MPL/2.0/](https://mozilla.org/MPL/2.0/).
 */

use crate::rsp::r2r::R2ROperator;
use crate::rsp::r2s::Relation2StreamOperator;
use crate::rsp::s2r::{ContentContainer, ProbabilisticOccurrence, ReportStrategy, Tick};
use crate::rsp::window_runner::{WindowRunner, WindowSpec};

use crossbeam::channel::{unbounded, Receiver, RecvTimeoutError, Sender};
#[cfg(not(test))]
use log::{debug, error};
use shared::query::{Fallback, SyncPolicy};
use shared::rule::Rule;
use shared::term_encoder::SharedTerms;
use shared::terms::{Term, TextBindings};
use std::collections::{HashMap, HashSet};
use std::fmt::Debug;
use std::hash::Hash;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Instant;
#[cfg(test)]
use std::{println as debug, println as error};

use crate::database::{Entailment, KolibrieDB};
use crate::execute_query::{execute_sparql_update, UpdateSummary};
use crate::rule_execution::process_rule_definition;
use crate::streamertail_optimizer::{
    Condition, DatabaseStats, ExecutionEngine, LogicalOperator, PhysicalOperator, Streamertail,
};
use datalog::cross_window_sds::{
    strip_window_prefix, translate_datalog_back, translate_sds_to_datalog, Sds, WindowData,
    WindowedTriple,
};
use datalog::parser_n3_logic::WindowContext;
use datalog::reasoning::materialisation::cross_window_incremental::IncrementalSdsPlus;
use datalog::reasoning::materialisation::cross_window_naive::naive_sds_plus;
use shared::hybrid::{
    normalize_stream_iri, HybridError, HybridProbabilityResult, SeedId, SeedRegistry,
};
use shared::triple::Triple;

pub mod builder;
mod cross_window_rules;
mod period_buffer;
mod term_reclamation;

use period_buffer::PeriodBuffer;
use term_reclamation::{TermReclaimer, WindowProgress};

use cross_window_rules::{
    lower_n3, lower_sparql_rule, lower_srl, LoweredN3, LoweredSrl, RuleWindows,
};

pub use crate::rsp::simple_r2r::QueryExecutionMode;
pub use crate::rsp::simple_r2r::SimpleR2R;
pub use builder::{RSPBuilder, RSPQueryConfig};

/// How the engine runs its windows
#[derive(Clone, Copy, Debug)]
pub enum OperationMode {
    /// Everything in the caller's thread
    SingleThread,
    /// One thread per window, with a coordinator joining their results
    MultiThread,
}

pub use crate::rsp::simple_r2r::SrlProof;
pub(crate) use crate::rsp::simple_r2r::SrlProofLog;
pub use crate::rsp::simple_r2r::WindowReasoningMode;

/// How derived facts are maintained as windows advance
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CrossWindowReasoningMode {
    /// Maintain the derivation across firings by expiration time, for Datalog rules only
    Incremental,
    /// Re-derive from scratch each firing
    Naive,
    /// Maintain the derivation across firings by delete and rederive, for any rules
    Dred,
}

/// Window configuration extracted from parsed RSP-QL query
#[derive(Debug, Clone)]
pub struct RSPWindow {
    /// Name the query refers to this window by
    pub window_iri: String,
    /// Stream it observes
    pub stream_iri: String,
    /// Width in time units; bounds are half-open
    pub width: usize,
    /// How far it advances each step
    pub slide: usize,
    /// What advances its clock
    pub tick: Tick,
    /// When it reports
    pub report_strategy: ReportStrategy,
    /// The query evaluated over this window's content, before planning
    pub query: LogicalOperator,
}

/// RSP-QL Query Plan using Volcano optimizer
#[derive(Debug, Clone)]
pub struct RSPQueryPlan {
    /// One costed plan per window, in the same order as the window configs
    pub window_plans: Vec<PhysicalOperator>,
    /// Plan for patterns outside any window, if the query has them
    pub static_data_plan: Option<PhysicalOperator>,
    /// The logical form of that plan, re-planned against the static data as it changes
    pub static_logical_plan: Option<LogicalOperator>,
    /// The outer FILTERs and SELECT projection, applied once windows and static data are joined;
    /// empty when they were compiled into the single window plan instead
    pub output: OutputStage,
}

/// What the outer WHERE and the SELECT still ask of a solution after windows and static data
/// are joined
#[derive(Debug, Clone, Default)]
pub struct OutputStage {
    /// FILTERs over the joined solution, with SPARQL FILTER semantics
    pub filters: Vec<Condition>,
    /// The projected variables, without their `?`; `None` keeps every variable (`SELECT *`)
    pub projection: Option<Vec<String>>,
}

impl OutputStage {
    /// The row as the query projects it, or `None` where a FILTER rejects it
    fn apply(&self, row: Vec<(String, String)>) -> Option<Vec<(String, String)>> {
        if !self.filters.is_empty() {
            let solution: HashMap<String, String> = row.iter().cloned().collect();
            if !self.filters.iter().all(|filter| filter.evaluate(&solution)) {
                return None;
            }
        }
        Some(match &self.projection {
            Some(variables) => row
                .into_iter()
                .filter(|(name, _)| variables.iter().any(|v| v == name))
                .collect(),
            None => row,
        })
    }
}

/// The rules cross-window reasoning runs on each report
#[derive(Debug, Default)]
enum CrossWindowProgram {
    /// No cross-window reasoning
    #[default]
    None,
    /// Datalog rules over window-annotated predicates, maintained as the reasoning mode says
    Datalog(Vec<Rule>),
    /// N3 rules over window-annotated predicates, with constructs such as negation or
    /// aggregation that expiration-time reasoning cannot maintain, so the N3 reasoner derives
    /// them again from scratch on every report
    N3(n3::syntax::Document),
    /// SPARQL 1.2 RL rules over window-annotated predicates, with constructs such as negation or
    /// aggregation that expiration-time reasoning cannot maintain, so the SPARQL 1.2 RL engine
    /// evaluates them again from scratch on every report
    Srl(n3::srl::RuleSet, n3::srl::Stratification, Option<SrlProofs>),
}

/// Where proofs of cross-window SPARQL 1.2 RL runs go, and the window each predicate prefix
/// names, so a proof writes a triple in its window rather than with an annotated predicate
#[derive(Debug, Clone)]
pub(crate) struct SrlProofs {
    log: SrlProofLog,
    graphs: Vec<(String, Option<String>)>,
}

impl CrossWindowProgram {
    fn rule_count(&self) -> usize {
        match self {
            CrossWindowProgram::None => 0,
            CrossWindowProgram::Datalog(rules) => rules.len(),
            CrossWindowProgram::N3(document) => document.statements.len(),
            CrossWindowProgram::Srl(rules, ..) => rules.rules.len(),
        }
    }
}

/// The incremental SDS+ state, with the static store generation it was derived from
#[derive(Debug, Default)]
struct CrossWindowState {
    sds_plus: Option<IncrementalSdsPlus>,
    static_generation: Option<u64>,
    dred: Option<DredSdsPlus>,
}

/// A store keeping what the cross-window rules entail, and the annotated facts it was last given
#[derive(Debug)]
struct DredSdsPlus {
    db: KolibrieDB,
    given: HashSet<Triple>,
}

/// Each window's latest content with per-triple timestamps, and the latest instant any of them
/// describes, which is when cross-window reasoning judges expiry
#[derive(Clone, Debug, Default)]
struct LatestWindowContents {
    by_window: HashMap<String, Vec<(Triple, u64)>>,
    valid_at: u64,
}

impl LatestWindowContents {
    fn record(&mut self, result: &WindowResult) {
        self.by_window
            .insert(result.window_iri.clone(), result.raw_triples.clone());
        self.valid_at = self.valid_at.max(result.valid_at);
    }
}

/// The static plan's solutions and the plan that produced them, as of one static store
/// generation
#[derive(Debug)]
struct StaticSolutions {
    generation: u64,
    stats: Arc<DatabaseStats>,
    plan: PhysicalOperator,
    bindings: Arc<TextBindings>,
}

type StaticCache = Arc<Mutex<Option<StaticSolutions>>>;

/// The static plan and output stage the join path applies, cloned once per coordinator
#[derive(Debug, Clone)]
struct JoinStage {
    static_data_plan: Option<PhysicalOperator>,
    static_logical_plan: Option<LogicalOperator>,
    static_cache: StaticCache,
    output: OutputStage,
}

impl JoinStage {
    fn of(plan: &RSPQueryPlan, static_cache: &StaticCache) -> Self {
        Self {
            static_data_plan: plan.static_data_plan.clone(),
            static_logical_plan: plan.static_logical_plan.clone(),
            static_cache: Arc::clone(static_cache),
            output: plan.output.clone(),
        }
    }
}

/// Result from a single window execution
#[derive(Debug, Clone)]
pub struct WindowResult {
    /// Which window produced this
    pub window_iri: String,
    /// Solutions, as decoded variable bindings — text, not dictionary ids, because a result
    /// crossing between windows cannot assume one dictionary
    pub results: TextBindings,
    /// When the window fired
    pub timestamp: usize,
    /// The window's content with per-triple timestamps, for cross-window reasoning
    pub raw_triples: Vec<(Triple, u64)>,
    /// The latest instant that content describes, for cross-window reasoning
    pub valid_at: u64,
}

/// The component cross-window reasoning keeps static data under, and the conclusions outside
/// any window
pub(crate) const CROSS_WINDOW_STATIC_IRI: &str = "urn:kolibrie:static:";

/// The callback the output stream is delivered to
pub struct ResultConsumer<I> {
    /// Invoked once per published solution
    pub function: Arc<dyn Fn(I) -> () + Send + Sync>,
}

impl<I> Debug for ResultConsumer<I> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResultConsumer")
            .field("function", &"<callback>")
            .finish()
    }
}

/// Macro to generate the window processing logic
macro_rules! create_window_processor {
    ($window_iri:expr, $query:expr, $query_execution_mode:expr,
     $r2r_store:expr, $has_joins:expr, $cross_window_enabled:expr,
     $window_result_sender:expr, $r2s_consumer_func:expr,
     $seed_registry:expr, $latest_hybrid_results:expr) => {{
        move |content: ContentContainer<I>| {
            debug!(
                "Processing window {} with query: {:?} using {:?} execution",
                $window_iri, $query, $query_execution_mode
            );

            let ts = content.get_last_timestamp_changed();
            let valid_at = content.valid_at() as u64;
            let live_seed_ids: Vec<SeedId> = content
                .probabilistic_occurrences()
                .iter()
                .filter(|occurrence| !content.is_deterministic(&occurrence.item))
                .map(|occurrence| occurrence.seed_id)
                .collect();
            if $cross_window_enabled {
                let raw_triples: Vec<(Triple, u64)> = content
                    .iter_with_timestamps()
                    .filter_map(|(item, event_ts)| {
                        (item as &dyn std::any::Any)
                            .downcast_ref::<Triple>()
                            .map(|triple| (triple.clone(), event_ts as u64))
                    })
                    .collect();

                let window_res = WindowResult {
                    window_iri: $window_iri.clone(),
                    results: TextBindings::new(),
                    timestamp: ts,
                    raw_triples,
                    valid_at,
                };

                if let Err(e) = $window_result_sender.send(window_res) {
                    error!("Failed to send cross-window raw content: {:?}", e);
                }
                return;
            }

            let mut store = $r2r_store.lock().unwrap();

            if let Some(simple_r2r) = store.as_any_mut().downcast_mut::<SimpleR2R>() {
                match $seed_registry
                    .lock()
                    .unwrap()
                    .snapshot_for_ids(live_seed_ids)
                {
                    Ok(snapshot) => simple_r2r.set_live_seed_snapshot(snapshot),
                    Err(error) => error!("Unable to build live hybrid seed snapshot: {}", error),
                }
            }

            if let Some(simple_r2r) = store.as_any_mut().downcast_mut::<SimpleR2R>() {
                if simple_r2r.window_reasoning() != WindowReasoningMode::FromScratch {
                    let items: Vec<(Triple, u64)> = content
                        .iter_with_timestamps()
                        .filter_map(|(item, event_ts)| {
                            (item as &dyn std::any::Any)
                                .downcast_ref::<Triple>()
                                .map(|triple| (triple.clone(), event_ts as u64))
                        })
                        .collect();
                    simple_r2r.enter_window(&$window_iri, items, valid_at);
                }
            }

            let window_triples: Vec<I> = content.into_iter().collect();
            for t in &window_triples {
                store.add(t.clone());
            }

            store.materialize();

            if let Some(simple_r2r) = store.as_any_mut().downcast_mut::<SimpleR2R>() {
                simple_r2r.file_srl_proof(&$window_iri, ts as u64);
                $latest_hybrid_results.lock().unwrap().insert(
                    $window_iri.clone(),
                    simple_r2r.last_hybrid_results().clone(),
                );
            }

            let results = store.execute_query(&$query);
            debug!("Got # results {} for window {}", results.len(), $window_iri);

            // Windows share the store, so each takes its content out before releasing it
            for t in &window_triples {
                store.remove(t);
            }
            drop(store);

            if $has_joins {
                let mut mapped_results = TextBindings::new();
                for res in &results {
                    if let Some(bindings) =
                        (res as &dyn std::any::Any).downcast_ref::<Vec<(String, String)>>()
                    {
                        mapped_results
                            .push_pairs(bindings.iter().map(|(k, v)| (k.as_str(), v.clone())));
                    }
                }

                let window_res = WindowResult {
                    window_iri: $window_iri.clone(),
                    results: mapped_results,
                    timestamp: ts,
                    raw_triples: Vec::new(),
                    valid_at,
                };

                if let Err(e) = $window_result_sender.send(window_res) {
                    error!("Failed to send window result to buffer: {:?}", e);
                }
            } else {
                ($r2s_consumer_func)(results, ts);
            }
        }
    }};
}

/// Macro to register windows based on operation mode
macro_rules! register_window {
    (SingleThread, $window:expr, $processor:expr) => {
        $window.register_callback(Box::new($processor));
    };
    (MultiThread, $window:expr, $processor:expr, $window_iri:expr, $progress:expr) => {{
        let receiver = $window.register();
        thread::spawn(move || {
            loop {
                match receiver.recv() {
                    Ok(content) => {
                        let valid_at = content.valid_at();
                        $processor(content);
                        $progress.processed(valid_at);
                    }
                    Err(_) => {
                        debug!("Shutting down window {}!", $window_iri);
                        break;
                    }
                }
            }
            debug!("Shutdown complete for window {}!", $window_iri);
        })
    }};
}

/// The RSP engine: windows over streams, a query over each, and one output stream
pub struct RSPEngine<I, O>
where
    I: Eq + PartialEq + Clone + Debug + Hash + Send,
    O: Hash,
{
    windows: Vec<WindowRunner<I>>,
    r2r: Arc<Mutex<Box<dyn R2ROperator<I, Vec<PhysicalOperator>, O>>>>,
    r2s_consumer: ResultConsumer<O>,
    window_configs: Vec<RSPWindow>,
    query_execution_mode: QueryExecutionMode,
    operation_mode: OperationMode,
    window_result_sender: Option<Sender<WindowResult>>,
    window_result_receiver: Receiver<WindowResult>,
    /// One per window under [`OperationMode::MultiThread`], joined by [`Self::stop`]
    window_threads: Vec<thread::JoinHandle<()>>,
    /// The coordinator, when the query needs one
    coordinator_thread: Option<thread::JoinHandle<()>>,
    rsp_query_plan: RSPQueryPlan,
    /// Latest materialized results per window (replace semantics); SingleThread only
    single_thread_last_materialized: Arc<Mutex<HashMap<String, TextBindings>>>,
    single_thread_periods: PeriodBuffer,
    /// Synchronization policy governing multi-window coordination
    sync_policy: SyncPolicy,
    /// Separate store for static background triples (never touched by window processors)
    static_db: Arc<Mutex<KolibrieDB>>,
    static_cache: StaticCache,
    /// R2S operator for stream-type filtering (RSTREAM/ISTREAM/DSTREAM)
    r2s_operator: Arc<Mutex<Relation2StreamOperator<O>>>,
    /// Opt-in cross-window SDS+ reasoning state
    cross_window_enabled: bool,
    cross_window_rules: Arc<CrossWindowProgram>,
    cross_window_context: Option<WindowContext>,
    cross_window_sds_plus: Arc<Mutex<CrossWindowState>>,
    cross_window_latest_contents: Arc<Mutex<LatestWindowContents>>,
    /// The term space the cross-window reasoner shares with the R2R store
    cross_window_dictionary: Option<SharedTerms>,
    cross_window_reasoning_mode: CrossWindowReasoningMode,
    hybrid_seed_registry: Arc<Mutex<SeedRegistry>>,
    latest_hybrid_results: Arc<Mutex<HashMap<String, HashMap<Triple, HybridProbabilityResult>>>>,
    srl_proof_log: Option<SrlProofLog>,
    window_progress: Vec<Arc<WindowProgress>>,
    term_reclaimer: Option<TermReclaimer>,
}

impl<I, O> Debug for RSPEngine<I, O>
where
    I: Eq + PartialEq + Clone + Debug + Hash + Send,
    O: Hash,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RSPEngine")
            .field("windows", &self.windows.len())
            .field("window_configs", &self.window_configs.len())
            .field("query_execution_mode", &self.query_execution_mode)
            .field("operation_mode", &self.operation_mode)
            .field("sync_policy", &self.sync_policy)
            .field("cross_window_enabled", &self.cross_window_enabled)
            .field("cross_window_rules", &self.cross_window_rules.rule_count())
            .field(
                "cross_window_reasoning_mode",
                &self.cross_window_reasoning_mode,
            )
            .finish_non_exhaustive()
    }
}

impl<I, O> RSPEngine<I, O>
where
    O: Clone + Hash + Eq + Send + 'static + From<Vec<(String, String)>>,
    I: Eq + PartialEq + Clone + Debug + Hash + Send + 'static,
{
    /// An engine over the given windows and plan
    pub fn new(
        query_config: RSPQueryConfig,
        triples: &str,
        syntax: String,
        rules: &str,
        result_consumer: ResultConsumer<O>,
        r2r: Box<dyn R2ROperator<I, Vec<PhysicalOperator>, O>>,
        operation_mode: OperationMode,
        query_execution_mode: QueryExecutionMode,
        rsp_query_plan: RSPQueryPlan,
        sync_policy: SyncPolicy,
        reasoning_rules: Vec<Rule>,
        sparql_rules: Vec<String>,
        cross_window_rules: Option<&str>,
        cross_window_sparql_rules: Vec<String>,
        cross_window_srl: Option<(
            n3::srl::RuleSet,
            n3::srl::Stratification,
            Option<SrlProofLog>,
        )>,
        cross_window_reasoning_mode: Option<CrossWindowReasoningMode>,
    ) -> Result<RSPEngine<I, O>, String> {
        let mut store = r2r;

        let shared_dict = store
            .as_any_mut()
            .downcast_mut::<SimpleR2R>()
            .map(|s| s.item.terms());

        if let Some(simple_r2r) = store.as_any_mut().downcast_mut::<SimpleR2R>() {
            debug!("Synchronizing R2R dictionary with Query dictionary");

            let mut store_dict = simple_r2r.item.dictionary.write();
            let query_dict = query_config.database.dictionary.read();

            store_dict.merge(&*query_dict);

            drop(store_dict);
            drop(query_dict);
        }

        let mut static_sdb = KolibrieDB::new();
        if let Some(terms) = &shared_dict {
            static_sdb.adopt_terms(terms.clone());
        }
        let static_db = Arc::new(Mutex::new(static_sdb));

        let mut cross_window_program = CrossWindowProgram::None;
        let mut cross_window_context = None;
        if cross_window_rules.is_some()
            || !cross_window_sparql_rules.is_empty()
            || cross_window_srl.is_some()
        {
            let dict = shared_dict.as_ref().ok_or_else(|| {
                "Cross-window SDS+ reasoning requires a SimpleR2R shared dictionary".to_string()
            })?;
            let windows = RuleWindows::new(
                query_config
                    .windows
                    .iter()
                    .map(|w| w.window_iri.clone())
                    .collect(),
                query_config.database.prefixes.clone(),
            );
            let mut rules = Vec::new();
            match cross_window_rules
                .map(|n3| lower_n3(n3, &windows, dict))
                .transpose()?
            {
                Some(LoweredN3::FromScratch { document, reason }) => {
                    if !cross_window_sparql_rules.is_empty() {
                        return Err(format!(
                            "cross-window N3 rules using {reason} cannot be combined with \
                             cross-window SPARQL rules: the N3 reasoner that derives them does \
                             not run SPARQL rules"
                        ));
                    }
                    if cross_window_reasoning_mode == Some(CrossWindowReasoningMode::Incremental) {
                        return Err(format!(
                            "cross-window rules use {reason}, which incremental \
                             (expiration-time) reasoning cannot maintain; leave the reasoning \
                             mode unset, or set CrossWindowReasoningMode::Naive, to derive \
                             them again on every report, or CrossWindowReasoningMode::Dred, to \
                             maintain them by delete and rederive"
                        ));
                    }
                    cross_window_program = CrossWindowProgram::N3(document);
                }
                Some(LoweredN3::Datalog(lowered)) => rules = lowered,
                None => {}
            }
            let others = cross_window_rules.is_some() || !cross_window_sparql_rules.is_empty();
            match cross_window_srl
                .map(|(set, stratification, proofs)| {
                    lower_srl(&set, stratification, &windows, dict, proofs.is_some())
                        .map(|lowered| (lowered, stratification, proofs))
                })
                .transpose()?
            {
                Some((LoweredSrl::FromScratch { rules: srl, reason }, stratification, proofs)) => {
                    if others {
                        return Err(format!(
                            "cross-window SPARQL 1.2 RL rules using {reason} cannot be combined \
                             with other cross-window rules: the SPARQL 1.2 RL engine that \
                             derives them does not run N3 or SPARQL rules"
                        ));
                    }
                    if cross_window_reasoning_mode == Some(CrossWindowReasoningMode::Incremental) {
                        return Err(format!(
                            "cross-window rules use {reason}, which incremental \
                             (expiration-time) reasoning cannot maintain; leave the reasoning \
                             mode unset, or set CrossWindowReasoningMode::Naive, to derive \
                             them again on every report, or CrossWindowReasoningMode::Dred, to \
                             maintain them by delete and rederive"
                        ));
                    }
                    let proofs = proofs.map(|log| SrlProofs {
                        log,
                        graphs: windows.proof_graphs(),
                    });
                    cross_window_program = CrossWindowProgram::Srl(srl, stratification, proofs);
                }
                Some((LoweredSrl::Datalog(lowered), ..)) => {
                    if matches!(cross_window_program, CrossWindowProgram::N3(_)) {
                        return Err(
                            "cross-window SPARQL 1.2 RL rules cannot be combined with cross-window \
                             N3 rules the N3 reasoner derives from scratch"
                                .to_string(),
                        );
                    }
                    rules.extend(lowered);
                }
                None => {}
            }
            if matches!(cross_window_program, CrossWindowProgram::None) {
                for rule in &cross_window_sparql_rules {
                    rules.push(lower_sparql_rule(rule, &windows, dict)?);
                }
                cross_window_context = Some(window_context(&rules, dict, &query_config.windows));
                if !rules.is_empty() {
                    cross_window_program = CrossWindowProgram::Datalog(rules);
                }
            }
        }
        // N3 and SPARQL 1.2 RL rules are derived from scratch unless delete and rederive is asked
        // for; plain Datalog defaults to incremental reasoning
        let cross_window_reasoning_mode = match (&cross_window_program, cross_window_reasoning_mode)
        {
            (CrossWindowProgram::Srl(_, _, Some(_)), Some(CrossWindowReasoningMode::Dred)) => {
                return Err(
                    "proofs of cross-window SPARQL 1.2 RL reasoning are written by \
                            deriving from scratch on every report; leave the reasoning mode \
                            unset, or set CrossWindowReasoningMode::Naive"
                        .to_string(),
                );
            }
            (CrossWindowProgram::N3(_) | CrossWindowProgram::Srl(..), Some(mode)) => {
                if mode == CrossWindowReasoningMode::Dred {
                    mode
                } else {
                    CrossWindowReasoningMode::Naive
                }
            }
            (CrossWindowProgram::N3(_) | CrossWindowProgram::Srl(..), None) => {
                CrossWindowReasoningMode::Naive
            }
            (_, mode) => mode.unwrap_or(CrossWindowReasoningMode::Incremental),
        };

        if !triples.trim().is_empty() {
            let mut db = static_db.lock().unwrap();
            match syntax.as_str() {
                "ntriples" => db.parse_ntriples_and_add(triples),
                "turtle" => db.parse_turtle(triples),
                "n3" => db.parse_n3(triples),
                "rdfxml" => db.parse_rdf(triples),
                other => return Err(format!("unsupported background data syntax '{other}'")),
            }
        }

        match store.load_rules(rules) {
            Ok(_) => debug!("Rules loaded successfully"),
            Err(e) => error!("Failed to load rules: {:?}", e),
        }

        if !reasoning_rules.is_empty() {
            if let Some(simple_r2r) = store.as_any_mut().downcast_mut::<SimpleR2R>() {
                simple_r2r.add_reasoning_rules(reasoning_rules);
            }
        }

        if !sparql_rules.is_empty() {
            if let Some(dict) = store
                .as_any_mut()
                .downcast_mut::<SimpleR2R>()
                .map(|s| s.item.terms())
            {
                for rule_str in &sparql_rules {
                    let parsed_hybrid_config = crate::parser::parse_combined_query(rule_str)
                        .ok()
                        .and_then(|(_, combined)| combined.single_rule().ok().flatten().cloned())
                        .and_then(|rule| rule.prob_annotation)
                        .and_then(|annotation| annotation.hybrid_config);
                    let mut temp_db = KolibrieDB::new();
                    temp_db.adopt_terms(dict.clone());
                    match process_rule_definition(rule_str, &mut temp_db) {
                        Ok((rule, _)) => {
                            if let Some(simple_r2r) = store.as_any_mut().downcast_mut::<SimpleR2R>()
                            {
                                if let Some(config) = parsed_hybrid_config {
                                    simple_r2r
                                        .set_hybrid_config(config)
                                        .map_err(|error| error.to_string())?;
                                }
                                simple_r2r.rules.push(rule);
                            }
                        }
                        Err(e) => return Err(format!("Failed to parse SPARQL rule: {e}")),
                    }
                }
            }
        }

        let mut windows = Vec::new();
        for window_config in &query_config.windows {
            let spec = WindowSpec {
                width: window_config.width,
                slide: window_config.slide,
                report_strategies: vec![window_config.report_strategy.clone()],
                tick: window_config.tick.clone(),
            };
            windows.push(WindowRunner::new(spec, window_config.window_iri.clone()));
        }

        let (result_sender, result_receiver) = unbounded::<WindowResult>();

        let stream_type = query_config.stream_type.clone();
        let r2s_operator = Arc::new(Mutex::new(Relation2StreamOperator::new(stream_type, 0)));
        let cross_window_enabled = cross_window_program.rule_count() > 0;
        if cross_window_enabled
            && store
                .as_any_mut()
                .downcast_mut::<SimpleR2R>()
                .is_some_and(|simple| simple.hybrid_enabled())
        {
            return Err(
                "Hybrid probabilistic materialisation and cross-window SDS+ reasoning cannot be combined in v1"
                    .to_string(),
            );
        }

        let mut engine = RSPEngine {
            windows,
            r2r: Arc::new(Mutex::new(store)),
            r2s_consumer: result_consumer,
            window_configs: query_config.windows.clone(),
            query_execution_mode,
            operation_mode,
            window_result_sender: Some(result_sender),
            window_result_receiver: result_receiver,
            window_threads: Vec::new(),
            coordinator_thread: None,
            rsp_query_plan,
            single_thread_last_materialized: Arc::new(Mutex::new(HashMap::new())),
            single_thread_periods: PeriodBuffer::default(),
            sync_policy,
            static_db,
            static_cache: Arc::new(Mutex::new(None)),
            r2s_operator,
            cross_window_enabled,
            cross_window_rules: Arc::new(cross_window_program),
            cross_window_context,
            cross_window_sds_plus: Arc::new(Mutex::new(CrossWindowState::default())),
            cross_window_latest_contents: Arc::new(Mutex::new(LatestWindowContents::default())),
            cross_window_dictionary: shared_dict,
            cross_window_reasoning_mode,
            hybrid_seed_registry: Arc::new(Mutex::new(SeedRegistry::new())),
            latest_hybrid_results: Arc::new(Mutex::new(HashMap::new())),
            srl_proof_log: None,
            window_progress: Vec::new(),
            term_reclaimer: None,
        };

        match operation_mode {
            mode @ (OperationMode::SingleThread | OperationMode::MultiThread) => {
                engine.register_windows(mode);
                if matches!(mode, OperationMode::MultiThread) {
                    let has_joins = engine.cross_window_enabled
                        || engine.windows.len() > 1
                        || engine.rsp_query_plan.static_data_plan.is_some();
                    if has_joins {
                        engine.start_cross_window_coordinator();
                    }
                }
            }
        }

        Ok(engine)
    }

    /// Register windows using macros to eliminate code duplication
    fn register_windows(&mut self, operation_mode: OperationMode) {
        let has_joins = self.cross_window_enabled
            || self.windows.len() > 1
            || self.rsp_query_plan.static_data_plan.is_some();

        let mut window_threads = Vec::new();
        let mut window_progress = Vec::new();
        for (window_idx, window) in self.windows.iter_mut().enumerate() {
            let query = self.rsp_query_plan.window_plans[window_idx].clone();
            let window_iri = self.window_configs[window_idx].window_iri.clone();
            let window_iri_for_thread = window_iri.clone();
            let query_execution_mode = self.query_execution_mode;
            let window_result_sender = self
                .window_result_sender
                .as_ref()
                .expect("windows are registered during construction, long before stop")
                .clone();
            let r2r_store = self.r2r.clone();
            let cross_window_enabled = self.cross_window_enabled;
            let seed_registry = Arc::clone(&self.hybrid_seed_registry);
            let latest_hybrid_results = Arc::clone(&self.latest_hybrid_results);

            let r2s_consumer_func: Arc<dyn Fn(Vec<O>, usize) + Send + Sync> = if has_joins {
                Arc::new(|_, _| {})
            } else {
                let r2s_op = Arc::clone(&self.r2s_operator);
                let consumer_fn = self.r2s_consumer.function.clone();
                Arc::new(move |results: Vec<O>, ts: usize| {
                    let filtered = r2s_op.lock().unwrap().eval(results, ts);
                    for r in filtered {
                        (consumer_fn)(r);
                    }
                })
            };

            let processor = create_window_processor!(
                window_iri,
                query,
                query_execution_mode,
                r2r_store,
                has_joins,
                cross_window_enabled,
                window_result_sender,
                r2s_consumer_func,
                seed_registry,
                latest_hybrid_results
            );

            match operation_mode {
                OperationMode::SingleThread => {
                    register_window!(SingleThread, window, processor);
                }
                OperationMode::MultiThread => {
                    let progress =
                        Arc::new(WindowProgress::new(self.window_configs[window_idx].width));
                    window_progress.push(progress.clone());
                    window_threads.push(register_window!(
                        MultiThread,
                        window,
                        processor,
                        window_iri_for_thread,
                        progress
                    ));
                }
            }
        }
        self.window_threads = window_threads;
        self.window_progress = window_progress;
    }

    /// Starts the coordinator thread that joins results from several windows, respecting
    /// `sync_policy`
    fn start_cross_window_coordinator(&mut self)
    where
        O: From<Vec<(String, String)>>,
    {
        let receiver = self.window_result_receiver.clone();
        let consumer = self.r2s_consumer.function.clone();
        let num_windows = self.windows.len();
        let join_stage = JoinStage::of(&self.rsp_query_plan, &self.static_cache);
        let static_db = self.static_db.clone();
        let sync_policy = self.sync_policy.clone();
        let r2s_operator = Arc::clone(&self.r2s_operator);
        let cross_window_enabled = self.cross_window_enabled;
        let cross_window_rules = Arc::clone(&self.cross_window_rules);
        let cross_window_sds_plus = Arc::clone(&self.cross_window_sds_plus);
        let cross_window_latest_contents = Arc::clone(&self.cross_window_latest_contents);
        let cross_window_dictionary = self.cross_window_dictionary.clone();
        let cross_window_reasoning_mode = self.cross_window_reasoning_mode;
        let window_configs = self.window_configs.clone();
        let window_plans = self.rsp_query_plan.window_plans.clone();

        self.coordinator_thread = Some(thread::spawn(move || {
            let emit = |last_materialized: &HashMap<String, TextBindings>, max_ts: usize| {
                if cross_window_enabled {
                    if let Some(dict) = &cross_window_dictionary {
                        emit_cross_window_results(
                            &window_configs,
                            &window_plans,
                            &join_stage,
                            &static_db,
                            &r2s_operator,
                            max_ts,
                            &consumer,
                            &cross_window_rules,
                            &cross_window_sds_plus,
                            &cross_window_latest_contents,
                            dict,
                            cross_window_reasoning_mode,
                        );
                    }
                } else {
                    emit_results(
                        last_materialized,
                        &join_stage,
                        &static_db,
                        &r2s_operator,
                        max_ts,
                        &consumer,
                    );
                }
            };
            let record = |reports: Vec<WindowResult>,
                          last_materialized: &mut HashMap<String, TextBindings>|
             -> usize {
                let mut max_ts = 0;
                for report in reports {
                    max_ts = max_ts.max(report.timestamp);
                    if cross_window_enabled {
                        cross_window_latest_contents.lock().unwrap().record(&report);
                    }
                    last_materialized.insert(report.window_iri, report.results);
                }
                max_ts
            };
            let mut last_materialized: HashMap<String, TextBindings> = HashMap::new();

            let timeout = match &sync_policy {
                SyncPolicy::Steal => {
                    while let Ok(first) = receiver.recv() {
                        let reports: Vec<WindowResult> =
                            std::iter::once(first).chain(receiver.try_iter()).collect();
                        let max_ts = record(reports, &mut last_materialized);
                        if last_materialized.len() == num_windows {
                            emit(&last_materialized, max_ts);
                        }
                    }
                    debug!("Coordinator: shutdown complete");
                    return;
                }
                SyncPolicy::Wait => None,
                SyncPolicy::Timeout { duration, fallback } => Some((*duration, fallback.clone())),
            };

            let mut buffer = PeriodBuffer::default();
            let mut waiting_since: Option<Instant> = None;
            loop {
                let received = match (&timeout, waiting_since) {
                    (Some((duration, _)), Some(since)) => {
                        match receiver.recv_timeout(duration.saturating_sub(since.elapsed())) {
                            Ok(report) => Some(report),
                            Err(RecvTimeoutError::Timeout) => None,
                            Err(RecvTimeoutError::Disconnected) => break,
                        }
                    }
                    _ => match receiver.recv() {
                        Ok(report) => Some(report),
                        Err(_) => break,
                    },
                };
                match received {
                    Some(report) => {
                        buffer.push(report);
                        for report in receiver.try_iter() {
                            buffer.push(report);
                        }
                    }
                    None => {
                        // The wait ran out: settle the earliest instant with the fallback
                        if let Some(instant) = buffer.earliest() {
                            let period = buffer.settle(instant, num_windows);
                            let max_ts = record(period.reports, &mut last_materialized);
                            let steal = matches!(&timeout, Some((_, Fallback::Steal)));
                            if period.complete || (steal && last_materialized.len() == num_windows)
                            {
                                emit(&last_materialized, max_ts);
                            }
                            buffer.restart();
                        }
                        waiting_since = None;
                    }
                }
                record(buffer.take_late(), &mut last_materialized);
                while let Some(instant) = buffer.ready(num_windows) {
                    let period = buffer.settle(instant, num_windows);
                    let max_ts = record(period.reports, &mut last_materialized);
                    if period.complete {
                        emit(&last_materialized, max_ts);
                    }
                }
                waiting_since = if buffer.is_empty() {
                    None
                } else {
                    waiting_since.or_else(|| Some(Instant::now()))
                };
            }

            // The windows are flushed: settle what is left, oldest first
            record(buffer.take_late(), &mut last_materialized);
            while let Some(instant) = buffer.earliest() {
                let period = buffer.settle(instant, num_windows);
                let max_ts = record(period.reports, &mut last_materialized);
                if period.complete {
                    emit(&last_materialized, max_ts);
                }
            }
            debug!("Coordinator: shutdown complete");
        }));
    }

    /// Add data to appropriate window based on stream IRI
    pub fn add_to_stream(&mut self, stream_iri: &str, event_item: I, ts: usize) {
        if matches!(self.operation_mode, OperationMode::SingleThread)
            && (self.cross_window_enabled
                || self.windows.len() > 1
                || self.rsp_query_plan.static_data_plan.is_some())
        {
            self.process_single_thread_window_results();
        }

        fn normalize_stream_iri(s: &str) -> String {
            let s = s.trim();
            let s = s.trim_start_matches('<').trim_end_matches('>');
            let s = s.strip_prefix(':').unwrap_or(s);
            s.to_string()
        }

        let input_norm = normalize_stream_iri(stream_iri);
        self.observe(&event_item, ts);

        for (window_idx, window_config) in self.window_configs.iter().enumerate() {
            if window_config.stream_iri.starts_with('?') {
                if let Some(window) = self.windows.get_mut(window_idx) {
                    window.add_to_window(event_item.clone(), ts);
                }
                continue;
            }

            let cfg_norm = normalize_stream_iri(&window_config.stream_iri);
            if cfg_norm == input_norm {
                if let Some(window) = self.windows.get_mut(window_idx) {
                    window.add_to_window(event_item.clone(), ts);
                }
            }
        }
        self.reclaim_terms();
    }

    /// Moves every window's clock to `ts` without adding an item, so windows that close by `ts`
    /// report now instead of when a later item arrives; arriving items still move the clock too
    pub fn advance_time(&mut self, ts: usize) {
        for window in &mut self.windows {
            window.advance_time(ts);
        }
        if matches!(self.operation_mode, OperationMode::SingleThread)
            && (self.cross_window_enabled
                || self.windows.len() > 1
                || self.rsp_query_plan.static_data_plan.is_some())
        {
            self.process_single_thread_window_results();
        }
        if let Some(reclaimer) = &mut self.term_reclaimer {
            reclaimer.advance(ts);
        }
        self.reclaim_terms();
    }

    /// Stamps a triple's terms with the time it arrived, when terms are reclaimed
    fn observe(&mut self, item: &I, ts: usize) {
        if let Some(reclaimer) = &mut self.term_reclaimer {
            if let Some(triple) = (item as &dyn std::any::Any).downcast_ref::<Triple>() {
                reclaimer.observe(triple, ts);
            }
        }
    }

    /// Frees the stream terms no window can still hold, once a sweep is due
    fn reclaim_terms(&mut self) {
        let Some(reclaimer) = &mut self.term_reclaimer else {
            return;
        };
        let held = self.windows.iter().map(|window| window.holds_items_from());
        let Some(cutoff) = reclaimer.due(held) else {
            return;
        };
        let mut store = self.r2r.lock().unwrap();
        let Some(simple_r2r) = store.as_any_mut().downcast_mut::<SimpleR2R>() else {
            return;
        };
        let freed = reclaimer.sweep(cutoff, |id| simple_r2r.holds_term(id));
        debug!("Reclaimed {} stream terms seen before {}", freed, cutoff);
    }

    /// Frees stream terms from the dictionary once no window can still hold them; requires the
    /// SimpleR2R operator, and is refused with any reasoning or results that outlive a report
    pub(crate) fn enable_term_reclamation(&mut self) -> Result<(), String> {
        if self.cross_window_enabled {
            return Err(
                "reclaiming stream terms cannot be combined with cross-window reasoning yet"
                    .to_string(),
            );
        }
        let terms = {
            let mut store = self.r2r.lock().unwrap();
            let simple_r2r = store
                .as_any_mut()
                .downcast_mut::<SimpleR2R>()
                .ok_or("reclaiming stream terms requires the SimpleR2R operator")?;
            if simple_r2r.window_reasoning() != WindowReasoningMode::FromScratch {
                return Err(
                    "reclaiming stream terms requires rules over each window to be \
                            evaluated from scratch, as their incremental state outlives a report"
                        .to_string(),
                );
            }
            if simple_r2r.hybrid_enabled() {
                return Err("reclaiming stream terms cannot be combined with hybrid \
                            probabilistic results, which are kept between reports"
                    .to_string());
            }
            simple_r2r.reclaim_stream_terms();
            simple_r2r.item.terms()
        };
        for (window, progress) in self.windows.iter_mut().zip(&self.window_progress) {
            let progress = progress.clone();
            window.register_callback(Box::new(move |_| progress.sent()));
        }
        self.term_reclaimer = Some(TermReclaimer::new(
            terms,
            self.window_configs
                .iter()
                .map(|window| (window.width, window.slide)),
            self.window_progress.clone(),
        ));
        Ok(())
    }

    /// Evaluates and publishes whatever the windows currently hold, for
    /// [`OperationMode::SingleThread`]
    pub fn process_single_thread_window_results(&mut self)
    where
        O: From<Vec<(String, String)>>,
    {
        self.settle_single_thread_reports(false);
    }

    /// Joins the windows' reports as the sync policy says, in the order of their instants, and
    /// settles every held report when `finish` is set
    fn settle_single_thread_reports(&mut self, finish: bool)
    where
        O: From<Vec<(String, String)>>,
    {
        let num_windows = self.windows.len();
        let last_materialized = Arc::clone(&self.single_thread_last_materialized);
        let mut last_mat = last_materialized.lock().unwrap();
        let reports: Vec<WindowResult> = self.window_result_receiver.try_iter().collect();

        if matches!(self.sync_policy, SyncPolicy::Steal) {
            if reports.is_empty() {
                return;
            }
            let max_ts = self.record_single_thread(reports, &mut last_mat);
            if last_mat.len() == num_windows {
                self.emit_single_thread(&last_mat, max_ts);
            }
            return;
        }

        // Without a clock to time out on, `timeout` waits as `wait` does
        for report in reports {
            self.single_thread_periods.push(report);
        }
        let late = self.single_thread_periods.take_late();
        self.record_single_thread(late, &mut last_mat);
        while let Some(instant) = self.single_thread_periods.ready(num_windows) {
            let period = self.single_thread_periods.settle(instant, num_windows);
            let max_ts = self.record_single_thread(period.reports, &mut last_mat);
            if period.complete {
                self.emit_single_thread(&last_mat, max_ts);
            }
        }
        while finish {
            let Some(instant) = self.single_thread_periods.earliest() else {
                break;
            };
            let period = self.single_thread_periods.settle(instant, num_windows);
            let max_ts = self.record_single_thread(period.reports, &mut last_mat);
            if period.complete {
                self.emit_single_thread(&last_mat, max_ts);
            }
        }
    }

    /// Makes each report its window's latest, returning the latest time among them
    fn record_single_thread(
        &self,
        reports: Vec<WindowResult>,
        last_mat: &mut HashMap<String, TextBindings>,
    ) -> usize {
        let mut max_ts = 0;
        for report in reports {
            max_ts = max_ts.max(report.timestamp);
            if self.cross_window_enabled {
                self.cross_window_latest_contents
                    .lock()
                    .unwrap()
                    .record(&report);
            }
            last_mat.insert(report.window_iri, report.results);
        }
        max_ts
    }

    /// Joins the windows' latest reports, or reasons across them, and publishes the result
    fn emit_single_thread(&self, last_mat: &HashMap<String, TextBindings>, max_ts: usize)
    where
        O: From<Vec<(String, String)>>,
    {
        let consumer = self.r2s_consumer.function.clone();
        let join_stage = JoinStage::of(&self.rsp_query_plan, &self.static_cache);
        if self.cross_window_enabled {
            if let Some(dict) = &self.cross_window_dictionary {
                emit_cross_window_results(
                    &self.window_configs,
                    &self.rsp_query_plan.window_plans,
                    &join_stage,
                    &self.static_db,
                    &self.r2s_operator,
                    max_ts,
                    &consumer,
                    &self.cross_window_rules,
                    &self.cross_window_sds_plus,
                    &self.cross_window_latest_contents,
                    dict,
                    self.cross_window_reasoning_mode,
                );
            }
        } else {
            emit_results(
                last_mat,
                &join_stage,
                &self.static_db,
                &self.r2s_operator,
                max_ts,
                &consumer,
            );
        }
    }

    /// Legacy method for backward compatibility
    pub fn add(&mut self, event_item: I, ts: usize) {
        self.observe(&event_item, ts);
        for window in &mut self.windows {
            window.add_to_window(event_item.clone(), ts);
        }
        self.reclaim_terms();
    }

    /// Chooses how the rules over each window's content are evaluated as the window slides
    pub(crate) fn set_window_reasoning(&mut self, mode: WindowReasoningMode) -> Result<(), String> {
        let sizes: HashMap<String, (u64, u64)> = self
            .window_configs
            .iter()
            .map(|window| {
                (
                    window.window_iri.clone(),
                    (window.width as u64, window.slide as u64),
                )
            })
            .collect();
        let mut store = self.r2r.lock().unwrap();
        match store.as_any_mut().downcast_mut::<SimpleR2R>() {
            Some(simple_r2r) => simple_r2r.set_window_reasoning(mode, sizes),
            None if mode == WindowReasoningMode::FromScratch => Ok(()),
            None => Err(
                "window reasoning other than from scratch currently requires the \
                         SimpleR2R operator"
                    .to_string(),
            ),
        }
    }

    /// Takes the proofs kept since the last call, oldest first, as
    /// [`RSPBuilder::enable_srl_proofs`] asks
    pub fn srl_proofs(&self) -> Vec<SrlProof> {
        self.srl_proof_log
            .as_ref()
            .map(|log| std::mem::take(&mut *log.lock().unwrap()))
            .unwrap_or_default()
    }

    /// Flushes every window, closes the output, and waits for the results
    pub fn stop(&mut self) {
        for window in &mut self.windows {
            window.flush();
            window.stop();
        }
        if matches!(self.operation_mode, OperationMode::SingleThread) {
            self.settle_single_thread_reports(true);
            return;
        }

        for handle in self.window_threads.drain(..) {
            if handle.join().is_err() {
                error!("A window thread panicked; its results are missing");
            }
        }

        drop(self.window_result_sender.take());
        if let Some(coordinator) = self.coordinator_thread.take() {
            if coordinator.join().is_err() {
                error!("The coordinator thread panicked; cross-window results are missing");
            }
        }
    }

    /// Parses stream text into items, through the configured R2R operator
    pub fn parse_data(&mut self, data: &str) -> Vec<I> {
        self.r2r.lock().unwrap().parse_data(data)
    }

    /// Parses N-Triples and adds them to the static background data, also while the engine runs
    pub fn add_static_ntriples(&mut self, data: &str) {
        self.static_db.lock().unwrap().parse_ntriples_and_add(data);
    }

    /// Parses N-Triples and removes them from the static background data, returning how many
    /// were present; a blank node is local to its document, so a triple with one matches nothing
    pub fn remove_static_ntriples(&mut self, data: &str) -> usize {
        let mut db = self.static_db.lock().unwrap();
        let triples =
            db.parse_and_encode_ntriples_in_scope(data, shared::rdf_term::next_document_scope());
        triples
            .iter()
            .filter(|triple| db.delete_triple(triple))
            .count()
    }

    /// Adds triples encoded in the engine's term space, as [`Self::parse_data`] returns them, to
    /// the static background data
    pub fn add_static_triples(&mut self, triples: &[Triple]) {
        let mut db = self.static_db.lock().unwrap();
        for triple in triples {
            if let Some(reclaimer) = &self.term_reclaimer {
                reclaimer.pin(triple);
            }
            db.add_triple(triple.clone());
        }
    }

    /// Removes triples encoded in the engine's term space from the static background data,
    /// returning how many were present
    pub fn remove_static_triples(&mut self, triples: &[Triple]) -> usize {
        let mut db = self.static_db.lock().unwrap();
        triples
            .iter()
            .filter(|triple| db.delete_triple(triple))
            .count()
    }

    /// Runs a SPARQL Update (`INSERT DATA`, `DELETE DATA`, `DELETE ... INSERT ... WHERE`, ...)
    /// against the static background data
    pub fn update_static(&mut self, sparql_update: &str) -> Result<UpdateSummary, String> {
        execute_sparql_update(sparql_update, &mut self.static_db.lock().unwrap())
    }

    /// Get information about configured windows
    pub fn get_window_info(&self) -> Vec<&RSPWindow> {
        self.window_configs.iter().collect()
    }

    /// Get the RSP-QL query plan information
    pub fn get_query_plan(&self) -> &RSPQueryPlan {
        &self.rsp_query_plan
    }

    /// Return parsed cross-window SDS+ metadata when cross-window reasoning is enabled
    pub fn get_cross_window_context(&self) -> Option<&WindowContext> {
        self.cross_window_context.as_ref()
    }

    /// Return the stream IRIs registered across all configured windows
    pub fn stream_iris(&self) -> Vec<String> {
        self.window_configs
            .iter()
            .map(|w| w.stream_iri.clone())
            .collect()
    }
}

impl<O> RSPEngine<Triple, O>
where
    O: Clone + Hash + Eq + Send + 'static + From<Vec<(String, String)>>,
{
    /// Add one independently probabilistic stream occurrence
    pub fn add_probabilistic_to_stream(
        &mut self,
        stream_iri: &str,
        triple: Triple,
        probability: f64,
        timestamp: usize,
    ) -> Result<SeedId, HybridError> {
        if matches!(self.operation_mode, OperationMode::SingleThread)
            && (self.cross_window_enabled
                || self.windows.len() > 1
                || self.rsp_query_plan.static_data_plan.is_some())
        {
            self.process_single_thread_window_results();
        }

        if let Some(reclaimer) = &self.term_reclaimer {
            reclaimer.pin(&triple);
        }
        let (event, seed_id) = {
            let mut registry = self
                .hybrid_seed_registry
                .lock()
                .map_err(|_| HybridError::PoisonedState)?;
            let event = registry.next_event_key(stream_iri, timestamp);
            let seed_id =
                registry.register_occurrence(event.clone(), triple.clone(), probability)?;
            (event, seed_id)
        };
        let occurrence = ProbabilisticOccurrence {
            item: triple,
            event,
            seed_id,
        };
        let input = normalize_stream_iri(stream_iri);
        for (index, config) in self.window_configs.iter().enumerate() {
            if config.stream_iri.starts_with('?')
                || normalize_stream_iri(&config.stream_iri) == input
            {
                if let Some(window) = self.windows.get_mut(index) {
                    window.add_probabilistic_to_window(occurrence.clone());
                }
            }
        }
        Ok(seed_id)
    }

    /// Probabilities from the most recent probabilistic evaluation, by fact
    pub fn latest_hybrid_results(
        &self,
        window_iri: &str,
    ) -> Option<HashMap<Triple, HybridProbabilityResult>> {
        self.latest_hybrid_results
            .lock()
            .ok()
            .and_then(|results| results.get(window_iri).cloned())
    }
}

/// Join all window results, optionally apply the static-data join, apply the R2S operator, and call
/// `consumer` for each output binding
fn emit_results<O>(
    last_materialized: &HashMap<String, TextBindings>,
    join_stage: &JoinStage,
    static_db: &Arc<Mutex<KolibrieDB>>,
    r2s: &Arc<Mutex<Relation2StreamOperator<O>>>,
    ts: usize,
    consumer: &Arc<dyn Fn(O) -> () + Send + Sync>,
) where
    O: 'static + Clone + Hash + Eq + From<Vec<(String, String)>>,
{
    let joined = join_window_results(last_materialized);

    let final_results = if let Some(ref plan) = join_stage.static_data_plan {
        let static_bindings = static_plan_bindings(
            static_db,
            plan,
            join_stage.static_logical_plan.as_ref(),
            &join_stage.static_cache,
        );
        debug!("emit_results: static bindings = {}", static_bindings.len());
        joined.join(&static_bindings)
    } else {
        joined
    };

    debug!(
        "emit_results: emitting {} bindings before R2S filter",
        final_results.len()
    );
    let outputs: Vec<O> = (0..final_results.len())
        .filter_map(|row| {
            let mut kv: Vec<(String, String)> = final_results
                .pairs(row)
                .map(|(name, value)| (name.to_string(), value.to_string()))
                .collect();
            kv.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            join_stage.output.apply(kv).map(Into::into)
        })
        .collect();
    let filtered = r2s.lock().unwrap().eval(outputs, ts);
    for result in filtered {
        (consumer)(result);
    }
}

/// Join the results of every window that has fired
fn join_window_results(window_buffers: &HashMap<String, TextBindings>) -> TextBindings {
    let mut windows = window_buffers.values();
    let Some(first) = windows.next() else {
        return TextBindings::new();
    };
    let mut joined = first.clone();
    for window in windows {
        joined = joined.join(window);
    }
    joined
}

/// The static plan's solutions, recomputed only when the static store has changed, with the plan
/// re-chosen whenever the store's planning statistics have been refreshed
fn static_plan_bindings(
    static_db: &Arc<Mutex<KolibrieDB>>,
    initial_plan: &PhysicalOperator,
    logical_plan: Option<&LogicalOperator>,
    cache: &StaticCache,
) -> Arc<TextBindings> {
    let mut db = static_db.lock().unwrap();
    let generation = db.dataset_index.generation();
    let mut cache = cache.lock().unwrap();
    if let Some(cached) = cache.as_ref() {
        if cached.generation == generation {
            return Arc::clone(&cached.bindings);
        }
    }
    let stats = db.get_or_build_planning_stats();
    let plan = match (cache.take(), logical_plan) {
        (Some(cached), _) if Arc::ptr_eq(&cached.stats, &stats) => cached.plan,
        (_, Some(logical)) => {
            Streamertail::with_cached_stats(Arc::clone(&stats)).find_best_plan(logical)
        }
        (_, None) => initial_plan.clone(),
    };
    let bindings = Arc::new(TextBindings::from_maps(&ExecutionEngine::execute(
        &plan, &mut *db,
    )));
    *cache = Some(StaticSolutions {
        generation,
        stats,
        plan,
        bindings: Arc::clone(&bindings),
    });
    bindings
}

/// Which window each window-scoped predicate of `rules` reads or writes
fn window_context(rules: &[Rule], dict: &SharedTerms, windows: &[RSPWindow]) -> WindowContext {
    let mut all_component_iris: Vec<String> = windows
        .iter()
        .map(|window| window.window_iri.clone())
        .chain([CROSS_WINDOW_STATIC_IRI.to_string()])
        .collect();
    all_component_iris.sort_by_key(|iri| std::cmp::Reverse(iri.len()));
    let mut predicate_to_window = HashMap::new();
    for (_, predicate, _) in rules
        .iter()
        .flat_map(|rule| rule.premise.iter().chain(&rule.conclusion))
    {
        let Term::Constant(id) = predicate else {
            continue;
        };
        let Some(text) = dict.decode(*id) else {
            continue;
        };
        if let Some((window, _)) = strip_window_prefix(&text, &all_component_iris) {
            if window != CROSS_WINDOW_STATIC_IRI {
                predicate_to_window.insert(*id, window.to_string());
            }
        }
    }
    WindowContext {
        predicate_to_window,
        window_widths: windows
            .iter()
            .map(|window| (window.window_iri.clone(), window.width as u64))
            .collect(),
        all_component_iris,
    }
}

fn build_cross_window_sds(
    window_configs: &[RSPWindow],
    latest_contents: &HashMap<String, Vec<(Triple, u64)>>,
    static_db: &Arc<Mutex<KolibrieDB>>,
    dict: &SharedTerms,
) -> Sds {
    let mut sds = Sds::new();

    {
        let dict_r = dict.view();
        for window in window_configs {
            let triples = latest_contents
                .get(&window.window_iri)
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .filter_map(|(triple, event_time)| {
                    let subject = dict_r.decode(triple.subject)?.to_string();
                    let predicate = dict_r.decode(triple.predicate)?.to_string();
                    let object = dict_r.decode(triple.object)?.to_string();
                    Some(WindowedTriple {
                        subject,
                        predicate,
                        object,
                        event_time,
                    })
                })
                .collect();

            sds.windows.insert(
                window.window_iri.clone(),
                WindowData {
                    alpha: window.width as u64,
                    slide: window.slide as u64,
                    triples,
                },
            );
        }
    }

    let static_triples = {
        let db = static_db.lock().unwrap();
        let dict_r = dict.view();
        db.query_default_triples(None, None, None)
            .into_iter()
            .filter_map(|triple| {
                let subject = dict_r.decode(triple.subject)?.to_string();
                let predicate = dict_r.decode(triple.predicate)?.to_string();
                let object = dict_r.decode(triple.object)?.to_string();
                Some((subject, predicate, object))
            })
            .collect::<Vec<_>>()
    };

    if !static_triples.is_empty() {
        sds.static_graphs
            .insert(CROSS_WINDOW_STATIC_IRI.to_string(), static_triples);
    }

    sds
}

/// Brings the incremental SDS+ to `current_time` and returns each window's facts, by window IRI;
/// a static change can end a fact before its expiry, so the SDS+ is derived again from scratch then
fn advance_sds_plus(
    state: &mut CrossWindowState,
    window_configs: &[RSPWindow],
    latest_contents: &HashMap<String, Vec<(Triple, u64)>>,
    static_db: &Arc<Mutex<KolibrieDB>>,
    dict: &SharedTerms,
    rules: &[Rule],
    current_time: u64,
) -> HashMap<String, Vec<Triple>> {
    let static_generation = static_db.lock().unwrap().dataset_index.generation();
    if state.sds_plus.is_none() || state.static_generation != Some(static_generation) {
        let mut components: Vec<String> = window_configs
            .iter()
            .map(|window| window.window_iri.clone())
            .collect();
        components.push(CROSS_WINDOW_STATIC_IRI.to_string());
        let mut sds_plus = IncrementalSdsPlus::new(rules, dict, components);
        let static_component = window_configs.len();
        for triple in static_db
            .lock()
            .unwrap()
            .query_default_triples(None, None, None)
        {
            sds_plus.insert(static_component, &triple, u64::MAX);
        }
        state.sds_plus = Some(sds_plus);
        state.static_generation = Some(static_generation);
    }
    let sds_plus = state.sds_plus.as_mut().expect("the SDS+ was created above");
    for (component, window) in window_configs.iter().enumerate() {
        let spec = WindowData {
            alpha: window.width as u64,
            slide: window.slide as u64,
            triples: Vec::new(),
        };
        for (triple, event_time) in latest_contents
            .get(&window.window_iri)
            .into_iter()
            .flatten()
        {
            let expiry = spec.expiry(*event_time);
            if expiry > current_time {
                sds_plus.insert(component, triple, expiry);
            }
        }
    }
    sds_plus.advance(current_time);
    let mut facts = sds_plus.component_facts();
    window_configs
        .iter()
        .enumerate()
        .map(|(component, window)| {
            (
                window.window_iri.clone(),
                facts.remove(&component).unwrap_or_default(),
            )
        })
        .collect()
}

/// Each window's facts at `current_time`, kept by delete and rederive in a store that is given
/// only how the annotated window contents and static data changed since the last report; a run
/// that stops derives nothing, and starts again from scratch at the next report
fn dred_sds_plus(
    state: &mut CrossWindowState,
    program: &CrossWindowProgram,
    sds: &Sds,
    dict: &SharedTerms,
    current_time: u64,
) -> HashMap<String, Vec<Triple>> {
    let given: HashSet<Triple> = translate_sds_to_datalog(sds, dict, current_time)
        .into_iter()
        .map(|(triple, _expiry)| triple)
        .collect();
    if state.dred.is_none() {
        let entailment = match program {
            CrossWindowProgram::Datalog(rules) => Entailment::Datalog(rules.clone()),
            CrossWindowProgram::N3(document) => Entailment::N3(document.clone()),
            CrossWindowProgram::Srl(rules, stratification, _) => {
                Entailment::SparqlRl(rules.clone(), *stratification)
            }
            CrossWindowProgram::None => return HashMap::new(),
        };
        let mut db = KolibrieDB::new();
        db.adopt_terms(dict.clone());
        if let Err(stopped) = db.set_entailment(entailment) {
            error!("Cross-window reasoning derived nothing at {current_time}: {stopped}");
            return translate_datalog_back(&Vec::from_iter(given), dict, sds);
        }
        state.dred = Some(DredSdsPlus {
            db,
            given: HashSet::new(),
        });
    }
    let dred = state.dred.as_mut().expect("the store was created above");
    for triple in dred.given.difference(&given) {
        dred.db.delete_triple(triple);
    }
    for triple in given.difference(&dred.given) {
        dred.db.add_triple(triple.clone());
    }
    dred.given = given;
    if let Err(stopped) = dred.db.maintain_entailment() {
        error!("Cross-window reasoning derived nothing at {current_time}: {stopped}");
        let given: Vec<Triple> = dred.given.iter().cloned().collect();
        state.dred = None;
        return translate_datalog_back(&given, dict, sds);
    }
    let facts = dred.db.query_default_triples(None, None, None);
    translate_datalog_back(&facts, dict, sds)
}

/// Each window's facts, derived from scratch at `current_time` by the N3 reasoner from the
/// window contents and static data in `sds`; a run that stops, at an inference fuse or a limit,
/// derives nothing, and the windows are reported as they are
fn n3_sds_plus(
    document: &n3::syntax::Document,
    sds: &Sds,
    dict: &SharedTerms,
    current_time: u64,
) -> HashMap<String, Vec<Triple>> {
    let mut db = KolibrieDB::new();
    db.adopt_terms(dict.clone());
    for (triple, _expiry) in translate_sds_to_datalog(sds, dict, current_time) {
        db.add_triple(triple);
    }
    if let Err(stopped) = db.materialize_n3_document(document) {
        error!("Cross-window N3 reasoning derived nothing at {current_time}: {stopped}");
    }
    translate_datalog_back(&db.query_default_triples(None, None, None), dict, sds)
}

/// Each window's facts, evaluated from scratch at `current_time` by the SPARQL 1.2 RL engine from
/// the window contents and static data in `sds`; a run that stops, at a limit, derives nothing,
/// and the windows are reported as they are
fn srl_sds_plus(
    rules: &n3::srl::RuleSet,
    stratification: n3::srl::Stratification,
    proofs: Option<&SrlProofs>,
    sds: &Sds,
    dict: &SharedTerms,
    current_time: u64,
) -> HashMap<String, Vec<Triple>> {
    let mut db = KolibrieDB::new();
    db.adopt_terms(dict.clone());
    for (triple, _expiry) in translate_sds_to_datalog(sds, dict, current_time) {
        db.add_triple(triple);
    }
    let ran = match proofs {
        Some(proofs) => db
            .materialize_srl_proved(
                rules,
                stratification,
                "the windows and static data",
                proofs.graphs.clone(),
            )
            .map(|(_, proof)| {
                proofs.log.lock().unwrap().push(SrlProof {
                    time: current_time,
                    window: None,
                    proof,
                })
            }),
        None => db.materialize_srl_rules(rules, stratification).map(|_| ()),
    };
    if let Err(stopped) = ran {
        error!("Cross-window SPARQL 1.2 RL reasoning derived nothing at {current_time}: {stopped}");
    }
    translate_datalog_back(&db.query_default_triples(None, None, None), dict, sds)
}

fn execute_window_plans_on_external_buckets(
    window_configs: &[RSPWindow],
    window_plans: &[PhysicalOperator],
    external_buckets: &HashMap<String, Vec<Triple>>,
    dict: &SharedTerms,
) -> HashMap<String, TextBindings> {
    let mut materialized = HashMap::new();

    for (window, plan) in window_configs.iter().zip(window_plans.iter()) {
        let mut db = KolibrieDB::new();
        db.adopt_terms(dict.clone());

        if let Some(triples) = external_buckets.get(&window.window_iri) {
            for triple in triples {
                db.add_triple(triple.clone());
            }
        }

        let results = ExecutionEngine::execute(plan, &mut db);
        materialized.insert(window.window_iri.clone(), TextBindings::from_maps(&results));
    }

    materialized
}

fn emit_cross_window_results<O>(
    window_configs: &[RSPWindow],
    window_plans: &[PhysicalOperator],
    join_stage: &JoinStage,
    static_db: &Arc<Mutex<KolibrieDB>>,
    r2s: &Arc<Mutex<Relation2StreamOperator<O>>>,
    ts: usize,
    consumer: &Arc<dyn Fn(O) -> () + Send + Sync>,
    program: &CrossWindowProgram,
    previous_sds_plus: &Arc<Mutex<CrossWindowState>>,
    latest_contents: &Arc<Mutex<LatestWindowContents>>,
    dict: &SharedTerms,
    mode: CrossWindowReasoningMode,
) where
    O: 'static + Clone + Hash + Eq + From<Vec<(String, String)>>,
{
    let latest = latest_contents.lock().unwrap().clone();
    let external_buckets = match (program, mode) {
        (CrossWindowProgram::None, _) => return,
        (program, CrossWindowReasoningMode::Dred) => {
            let sds = build_cross_window_sds(window_configs, &latest.by_window, static_db, dict);
            let mut state = previous_sds_plus.lock().unwrap();
            dred_sds_plus(&mut state, program, &sds, dict, latest.valid_at)
        }
        (CrossWindowProgram::N3(document), _) => {
            let sds = build_cross_window_sds(window_configs, &latest.by_window, static_db, dict);
            n3_sds_plus(document, &sds, dict, latest.valid_at)
        }
        (CrossWindowProgram::Srl(rules, stratification, proofs), _) => {
            let sds = build_cross_window_sds(window_configs, &latest.by_window, static_db, dict);
            srl_sds_plus(
                rules,
                *stratification,
                proofs.as_ref(),
                &sds,
                dict,
                latest.valid_at,
            )
        }
        (CrossWindowProgram::Datalog(rules), CrossWindowReasoningMode::Incremental) => {
            let mut state = previous_sds_plus.lock().unwrap();
            advance_sds_plus(
                &mut state,
                window_configs,
                &latest.by_window,
                static_db,
                dict,
                rules,
                latest.valid_at,
            )
        }
        (CrossWindowProgram::Datalog(rules), CrossWindowReasoningMode::Naive) => {
            let sds = build_cross_window_sds(window_configs, &latest.by_window, static_db, dict);
            naive_sds_plus(rules, &sds, dict, latest.valid_at)
        }
    };

    let materialized = execute_window_plans_on_external_buckets(
        window_configs,
        window_plans,
        &external_buckets,
        dict,
    );

    emit_results(&materialized, join_stage, static_db, r2s, ts, consumer);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::streamertail_optimizer::build_logical_plan;

    #[test]
    fn static_solutions_are_reused_until_the_store_changes() {
        let mut db = KolibrieDB::new();
        db.parse_ntriples_and_add("<http://ex.org/a> <http://ex.org/p> <http://ex.org/b> .");
        let prefixes = db.prefixes.clone();
        let logical = build_logical_plan(
            Vec::new(),
            vec![("?s", "<http://ex.org/p>", "?o")],
            Vec::new(),
            &prefixes,
            &mut db,
            &[],
            None,
        );
        let plan = Streamertail::new(&db).find_best_plan(&logical);
        let static_db = Arc::new(Mutex::new(db));
        let cache: StaticCache = Arc::new(Mutex::new(None));

        let first = static_plan_bindings(&static_db, &plan, Some(&logical), &cache);
        let again = static_plan_bindings(&static_db, &plan, Some(&logical), &cache);
        assert!(
            Arc::ptr_eq(&first, &again),
            "an unchanged store reuses the solutions"
        );
        assert_eq!(first.len(), 1);

        static_db
            .lock()
            .unwrap()
            .parse_ntriples_and_add("<http://ex.org/c> <http://ex.org/p> <http://ex.org/d> .");
        let changed = static_plan_bindings(&static_db, &plan, Some(&logical), &cache);
        assert!(!Arc::ptr_eq(&first, &changed));
        assert_eq!(changed.len(), 2);
    }

    #[test]
    fn the_static_plan_is_rechosen_for_the_data_that_arrives() {
        let mut empty = KolibrieDB::new();
        let prefixes = empty.prefixes.clone();
        let logical = build_logical_plan(
            Vec::new(),
            vec![
                ("?s", "<http://ex.org/kind>", "<http://ex.org/Stop>"),
                ("?s", "<http://ex.org/name>", "\"Gent\""),
            ],
            Vec::new(),
            &prefixes,
            &mut empty,
            &[],
            None,
        );
        let planned_empty = Streamertail::new(&empty).find_best_plan(&logical);
        let static_db = Arc::new(Mutex::new(empty));
        let cache: StaticCache = Arc::new(Mutex::new(None));

        let mut data = String::from("<http://ex.org/s0> <http://ex.org/name> \"Gent\" .\n");
        for i in 0..2000 {
            data.push_str(&format!(
                "<http://ex.org/s{i}> <http://ex.org/kind> <http://ex.org/Stop> .\n"
            ));
        }
        static_db.lock().unwrap().parse_ntriples_and_add(&data);
        let solutions = static_plan_bindings(&static_db, &planned_empty, Some(&logical), &cache);
        assert_eq!(solutions.len(), 1);

        let stats = static_db.lock().unwrap().get_or_build_planning_stats();
        let expected = Streamertail::with_cached_stats(stats).find_best_plan(&logical);
        let cached = cache.lock().unwrap();
        let used = &cached.as_ref().expect("cached").plan;
        assert_ne!(
            format!("{planned_empty:?}"),
            format!("{expected:?}"),
            "statistics change the plan, so reusing the empty-store plan would be visible"
        );
        assert_eq!(format!("{used:?}"), format!("{expected:?}"));
    }
}
