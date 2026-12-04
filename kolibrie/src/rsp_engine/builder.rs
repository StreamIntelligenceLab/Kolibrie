/*
 * Copyright © 2025 Volodymyr Kadzhaia
 * Copyright © 2025 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Assembling an engine from a parsed RSP-QL query

use crate::database::KolibrieDB;
use crate::parser::parse_combined_query;
use crate::rsp::r2r::R2ROperator;
use crate::rsp::r2s::StreamOperator;
use crate::rsp::s2r::{ReportStrategy, Tick};
use crate::rsp::simple_r2r::SimpleR2R;
use crate::rsp_engine::cross_window_rules::{
    n3_reads_windows, parse_srl, sparql_reads_windows, RuleWindows,
};
use crate::rsp_engine::{
    CrossWindowReasoningMode, OperationMode, OutputStage, QueryExecutionMode, RSPEngine,
    RSPQueryPlan, RSPWindow, ResultConsumer, SrlProofLog, WindowReasoningMode,
};
use crate::streamertail_optimizer::{
    build_logical_plan, build_logical_plan_from_group, condition_from_filter_with_resolver,
    LogicalOperator, PhysicalOperator, Streamertail,
};
use n3::srl::analyze::{chain_strata, stratify};
use n3::srl::windows::has_windows;
use n3::srl::Stratification;
use shared::query::{
    FilterExpression, GroupGraphPattern, RSPQLSelectQuery, StreamType, SyncPolicy, ValuesClause,
    WindowBlock, WindowClause,
};
use shared::rule::Rule;
use shared::triple::Triple;
use std::any::TypeId;
use std::fmt::Debug;
use std::hash::Hash;
use std::sync::{Arc, Mutex};

/// RSP Query configuration extracted from parsed RSP-QL
#[derive(Debug)]
pub struct RSPQueryConfig<'a> {
    /// One entry per `FROM NAMED WINDOW` clause
    pub windows: Vec<RSPWindow>,
    /// IRI the answers are published under
    pub output_stream: String,
    /// Which solutions reach that stream
    pub stream_type: StreamOperator,
    /// Patterns outside any window, matched against background data rather than the stream
    pub static_patterns: Vec<(&'a str, &'a str, &'a str)>,
    /// Store supplying the prefix bindings the query was written against
    pub database: KolibrieDB,
    /// Effective synchronization policy for multi-window coordination
    pub sync_policy: SyncPolicy,
    /// What the outer WHERE and SELECT ask of a joined solution; empty when the query has a
    /// single window and no static data, where they are compiled into the window plan
    pub output: OutputStage,
}

/// The parts of the outer WHERE and SELECT that act on a solution rather than match triples
struct OuterModifiers<'q, 'a> {
    projection: Vec<(&'a str, &'a str)>,
    filters: &'q [FilterExpression<'a>],
    values: Option<&'q ValuesClause<'a>>,
    binds: &'q [(&'a str, Vec<&'a str>, &'a str)],
}

impl<'q, 'a> OuterModifiers<'q, 'a> {
    fn of(query: &'q RSPQLSelectQuery<'a>) -> Result<Self, String> {
        let mut projection = Vec::new();
        for (kind, variable, _alias) in &query.variables {
            match *kind {
                "*" => {}
                "VAR" => projection.push(("VAR", *variable)),
                other => {
                    return Err(format!(
                        "{other} in an RSP-QL SELECT is not supported; project plain variables"
                    ))
                }
            }
        }
        Ok(Self {
            projection,
            filters: &query.where_clause.1,
            values: query.where_clause.2.as_ref(),
            binds: &query.where_clause.3,
        })
    }

    /// The output stage applied after the join: FILTERs and projection, which need every
    /// variable bound; BIND and VALUES are rejected rather than dropped
    fn after_join(&self, database: &KolibrieDB) -> Result<OutputStage, String> {
        if !self.binds.is_empty() || self.values.is_some() {
            return Err(
                "BIND and VALUES outside a WINDOW block are only supported for a query over a \
                 single window without static patterns"
                    .to_string(),
            );
        }
        let prefixes = database.prefixes.clone();
        let filters = self
            .filters
            .iter()
            .map(|filter| {
                condition_from_filter_with_resolver(filter, |value| {
                    crate::streamertail_optimizer::utils::resolve_sparql_lexical_value(
                        value, &prefixes, database,
                    )
                })
            })
            .collect();
        let projection = (!self.projection.is_empty()).then(|| {
            self.projection
                .iter()
                .map(|(_, v)| v.trim_start_matches(['?', '$']).to_string())
                .collect()
        });
        Ok(OutputStage {
            filters,
            projection,
        })
    }
}

/// Assembles an [`RSPEngine`] step by step
pub struct RSPBuilder<'a, I, O> {
    rsp_ql_query: Option<&'a str>,
    triples: Option<&'a str>,
    rules: Option<&'a str>,
    result_consumer: Option<ResultConsumer<O>>,
    r2r: Option<Box<dyn R2ROperator<I, Vec<PhysicalOperator>, O>>>,
    operation_mode: OperationMode,
    query_execution_mode: QueryExecutionMode,
    syntax: String,
    sync_policy: SyncPolicy,
    reasoning_rules: Vec<Rule>,
    sparql_rules: Vec<String>,
    cross_window_rules: Option<&'a str>,
    cross_window_reasoning_mode: Option<CrossWindowReasoningMode>,
    window_reasoning_mode: WindowReasoningMode,
    srl_rules: Option<&'a str>,
    srl_stratification: Stratification,
    srl_proofs: bool,
    reclaim_stream_terms: bool,
}

impl<I, O> Debug for RSPBuilder<'_, I, O> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RSPBuilder")
            .field("has_query", &self.rsp_ql_query.is_some())
            .field("has_triples", &self.triples.is_some())
            .field("has_rules", &self.rules.is_some())
            .field("has_result_consumer", &self.result_consumer.is_some())
            .field("has_r2r", &self.r2r.is_some())
            .field("operation_mode", &self.operation_mode)
            .field("query_execution_mode", &self.query_execution_mode)
            .field("syntax", &self.syntax)
            .field("sync_policy", &self.sync_policy)
            .field("reasoning_rules", &self.reasoning_rules.len())
            .field("sparql_rules", &self.sparql_rules.len())
            .field("has_srl_rules", &self.srl_rules.is_some())
            .field("srl_stratification", &self.srl_stratification)
            .field(
                "cross_window_reasoning_mode",
                &self.cross_window_reasoning_mode,
            )
            .field("window_reasoning_mode", &self.window_reasoning_mode)
            .field("reclaim_stream_terms", &self.reclaim_stream_terms)
            .finish_non_exhaustive()
    }
}

impl<'a, I, O> RSPBuilder<'a, I, O>
where
    O: Clone + Eq + Send + Debug + Hash + 'static + From<Vec<(String, String)>>,
    I: Eq + PartialEq + Clone + Debug + Hash + Send + 'static,
{
    /// A builder with nothing configured
    pub fn new() -> RSPBuilder<'a, I, O> {
        RSPBuilder {
            rsp_ql_query: None,
            triples: None,
            rules: None,
            result_consumer: None,
            r2r: None,
            operation_mode: OperationMode::MultiThread,
            query_execution_mode: QueryExecutionMode::Volcano,
            syntax: "ntriples".to_string(),
            sync_policy: SyncPolicy::default(),
            reasoning_rules: Vec::new(),
            sparql_rules: Vec::new(),
            cross_window_rules: None,
            cross_window_reasoning_mode: None,
            window_reasoning_mode: WindowReasoningMode::FromScratch,
            srl_rules: None,
            srl_stratification: Stratification::Spec,
            srl_proofs: false,
            reclaim_stream_terms: false,
        }
    }

    /// Override the engine-level default synchronization policy
    pub fn set_sync_policy(mut self, policy: SyncPolicy) -> RSPBuilder<'a, I, O> {
        self.sync_policy = policy;
        self
    }

    /// Supply pre-parsed reasoning rules (forward-chaining inference applied per window firing)
    pub fn add_reasoning_rules(mut self, rules: Vec<Rule>) -> RSPBuilder<'a, I, O> {
        self.reasoning_rules = rules;
        self
    }

    /// Supplies SPARQL RULE strings, parsed in `RSPEngine::new()` after the dictionary merge
    ///
    /// A rule with a `WINDOW :w { … }` block in its `WHERE` or `CONSTRUCT` runs as cross-window
    /// SDS+ reasoning, its other triples reading static data; any other rule runs on each
    /// window's content
    pub fn add_sparql_rules(mut self, rules: Vec<String>) -> RSPBuilder<'a, I, O> {
        self.sparql_rules = rules;
        self
    }

    /// Adds a SPARQL 1.2 RL rule set, which resolves names with the query's prefixes too
    ///
    /// A rule set with a `WINDOW :w { … }` block in a rule's `WHERE` or head runs as cross-window
    /// SDS+ reasoning, its other triples reading static data, and in a head facts other rules can
    /// read but no window query sees. Rule sets of triple patterns only are reasoned
    /// incrementally; FILTER, NOT, GROUP, SET, GROUND, DATA, or a blank node or triple term in a
    /// head make the SPARQL 1.2 RL engine evaluate them again from scratch on every report, which
    /// [`CrossWindowReasoningMode::Incremental`] cannot do, so `build` refuses that combination.
    /// A rule set without `WINDOW` blocks runs on each window's content, after any other rules.
    pub fn add_srl_rules(mut self, rules: &'a str) -> RSPBuilder<'a, I, O> {
        self.srl_rules = Some(rules);
        self
    }

    /// Chooses how SPARQL 1.2 RL rule sets are stratified: the specification's algorithm, the
    /// default, or chain stratification
    pub fn set_srl_stratification(
        mut self,
        stratification: Stratification,
    ) -> RSPBuilder<'a, I, O> {
        self.srl_stratification = stratification;
        self
    }

    /// Keeps a `pe:` proof of every run of the SPARQL 1.2 RL rule set for
    /// [`RSPEngine::srl_proofs`], deriving rules across windows from scratch on every report
    pub fn enable_srl_proofs(mut self) -> RSPBuilder<'a, I, O> {
        self.srl_proofs = true;
        self
    }

    /// Frees stream terms from the dictionary once no window can still hold them, so a long
    /// stream of fresh terms keeps memory bounded; requires the SimpleR2R operator, and `build`
    /// refuses it with cross-window reasoning, incremental window reasoning or hybrid results
    pub fn reclaim_stream_terms(mut self) -> RSPBuilder<'a, I, O> {
        self.reclaim_stream_terms = true;
        self
    }

    /// Enable cross-window SDS+ reasoning with an N3 rule document; [`Self::add_rules`] chooses
    /// it by itself for rules with a `{ … } <urn:kolibrie:window> :window` graph
    pub fn add_cross_window_rules(mut self, n3_rules: &'a str) -> RSPBuilder<'a, I, O> {
        self.cross_window_rules = Some(n3_rules);
        self
    }

    /// Select the cross-window SDS+ materializer used by the RSP engine; left unset, rules that
    /// are plain joins are reasoned incrementally, and rules with negation, aggregation or any
    /// other N3 built-in are derived again from scratch on every report, which
    /// [`CrossWindowReasoningMode::Incremental`] cannot do, so `build` refuses that combination
    pub fn set_cross_window_reasoning_mode(
        mut self,
        mode: CrossWindowReasoningMode,
    ) -> RSPBuilder<'a, I, O> {
        self.cross_window_reasoning_mode = Some(mode);
        self
    }

    /// Chooses how rules over each window's content, those without `WINDOW` blocks, are
    /// evaluated as the window slides; from scratch on every firing unless set
    pub fn set_window_reasoning_mode(mut self, mode: WindowReasoningMode) -> RSPBuilder<'a, I, O> {
        self.window_reasoning_mode = mode;
        self
    }

    /// Add RSP-QL query instead of separate window parameters and SPARQL query
    pub fn add_rsp_ql_query(mut self, query: &'a str) -> RSPBuilder<'a, I, O> {
        self.rsp_ql_query = Some(query);
        self
    }

    /// Adds background data, available to patterns outside any window
    pub fn add_triples(mut self, triples: &'a str) -> RSPBuilder<'a, I, O> {
        self.triples = Some(triples);
        self
    }

    /// Adds N3 reasoning rules
    ///
    /// Rules made of plain triples run on each window's content. Rules holding a graph
    /// `{ … } <urn:kolibrie:window> :window`, which puts its triples in that window of the query,
    /// run as cross-window SDS+ reasoning; their plain triples are static data, and in a
    /// conclusion a fact other rules can read but no window query sees
    pub fn add_rules(mut self, rules: &'a str) -> RSPBuilder<'a, I, O> {
        self.rules = Some(rules);
        self
    }

    /// Sets the callback receiving the output stream
    pub fn add_consumer(mut self, consumer: ResultConsumer<O>) -> RSPBuilder<'a, I, O> {
        self.result_consumer = Some(consumer);
        self
    }

    /// Supplies the operator that evaluates the query over each window
    pub fn add_r2r(
        mut self,
        r2r: Box<dyn R2ROperator<I, Vec<PhysicalOperator>, O>>,
    ) -> RSPBuilder<'a, I, O> {
        self.r2r = Some(r2r);
        self
    }

    /// Chooses single- or multi-threaded operation
    pub fn set_operation_mode(mut self, operation_mode: OperationMode) -> RSPBuilder<'a, I, O> {
        self.operation_mode = operation_mode;
        self
    }

    /// Chooses whether queries run through the standard path or the optimizer
    pub fn set_query_execution_mode(mut self, mode: QueryExecutionMode) -> RSPBuilder<'a, I, O> {
        self.query_execution_mode = mode;
        self
    }

    /// Parse the RSP-QL query and extract window configurations
    fn parse_rsp_ql_query<'b>(
        &self,
        query: &'b str,
        cross_window_enabled: bool,
    ) -> Result<RSPQueryConfig<'b>, String> {
        match parse_combined_query(query) {
            Ok((_, parsed_query)) => {
                if let Some(register_clause) = &parsed_query.register_clause {
                    let mut windows = Vec::new();
                    let mut database = KolibrieDB::new();
                    database.set_prefixes(parsed_query.prefixes.clone());
                    let modifiers = OuterModifiers::of(&register_clause.query)?;
                    let has_joins = cross_window_enabled
                        || register_clause.query.window_clause.len() > 1
                        || !register_clause.query.where_clause.0.is_empty();
                    for window_clause in &register_clause.query.window_clause {
                        let window = self.create_rsp_window(
                            window_clause,
                            &register_clause.query.window_blocks,
                            (!has_joins).then_some(&modifiers),
                            &mut database,
                        )?;
                        windows.push(window);
                    }
                    let output = if has_joins {
                        modifiers.after_join(&database)?
                    } else {
                        OutputStage::default()
                    };

                    let stream_type = match &register_clause.stream_type {
                        StreamType::RStream => StreamOperator::RSTREAM,
                        StreamType::IStream => StreamOperator::ISTREAM,
                        StreamType::DStream => StreamOperator::DSTREAM,
                        StreamType::Custom(_) => StreamOperator::RSTREAM,
                    };

                    let static_patterns = register_clause.query.where_clause.0.clone();

                    let sync_policy = register_clause
                        .query
                        .window_clause
                        .iter()
                        .find_map(|wc| wc.policy.clone())
                        .unwrap_or_else(|| self.sync_policy.clone());

                    Ok(RSPQueryConfig {
                        windows,
                        output_stream: register_clause.output_stream_iri.to_string(),
                        stream_type,
                        static_patterns,
                        database,
                        sync_policy,
                        output,
                    })
                } else {
                    Err("No REGISTER clause found in RSP-QL query".to_string())
                }
            }
            Err(e) => Err(format!("Failed to parse RSP-QL query: {:?}", e)),
        }
    }

    /// Create RSP window from parsed window clause
    fn create_rsp_window(
        &self,
        window_clause: &WindowClause,
        window_blocks: &[WindowBlock],
        modifiers: Option<&OuterModifiers>,
        database: &mut KolibrieDB,
    ) -> Result<RSPWindow, String> {
        let block = window_blocks
            .iter()
            .find(|block| block.window_name == window_clause.window_iri);
        // A window no block reads matches the empty pattern, one empty solution, so it adds no
        // rows to the query and is there for the rules that read it
        let mut group = block.map_or(GroupGraphPattern::Unit, |block| block.pattern.clone());
        // Lone window, no static data: the outer modifiers belong in this plan
        if let Some(m) = modifiers {
            let mut members = vec![group];
            members.extend(m.values.cloned().map(GroupGraphPattern::Values));
            members.extend(m.filters.iter().cloned().map(GroupGraphPattern::Filter));
            members.extend(m.binds.iter().cloned().map(GroupGraphPattern::Bind));
            group = GroupGraphPattern::Join(members);
        }
        let prefixes = database.prefixes.clone();
        let mut window_query = build_logical_plan_from_group(&group, &prefixes, database)?;
        if let Some(m) = modifiers.filter(|m| !m.projection.is_empty()) {
            window_query = LogicalOperator::projection(
                window_query,
                m.projection.iter().map(|(_, v)| v.to_string()).collect(),
            );
        }

        let slide = window_clause
            .window_spec
            .slide
            .unwrap_or(window_clause.window_spec.width);

        let tick = match window_clause.window_spec.tick {
            Some("TIME_DRIVEN") => Tick::TimeDriven,
            Some("TUPLE_DRIVEN") => Tick::TupleDriven,
            Some("BATCH_DRIVEN") => Tick::BatchDriven,
            _ => Tick::TimeDriven,
        };

        let report_strategy = match window_clause.window_spec.report_strategy {
            Some("ON_WINDOW_CLOSE") => ReportStrategy::OnWindowClose,
            Some("ON_CONTENT_CHANGE") => ReportStrategy::OnContentChange,
            Some("NON_EMPTY_CONTENT") => ReportStrategy::NonEmptyContent,
            Some("PERIODIC") => ReportStrategy::Periodic(slide),
            _ => ReportStrategy::OnWindowClose,
        };

        Ok(RSPWindow {
            window_iri: window_clause.window_iri.to_string(),
            stream_iri: window_clause.stream_iri.to_string(),
            width: window_clause.window_spec.width,
            slide,
            tick,
            report_strategy,
            query: window_query,
        })
    }

    /// Create RSP-QL query plan using Volcano optimizer
    fn create_rsp_query_plan(query_config: &RSPQueryConfig) -> Result<RSPQueryPlan, String> {
        let mut window_plans = Vec::new();

        for window in &query_config.windows {
            window_plans.push(window.query.clone());
        }
        let mut database = query_config.database.clone();

        let static_logical_plan = if !query_config.static_patterns.is_empty() {
            let logical_plan = build_logical_plan(
                Vec::new(),
                query_config.static_patterns.clone(),
                Vec::new(),
                &database.prefixes.clone(),
                &mut database,
                &[],
                None,
            );
            Some(logical_plan)
        } else {
            None
        };

        let mut optimizer = Streamertail::new(&database);

        let static_data_plan = static_logical_plan
            .as_ref()
            .map(|plan| optimizer.find_best_plan(plan));

        let window_plans = window_plans
            .iter()
            .map(|v| optimizer.find_best_plan(v))
            .collect();

        Ok(RSPQueryPlan {
            window_plans,
            static_data_plan,
            static_logical_plan,
            output: query_config.output.clone(),
        })
    }

    /// Validates the configuration and constructs the engine
    pub fn build(mut self) -> Result<RSPEngine<I, O>, String> {
        let rsp_ql_query = self
            .rsp_ql_query
            .take()
            .ok_or("Please provide RSP-QL query")?;
        let mut r2r = self.r2r.take().ok_or("Please provide R2R operator!")?;
        let triples = self.triples.take().unwrap_or("");
        let syntax = self.syntax.clone();
        let rules = self.rules.take().unwrap_or("");
        let result_consumer = self.result_consumer.take().unwrap_or(ResultConsumer {
            function: Arc::new(Box::new(|_| {})),
        });
        let operation_mode = self.operation_mode;
        let query_windows = RuleWindows::of_query(rsp_ql_query);
        let (rules, cross_window_rules) = match self.cross_window_rules.take() {
            Some(cross_window) => (rules, Some(cross_window)),
            None if n3_reads_windows(rules, &query_windows)? => ("", Some(rules)),
            None => (rules, None),
        };
        let stratification = self.srl_stratification;
        let proof_log: Option<SrlProofLog> =
            (self.srl_proofs && self.srl_rules.is_some()).then(|| Arc::new(Mutex::new(Vec::new())));
        let (srl_per_window, cross_window_srl) = match self.srl_rules.take() {
            Some(text) => {
                let set = parse_srl(text, &query_windows)?;
                if has_windows(&set) {
                    (None, Some((set, stratification, proof_log.clone())))
                } else {
                    // Refused here rather than on the first report
                    match stratification {
                        Stratification::Spec => stratify(&set).map(|_| ()),
                        Stratification::Chains => chain_strata(&set).map(|_| ()),
                    }
                    .and_then(|()| n3::srl::wellformed::check(&set))
                    .map_err(|error| format!("SPARQL 1.2 RL rules: {error}"))?;
                    (Some(set), None)
                }
            }
            None => (None, None),
        };
        let (cross_window_sparql_rules, sparql_rules): (Vec<String>, Vec<String>) =
            std::mem::take(&mut self.sparql_rules)
                .into_iter()
                .partition(|rule| sparql_reads_windows(rule));
        let cross_window = cross_window_rules.is_some()
            || !cross_window_sparql_rules.is_empty()
            || cross_window_srl.is_some();
        if cross_window
            && (!rules.trim().is_empty()
                || !self.reasoning_rules.is_empty()
                || !sparql_rules.is_empty()
                || srl_per_window.is_some())
        {
            return Err(
                "cross-window rules cannot be combined with rules over plain \
                        predicates: cross-window reasoning bypasses the store those run on"
                    .to_string(),
            );
        }

        if cross_window && self.window_reasoning_mode != WindowReasoningMode::FromScratch {
            return Err(
                "the window reasoning mode applies to rules over each window's content; \
                 cross-window rules take CrossWindowReasoningMode instead"
                    .to_string(),
            );
        }

        if cross_window {
            if TypeId::of::<I>() != TypeId::of::<Triple>() {
                return Err(
                    "Cross-window SDS+ reasoning currently requires Triple input items".to_string(),
                );
            }
            if r2r.as_any_mut().downcast_mut::<SimpleR2R>().is_none() {
                return Err(
                    "Cross-window SDS+ reasoning currently requires the SimpleR2R operator"
                        .to_string(),
                );
            }
        }

        if let Some(set) = srl_per_window {
            let simple = r2r.as_any_mut().downcast_mut::<SimpleR2R>().ok_or(
                "SPARQL 1.2 RL rules over each window currently require the SimpleR2R operator",
            )?;
            simple.set_srl_rules(set, stratification);
            if let Some(log) = &proof_log {
                simple.keep_srl_proofs(log.clone());
            }
        }

        let query_config = self.parse_rsp_ql_query(rsp_ql_query, cross_window)?;

        let sync_policy = query_config.sync_policy.clone();

        let rsp_query_plan = Self::create_rsp_query_plan(&query_config)?;

        RSPEngine::new(
            query_config,
            triples,
            syntax,
            rules,
            result_consumer,
            r2r,
            operation_mode,
            self.query_execution_mode,
            rsp_query_plan,
            sync_policy,
            self.reasoning_rules,
            sparql_rules,
            cross_window_rules,
            cross_window_sparql_rules,
            cross_window_srl,
            self.cross_window_reasoning_mode,
        )
        .and_then(|mut engine| {
            engine.srl_proof_log = proof_log;
            engine.set_window_reasoning(self.window_reasoning_mode)?;
            if self.reclaim_stream_terms {
                engine.enable_term_reclamation()?;
            }
            Ok(engine)
        })
    }
}
