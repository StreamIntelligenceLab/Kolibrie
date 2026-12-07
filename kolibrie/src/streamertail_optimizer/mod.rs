/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Cost-based query optimisation, Volcano-style

pub mod algebra;
pub mod cost;
pub mod execution;
pub mod operators;
pub mod optimizer;
pub mod rewrite;
pub mod types;
pub mod utils;

pub use crate::stats::{DatabaseStats, GraphMap, TermMap, TermSet};
pub use cost::{CostConstants, CostEstimator};
pub use execution::{DatasetView, ExecutionContext, ExecutionEngine};
pub use operators::{LogicalOperator, PhysicalOperator};
pub use optimizer::Streamertail;
pub use types::{
    condition_from_filter, condition_from_filter_with_resolver, Condition, ConditionArithmetic,
    ConditionExpression, GroupAggregate, IdResult, OrderKey, PathExpr, PathPattern,
};
#[allow(deprecated)]
pub use utils::estimate_operator_selectivity;
pub use utils::{
    build_logical_plan, build_logical_plan_from_group, build_logical_plan_from_subquery,
    compile_graph_term, compile_term, compile_triple, extract_pattern, pattern_contains_variable,
};

/// Plans `logical_plan` against the store's statistics and runs it over `dataset`, inside the
/// thread pool when the plan is estimated large
pub(crate) fn plan_and_execute(
    logical_plan: LogicalOperator,
    dataset: &DatasetView,
    database: &mut crate::database::KolibrieDB,
) -> shared::terms::Bindings {
    let stats = if logical_plan.requires_cost_based_join_ordering() {
        database.get_or_build_planning_stats()
    } else {
        std::sync::Arc::new(DatabaseStats::new())
    };
    let mut optimizer = Streamertail::with_cached_stats_and_dataset(stats, dataset.clone());
    let physical_plan = optimizer.plan_once(logical_plan);
    let cost = optimizer.estimated_cost(&physical_plan);
    ExecutionEngine::execute_planned(&physical_plan, database, dataset, cost)
}
