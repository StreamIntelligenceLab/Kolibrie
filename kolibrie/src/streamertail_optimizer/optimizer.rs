/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! [`Streamertail`]: enumerating candidate plans and selecting the cheapest

use super::cost::estimator::{for_each_pattern_variable, Estimate};
use super::cost::CostEstimator;
use super::execution::{DatasetView, ExecutionEngine};
use super::operators::{LogicalOperator, PhysicalOperator};
use super::types::{ConditionArithmetic, ConditionExpression};
use crate::stats::DatabaseStats;

use crate::database::KolibrieDB;
use shared::dataset_index::{GraphTerm, QuadPattern};
use shared::terms::{Term, TriplePattern};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

/// Volcano-style query optimizer with cost-based optimization
pub struct Streamertail {
    /// Plans already costed, keyed by a canonical form of the logical subplan, so a repeated
    /// subexpression is not re-optimised
    pub memo: HashMap<String, PhysicalOperator>,
    /// Variables the query projects, which decides what may be dropped early
    pub selected_variables: Vec<String>,
    /// Statistics the cost model reads
    pub stats: Arc<DatabaseStats>,
    dataset: Option<DatasetView>,
}

impl std::fmt::Debug for Streamertail {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Streamertail")
            .field("memoised_plans", &self.memo.len())
            .field("selected_variables", &self.selected_variables)
            .field("has_dataset", &self.dataset.is_some())
            .finish_non_exhaustive()
    }
}

fn serialize_arith_expr(expr: &ConditionArithmetic) -> String {
    use ConditionArithmetic as AE;
    match expr {
        AE::Operand(s) => s.to_string(),
        AE::Add(l, r) => format!(
            "({} + {})",
            serialize_arith_expr(l),
            serialize_arith_expr(r)
        ),
        AE::Subtract(l, r) => format!(
            "({} - {})",
            serialize_arith_expr(l),
            serialize_arith_expr(r)
        ),
        AE::Multiply(l, r) => format!(
            "({} * {})",
            serialize_arith_expr(l),
            serialize_arith_expr(r)
        ),
        AE::Divide(l, r) => format!(
            "({} / {})",
            serialize_arith_expr(l),
            serialize_arith_expr(r)
        ),
    }
}

impl Streamertail {
    /// Creates a new volcano optimizer
    pub fn new(database: &KolibrieDB) -> Self {
        let stats = Arc::new(database.gather_stats());
        Self {
            memo: HashMap::new(),
            selected_variables: Vec::new(),
            stats,
            dataset: None,
        }
    }

    /// An optimizer reusing an existing statistics snapshot
    pub fn with_cached_stats(stats: Arc<DatabaseStats>) -> Self {
        Self {
            memo: HashMap::new(),
            selected_variables: Vec::new(),
            stats,
            dataset: None,
        }
    }

    /// Creates an optimizer whose estimates reflect a replacement SPARQL
    pub fn with_cached_stats_and_dataset(stats: Arc<DatabaseStats>, dataset: DatasetView) -> Self {
        Self {
            memo: HashMap::new(),
            selected_variables: Vec::new(),
            stats,
            dataset: Some(dataset),
        }
    }

    fn cost_estimator(&self) -> CostEstimator<'_> {
        match self.dataset.as_ref() {
            Some(dataset) => CostEstimator::with_dataset(&self.stats, dataset),
            None => CostEstimator::new(&self.stats),
        }
    }

    /// Finds the best physical plan for a logical plan: rewritten, its joins ordered, each
    /// operator's algorithm chosen by cost, and each filter placed where its variables are first
    /// bound. A plan planned before, such as a stream query's for each window, is reused
    pub fn find_best_plan(&mut self, logical_plan: &LogicalOperator) -> PhysicalOperator {
        let key = self.create_memo_key(logical_plan);
        if let Some(plan) = key.as_ref().and_then(|key| self.memo.get(key)) {
            return plan.clone();
        }
        let plan = self.plan_once(logical_plan.clone());
        self.memoize(key, plan)
    }

    /// The plan [`Self::find_best_plan`] gives, for a logical plan planned only once, such as one
    /// query's: nothing is memoized, since the memo key costs more to build than a plan used
    /// once gains from it
    pub fn plan_once(&mut self, logical_plan: LogicalOperator) -> PhysicalOperator {
        let rewritten = super::rewrite::rewrite(logical_plan);
        let reordered = self.reorder_logical(rewritten);
        Self::place_filters(self.find_best_plan_recursive(&reordered))
    }

    /// What running a physical plan is estimated to cost
    pub fn estimated_cost(&self, plan: &PhysicalOperator) -> u64 {
        self.cost_estimator().estimate_cost(plan)
    }

    /// The cheapest of `shapes`, operators over the same `children` written with placeholder
    /// inputs, with `children` put in their place. Each shape is priced from the children's
    /// estimates, so the children are estimated once, not once per shape; a tie goes to the
    /// earlier shape
    fn cheapest(
        &self,
        shapes: Vec<PhysicalOperator>,
        children: Vec<PhysicalOperator>,
    ) -> PhysicalOperator {
        let best = {
            let estimator = self.cost_estimator();
            let estimates: Vec<Estimate<'_>> = children
                .iter()
                .map(|child| estimator.estimate(child))
                .collect();
            shapes
                .iter()
                .enumerate()
                .min_by_key(|(_, shape)| estimator.estimate_over(shape, &estimates, None).cost)
                .map(|(index, _)| index)
                .expect("an operator has at least one shape")
        };
        let mut children = children.into_iter();
        shapes
            .into_iter()
            .nth(best)
            .expect("the cheapest shape is one of the shapes")
            .map_children(|_| children.next().expect("a shape takes each child once"))
    }

    /// Moves each filter over a join onto the side that binds every variable it reads, so it
    /// drops solutions before they are joined further. Only the join order, known now, says how
    /// deep a filter over a basic graph pattern can go
    fn place_filters(plan: PhysicalOperator) -> PhysicalOperator {
        let plan = plan.map_children(Self::place_filters);
        match plan {
            PhysicalOperator::Filter { input, condition } => Self::sink_filter(*input, condition),
            other => other,
        }
    }

    fn sink_filter(plan: PhysicalOperator, condition: super::types::Condition) -> PhysicalOperator {
        let reads = condition.variables();
        let covers = |side: &PhysicalOperator| {
            let certain = Self::certain_variables(side);
            reads.iter().all(|name| certain.contains(name))
        };
        match plan {
            PhysicalOperator::BindJoin { left, right } if covers(&left) => {
                PhysicalOperator::bind_join(Self::sink_filter(*left, condition), *right)
            }
            PhysicalOperator::HashJoin { left, right } if covers(&left) => {
                PhysicalOperator::hash_join(Self::sink_filter(*left, condition), *right)
            }
            PhysicalOperator::HashJoin { left, right } if covers(&right) => {
                PhysicalOperator::hash_join(*left, Self::sink_filter(*right, condition))
            }
            other => PhysicalOperator::filter(other, condition),
        }
    }

    /// Reorders each uninterrupted group of same-scope scans so every scan after the first shares a
    /// variable with the ones before it
    fn reorder_logical(&self, plan: LogicalOperator) -> LogicalOperator {
        self.reorder_logical_bound(plan, &HashSet::new())
    }

    /// [`Self::reorder_logical`] for a plan whose solutions arrive with `bound` already set. An
    /// `EXISTS` pattern receives its input's solutions, and an `OPTIONAL` pattern its left side's,
    /// so each is ordered from the variables they bind: a pattern that began with a scan sharing
    /// none of them would read that whole scan again for every solution
    fn reorder_logical_bound(
        &self,
        plan: LogicalOperator,
        bound: &HashSet<String>,
    ) -> LogicalOperator {
        match plan {
            LogicalOperator::Join { .. } => {
                let mut operands = Vec::new();
                Self::flatten_join(&plan, &mut operands);
                if operands
                    .iter()
                    .any(|operand| matches!(operand, LogicalOperator::Path { .. }))
                {
                    return self.order_path_group(operands, bound);
                }
                if self.homogeneous_scan_scope(&plan).is_some() {
                    let mut patterns = Vec::new();
                    Self::flatten_scan_group(&plan, &mut patterns);
                    if patterns.len() > 1 {
                        return Self::rebuild_left_deep(self.greedy_order_scans(patterns, bound));
                    }
                }
                let LogicalOperator::Join { left, right } = plan else {
                    unreachable!("matched as a join above")
                };
                LogicalOperator::join(
                    self.reorder_logical_bound(*left, bound),
                    self.reorder_logical_bound(*right, bound),
                )
            }
            LogicalOperator::ExistsMark {
                input,
                pattern,
                variable,
            } => {
                let input = self.reorder_logical_bound(*input, bound);
                let mut inner = bound.clone();
                inner.extend(super::rewrite::certain_variables(&input));
                let pattern = self.reorder_logical_bound(*pattern, &inner);
                LogicalOperator::exists_mark(input, pattern, variable)
            }
            LogicalOperator::LeftJoin {
                left,
                right,
                condition,
            } => {
                let left = self.reorder_logical_bound(*left, bound);
                let mut inner = bound.clone();
                inner.extend(super::rewrite::certain_variables(&left));
                let right = self.reorder_logical_bound(*right, &inner);
                LogicalOperator::left_join(left, right, condition)
            }
            other => other.map_children(|child| self.reorder_logical_bound(child, bound)),
        }
    }

    /// The operands of a tree of joins
    fn flatten_join<'p>(plan: &'p LogicalOperator, out: &mut Vec<&'p LogicalOperator>) {
        match plan {
            LogicalOperator::Join { left, right } => {
                Self::flatten_join(left, out);
                Self::flatten_join(right, out);
            }
            other => out.push(other),
        }
    }

    /// Orders a group holding property paths. Its other operands, such as sub-selects and
    /// `VALUES`, come first; then, greedily, the scan or path that is cheapest given what is
    /// bound so far, preferring those that share a variable with it, so a path is walked from
    /// the ends the scans before it bind rather than from every node
    fn order_path_group(
        &self,
        operands: Vec<&LogicalOperator>,
        bound: &HashSet<String>,
    ) -> LogicalOperator {
        use super::rewrite::{certain_variables, possible_variables};
        let estimator = self.cost_estimator();
        let mut plan = LogicalOperator::unit();
        let outer = bound;
        let mut bound: HashSet<String> = outer.clone();
        let mut walkable: Vec<LogicalOperator> = Vec::new();
        for operand in operands {
            match operand {
                LogicalOperator::Scan { .. } | LogicalOperator::Path { .. } => {
                    walkable.push(operand.clone())
                }
                other => {
                    let other = self.reorder_logical_bound(other.clone(), outer);
                    bound.extend(certain_variables(&other));
                    plan = super::utils::append_join(plan, other);
                }
            }
        }
        let variables: Vec<HashSet<String>> = walkable.iter().map(possible_variables).collect();
        let mut remaining: Vec<usize> = (0..walkable.len()).collect();
        let mut ordered: Vec<Option<LogicalOperator>> = walkable.into_iter().map(Some).collect();
        while !remaining.is_empty() {
            let connected: Vec<usize> = remaining
                .iter()
                .copied()
                .filter(|&index| !variables[index].is_disjoint(&bound))
                .collect();
            let candidates = if connected.is_empty() {
                &remaining
            } else {
                &connected
            };
            let next = *candidates
                .iter()
                .min_by_key(|&&index| {
                    let estimate = match ordered[index].as_ref() {
                        Some(LogicalOperator::Scan { pattern }) => {
                            estimator.estimate_bound_scan_cardinality(pattern, &bound)
                        }
                        Some(LogicalOperator::Path { pattern }) => {
                            estimator.estimate_path_cardinality(pattern, &bound)
                        }
                        _ => u64::MAX,
                    };
                    (estimate, index)
                })
                .expect("candidate list is never empty");
            remaining.retain(|&index| index != next);
            bound.extend(variables[next].iter().cloned());
            let operand = ordered[next].take().expect("each operand is used once");
            plan = super::utils::append_join(plan, operand);
        }
        plan
    }

    fn flatten_scan_group(plan: &LogicalOperator, out: &mut Vec<QuadPattern>) {
        match plan {
            LogicalOperator::Scan { pattern } => out.push(pattern.clone()),
            LogicalOperator::Join { left, right } => {
                Self::flatten_scan_group(left, out);
                Self::flatten_scan_group(right, out);
            }
            _ => {}
        }
    }

    fn rebuild_left_deep(patterns: Vec<QuadPattern>) -> LogicalOperator {
        let mut plan: Option<LogicalOperator> = None;
        for pattern in patterns {
            let scan = LogicalOperator::quad_scan(pattern);
            plan = Some(match plan {
                Some(existing) => LogicalOperator::join(existing, scan),
                None => scan,
            });
        }
        plan.unwrap_or_else(LogicalOperator::unit)
    }

    /// Orders scans so the cheapest anchored pattern runs first and every later pattern joins
    /// through a variable the prefix already binds. With `bound` empty the first scan is the
    /// cheapest on its own; otherwise it is the cheapest of those reading a variable in `bound`,
    /// with those values already in place
    fn greedy_order_scans(
        &self,
        patterns: Vec<QuadPattern>,
        bound: &HashSet<String>,
    ) -> Vec<QuadPattern> {
        let cost_estimator = self.cost_estimator();

        // Variables by number, so each step compares numbers rather than hashing names
        let mut names: Vec<&str> = Vec::new();
        let variables: Vec<Vec<usize>> = patterns
            .iter()
            .map(|pattern| {
                let mut ids = Vec::new();
                for_each_pattern_variable(pattern, &mut |name| {
                    let id = names
                        .iter()
                        .position(|known| *known == name)
                        .unwrap_or_else(|| {
                            names.push(name);
                            names.len() - 1
                        });
                    if !ids.contains(&id) {
                        ids.push(id);
                    }
                });
                ids
            })
            .collect();
        let constants: Vec<usize> = patterns
            .iter()
            .map(|pattern| {
                [&pattern.subject, &pattern.predicate, &pattern.object]
                    .iter()
                    .filter(|term| matches!(term, Term::Constant(_)))
                    .count()
            })
            .collect();

        let mut is_bound: Vec<bool> = names.iter().map(|name| bound.contains(*name)).collect();
        let mut remaining: Vec<usize> = (0..patterns.len()).collect();
        let mut order: Vec<usize> = Vec::with_capacity(patterns.len());

        // With nothing bound no scan is connected, so the first step takes the cheapest of all
        while !remaining.is_empty() {
            let connected = |index: &usize| variables[*index].iter().any(|&id| is_bound[id]);
            let any_connected = remaining.iter().any(connected);
            let next = remaining
                .iter()
                .copied()
                .filter(|index| !any_connected || connected(index))
                .min_by_key(|&index| {
                    let given = |name: &str| {
                        variables[index]
                            .iter()
                            .find(|&&id| names[id] == name)
                            .map_or_else(|| bound.contains(name), |&id| is_bound[id])
                    };
                    (
                        cost_estimator.estimate_scan_given(&patterns[index], given),
                        std::cmp::Reverse(constants[index]),
                        index,
                    )
                })
                .expect("candidate list is never empty");

            remaining.retain(|&index| index != next);
            for &id in &variables[next] {
                is_bound[id] = true;
            }
            order.push(next);
        }

        let mut ordered: Vec<Option<QuadPattern>> = patterns.into_iter().map(Some).collect();
        order
            .into_iter()
            .map(|index| ordered[index].take().expect("each pattern is used once"))
            .collect()
    }

    /// Executes a physical plan and returns results
    pub fn execute_plan(
        &self,
        plan: &PhysicalOperator,
        database: &mut KolibrieDB,
    ) -> Vec<HashMap<String, String>> {
        ExecutionEngine::execute(plan, database)
    }

    /// Executes an optimized plan against a replacement SPARQL dataset
    pub fn execute_plan_with_dataset(
        &self,
        plan: &PhysicalOperator,
        database: &mut KolibrieDB,
        dataset: &DatasetView,
    ) -> Vec<HashMap<String, String>> {
        ExecutionEngine::execute_with_dataset(plan, database, dataset)
    }

    /// Optimizes and executes a logical plan in one step
    pub fn optimize_and_execute(
        &mut self,
        logical_plan: &LogicalOperator,
        database: &mut KolibrieDB,
    ) -> Vec<HashMap<String, String>> {
        let physical_plan = self.find_best_plan(logical_plan);
        self.execute_plan(&physical_plan, database)
    }

    /// Detects if a join tree is a star query pattern
    fn is_star_query(&self, plan: &LogicalOperator) -> Option<Vec<(String, Vec<TriplePattern>)>> {
        if !Self::may_hold_a_star(plan) {
            return None;
        }
        let mut patterns = Vec::new();
        if !self.collect_patterns(plan, &mut patterns) {
            return None;
        }

        if patterns.len() < 3 {
            return None;
        }

        let mut var_counts: BTreeMap<String, Vec<usize>> = BTreeMap::new();

        for (idx, pattern) in patterns.iter().enumerate() {
            if let Term::Variable(var) = &pattern.0 {
                var_counts.entry(var.clone()).or_default().push(idx);
            }
        }

        let mut star_vars: Vec<(&String, &Vec<usize>)> = var_counts
            .iter()
            .filter(|(_, indices)| indices.len() >= 3)
            .collect();

        star_vars.sort_by_key(|(_, indices)| std::cmp::Reverse(indices.len()));

        if star_vars.is_empty() {
            return None;
        }

        let mut used_patterns: HashSet<usize> = HashSet::new();
        let mut stars: Vec<(String, Vec<TriplePattern>)> = Vec::new();

        for (var, pattern_indices) in star_vars {
            let available: Vec<usize> = pattern_indices
                .iter()
                .filter(|&&idx| !used_patterns.contains(&idx))
                .copied()
                .collect();

            if available.len() >= 3 {
                let star_patterns: Vec<TriplePattern> =
                    available.iter().map(|&idx| patterns[idx].clone()).collect();

                for &idx in &available {
                    used_patterns.insert(idx);
                }

                stars.push((var.clone(), star_patterns));
            }
        }

        if stars.is_empty() {
            None
        } else {
            Some(stars)
        }
    }

    /// Collects only one uninterrupted join group, stopping at any other operator
    /// Whether `plan` is a join of three or more default-graph scans, three of them on one subject
    /// variable, which a star join needs; checked without copying the patterns
    fn may_hold_a_star(plan: &LogicalOperator) -> bool {
        fn subjects<'p>(plan: &'p LogicalOperator, out: &mut Vec<Option<&'p str>>) -> bool {
            match plan {
                LogicalOperator::Scan { pattern } if pattern.graph == GraphTerm::Default => {
                    out.push(match &pattern.subject {
                        Term::Variable(name) => Some(name.as_str()),
                        _ => None,
                    });
                    true
                }
                LogicalOperator::Join { left, right } => {
                    subjects(left, out) && subjects(right, out)
                }
                _ => false,
            }
        }
        let mut found = Vec::new();
        subjects(plan, &mut found)
            && found.len() >= 3
            && found.iter().flatten().any(|subject| {
                found
                    .iter()
                    .filter(|other| **other == Some(*subject))
                    .count()
                    >= 3
            })
    }

    fn collect_patterns(&self, plan: &LogicalOperator, patterns: &mut Vec<TriplePattern>) -> bool {
        match plan {
            LogicalOperator::Scan { pattern } => {
                if pattern.graph != GraphTerm::Default {
                    return false;
                }
                patterns.push((
                    pattern.subject.clone(),
                    pattern.predicate.clone(),
                    pattern.object.clone(),
                ));
                true
            }
            LogicalOperator::Join { left, right } => {
                self.collect_patterns(left, patterns) && self.collect_patterns(right, patterns)
            }
            _ => false,
        }
    }

    /// Recursively finds the best plan using dynamic programming with memoization
    fn find_best_plan_recursive(&mut self, logical_plan: &LogicalOperator) -> PhysicalOperator {
        if let LogicalOperator::Projection {
            predicate: proj_pred,
            variables,
        } = logical_plan
        {
            if let LogicalOperator::Selection {
                predicate: sel_pred,
                condition,
            } = proj_pred.as_ref()
            {
                if let Some(stars) = self.is_star_query(sel_pred) {
                    let star_plan = self.build_star_join_from_patterns(stars, sel_pred);
                    let filtered_plan = PhysicalOperator::filter(star_plan, condition.clone());
                    return PhysicalOperator::projection(filtered_plan, variables.clone());
                }
            }
        }

        if let LogicalOperator::Selection {
            predicate,
            condition,
        } = logical_plan
        {
            if let Some(stars) = self.is_star_query(predicate) {
                let star_plan = self.build_star_join_from_patterns(stars, predicate);
                return PhysicalOperator::filter(star_plan, condition.clone());
            }
        }

        if !matches!(
            logical_plan,
            LogicalOperator::Selection { .. } | LogicalOperator::Projection { .. }
        ) {
            if let Some(stars) = self.is_star_query(logical_plan) {
                return self.build_star_join_from_patterns(stars, logical_plan);
            }
        }

        let mut candidates = Vec::new();

        match logical_plan {
            LogicalOperator::Unit => candidates.push(PhysicalOperator::unit()),
            LogicalOperator::Scan { pattern } => {
                let best_scan = self.choose_best_scan(pattern);
                candidates.push(best_scan);
            }
            LogicalOperator::Path { pattern } => {
                candidates.push(PhysicalOperator::path_scan(pattern.clone()));
            }
            LogicalOperator::Union { branches } => {
                let branches = branches
                    .iter()
                    .map(|branch| self.find_best_plan_recursive(branch))
                    .collect();
                candidates.push(PhysicalOperator::union(branches));
            }
            LogicalOperator::Graph { input, graph } => {
                let input = self.find_best_plan_recursive(input);
                candidates.push(PhysicalOperator::graph(input, graph.clone()));
            }
            LogicalOperator::Selection {
                predicate,
                condition,
            } => {
                let best_child_plan = self.find_best_plan_recursive(predicate);
                candidates.push(PhysicalOperator::filter(best_child_plan, condition.clone()));
            }
            LogicalOperator::Projection {
                predicate,
                variables,
            } => {
                let best_child_plan = self.find_best_plan_recursive(predicate);
                candidates.push(PhysicalOperator::projection(
                    best_child_plan,
                    variables.clone(),
                ));
            }
            LogicalOperator::Join { left, right } => {
                let left = self.find_best_plan_recursive(left);
                let right = self.find_best_plan_recursive(right);
                let hole = PhysicalOperator::unit;
                let mut shapes = Vec::with_capacity(3);
                if Self::accepts_bindings(&right) {
                    shapes.push(PhysicalOperator::bind_join(hole(), hole()));
                }
                shapes.push(PhysicalOperator::hash_join(hole(), hole()));
                shapes.push(PhysicalOperator::nested_loop_join(hole(), hole()));
                return self.cheapest(shapes, vec![left, right]);
            }
            LogicalOperator::LeftJoin {
                left,
                right,
                condition,
            } => {
                let left = self.find_best_plan_recursive(left);
                let right = self.find_best_plan_recursive(right);
                let hole = PhysicalOperator::unit;
                let mut shapes = Vec::with_capacity(2);
                if Self::accepts_bindings(&right) {
                    shapes.push(PhysicalOperator::bind_left_join(
                        hole(),
                        hole(),
                        condition.clone(),
                    ));
                }
                shapes.push(PhysicalOperator::hash_left_join(
                    hole(),
                    hole(),
                    condition.clone(),
                ));
                return self.cheapest(shapes, vec![left, right]);
            }
            LogicalOperator::Minus { left, right } => {
                let left = self.find_best_plan_recursive(left);
                let right = self.find_best_plan_recursive(right);
                candidates.push(PhysicalOperator::hash_minus(left, right));
            }
            LogicalOperator::ExistsMark {
                input,
                pattern,
                variable,
            } => {
                let input = self.find_best_plan_recursive(input);
                let pattern = self.find_best_plan_recursive(pattern);
                let hole = PhysicalOperator::unit;
                let mut shapes = Vec::with_capacity(2);
                if Self::accepts_bindings(&pattern) {
                    shapes.push(PhysicalOperator::exists_mark(
                        hole(),
                        hole(),
                        variable.clone(),
                        true,
                    ));
                }
                shapes.push(PhysicalOperator::exists_mark(
                    hole(),
                    hole(),
                    variable.clone(),
                    false,
                ));
                return self.cheapest(shapes, vec![input, pattern]);
            }
            LogicalOperator::Buffer { content, origin } => {
                let best_buffer = PhysicalOperator::InMemoryBuffer {
                    content: content.clone(),
                    origin: origin.clone(),
                };
                candidates.push(best_buffer);
            }
            LogicalOperator::Group {
                input,
                keys,
                aggregates,
            } => {
                let input = self.find_best_plan_recursive(input);
                candidates.push(PhysicalOperator::hash_group(
                    input,
                    keys.clone(),
                    aggregates.clone(),
                ));
            }
            LogicalOperator::OrderBy { input, keys } => {
                let input = self.find_best_plan_recursive(input);
                candidates.push(PhysicalOperator::sort(input, keys.clone()));
            }
            LogicalOperator::Distinct { input } => {
                let input = self.find_best_plan_recursive(input);
                candidates.push(PhysicalOperator::hash_distinct(input));
            }
            LogicalOperator::Slice {
                input,
                offset,
                limit,
            } => {
                let mut input = self.find_best_plan_recursive(input);
                if let Some(limit) = limit {
                    Self::limit_sort(&mut input, offset.saturating_add(*limit));
                }
                candidates.push(PhysicalOperator::slice(input, *offset, *limit));
            }
            LogicalOperator::Bind {
                input,
                function_name,
                arguments,
                output_variable,
            } => {
                let best_input_plan = self.find_best_plan_recursive(input);

                let bind_plan = PhysicalOperator::bind(
                    best_input_plan,
                    function_name.clone(),
                    arguments.clone(),
                    output_variable.clone(),
                );

                candidates.push(bind_plan);
            }
            LogicalOperator::Extend {
                input,
                variable,
                expression,
            } => {
                let best_input_plan = self.find_best_plan_recursive(input);
                candidates.push(PhysicalOperator::extend(
                    best_input_plan,
                    variable.clone(),
                    expression.clone(),
                ));
            }
            LogicalOperator::Values { variables, values } => {
                candidates.push(PhysicalOperator::values(variables.clone(), values.clone()));
            }
            LogicalOperator::MLPredict {
                input,
                model_name,
                input_variables,
                output_variable,
            } => {
                let best_input_plan = self.find_best_plan_recursive(input);

                let model_path = String::new();

                let ml_predict_plan = PhysicalOperator::ml_predict(
                    best_input_plan,
                    model_name.clone(),
                    model_path,
                    input_variables.clone(),
                    output_variable.clone(),
                );

                candidates.push(ml_predict_plan);
            }
        }

        if candidates.len() == 1 {
            return candidates.pop().expect("one candidate");
        }
        let cost_estimator = self.cost_estimator();
        candidates
            .into_iter()
            .min_by_key(|plan| cost_estimator.estimate_cost(plan))
            .expect("every operator has a candidate")
    }

    /// Tells a sort under a `LIMIT`, through projections, that only its first `wanted` solutions
    /// are read, so it selects them rather than sorting everything
    fn limit_sort(plan: &mut PhysicalOperator, wanted: usize) {
        match plan {
            PhysicalOperator::Sort { limit, .. } => {
                *limit = Some(limit.map_or(wanted, |current| current.min(wanted)));
            }
            PhysicalOperator::Projection { input, .. } => Self::limit_sort(input, wanted),
            _ => {}
        }
    }

    /// Whether running `plan` with a left solution's bindings pushed in gives that solution's
    /// join with the plan's own solutions, which a bind join assumes. Matching and joining do;
    /// a filter does when its input always binds what it reads. Grouping, slicing, `DISTINCT`,
    /// projection, `OPTIONAL`, `MINUS` and computed values do not: pushed bindings would change
    /// what they compute rather than only restrict it
    fn accepts_bindings(plan: &PhysicalOperator) -> bool {
        match plan {
            PhysicalOperator::Unit
            | PhysicalOperator::TableScan { .. }
            | PhysicalOperator::IndexScan { .. }
            | PhysicalOperator::PathScan { .. }
            | PhysicalOperator::StarJoin { .. }
            | PhysicalOperator::Values { .. }
            | PhysicalOperator::InMemoryBuffer { .. } => true,
            PhysicalOperator::BindJoin { left, right }
            | PhysicalOperator::HashJoin { left, right }
            | PhysicalOperator::NestedLoopJoin { left, right } => {
                Self::accepts_bindings(left) && Self::accepts_bindings(right)
            }
            PhysicalOperator::Union { branches } => branches.iter().all(Self::accepts_bindings),
            PhysicalOperator::Graph { input, .. } => Self::accepts_bindings(input),
            PhysicalOperator::Filter { input, condition } => {
                Self::accepts_bindings(input) && {
                    let certain = Self::certain_variables(input);
                    condition
                        .variables()
                        .iter()
                        .all(|variable| certain.contains(variable))
                }
            }
            _ => false,
        }
    }

    /// The variables every solution of `plan` binds, without `?`
    fn certain_variables(plan: &PhysicalOperator) -> HashSet<String> {
        let mut variables = HashSet::new();
        match plan {
            PhysicalOperator::TableScan { pattern } | PhysicalOperator::IndexScan { pattern } => {
                for term in [&pattern.subject, &pattern.predicate, &pattern.object] {
                    collect_term_names(term, &mut variables);
                }
                if let GraphTerm::Variable(name) = &pattern.graph {
                    variables.insert(name.trim_start_matches(['?', '$']).to_string());
                }
            }
            PhysicalOperator::PathScan { pattern } => {
                collect_term_names(&pattern.subject, &mut variables);
                collect_term_names(&pattern.object, &mut variables);
                if let GraphTerm::Variable(name) = &pattern.graph {
                    variables.insert(name.trim_start_matches(['?', '$']).to_string());
                }
            }
            PhysicalOperator::StarJoin { patterns, .. } => {
                for pattern in patterns {
                    for term in [&pattern.0, &pattern.1, &pattern.2] {
                        collect_term_names(term, &mut variables);
                    }
                }
            }
            PhysicalOperator::BindJoin { left, right }
            | PhysicalOperator::HashJoin { left, right }
            | PhysicalOperator::NestedLoopJoin { left, right } => {
                variables = Self::certain_variables(left);
                variables.extend(Self::certain_variables(right));
            }
            PhysicalOperator::Union { branches } => {
                let mut branches = branches.iter().map(Self::certain_variables);
                if let Some(first) = branches.next() {
                    variables = branches.fold(first, |common, next| {
                        common.intersection(&next).cloned().collect()
                    });
                }
            }
            PhysicalOperator::Graph { input, graph } => {
                variables = Self::certain_variables(input);
                if let GraphTerm::Variable(name) = graph {
                    variables.insert(name.trim_start_matches(['?', '$']).to_string());
                }
            }
            PhysicalOperator::Filter { input, .. } => variables = Self::certain_variables(input),
            _ => {}
        }
        variables
    }

    fn homogeneous_scan_scope(&self, plan: &LogicalOperator) -> Option<GraphTerm> {
        match plan {
            LogicalOperator::Scan { pattern } => Some(pattern.graph.clone()),
            LogicalOperator::Join { left, right } => {
                let left = self.homogeneous_scan_scope(left)?;
                let right = self.homogeneous_scan_scope(right)?;
                (left == right).then_some(left)
            }
            _ => None,
        }
    }

    /// Helper method to build a star join physical plan from detected star patterns
    fn build_star_join_from_patterns(
        &mut self,
        stars: Vec<(String, Vec<TriplePattern>)>,
        logical_plan: &LogicalOperator,
    ) -> PhysicalOperator {
        let mut all_patterns = Vec::new();
        self.collect_patterns(logical_plan, &mut all_patterns);

        let mut used_pattern_indices: HashSet<usize> = HashSet::new();
        for (_, star_patterns) in &stars {
            for star_pattern in star_patterns {
                if let Some(idx) = all_patterns.iter().position(|p| p == star_pattern) {
                    used_pattern_indices.insert(idx);
                }
            }
        }

        if stars.len() > 1 {
            let mut star_operators: Vec<(String, Vec<TriplePattern>)> = stars;

            star_operators.sort_by_key(|(_, patterns)| {
                let bound_count = patterns
                    .iter()
                    .filter(|p| {
                        matches!(p.0, Term::Constant(_))
                            || matches!(p.1, Term::Constant(_))
                            || matches!(p.2, Term::Constant(_))
                    })
                    .count();
                std::cmp::Reverse(bound_count)
            });

            let (first_var, first_patterns) = star_operators.remove(0);
            let mut result = PhysicalOperator::StarJoin {
                join_var: first_var.clone(),
                patterns: first_patterns,
            };

            for (_, patterns) in star_operators {
                let star_scans: Vec<PhysicalOperator> = patterns
                    .into_iter()
                    .map(|pattern| PhysicalOperator::index_scan(pattern))
                    .collect();

                for scan in star_scans {
                    result = PhysicalOperator::bind_join(result, scan);
                }
            }

            for (idx, pattern) in all_patterns.iter().enumerate() {
                if !used_pattern_indices.contains(&idx) {
                    let scan = PhysicalOperator::index_scan(pattern.clone());
                    result = PhysicalOperator::bind_join(result, scan);
                }
            }

            result
        } else if stars.len() == 1 {
            let (join_var, patterns) = stars.into_iter().next().unwrap();

            if used_pattern_indices.len() < all_patterns.len() {
                let mut result = PhysicalOperator::StarJoin { join_var, patterns };

                for (idx, pattern) in all_patterns.iter().enumerate() {
                    if !used_pattern_indices.contains(&idx) {
                        let scan = PhysicalOperator::index_scan(pattern.clone());
                        result = PhysicalOperator::bind_join(result, scan);
                    }
                }

                result
            } else {
                PhysicalOperator::StarJoin { join_var, patterns }
            }
        } else {
            PhysicalOperator::table_scan((
                Term::Variable("?s".to_string()),
                Term::Variable("?p".to_string()),
                Term::Variable("?o".to_string()),
            ))
        }
    }

    /// Chooses the best scan method based on pattern selectivity
    fn choose_best_scan(&self, pattern: &QuadPattern) -> PhysicalOperator {
        let triple = (
            pattern.subject.clone(),
            pattern.predicate.clone(),
            pattern.object.clone(),
        );
        let bound_vars = self.count_bound_variables(&triple);
        let cost_estimator = self.cost_estimator();
        let estimated_size = cost_estimator.estimate_quad_cardinality(pattern);

        match bound_vars {
            3 => PhysicalOperator::quad_index_scan(pattern.clone()),
            2 => PhysicalOperator::quad_index_scan(pattern.clone()),
            1 => {
                if estimated_size < 10000 {
                    PhysicalOperator::quad_index_scan(pattern.clone())
                } else {
                    PhysicalOperator::quad_table_scan(pattern.clone())
                }
            }
            0 => PhysicalOperator::quad_table_scan(pattern.clone()),
            _ => PhysicalOperator::quad_table_scan(pattern.clone()),
        }
    }

    /// Counts the number of bound variables in a triple pattern
    fn count_bound_variables(&self, pattern: &TriplePattern) -> usize {
        let mut count = 0;

        match &pattern.0 {
            Term::Constant(_) => count += 1,
            Term::Variable(_) | Term::QuotedTriple(_) => {}
        }

        match &pattern.1 {
            Term::Constant(_) => count += 1,
            Term::Variable(_) | Term::QuotedTriple(_) => {}
        }

        match &pattern.2 {
            Term::Constant(_) => count += 1,
            Term::Variable(_) | Term::QuotedTriple(_) => {}
        }

        count
    }

    /// Creates a memo key for caching optimized plans, when one is worth having
    fn create_memo_key(&self, logical_plan: &LogicalOperator) -> Option<String> {
        if Self::carries_inline_data(logical_plan) {
            return None;
        }
        Some(self.serialize_logical_plan(logical_plan))
    }

    /// Whether a plan embeds inline data that a memo key would have to copy
    fn carries_inline_data(plan: &LogicalOperator) -> bool {
        matches!(
            plan,
            LogicalOperator::Buffer { .. } | LogicalOperator::Values { .. }
        ) || plan.children().into_iter().any(Self::carries_inline_data)
    }

    /// Records a plan under its key, when the plan was memoizable at all
    fn memoize(&mut self, key: Option<String>, plan: PhysicalOperator) -> PhysicalOperator {
        if let Some(key) = key {
            self.memo.insert(key, plan.clone());
        }
        plan
    }

    /// Serializes a logical plan to a string for memoization
    fn serialize_logical_plan(&self, plan: &LogicalOperator) -> String {
        match plan {
            LogicalOperator::Unit => "Unit".to_string(),
            LogicalOperator::Scan { pattern } => {
                format!(
                    "Scan({:?},{:?},{:?},graph={:?})",
                    pattern.subject, pattern.predicate, pattern.object, pattern.graph
                )
            }
            LogicalOperator::Path { pattern } => format!("Path({pattern:?})"),
            LogicalOperator::Union { branches } => {
                let branches = branches
                    .iter()
                    .map(|branch| self.serialize_logical_plan(branch))
                    .collect::<Vec<_>>()
                    .join(",");
                format!("Union({branches})")
            }
            LogicalOperator::Graph { input, graph } => {
                format!("Graph({graph:?},[{}])", self.serialize_logical_plan(input))
            }
            LogicalOperator::Selection {
                predicate,
                condition,
            } => {
                format!(
                    "Selection([{}], {})",
                    self.serialize_logical_plan(predicate),
                    self.serialize_filter_expression(&condition.expression)
                )
            }
            LogicalOperator::Projection {
                predicate,
                variables,
            } => {
                format!(
                    "Projection({:?},[{}])",
                    variables,
                    self.serialize_logical_plan(predicate)
                )
            }
            LogicalOperator::Join { left, right } => {
                format!(
                    "Join([{}],[{}])",
                    self.serialize_logical_plan(left),
                    self.serialize_logical_plan(right)
                )
            }
            LogicalOperator::LeftJoin {
                left,
                right,
                condition,
            } => {
                let condition = condition
                    .as_ref()
                    .map_or_else(String::new, ToString::to_string);
                format!(
                    "LeftJoin([{}],[{}],{condition})",
                    self.serialize_logical_plan(left),
                    self.serialize_logical_plan(right)
                )
            }
            LogicalOperator::ExistsMark {
                input,
                pattern,
                variable,
            } => format!(
                "ExistsMark({variable},[{}],[{}])",
                self.serialize_logical_plan(input),
                self.serialize_logical_plan(pattern)
            ),
            LogicalOperator::Minus { left, right } => format!(
                "Minus([{}],[{}])",
                self.serialize_logical_plan(left),
                self.serialize_logical_plan(right)
            ),
            LogicalOperator::Buffer { content, origin } => {
                format!("Buffer({:?},{:?})", origin, content)
            }
            LogicalOperator::Group {
                input,
                keys,
                aggregates,
            } => format!(
                "Group({keys:?},{aggregates:?},[{}])",
                self.serialize_logical_plan(input)
            ),
            LogicalOperator::OrderBy { input, keys } => {
                let keys: Vec<String> = keys
                    .iter()
                    .map(|key| {
                        format!(
                            "{}{}",
                            key.expression,
                            if key.descending { " DESC" } else { "" }
                        )
                    })
                    .collect();
                format!("OrderBy({keys:?},[{}])", self.serialize_logical_plan(input))
            }
            LogicalOperator::Distinct { input } => {
                format!("Distinct([{}])", self.serialize_logical_plan(input))
            }
            LogicalOperator::Slice {
                input,
                offset,
                limit,
            } => format!(
                "Slice({offset},{limit:?},[{}])",
                self.serialize_logical_plan(input)
            ),
            LogicalOperator::Bind {
                input,
                function_name,
                arguments,
                output_variable,
            } => {
                format!(
                    "Bind({}, {}({:?}), {})",
                    self.serialize_logical_plan(input),
                    function_name,
                    arguments,
                    output_variable
                )
            }
            LogicalOperator::Extend {
                input,
                variable,
                expression,
            } => format!(
                "Extend({}, {expression}, {variable})",
                self.serialize_logical_plan(input)
            ),
            LogicalOperator::Values { variables, values } => {
                format!("Values({variables:?}, {values:?})")
            }
            LogicalOperator::MLPredict {
                input,
                model_name,
                input_variables,
                output_variable,
            } => {
                format!(
                    "MLPredict({}, model={}, inputs={:?}, output={})",
                    self.serialize_logical_plan(input),
                    model_name,
                    input_variables,
                    output_variable
                )
            }
        }
    }

    /// Serializes a filter expression to a string
    fn serialize_filter_expression(&self, expr: &ConditionExpression) -> String {
        match expr {
            ConditionExpression::Comparison(var, op, value) => {
                format!("{}{}'{}'", var, op, value)
            }
            ConditionExpression::ArithmeticComparison(left, op, right) => {
                format!(
                    "ARITH({}){}ARITH({})",
                    serialize_arith_expr(left),
                    op,
                    serialize_arith_expr(right)
                )
            }
            ConditionExpression::And(left, right) => {
                format!(
                    "({} AND {})",
                    self.serialize_filter_expression(left),
                    self.serialize_filter_expression(right)
                )
            }
            ConditionExpression::Or(left, right) => {
                format!(
                    "({} OR {})",
                    self.serialize_filter_expression(left),
                    self.serialize_filter_expression(right)
                )
            }
            ConditionExpression::Not(inner) => {
                format!("NOT({})", self.serialize_filter_expression(inner))
            }
            ConditionExpression::ArithmeticExpr(expr) => {
                format!("ARITH({})", serialize_arith_expr(expr))
            }
            ConditionExpression::FunctionCall(name, args) => {
                format!("{}({})", name, args.join(", "))
            }
            ConditionExpression::Sparql(expression) => format!("SPARQL({expression})"),
        }
    }

    /// Updates the optimizer's statistics
    pub fn update_stats(&mut self, database: &KolibrieDB) {
        self.stats = Arc::new(database.gather_stats());
        self.memo.clear();
    }

    /// Sets the selected variables for the query
    pub fn set_selected_variables(&mut self, variables: Vec<String>) {
        self.selected_variables = variables;
    }

    /// Gets the current statistics
    pub fn get_stats(&self) -> &DatabaseStats {
        &self.stats
    }
}

/// The variables a pattern term holds, quoted triples included, without `?`
fn collect_term_names(term: &Term, out: &mut HashSet<String>) {
    match term {
        Term::Variable(name) => {
            out.insert(name.trim_start_matches(['?', '$']).to_string());
        }
        Term::QuotedTriple(triple) => {
            collect_term_names(&triple.0, out);
            collect_term_names(&triple.1, out);
            collect_term_names(&triple.2, out);
        }
        Term::Constant(_) => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::streamertail_optimizer::cost::collect_pattern_variables;
    use shared::dataset_index::GraphId;
    use shared::terms::Term;

    fn create_test_optimizer() -> Streamertail {
        let database = KolibrieDB::new();
        Streamertail::new(&database)
    }

    fn var(name: &str) -> Term {
        Term::Variable(name.to_string())
    }

    fn constant(id: u32) -> Term {
        Term::Constant(id)
    }

    fn scan(subject: Term, predicate: Term, object: Term) -> LogicalOperator {
        LogicalOperator::scan((subject, predicate, object))
    }

    fn join_all(mut plans: Vec<LogicalOperator>) -> LogicalOperator {
        let first = plans.remove(0);
        plans.into_iter().fold(first, LogicalOperator::join)
    }

    #[test]
    fn test_count_bound_variables_all_vars() {
        let optimizer = create_test_optimizer();
        let pattern = (
            Term::Variable("s".to_string()),
            Term::Variable("p".to_string()),
            Term::Variable("o".to_string()),
        );
        assert_eq!(optimizer.count_bound_variables(&pattern), 0);
    }

    #[test]
    fn test_count_bound_variables_some_vars() {
        let optimizer = create_test_optimizer();
        let pattern = (
            Term::Constant(1),
            Term::Variable("p".to_string()),
            Term::Variable("o".to_string()),
        );
        assert_eq!(optimizer.count_bound_variables(&pattern), 1);
    }

    #[test]
    fn test_count_bound_variables_no_vars() {
        let optimizer = create_test_optimizer();
        let pattern = (Term::Constant(1), Term::Constant(2), Term::Constant(3));
        assert_eq!(optimizer.count_bound_variables(&pattern), 3);
    }

    #[test]
    fn test_subject_centered_star_is_detected() {
        let optimizer = create_test_optimizer();
        let plan = join_all(vec![
            scan(var("?segment"), constant(1), var("?sensor")),
            scan(var("?segment"), constant(2), var("?length")),
            scan(var("?segment"), constant(3), constant(4)),
        ]);

        let stars = optimizer
            .is_star_query(&plan)
            .expect("subject star should be detected");

        assert_eq!(stars.len(), 1);
        assert_eq!(stars[0].0, "?segment");
        assert_eq!(stars[0].1.len(), 3);
    }

    #[test]
    fn test_object_centered_repeated_variable_is_not_detected() {
        let optimizer = create_test_optimizer();
        let plan = join_all(vec![
            scan(var("?segment1"), constant(1), var("?sensor")),
            scan(var("?segment2"), constant(1), var("?sensor")),
            scan(var("?segment3"), constant(1), var("?sensor")),
            scan(var("?sensor"), constant(2), constant(3)),
        ]);

        let stars = optimizer.is_star_query(&plan).unwrap_or_default();

        assert!(!stars.iter().any(|(var, _)| var == "?sensor"));
    }

    #[test]
    fn named_graph_scans_never_become_a_default_graph_star_join() {
        let optimizer = create_test_optimizer();
        let graph = GraphTerm::Named(99);
        let plan = join_all(vec![
            LogicalOperator::quad_scan(QuadPattern {
                subject: var("?s"),
                predicate: constant(1),
                object: var("?a"),
                graph: graph.clone(),
            }),
            LogicalOperator::quad_scan(QuadPattern {
                subject: var("?s"),
                predicate: constant(2),
                object: var("?b"),
                graph: graph.clone(),
            }),
            LogicalOperator::quad_scan(QuadPattern {
                subject: var("?s"),
                predicate: constant(3),
                object: var("?c"),
                graph,
            }),
        ]);

        assert!(
            optimizer.is_star_query(&plan).is_none(),
            "the TriplePattern-only star operator would discard graph scope"
        );
    }

    #[test]
    fn test_sensor_path_query_does_not_use_sensor_as_star_center() {
        let optimizer = create_test_optimizer();
        let plan = join_all(vec![
            scan(var("?segment1"), constant(1), var("?segment2")),
            scan(var("?segment2"), constant(1), var("?segment3")),
            scan(var("?segment3"), constant(1), var("?segment4")),
            scan(var("?segment4"), constant(1), var("?segment5")),
            scan(var("?segment5"), constant(1), var("?segment6")),
            scan(var("?sensor"), constant(2), constant(3)),
            scan(var("?segment1"), constant(4), var("?sensor")),
            scan(var("?segment2"), constant(4), var("?sensor")),
            scan(var("?segment3"), constant(4), var("?sensor")),
            scan(var("?segment4"), constant(4), var("?sensor")),
            scan(var("?segment5"), constant(4), var("?sensor")),
            scan(var("?segment6"), constant(4), var("?sensor")),
            scan(var("?segment1"), constant(2), constant(5)),
            scan(var("?segment2"), constant(2), constant(5)),
            scan(var("?segment3"), constant(2), constant(5)),
            scan(var("?segment4"), constant(2), constant(5)),
            scan(var("?segment5"), constant(2), constant(5)),
            scan(var("?segment6"), constant(2), constant(5)),
        ]);

        let stars = optimizer.is_star_query(&plan).unwrap_or_default();

        assert!(!stars.iter().any(|(var, _)| var == "?sensor"));
    }

    const NEXT: u32 = 1;
    const TYPE: u32 = 2;
    const ANCHOR: u32 = 3;

    /// A dataset with one rare anchor predicate and one high-fan-out edge predicate
    fn chain_stats() -> Arc<DatabaseStats> {
        let mut stats = DatabaseStats::new();
        stats.total_triples = 100_000;
        stats.distinct_subjects = 50_000;
        stats.distinct_objects = 50_000;
        stats.predicate_cardinalities.insert(NEXT, 90_000);
        stats.predicate_cardinalities.insert(TYPE, 10);
        stats.predicate_distinct_subjects.insert(NEXT, 45_000);
        stats.predicate_distinct_objects.insert(NEXT, 45_000);
        stats.predicate_distinct_subjects.insert(TYPE, 10);
        stats.predicate_distinct_objects.insert(TYPE, 1);
        stats.graph_cardinalities.insert(GraphId::Default, 100_000);
        Arc::new(stats)
    }

    fn quad(subject: Term, predicate: Term, object: Term) -> QuadPattern {
        QuadPattern {
            subject,
            predicate,
            object,
            graph: GraphTerm::Default,
        }
    }

    /// The links of `?x0 -> ?x1 -> ... -> ?xn`, without the anchor
    fn chain_links(links: usize) -> Vec<QuadPattern> {
        (0..links)
            .map(|i| {
                quad(
                    var(&format!("?x{}", i)),
                    constant(NEXT),
                    var(&format!("?x{}", i + 1)),
                )
            })
            .collect()
    }

    #[test]
    fn greedy_ordering_starts_from_the_anchor_wherever_it_appears() {
        let optimizer = Streamertail::with_cached_stats(chain_stats());
        let anchor = quad(var("?x0"), constant(TYPE), constant(ANCHOR));

        for anchor_at in 0..=4 {
            let mut patterns = chain_links(4);
            patterns.insert(anchor_at, anchor.clone());

            let ordered = optimizer.greedy_order_scans(patterns, &HashSet::new());

            assert_eq!(
                ordered[0], anchor,
                "the selective anchor must run first when placed at {}",
                anchor_at
            );

            let mut bound: HashSet<String> = HashSet::new();
            collect_pattern_variables(&ordered[0], &mut bound);
            for pattern in &ordered[1..] {
                let mut variables = HashSet::new();
                collect_pattern_variables(pattern, &mut variables);
                assert!(
                    !variables.is_disjoint(&bound),
                    "every step after the anchor must join through a bound variable"
                );
                bound.extend(variables);
            }
        }
    }

    #[test]
    fn greedy_ordering_keeps_source_order_without_distinguishing_statistics() {
        let optimizer = Streamertail::with_cached_stats(Arc::new(DatabaseStats::new()));
        let patterns = chain_links(4);

        assert_eq!(
            optimizer.greedy_order_scans(patterns.clone(), &HashSet::new()),
            patterns
        );
    }

    #[test]
    fn reordering_never_crosses_a_graph_scope_boundary() {
        let optimizer = Streamertail::with_cached_stats(chain_stats());
        let named = QuadPattern {
            graph: GraphTerm::Named(7),
            ..quad(var("?x0"), constant(TYPE), constant(ANCHOR))
        };
        let plan = LogicalOperator::join(
            LogicalOperator::quad_scan(chain_links(1).remove(0)),
            LogicalOperator::quad_scan(named),
        );

        assert_eq!(
            format!("{:?}", optimizer.reorder_logical(plan.clone())),
            format!("{:?}", plan),
            "scans in different graph scopes are not one reorderable group"
        );
    }

    #[test]
    fn sensor_path_plan_still_builds_a_star_that_is_not_sensor_centered() {
        let mut optimizer = Streamertail::with_cached_stats(chain_stats());
        let plan = join_all(vec![
            scan(var("?segment1"), constant(NEXT), var("?segment2")),
            scan(var("?segment2"), constant(NEXT), var("?segment3")),
            scan(var("?sensor"), constant(TYPE), constant(ANCHOR)),
            scan(var("?segment1"), constant(4), var("?sensor")),
            scan(var("?segment2"), constant(4), var("?sensor")),
            scan(var("?segment3"), constant(4), var("?sensor")),
        ]);

        let physical = optimizer.find_best_plan(&plan);

        fn star_centers(plan: &PhysicalOperator, out: &mut Vec<String>) {
            match plan {
                PhysicalOperator::StarJoin { join_var, .. } => out.push(join_var.clone()),
                PhysicalOperator::BindJoin { left, right }
                | PhysicalOperator::HashJoin { left, right }
                | PhysicalOperator::NestedLoopJoin { left, right } => {
                    star_centers(left, out);
                    star_centers(right, out);
                }
                PhysicalOperator::Filter { input, .. }
                | PhysicalOperator::Projection { input, .. }
                | PhysicalOperator::Graph { input, .. } => star_centers(input, out),
                _ => {}
            }
        }

        let mut centers = Vec::new();
        star_centers(&physical, &mut centers);
        assert!(
            !centers.iter().any(|center| center == "?sensor"),
            "?sensor is a path endpoint, not a star center: {:?}",
            centers
        );
    }

    /// `?x0` from the input, and the pattern `{ ?s a :Anchor . ?x0 :next ?s }` of
    /// `FILTER NOT EXISTS`, the shape of the Train Benchmark's SwitchMonitored query
    fn exists_parts() -> (QuadPattern, QuadPattern, QuadPattern) {
        let input = quad(var("?x0"), constant(TYPE), constant(ANCHOR));
        let anchor = quad(var("?s"), constant(TYPE), constant(ANCHOR));
        let link = quad(var("?x0"), constant(NEXT), var("?s"));
        (input, anchor, link)
    }

    fn scan_order(plan: &LogicalOperator) -> Vec<QuadPattern> {
        let mut patterns = Vec::new();
        Streamertail::flatten_scan_group(plan, &mut patterns);
        patterns
    }

    #[test]
    fn exists_pattern_is_ordered_from_the_variables_its_input_binds() {
        let optimizer = Streamertail::with_cached_stats(chain_stats());
        let (input, anchor, link) = exists_parts();
        let pattern = LogicalOperator::join(
            LogicalOperator::quad_scan(anchor.clone()),
            LogicalOperator::quad_scan(link.clone()),
        );

        // On its own the pattern starts from the rare type, as a whole query would
        assert_eq!(
            scan_order(&optimizer.reorder_logical(pattern.clone()))[0],
            anchor
        );

        // Fed the input's solutions, it starts from the scan that looks up their ?x0; starting
        // from the type would read every anchor again for each solution
        let plan = LogicalOperator::exists_mark(
            LogicalOperator::quad_scan(input),
            pattern,
            " exists0".to_string(),
        );
        match optimizer.reorder_logical(plan.clone()) {
            LogicalOperator::ExistsMark { pattern, .. } => {
                assert_eq!(scan_order(&pattern), vec![link, anchor]);
            }
            other => panic!("the mark must stay a mark: {:?}", other),
        }
    }

    #[test]
    fn exists_fed_into_a_pattern_that_cannot_use_its_bindings_costs_a_scan_per_solution() {
        let optimizer = Streamertail::with_cached_stats(chain_stats());
        let estimator = optimizer.cost_estimator();
        let (input, anchor, link) = exists_parts();
        let input = PhysicalOperator::quad_table_scan(input);
        let scan = |pattern: &QuadPattern| PhysicalOperator::quad_table_scan(pattern.clone());
        let looks_up = PhysicalOperator::bind_join(scan(&link), scan(&anchor));
        let reads_whole = PhysicalOperator::bind_join(scan(&anchor), scan(&link));
        let tagged = |pattern: &PhysicalOperator| {
            estimator.estimate_cost(&PhysicalOperator::exists_mark(
                input.clone(),
                pattern.clone(),
                " exists0".to_string(),
                false,
            ))
        };

        let solutions = estimator.estimate_output_cardinality(&input);
        assert!(tagged(&reads_whole) > tagged(&looks_up));
        assert!(
            tagged(&reads_whole) >= solutions.saturating_mul(estimator.estimate_cost(&reads_whole))
        );
    }

    #[test]
    fn optional_pattern_is_ordered_from_the_variables_its_left_side_binds() {
        let optimizer = Streamertail::with_cached_stats(chain_stats());
        let (left, anchor, link) = exists_parts();
        let right = LogicalOperator::join(
            LogicalOperator::quad_scan(anchor.clone()),
            LogicalOperator::quad_scan(link.clone()),
        );
        let plan = LogicalOperator::left_join(LogicalOperator::quad_scan(left), right, None);

        // Each left solution is fed into the optional pattern, so it starts from the scan that
        // looks up their ?x0 rather than from the rare type, as it would on its own
        match optimizer.reorder_logical(plan.clone()) {
            LogicalOperator::LeftJoin { right, .. } => {
                assert_eq!(scan_order(&right), vec![link, anchor]);
            }
            other => panic!("the left join must stay a left join: {:?}", other),
        }
    }

    #[test]
    fn optional_fed_into_a_pattern_that_cannot_use_its_bindings_costs_a_scan_per_solution() {
        let optimizer = Streamertail::with_cached_stats(chain_stats());
        let estimator = optimizer.cost_estimator();
        let (left, anchor, link) = exists_parts();
        let left = PhysicalOperator::quad_table_scan(left);
        let scan = |pattern: &QuadPattern| PhysicalOperator::quad_table_scan(pattern.clone());
        let looks_up = PhysicalOperator::bind_join(scan(&link), scan(&anchor));
        let reads_whole = PhysicalOperator::bind_join(scan(&anchor), scan(&link));
        let fed = |right: &PhysicalOperator| {
            estimator.estimate_cost(&PhysicalOperator::bind_left_join(
                left.clone(),
                right.clone(),
                None,
            ))
        };

        let solutions = estimator.estimate_output_cardinality(&left);
        assert!(fed(&reads_whole) > fed(&looks_up));
        assert!(
            fed(&reads_whole) >= solutions.saturating_mul(estimator.estimate_cost(&reads_whole))
        );
    }
}
