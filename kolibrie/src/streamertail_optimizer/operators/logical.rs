/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! [`LogicalOperator`]: what a query computes, independent of how

use super::super::types::{GroupAggregate, OrderKey, PathPattern};
use super::super::Condition;
use shared::dataset_index::{GraphTerm, QuadPattern};
use shared::expr::RowExpression;
use shared::terms::{Bindings, TriplePattern};

/// Logical operators represent the high-level query structure before optimization
#[derive(Debug, Clone)]
/// What a query computes: relational algebra over solution mappings
pub enum LogicalOperator {
    /// The SPARQL unit table: one empty solution mapping
    Unit,
    /// Match a quad pattern against the store
    Scan {
        /// The pattern to match; variables are wildcards
        pattern: QuadPattern,
    },
    /// Match a property path: each distinct pair of ends it links, once
    Path {
        /// The ends, the path and the graph
        pattern: PathPattern,
    },
    /// Multiset union
    Union {
        /// The branches, each optimised independently
        branches: Vec<LogicalOperator>,
    },
    /// Evaluate an input pattern with the given active named graph
    Graph {
        /// Pattern evaluated inside that graph
        input: Box<LogicalOperator>,
        /// Which graph: fixed, or a variable bound to each in turn
        graph: GraphTerm,
    },
    /// Keep only the solutions satisfying a condition
    Selection {
        /// The input whose solutions are filtered
        predicate: Box<LogicalOperator>,
        /// The condition each surviving solution must satisfy
        condition: Condition,
    },
    /// Restrict each solution to a set of variables
    Projection {
        /// The input being projected
        predicate: Box<LogicalOperator>,
        /// Variables to retain
        variables: Vec<String>,
    },
    /// Join two inputs on the variables they share
    Join {
        /// Left input
        left: Box<LogicalOperator>,
        /// Right input
        right: Box<LogicalOperator>,
    },
    /// `OPTIONAL`: each left solution joined with the compatible right ones that satisfy the
    /// condition, or kept alone where none does (SPARQL's `LeftJoin`)
    LeftJoin {
        /// The solutions kept in any case
        left: Box<LogicalOperator>,
        /// The optional pattern, evaluated on its own
        right: Box<LogicalOperator>,
        /// The optional group's filters, over each merged solution; `None` is true
        condition: Option<RowExpression>,
    },
    /// `MINUS`: the left solutions that no right solution is compatible with on a variable both
    /// bind (SPARQL's `Minus`)
    Minus {
        /// The solutions filtered
        left: Box<LogicalOperator>,
        /// The pattern subtracted, evaluated on its own
        right: Box<LogicalOperator>,
    },
    /// `EXISTS { pattern }` for each solution: binds `variable` to whether the pattern, with the
    /// solution's values substituted in, has a solution (§18.6)
    ExistsMark {
        /// The solutions marked
        input: Box<LogicalOperator>,
        /// The pattern tested for each
        pattern: Box<LogicalOperator>,
        /// The variable holding `true` or `false`, without `?`
        variable: String,
    },
    /// Solutions supplied directly rather than computed, such as a window's content arriving from
    /// the stream engine
    Buffer {
        /// The solutions
        content: Bindings,
        /// Where they came from, for diagnostics
        origin: String,
    },
    /// `GROUP BY` with its aggregates: one solution per group, binding the keys and each
    /// aggregate's value (SPARQL's `Group` and `Aggregation`)
    Group {
        /// The solutions grouped
        input: Box<LogicalOperator>,
        /// The key variables, without `?`; none puts every solution in one group
        keys: Vec<String>,
        /// The aggregates each group binds
        aggregates: Vec<GroupAggregate>,
    },
    /// `ORDER BY`: the solutions in the keys' order, ties in their input order
    OrderBy {
        /// The solutions ordered
        input: Box<LogicalOperator>,
        /// The keys, in precedence order
        keys: Vec<OrderKey>,
    },
    /// `DISTINCT` and `REDUCED`: each distinct solution once, in first-seen order
    Distinct {
        /// The solutions deduplicated
        input: Box<LogicalOperator>,
    },
    /// `OFFSET` and `LIMIT`
    Slice {
        /// The solutions sliced
        input: Box<LogicalOperator>,
        /// Solutions skipped
        offset: usize,
        /// Solutions kept after those; `None` keeps the rest
        limit: Option<usize>,
    },
    /// Compute a new binding from existing ones by calling a registered function
    Bind {
        /// The input being extended
        input: Box<LogicalOperator>,
        /// Function to call; resolved against the store's registered UDFs at execution time, not at
        /// planning time
        function_name: String,
        /// Variables passed as arguments
        arguments: Vec<String>,
        /// Variable the result binds to
        output_variable: String,
    },
    /// `BIND (expression AS ?variable)`: extend each solution with an expression's value, leaving
    /// the variable unbound where the expression is an error
    Extend {
        /// The input being extended
        input: Box<LogicalOperator>,
        /// Variable the value binds, without `?`
        variable: String,
        /// The expression
        expression: RowExpression,
    },
    /// An inline table of candidate solutions
    Values {
        /// Column variables, in order
        variables: Vec<String>,
        /// Rows; `None` is `UNDEF`, which leaves that variable unbound rather than binding it, so
        /// it does not constrain the join
        values: Vec<Vec<Option<u32>>>,
    },
    /// Bind a variable from a model's prediction over each input solution
    MLPredict {
        /// Solutions to predict over
        input: Box<LogicalOperator>,
        /// Model to invoke; must be approved by the host's ML policy
        model_name: String,
        /// Variables forming the feature vector, in model input order
        input_variables: Vec<String>,
        /// Variable the prediction binds to
        output_variable: String,
    },
}

impl LogicalOperator {
    /// The operator's inputs, in order
    pub fn children(&self) -> Vec<&LogicalOperator> {
        match self {
            Self::Unit
            | Self::Scan { .. }
            | Self::Path { .. }
            | Self::Buffer { .. }
            | Self::Values { .. } => Vec::new(),
            Self::Union { branches } => branches.iter().collect(),
            Self::Graph { input, .. }
            | Self::Selection {
                predicate: input, ..
            }
            | Self::Projection {
                predicate: input, ..
            }
            | Self::Group { input, .. }
            | Self::OrderBy { input, .. }
            | Self::Distinct { input }
            | Self::Slice { input, .. }
            | Self::Bind { input, .. }
            | Self::Extend { input, .. }
            | Self::MLPredict { input, .. } => vec![input],
            Self::Join { left, right }
            | Self::LeftJoin { left, right, .. }
            | Self::Minus { left, right } => vec![left, right],
            Self::ExistsMark { input, pattern, .. } => vec![input, pattern],
        }
    }

    /// The operator with each input replaced by `f` of it, in order
    pub fn map_children(self, mut f: impl FnMut(LogicalOperator) -> LogicalOperator) -> Self {
        let mut boxed = |input: Box<LogicalOperator>| Box::new(f(*input));
        match self {
            leaf @ (Self::Unit
            | Self::Scan { .. }
            | Self::Path { .. }
            | Self::Buffer { .. }
            | Self::Values { .. }) => leaf,
            Self::Union { branches } => Self::Union {
                branches: branches.into_iter().map(f).collect(),
            },
            Self::Graph { input, graph } => Self::Graph {
                input: boxed(input),
                graph,
            },
            Self::Selection {
                predicate,
                condition,
            } => Self::Selection {
                predicate: boxed(predicate),
                condition,
            },
            Self::Projection {
                predicate,
                variables,
            } => Self::Projection {
                predicate: boxed(predicate),
                variables,
            },
            Self::Join { left, right } => {
                let left = boxed(left);
                Self::Join {
                    left,
                    right: boxed(right),
                }
            }
            Self::LeftJoin {
                left,
                right,
                condition,
            } => {
                let left = boxed(left);
                Self::LeftJoin {
                    left,
                    right: boxed(right),
                    condition,
                }
            }
            Self::Minus { left, right } => {
                let left = boxed(left);
                Self::Minus {
                    left,
                    right: boxed(right),
                }
            }
            Self::ExistsMark {
                input,
                pattern,
                variable,
            } => {
                let input = boxed(input);
                Self::ExistsMark {
                    input,
                    pattern: boxed(pattern),
                    variable,
                }
            }
            Self::Group {
                input,
                keys,
                aggregates,
            } => Self::Group {
                input: boxed(input),
                keys,
                aggregates,
            },
            Self::OrderBy { input, keys } => Self::OrderBy {
                input: boxed(input),
                keys,
            },
            Self::Distinct { input } => Self::Distinct {
                input: boxed(input),
            },
            Self::Slice {
                input,
                offset,
                limit,
            } => Self::Slice {
                input: boxed(input),
                offset,
                limit,
            },
            Self::Bind {
                input,
                function_name,
                arguments,
                output_variable,
            } => Self::Bind {
                input: boxed(input),
                function_name,
                arguments,
                output_variable,
            },
            Self::Extend {
                input,
                variable,
                expression,
            } => Self::Extend {
                input: boxed(input),
                variable,
                expression,
            },
            Self::MLPredict {
                input,
                model_name,
                input_variables,
                output_variable,
            } => Self::MLPredict {
                input: boxed(input),
                model_name,
                input_variables,
                output_variable,
            },
        }
    }

    /// Whether this plan is worth running the join-ordering search on
    pub fn requires_cost_based_join_ordering(&self) -> bool {
        self.reorderable_scan_count()
            .is_none_or(|patterns| patterns >= 2)
    }

    /// Number of joinable base patterns, or `None` if the plan contains other operators
    fn reorderable_scan_count(&self) -> Option<usize> {
        match self {
            Self::Unit => Some(0),
            Self::Scan { .. } => Some(1),
            Self::Graph { input, .. }
            | Self::Selection {
                predicate: input, ..
            }
            | Self::Projection {
                predicate: input, ..
            }
            | Self::Bind { input, .. }
            | Self::Extend { input, .. } => input.reorderable_scan_count(),
            Self::Join { left, right } => Some(
                left.reorderable_scan_count()?
                    .saturating_add(right.reorderable_scan_count()?),
            ),
            Self::Union { .. }
            | Self::Path { .. }
            | Self::LeftJoin { .. }
            | Self::Minus { .. }
            | Self::ExistsMark { .. }
            | Self::Group { .. }
            | Self::OrderBy { .. }
            | Self::Distinct { .. }
            | Self::Slice { .. }
            | Self::MLPredict { .. }
            | Self::Values { .. }
            | Self::Buffer { .. } => None,
        }
    }

    /// Creates the SPARQL unit table
    pub fn unit() -> Self {
        Self::Unit
    }

    /// Creates a new scan logical operator
    pub fn scan(pattern: TriplePattern) -> Self {
        Self::quad_scan(QuadPattern {
            subject: pattern.0,
            predicate: pattern.1,
            object: pattern.2,
            graph: GraphTerm::Default,
        })
    }

    /// Creates a graph-aware scan logical operator
    pub fn quad_scan(pattern: QuadPattern) -> Self {
        Self::Scan { pattern }
    }

    /// Creates a property path match
    pub fn path(pattern: PathPattern) -> Self {
        Self::Path { pattern }
    }

    /// Creates a multiset UNION logical operator
    pub fn union(branches: Vec<LogicalOperator>) -> Self {
        Self::Union { branches }
    }

    /// Creates a GRAPH logical operator
    pub fn graph(input: LogicalOperator, graph: GraphTerm) -> Self {
        Self::Graph {
            input: Box::new(input),
            graph,
        }
    }

    /// Creates a new selection logical operator
    pub fn selection(predicate: LogicalOperator, condition: Condition) -> Self {
        Self::Selection {
            predicate: Box::new(predicate),
            condition,
        }
    }

    /// Creates a new projection logical operator
    pub fn projection(predicate: LogicalOperator, variables: Vec<String>) -> Self {
        Self::Projection {
            predicate: Box::new(predicate),
            variables,
        }
    }

    /// Creates a new join logical operator
    pub fn join(left: LogicalOperator, right: LogicalOperator) -> Self {
        Self::Join {
            left: Box::new(left),
            right: Box::new(right),
        }
    }

    /// Creates an `OPTIONAL` left join
    pub fn left_join(
        left: LogicalOperator,
        right: LogicalOperator,
        condition: Option<RowExpression>,
    ) -> Self {
        Self::LeftJoin {
            left: Box::new(left),
            right: Box::new(right),
            condition,
        }
    }

    /// Creates a `MINUS`
    pub fn minus(left: LogicalOperator, right: LogicalOperator) -> Self {
        Self::Minus {
            left: Box::new(left),
            right: Box::new(right),
        }
    }

    /// Creates an `EXISTS` mark
    pub fn exists_mark(input: LogicalOperator, pattern: LogicalOperator, variable: String) -> Self {
        Self::ExistsMark {
            input: Box::new(input),
            pattern: Box::new(pattern),
            variable,
        }
    }

    /// A plan node supplying solutions directly, such as a window's content
    pub fn buffer(content: Bindings, origin: String) -> Self {
        Self::Buffer { content, origin }
    }

    /// Creates a grouping with its aggregates
    pub fn group(
        input: LogicalOperator,
        keys: Vec<String>,
        aggregates: Vec<GroupAggregate>,
    ) -> Self {
        Self::Group {
            input: Box::new(input),
            keys,
            aggregates,
        }
    }

    /// Creates an `ORDER BY`
    pub fn order_by(input: LogicalOperator, keys: Vec<OrderKey>) -> Self {
        Self::OrderBy {
            input: Box::new(input),
            keys,
        }
    }

    /// Creates a `DISTINCT`
    pub fn distinct(input: LogicalOperator) -> Self {
        Self::Distinct {
            input: Box::new(input),
        }
    }

    /// Creates an `OFFSET` and `LIMIT`
    pub fn slice(input: LogicalOperator, offset: usize, limit: Option<usize>) -> Self {
        Self::Slice {
            input: Box::new(input),
            offset,
            limit,
        }
    }

    /// Creates a new bind logical operator
    pub fn bind(
        input: LogicalOperator,
        function_name: String,
        arguments: Vec<String>,
        output_variable: String,
    ) -> Self {
        Self::Bind {
            input: Box::new(input),
            function_name,
            arguments,
            output_variable,
        }
    }

    /// Creates a new extend logical operator
    pub fn extend(input: LogicalOperator, variable: String, expression: RowExpression) -> Self {
        Self::Extend {
            input: Box::new(input),
            variable,
            expression,
        }
    }

    /// Creates a new values logical operator
    pub fn values(variables: Vec<String>, values: Vec<Vec<Option<u32>>>) -> Self {
        Self::Values { variables, values }
    }

    /// Creates a new ML.PREDICT logical operator
    pub fn ml_predict(
        input: LogicalOperator,
        model_name: String,
        input_variables: Vec<String>,
        output_variable: String,
    ) -> Self {
        Self::MLPredict {
            input: Box::new(input),
            model_name,
            input_variables,
            output_variable,
        }
    }
}
