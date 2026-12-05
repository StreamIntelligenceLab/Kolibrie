/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! [`PhysicalOperator`]: how a query is executed

use super::super::types::{GroupAggregate, OrderKey, PathPattern};
use super::super::Condition;
use shared::dataset_index::{GraphTerm, QuadPattern};
use shared::expr::RowExpression;
use shared::terms::{Bindings, Term, TriplePattern};

/// Physical operators represent the actual execution plan after optimization
#[derive(Debug, Clone)]
/// How a query is executed: a concrete algorithm per node
pub enum PhysicalOperator {
    /// The SPARQL unit table: one empty solution mapping
    Unit,
    /// Scan without an index, examining every candidate quad
    TableScan {
        /// Pattern to match
        pattern: QuadPattern,
    },
    /// Scan through an index, visiting only quads that can match
    IndexScan {
        /// Pattern to match; its bound positions select the index
        pattern: QuadPattern,
    },
    /// A property path, walked breadth first from each distinct bound end, in parallel, and
    /// from every node of the graph when neither end is bound
    PathScan {
        /// The ends, the path and the graph
        pattern: PathPattern,
    },
    /// Multiset union
    Union {
        /// Branches, concatenated in order
        branches: Vec<PhysicalOperator>,
    },
    /// Evaluate an input plan under a fixed or variable named graph
    Graph {
        /// Plan evaluated inside that graph
        input: Box<PhysicalOperator>,
        /// Which graph: fixed, or a variable bound to each in turn
        graph: GraphTerm,
    },
    /// Drop solutions failing a condition
    Filter {
        /// Plan whose solutions are filtered
        input: Box<PhysicalOperator>,
        /// Condition each surviving solution satisfies
        condition: Condition,
    },
    /// Pipelined dependent join whose left solutions feed the right side, so its scans probe
    /// indexes with bound values
    BindJoin {
        /// Executed first; each of its solutions drives the right side
        left: Box<PhysicalOperator>,
        /// Re-entered once per left solution, with those bindings pushed in
        right: Box<PhysicalOperator>,
    },
    /// Build/probe join over the shared-variable key of two independently executed sides
    HashJoin {
        /// Build side
        left: Box<PhysicalOperator>,
        /// Probe side
        right: Box<PhysicalOperator>,
    },
    /// Materialized pairwise join over both sides, and the algorithm for Cartesian products
    NestedLoopJoin {
        /// Outer side
        left: Box<PhysicalOperator>,
        /// Inner side, re-scanned per outer solution
        right: Box<PhysicalOperator>,
    },
    /// `OPTIONAL` by build and probe: the right side, evaluated on its own, is hashed on the
    /// shared variables; each left solution keeps its compatible matches that satisfy the
    /// condition, or stands alone with the right's variables unbound
    HashLeftJoin {
        /// Probe side, whose every solution survives
        left: Box<PhysicalOperator>,
        /// Build side: the optional pattern
        right: Box<PhysicalOperator>,
        /// The optional group's filters over each merged solution; `None` is true
        condition: Option<RowExpression>,
    },
    /// `OPTIONAL` by pushing each left solution, tagged with its position, into the optional
    /// pattern, which must give the same answer as evaluating it on its own and joining. Each
    /// left solution keeps the matches that satisfy the condition, or stands alone
    BindLeftJoin {
        /// The solutions kept in any case, pushed into the right side
        left: Box<PhysicalOperator>,
        /// The optional pattern
        right: Box<PhysicalOperator>,
        /// The optional group's filters over each merged solution; `None` is true
        condition: Option<RowExpression>,
    },
    /// `MINUS` by build and probe: the right side, evaluated on its own, is hashed on the shared
    /// variables, and a left solution survives unless a right one is compatible with it on a
    /// variable both bind
    HashMinus {
        /// Probe side: the solutions filtered
        left: Box<PhysicalOperator>,
        /// Build side: the pattern subtracted
        right: Box<PhysicalOperator>,
    },
    /// `EXISTS`, set at a time. Correlated, every input solution, tagged with its position, is
    /// pushed into the pattern at once, which substitutes its values as §18.6 says; the positions
    /// that come out are the solutions for which the pattern holds. Hashed, for a pattern that
    /// only matches and joins, the pattern runs once on its own and each solution probes it for a
    /// compatible one, which is the same answer
    ExistsMark {
        /// The solutions marked
        input: Box<PhysicalOperator>,
        /// The pattern tested
        pattern: Box<PhysicalOperator>,
        /// The variable holding `true` or `false`
        variable: String,
        /// Whether the pattern runs once on its own and is probed by hash
        hashed: bool,
    },
    /// Join several patterns that all share one variable, in a single pass
    StarJoin {
        /// The variable every pattern shares
        join_var: String,
        /// Patterns joined on it
        patterns: Vec<TriplePattern>,
    },
    /// Restrict each solution to a set of variables, keeping duplicates
    Projection {
        /// Plan being projected
        input: Box<PhysicalOperator>,
        /// Variables retained
        variables: Vec<String>,
    },
    /// Solutions supplied directly rather than computed
    InMemoryBuffer {
        /// The solutions
        content: Bindings,
        /// Where they came from, for diagnostics
        origin: String,
    },
    /// `GROUP BY` by hashing the keys; the aggregates of the groups are computed in parallel
    HashGroup {
        /// The solutions grouped
        input: Box<PhysicalOperator>,
        /// The key variables; none puts every solution in one group
        keys: Vec<String>,
        /// The aggregates each group binds
        aggregates: Vec<GroupAggregate>,
    },
    /// `ORDER BY`: keys evaluated in parallel, then a parallel stable sort
    Sort {
        /// The solutions ordered
        input: Box<PhysicalOperator>,
        /// The keys, in precedence order
        keys: Vec<OrderKey>,
        /// Under a `LIMIT`, how many first solutions are wanted: they are selected before
        /// sorting, and the rest dropped
        limit: Option<usize>,
    },
    /// `DISTINCT` by hashing whole solutions, keeping first-seen order
    HashDistinct {
        /// The solutions deduplicated
        input: Box<PhysicalOperator>,
    },
    /// `OFFSET` and `LIMIT`
    Slice {
        /// The solutions sliced
        input: Box<PhysicalOperator>,
        /// Solutions skipped
        offset: usize,
        /// Solutions kept after those; `None` keeps the rest
        limit: Option<usize>,
    },
    /// Extend each solution with a value computed by a registered function
    Bind {
        /// Plan being extended
        input: Box<PhysicalOperator>,
        /// Function resolved against the store's UDFs at execution time
        function_name: String,
        /// Variables passed as arguments
        arguments: Vec<String>,
        /// Variable the result binds to
        output_variable: String,
    },
    /// Extend each solution with an expression's value, evaluated in parallel over the rows
    Extend {
        /// Plan being extended
        input: Box<PhysicalOperator>,
        /// Variable the value binds, without `?`
        variable: String,
        /// The expression
        expression: RowExpression,
    },
    /// An inline table of candidate solutions
    Values {
        /// Column variables, in order
        variables: Vec<String>,
        /// Rows; `None` is `UNDEF` and leaves the variable unbound
        values: Vec<Vec<Option<u32>>>,
    },
    /// Bind a variable from a model's prediction over each input solution
    MLPredict {
        /// Solutions to predict over
        input: Box<PhysicalOperator>,
        /// Model name, as declared
        model_name: String,
        /// Artifact resolved at planning time, so execution does not re-consult the ML policy
        model_path: String,
        /// Feature variables, in model input order
        input_variables: Vec<String>,
        /// Variable the prediction binds to
        output_variable: String,
    },
}

impl PhysicalOperator {
    /// The operator's inputs, in order
    pub fn children(&self) -> Vec<&PhysicalOperator> {
        match self {
            Self::Unit
            | Self::TableScan { .. }
            | Self::IndexScan { .. }
            | Self::PathScan { .. }
            | Self::StarJoin { .. }
            | Self::InMemoryBuffer { .. }
            | Self::Values { .. } => Vec::new(),
            Self::Union { branches } => branches.iter().collect(),
            Self::Graph { input, .. }
            | Self::Filter { input, .. }
            | Self::Projection { input, .. }
            | Self::HashGroup { input, .. }
            | Self::Sort { input, .. }
            | Self::HashDistinct { input }
            | Self::Slice { input, .. }
            | Self::Bind { input, .. }
            | Self::Extend { input, .. }
            | Self::MLPredict { input, .. } => vec![input],
            Self::BindJoin { left, right }
            | Self::HashJoin { left, right }
            | Self::NestedLoopJoin { left, right }
            | Self::HashLeftJoin { left, right, .. }
            | Self::BindLeftJoin { left, right, .. }
            | Self::HashMinus { left, right } => vec![left, right],
            Self::ExistsMark { input, pattern, .. } => vec![input, pattern],
        }
    }

    /// The operator with each input replaced by `f` of it, in order
    pub fn map_children(self, mut f: impl FnMut(PhysicalOperator) -> PhysicalOperator) -> Self {
        let mut boxed = |input: Box<PhysicalOperator>| Box::new(f(*input));
        match self {
            leaf @ (Self::Unit
            | Self::TableScan { .. }
            | Self::IndexScan { .. }
            | Self::PathScan { .. }
            | Self::StarJoin { .. }
            | Self::InMemoryBuffer { .. }
            | Self::Values { .. }) => leaf,
            Self::Union { branches } => Self::Union {
                branches: branches.into_iter().map(f).collect(),
            },
            Self::Graph { input, graph } => Self::Graph {
                input: boxed(input),
                graph,
            },
            Self::Filter { input, condition } => Self::Filter {
                input: boxed(input),
                condition,
            },
            Self::Projection { input, variables } => Self::Projection {
                input: boxed(input),
                variables,
            },
            Self::HashGroup {
                input,
                keys,
                aggregates,
            } => Self::HashGroup {
                input: boxed(input),
                keys,
                aggregates,
            },
            Self::Sort { input, keys, limit } => Self::Sort {
                input: boxed(input),
                keys,
                limit,
            },
            Self::HashDistinct { input } => Self::HashDistinct {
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
                model_path,
                input_variables,
                output_variable,
            } => Self::MLPredict {
                input: boxed(input),
                model_name,
                model_path,
                input_variables,
                output_variable,
            },
            Self::BindJoin { left, right } => {
                let left = boxed(left);
                Self::BindJoin {
                    left,
                    right: boxed(right),
                }
            }
            Self::HashJoin { left, right } => {
                let left = boxed(left);
                Self::HashJoin {
                    left,
                    right: boxed(right),
                }
            }
            Self::NestedLoopJoin { left, right } => {
                let left = boxed(left);
                Self::NestedLoopJoin {
                    left,
                    right: boxed(right),
                }
            }
            Self::HashLeftJoin {
                left,
                right,
                condition,
            } => {
                let left = boxed(left);
                Self::HashLeftJoin {
                    left,
                    right: boxed(right),
                    condition,
                }
            }
            Self::BindLeftJoin {
                left,
                right,
                condition,
            } => {
                let left = boxed(left);
                Self::BindLeftJoin {
                    left,
                    right: boxed(right),
                    condition,
                }
            }
            Self::HashMinus { left, right } => {
                let left = boxed(left);
                Self::HashMinus {
                    left,
                    right: boxed(right),
                }
            }
            Self::ExistsMark {
                input,
                pattern,
                variable,
                hashed,
            } => {
                let input = boxed(input);
                Self::ExistsMark {
                    input,
                    pattern: boxed(pattern),
                    variable,
                    hashed,
                }
            }
        }
    }

    /// Creates the SPARQL unit table
    pub fn unit() -> Self {
        Self::Unit
    }

    /// Creates a new table scan physical operator
    pub fn table_scan(pattern: TriplePattern) -> Self {
        Self::quad_table_scan(QuadPattern {
            subject: pattern.0,
            predicate: pattern.1,
            object: pattern.2,
            graph: GraphTerm::Default,
        })
    }

    /// Creates a graph-aware table scan
    pub fn quad_table_scan(pattern: QuadPattern) -> Self {
        Self::TableScan { pattern }
    }

    /// Creates a new index scan physical operator
    pub fn index_scan(pattern: TriplePattern) -> Self {
        Self::quad_index_scan(QuadPattern {
            subject: pattern.0,
            predicate: pattern.1,
            object: pattern.2,
            graph: GraphTerm::Default,
        })
    }

    /// Creates a graph-aware index scan
    pub fn quad_index_scan(pattern: QuadPattern) -> Self {
        Self::IndexScan { pattern }
    }

    /// Creates a property path match
    pub fn path_scan(pattern: PathPattern) -> Self {
        Self::PathScan { pattern }
    }

    /// Creates a multiset UNION physical operator
    pub fn union(branches: Vec<PhysicalOperator>) -> Self {
        Self::Union { branches }
    }

    /// Creates a GRAPH physical operator
    pub fn graph(input: PhysicalOperator, graph: GraphTerm) -> Self {
        Self::Graph {
            input: Box::new(input),
            graph,
        }
    }

    /// Creates a new filter physical operator
    pub fn filter(input: PhysicalOperator, condition: Condition) -> Self {
        Self::Filter {
            input: Box::new(input),
            condition,
        }
    }

    /// Creates a new bind join physical operator
    pub fn bind_join(left: PhysicalOperator, right: PhysicalOperator) -> Self {
        Self::BindJoin {
            left: Box::new(left),
            right: Box::new(right),
        }
    }

    /// Creates a new hash join physical operator
    pub fn hash_join(left: PhysicalOperator, right: PhysicalOperator) -> Self {
        Self::HashJoin {
            left: Box::new(left),
            right: Box::new(right),
        }
    }

    /// Creates a new nested loop join physical operator
    pub fn nested_loop_join(left: PhysicalOperator, right: PhysicalOperator) -> Self {
        Self::NestedLoopJoin {
            left: Box::new(left),
            right: Box::new(right),
        }
    }

    /// Creates an `OPTIONAL` hash left join
    pub fn hash_left_join(
        left: PhysicalOperator,
        right: PhysicalOperator,
        condition: Option<RowExpression>,
    ) -> Self {
        Self::HashLeftJoin {
            left: Box::new(left),
            right: Box::new(right),
            condition,
        }
    }

    /// Creates an `OPTIONAL` that pushes the left solutions into the optional pattern
    pub fn bind_left_join(
        left: PhysicalOperator,
        right: PhysicalOperator,
        condition: Option<RowExpression>,
    ) -> Self {
        Self::BindLeftJoin {
            left: Box::new(left),
            right: Box::new(right),
            condition,
        }
    }

    /// Creates a `MINUS` by build and probe
    pub fn hash_minus(left: PhysicalOperator, right: PhysicalOperator) -> Self {
        Self::HashMinus {
            left: Box::new(left),
            right: Box::new(right),
        }
    }

    /// Creates an `EXISTS` mark
    pub fn exists_mark(
        input: PhysicalOperator,
        pattern: PhysicalOperator,
        variable: String,
        hashed: bool,
    ) -> Self {
        Self::ExistsMark {
            input: Box::new(input),
            pattern: Box::new(pattern),
            variable,
            hashed,
        }
    }

    /// Creates a new projection physical operator
    pub fn projection(input: PhysicalOperator, variables: Vec<String>) -> Self {
        Self::Projection {
            input: Box::new(input),
            variables,
        }
    }

    /// A plan node supplying solutions directly
    pub fn buffer(content: Bindings, origin: String) -> Self {
        Self::InMemoryBuffer { content, origin }
    }

    /// Creates a hash grouping
    pub fn hash_group(
        input: PhysicalOperator,
        keys: Vec<String>,
        aggregates: Vec<GroupAggregate>,
    ) -> Self {
        Self::HashGroup {
            input: Box::new(input),
            keys,
            aggregates,
        }
    }

    /// Creates a sort
    pub fn sort(input: PhysicalOperator, keys: Vec<OrderKey>) -> Self {
        Self::Sort {
            input: Box::new(input),
            keys,
            limit: None,
        }
    }

    /// Creates a hash `DISTINCT`
    pub fn hash_distinct(input: PhysicalOperator) -> Self {
        Self::HashDistinct {
            input: Box::new(input),
        }
    }

    /// Creates an `OFFSET` and `LIMIT`
    pub fn slice(input: PhysicalOperator, offset: usize, limit: Option<usize>) -> Self {
        Self::Slice {
            input: Box::new(input),
            offset,
            limit,
        }
    }

    /// Creates a new bind physical operator
    pub fn bind(
        input: PhysicalOperator,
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

    /// Creates a new extend physical operator
    pub fn extend(input: PhysicalOperator, variable: String, expression: RowExpression) -> Self {
        Self::Extend {
            input: Box::new(input),
            variable,
            expression,
        }
    }

    /// Creates a new values physical operator
    pub fn values(variables: Vec<String>, values: Vec<Vec<Option<u32>>>) -> Self {
        Self::Values { variables, values }
    }

    /// Creates a new ML.PREDICT physical operator
    pub fn ml_predict(
        input: PhysicalOperator,
        model_name: String,
        model_path: String,
        input_variables: Vec<String>,
        output_variable: String,
    ) -> Self {
        Self::MLPredict {
            input: Box::new(input),
            model_name,
            model_path,
            input_variables,
            output_variable,
        }
    }

    /// Executes the physical operator and returns string-based results
    pub fn execute(
        &self,
        database: &mut crate::database::KolibrieDB,
    ) -> Vec<std::collections::HashMap<String, String>> {
        super::super::execution::ExecutionEngine::execute(self, database)
    }

    /// Executes the physical operator and returns ID-based results for performance
    pub fn execute_with_ids(&self, database: &mut crate::database::KolibrieDB) -> Bindings {
        super::super::execution::ExecutionEngine::execute_with_ids(self, database)
    }
}

/// Which variables a plan's solutions can bind
impl PhysicalOperator {
    /// The variables solutions of this plan can bind, given the variables its input already binds
    pub fn output_variables(&self, input: &[String]) -> Vec<String> {
        let mut variables = input.to_vec();
        self.extend_output_variables(&mut variables);
        variables
    }

    fn extend_output_variables(&self, variables: &mut Vec<String>) {
        match self {
            Self::Unit => {}
            Self::TableScan { pattern } | Self::IndexScan { pattern } => {
                push_quad_variables(pattern, variables);
            }
            Self::PathScan { pattern } => {
                push_term_variables(&pattern.subject, variables);
                push_term_variables(&pattern.object, variables);
                if let GraphTerm::Variable(name) = &pattern.graph {
                    push_variable(name, variables);
                }
            }
            Self::Union { branches } => {
                for branch in branches {
                    branch.extend_output_variables(variables);
                }
            }
            Self::Graph { input, graph } => {
                input.extend_output_variables(variables);
                if let GraphTerm::Variable(name) = graph {
                    push_variable(name, variables);
                }
            }
            Self::Filter { input, .. }
            | Self::HashMinus { left: input, .. }
            | Self::Sort { input, .. }
            | Self::HashDistinct { input }
            | Self::Slice { input, .. } => input.extend_output_variables(variables),
            Self::Projection {
                input,
                variables: projected,
            } => {
                let mut inner = Vec::new();
                input.extend_output_variables(&mut inner);
                variables.clear();
                for name in projected {
                    push_variable(name, variables);
                }
            }
            Self::BindJoin { left, right } => {
                left.extend_output_variables(variables);
                right.extend_output_variables(variables);
            }
            Self::HashJoin { left, right }
            | Self::NestedLoopJoin { left, right }
            | Self::HashLeftJoin { left, right, .. }
            | Self::BindLeftJoin { left, right, .. } => {
                left.extend_output_variables(variables);
                let mut from_right = Vec::new();
                right.extend_output_variables(&mut from_right);
                for name in from_right {
                    push_variable(&name, variables);
                }
            }
            Self::StarJoin { join_var, patterns } => {
                push_variable(join_var, variables);
                for pattern in patterns {
                    push_triple_variables(pattern, variables);
                }
            }
            Self::InMemoryBuffer { content, .. } => {
                for row in content {
                    let mut names: Vec<&str> = row.keys().collect();
                    names.sort();
                    for name in names {
                        push_variable(name, variables);
                    }
                }
            }
            Self::HashGroup {
                keys, aggregates, ..
            } => {
                // A grouping binds its keys and aggregates, and nothing of its input
                variables.clear();
                for key in keys {
                    push_variable(key, variables);
                }
                for aggregate in aggregates {
                    push_variable(&aggregate.output, variables);
                }
            }
            Self::Bind {
                input,
                output_variable,
                ..
            }
            | Self::MLPredict {
                input,
                output_variable,
                ..
            }
            | Self::ExistsMark {
                input,
                variable: output_variable,
                ..
            }
            | Self::Extend {
                input,
                variable: output_variable,
                ..
            } => {
                input.extend_output_variables(variables);
                push_variable(output_variable, variables);
            }
            Self::Values {
                variables: names, ..
            } => {
                for name in names {
                    push_variable(name, variables);
                }
            }
        }
    }
}

/// Appends a variable name, without its sigil, if it is not already present
fn push_variable(name: &str, variables: &mut Vec<String>) {
    let name = name
        .strip_prefix('?')
        .or_else(|| name.strip_prefix('$'))
        .unwrap_or(name);
    if !variables.iter().any(|existing| existing == name) {
        variables.push(name.to_string());
    }
}

fn push_term_variables(term: &Term, variables: &mut Vec<String>) {
    match term {
        Term::Variable(name) => push_variable(name, variables),
        Term::QuotedTriple(triple) => {
            push_term_variables(&triple.0, variables);
            push_term_variables(&triple.1, variables);
            push_term_variables(&triple.2, variables);
        }
        Term::Constant(_) => {}
    }
}

fn push_triple_variables(pattern: &TriplePattern, variables: &mut Vec<String>) {
    push_term_variables(&pattern.0, variables);
    push_term_variables(&pattern.1, variables);
    push_term_variables(&pattern.2, variables);
}

fn push_quad_variables(pattern: &QuadPattern, variables: &mut Vec<String>) {
    push_term_variables(&pattern.subject, variables);
    push_term_variables(&pattern.predicate, variables);
    push_term_variables(&pattern.object, variables);
    if let GraphTerm::Variable(name) = &pattern.graph {
        push_variable(name, variables);
    }
}
