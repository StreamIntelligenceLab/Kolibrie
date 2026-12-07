/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

use crate::dictionary::Dictionary;
use crate::expr::eval::NoHost;
use crate::expr::rows::{RowExpression, SpelledSolution, TermCache};
use crate::query::{ArithmeticExpression, FilterExpression};
use crate::terms::UNBOUND;
use std::collections::HashMap;

/// Owned execution representation of Kolibrie's existing arithmetic syntax
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConditionArithmetic {
    /// A variable or a numeric literal
    Operand(String),
    /// Sum
    Add(Box<ConditionArithmetic>, Box<ConditionArithmetic>),
    /// Difference
    Subtract(Box<ConditionArithmetic>, Box<ConditionArithmetic>),
    /// Product
    Multiply(Box<ConditionArithmetic>, Box<ConditionArithmetic>),
    /// Quotient
    Divide(Box<ConditionArithmetic>, Box<ConditionArithmetic>),
}

impl ConditionArithmetic {
    /// Owns a parsed arithmetic expression
    pub fn from_parsed(expression: &ArithmeticExpression<'_>) -> Self {
        match expression {
            ArithmeticExpression::Operand(value) => {
                ConditionArithmetic::Operand((*value).to_string())
            }
            ArithmeticExpression::Add(left, right) => ConditionArithmetic::Add(
                Box::new(Self::from_parsed(left)),
                Box::new(Self::from_parsed(right)),
            ),
            ArithmeticExpression::Subtract(left, right) => ConditionArithmetic::Subtract(
                Box::new(Self::from_parsed(left)),
                Box::new(Self::from_parsed(right)),
            ),
            ArithmeticExpression::Multiply(left, right) => ConditionArithmetic::Multiply(
                Box::new(Self::from_parsed(left)),
                Box::new(Self::from_parsed(right)),
            ),
            ArithmeticExpression::Divide(left, right) => ConditionArithmetic::Divide(
                Box::new(Self::from_parsed(left)),
                Box::new(Self::from_parsed(right)),
            ),
        }
    }
}

/// Owned execution representation of the existing parsed `FilterExpression`
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConditionExpression {
    /// `(left, operator, right)`, compared as terms
    Comparison(String, String, String),
    /// Two arithmetic expressions compared numerically
    ArithmeticComparison(ConditionArithmetic, String, ConditionArithmetic),
    /// Both operands must hold
    And(Box<ConditionExpression>, Box<ConditionExpression>),
    /// Either operand may hold
    Or(Box<ConditionExpression>, Box<ConditionExpression>),
    /// Negation
    Not(Box<ConditionExpression>),
    /// An arithmetic expression used where a truth value is expected
    ArithmeticExpr(Box<ConditionArithmetic>),
    /// `(function name, arguments)`, resolved against the store's registered user-defined functions
    /// at execution time
    FunctionCall(String, Vec<String>),
    /// A SPARQL expression evaluated by the shared evaluator, with SPARQL's typed comparisons,
    /// arithmetic, built-ins and error semantics
    Sparql(Box<RowExpression>),
}

/// Represents a condition for filtering operations
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Condition {
    /// The expression a solution must satisfy
    pub expression: ConditionExpression,
}

/// The outcome of evaluating a filter expression
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Truth {
    True,
    False,
    Error,
}

impl Truth {
    fn from_bool(value: bool) -> Self {
        if value {
            Truth::True
        } else {
            Truth::False
        }
    }

    /// `false && error` is `false`; any other pairing with an error is an error
    fn and(self, right: impl FnOnce() -> Truth) -> Truth {
        if self == Truth::False {
            return Truth::False;
        }
        match (self, right()) {
            (_, Truth::False) => Truth::False,
            (Truth::True, Truth::True) => Truth::True,
            _ => Truth::Error,
        }
    }

    /// `true || error` is `true`; any other pairing with an error is an error
    fn or(self, right: impl FnOnce() -> Truth) -> Truth {
        if self == Truth::True {
            return Truth::True;
        }
        match (self, right()) {
            (_, Truth::True) => Truth::True,
            (Truth::False, Truth::False) => Truth::False,
            _ => Truth::Error,
        }
    }

    fn negate(self) -> Truth {
        match self {
            Truth::True => Truth::False,
            Truth::False => Truth::True,
            Truth::Error => Truth::Error,
        }
    }

    /// The FILTER boundary: a solution survives only a true expression
    fn keeps_solution(self) -> bool {
        self == Truth::True
    }
}

impl Condition {
    fn normalize_variable(variable: &str) -> &str {
        variable
            .strip_prefix('?')
            .or_else(|| variable.strip_prefix('$'))
            .unwrap_or(variable)
    }

    fn is_variable(value: &str) -> bool {
        value.starts_with('?') || value.starts_with('$')
    }

    fn normalize_lexical(value: &str) -> &str {
        let value = value.trim();
        if value.starts_with('<') && value.ends_with('>') && value.len() >= 2 {
            return &value[1..value.len() - 1];
        }
        if let Some(rest) = value.strip_prefix('"') {
            let mut escaped = false;
            for (index, character) in rest.char_indices() {
                if escaped {
                    escaped = false;
                    continue;
                }
                match character {
                    '\\' => escaped = true,
                    '"' => return &rest[..index],
                    _ => {}
                }
            }
        }
        value
    }

    fn own_arithmetic(expression: &ArithmeticExpression<'_>) -> ConditionArithmetic {
        ConditionArithmetic::from_parsed(expression)
    }

    fn is_compound_arithmetic(expression: &ConditionArithmetic) -> bool {
        !matches!(expression, ConditionArithmetic::Operand(_))
    }

    fn own_filter(
        filter: &FilterExpression<'_>,
        resolve_constant: &dyn Fn(&str) -> String,
        parse_arithmetic: &dyn Fn(&str) -> Option<ConditionArithmetic>,
    ) -> ConditionExpression {
        match filter {
            FilterExpression::Comparison(variable, operator, value) => {
                let left_arithmetic = parse_arithmetic(variable);
                let right_arithmetic = parse_arithmetic(value);
                if left_arithmetic
                    .as_ref()
                    .is_some_and(Self::is_compound_arithmetic)
                    || right_arithmetic
                        .as_ref()
                        .is_some_and(Self::is_compound_arithmetic)
                {
                    if let (Some(left), Some(right)) = (left_arithmetic, right_arithmetic) {
                        return ConditionExpression::ArithmeticComparison(
                            left,
                            (*operator).to_string(),
                            right,
                        );
                    }
                }

                let value = if Self::is_variable(value) {
                    (*value).to_string()
                } else {
                    resolve_constant(value)
                };
                ConditionExpression::Comparison(
                    (*variable).to_string(),
                    (*operator).to_string(),
                    value,
                )
            }
            FilterExpression::And(left, right) => ConditionExpression::And(
                Box::new(Self::own_filter(left, resolve_constant, parse_arithmetic)),
                Box::new(Self::own_filter(right, resolve_constant, parse_arithmetic)),
            ),
            FilterExpression::Or(left, right) => ConditionExpression::Or(
                Box::new(Self::own_filter(left, resolve_constant, parse_arithmetic)),
                Box::new(Self::own_filter(right, resolve_constant, parse_arithmetic)),
            ),
            FilterExpression::Not(inner) => ConditionExpression::Not(Box::new(Self::own_filter(
                inner,
                resolve_constant,
                parse_arithmetic,
            ))),
            FilterExpression::ArithmeticExpr(expression) => {
                ConditionExpression::ArithmeticExpr(Box::new(Self::own_arithmetic(expression)))
            }
            FilterExpression::FunctionCall(name, arguments) => {
                let arguments = arguments
                    .iter()
                    .map(|argument| {
                        if Self::is_variable(argument) {
                            (*argument).to_string()
                        } else {
                            resolve_constant(argument)
                        }
                    })
                    .collect();
                ConditionExpression::FunctionCall((*name).to_string(), arguments)
            }
            // Not executed yet; `execute_query::check_supported` refuses these before planning, and
            // anywhere else they evaluate as an error, which drops the row
            FilterExpression::Exists(_) => {
                ConditionExpression::FunctionCall("EXISTS".to_string(), Vec::new())
            }
            FilterExpression::NotExists(_) => {
                ConditionExpression::FunctionCall("NOT EXISTS".to_string(), Vec::new())
            }
            FilterExpression::In { .. } => {
                ConditionExpression::FunctionCall("IN".to_string(), Vec::new())
            }
        }
    }

    fn evaluate_arithmetic<F: Fn(&str) -> Option<f64>>(
        expression: &ConditionArithmetic,
        resolve: &F,
    ) -> Result<f64, String> {
        match expression {
            ConditionArithmetic::Operand(value) => {
                if Self::is_variable(value) {
                    resolve(value)
                        .ok_or_else(|| format!("variable '{value}' is unbound or non-numeric"))
                } else {
                    Self::normalize_lexical(value)
                        .parse::<f64>()
                        .map_err(|_| format!("cannot parse '{value}' as a number"))
                }
            }
            ConditionArithmetic::Add(left, right) => Ok(Self::evaluate_arithmetic(left, resolve)?
                + Self::evaluate_arithmetic(right, resolve)?),
            ConditionArithmetic::Subtract(left, right) => {
                Ok(Self::evaluate_arithmetic(left, resolve)?
                    - Self::evaluate_arithmetic(right, resolve)?)
            }
            ConditionArithmetic::Multiply(left, right) => {
                Ok(Self::evaluate_arithmetic(left, resolve)?
                    * Self::evaluate_arithmetic(right, resolve)?)
            }
            ConditionArithmetic::Divide(left, right) => {
                let right = Self::evaluate_arithmetic(right, resolve)?;
                if right == 0.0 {
                    Err("division by zero".to_string())
                } else {
                    Ok(Self::evaluate_arithmetic(left, resolve)? / right)
                }
            }
        }
    }

    /// A single comparison between a variable and a value
    pub fn new(variable: String, operator: String, value: String) -> Self {
        Self {
            expression: ConditionExpression::Comparison(variable, operator, value),
        }
    }

    /// Converts a parsed filter, expanding constants with `resolve_constant` and reading arithmetic
    /// operands with `parse_arithmetic`
    pub fn from_filter_with(
        filter: &FilterExpression<'_>,
        resolve_constant: &dyn Fn(&str) -> String,
        parse_arithmetic: &dyn Fn(&str) -> Option<ConditionArithmetic>,
    ) -> Self {
        Self {
            expression: Self::own_filter(filter, resolve_constant, parse_arithmetic),
        }
    }

    /// Every variable the condition reads, without its leading `?` or `$`
    pub fn variables(&self) -> Vec<String> {
        fn arithmetic(expression: &ConditionArithmetic, out: &mut Vec<String>) {
            match expression {
                ConditionArithmetic::Operand(value) => {
                    if Condition::is_variable(value) {
                        out.push(Condition::normalize_variable(value).to_string());
                    }
                }
                ConditionArithmetic::Add(l, r)
                | ConditionArithmetic::Subtract(l, r)
                | ConditionArithmetic::Multiply(l, r)
                | ConditionArithmetic::Divide(l, r) => {
                    arithmetic(l, out);
                    arithmetic(r, out);
                }
            }
        }
        fn walk(expression: &ConditionExpression, out: &mut Vec<String>) {
            match expression {
                ConditionExpression::Comparison(left, _, right) => {
                    out.push(Condition::normalize_variable(left).to_string());
                    if Condition::is_variable(right) {
                        out.push(Condition::normalize_variable(right).to_string());
                    }
                }
                ConditionExpression::ArithmeticComparison(l, _, r) => {
                    arithmetic(l, out);
                    arithmetic(r, out);
                }
                ConditionExpression::And(l, r) | ConditionExpression::Or(l, r) => {
                    walk(l, out);
                    walk(r, out);
                }
                ConditionExpression::Not(inner) => walk(inner, out),
                ConditionExpression::ArithmeticExpr(e) => arithmetic(e, out),
                ConditionExpression::FunctionCall(_, arguments) => {
                    for argument in arguments {
                        if Condition::is_variable(argument) {
                            out.push(Condition::normalize_variable(argument).to_string());
                        }
                    }
                }
                ConditionExpression::Sparql(expression) => {
                    out.extend(expression.variables().iter().cloned());
                }
            }
        }
        let mut out = Vec::new();
        walk(&self.expression, &mut out);
        out.sort();
        out.dedup();
        out
    }

    /// Evaluates the condition at the FILTER boundary
    pub fn evaluate(&self, result: &HashMap<String, String>) -> bool {
        self.evaluate_filter(&self.expression, result)
            .keeps_solution()
    }

    fn evaluate_filter(
        &self,
        expression: &ConditionExpression,
        result: &HashMap<String, String>,
    ) -> Truth {
        match expression {
            ConditionExpression::Comparison(variable, operator, value) => {
                let Some(result_value) = result.get(Self::normalize_variable(variable)) else {
                    return Truth::Error;
                };
                let rhs = if Self::is_variable(value) {
                    result
                        .get(Self::normalize_variable(value))
                        .map(String::as_str)
                } else {
                    Some(Self::normalize_lexical(value))
                };
                let Some(rhs) = rhs else {
                    return Truth::Error;
                };
                let lhs = Self::normalize_lexical(result_value);
                Self::compare_lexical(lhs, operator, rhs)
            }
            ConditionExpression::ArithmeticComparison(left, operator, right) => {
                let resolver = |variable: &str| {
                    crate::rdf_term::numeric_value(result.get(Self::normalize_variable(variable))?)
                };
                let (Ok(left), Ok(right)) = (
                    Self::evaluate_arithmetic(left, &resolver),
                    Self::evaluate_arithmetic(right, &resolver),
                ) else {
                    return Truth::Error;
                };
                Self::compare_numeric(left, operator, right)
            }
            ConditionExpression::And(left, right) => self
                .evaluate_filter(left, result)
                .and(|| self.evaluate_filter(right, result)),
            ConditionExpression::Or(left, right) => self
                .evaluate_filter(left, result)
                .or(|| self.evaluate_filter(right, result)),
            ConditionExpression::Not(inner) => self.evaluate_filter(inner, result).negate(),
            ConditionExpression::ArithmeticExpr(expression) => {
                let resolver = |variable: &str| {
                    crate::rdf_term::numeric_value(result.get(Self::normalize_variable(variable))?)
                };
                Self::evaluate_arithmetic(expression, &resolver)
                    .map(|value| Truth::from_bool(value != 0.0))
                    .unwrap_or(Truth::Error)
            }
            ConditionExpression::FunctionCall(name, arguments) => {
                if name != "isTRIPLE" {
                    return Truth::Error;
                }
                let Some(argument) = arguments.first() else {
                    return Truth::Error;
                };
                let value = if Self::is_variable(argument) {
                    let Some(value) = result.get(Self::normalize_variable(argument)) else {
                        return Truth::Error;
                    };
                    value.as_str()
                } else {
                    argument
                };
                Truth::from_bool(value.starts_with("<<") && value.ends_with(">>"))
            }
            ConditionExpression::Sparql(expression) => {
                let solution = SpelledSolution(result);
                match expression.test_solution(&solution, || 0, &NoHost) {
                    Ok(true) => Truth::True,
                    Ok(false) => Truth::False,
                    Err(_) => Truth::Error,
                }
            }
        }
    }

    /// Relational comparison over the engine's untyped lexical values
    fn compare_lexical(lhs: &str, operator: &str, rhs: &str) -> Truth {
        match operator {
            "=" => return Truth::from_bool(lhs == rhs),
            "!=" => return Truth::from_bool(lhs != rhs),
            _ => {}
        }

        let ordering = match (lhs.parse::<f64>(), rhs.parse::<f64>()) {
            (Ok(left), Ok(right)) => match left.partial_cmp(&right) {
                Some(ordering) => ordering,
                None => return Truth::Error,
            },
            (Err(_), Err(_)) => lhs.cmp(rhs),
            _ => return Truth::Error,
        };

        match operator {
            ">" => Truth::from_bool(ordering.is_gt()),
            ">=" => Truth::from_bool(ordering.is_ge()),
            "<" => Truth::from_bool(ordering.is_lt()),
            "<=" => Truth::from_bool(ordering.is_le()),
            _ => Truth::Error,
        }
    }

    fn compare_numeric(lhs: f64, operator: &str, rhs: f64) -> Truth {
        match operator {
            "=" => Truth::from_bool(lhs == rhs),
            "!=" => Truth::from_bool(lhs != rhs),
            ">" => Truth::from_bool(lhs > rhs),
            ">=" => Truth::from_bool(lhs >= rhs),
            "<" => Truth::from_bool(lhs < rhs),
            "<=" => Truth::from_bool(lhs <= rhs),
            _ => Truth::Error,
        }
    }

    /// The value a row binds to `variable`, or `None` where it binds nothing
    fn bound_value(variable: &str, row: &[u32], schema: &[String]) -> Option<u32> {
        let name = Self::normalize_variable(variable);
        let column = schema.iter().position(|candidate| candidate == name)?;
        let value = row.get(column).copied()?;
        if value == UNBOUND {
            None
        } else {
            Some(value)
        }
    }

    /// The ID-based counterpart of [`Condition::evaluate`], with the same three-valued semantics,
    /// over one row of a schema rather than a map
    pub fn evaluate_with_ids(
        &self,
        row: &[u32],
        schema: &[String],
        dictionary: &Dictionary,
    ) -> bool {
        let lookup = |variable: &str| Self::bound_value(variable, row, schema);
        self.evaluate_filter_with_ids(&self.expression, &lookup, dictionary)
            .keeps_solution()
    }

    /// As [`Self::evaluate_with_ids`], over a map from variable name (without its sigil) to term
    /// id, which is how the Datalog reasoner holds a binding
    pub fn evaluate_with_bound_ids(
        &self,
        bindings: &HashMap<String, u32>,
        dictionary: &Dictionary,
    ) -> bool {
        let lookup = |variable: &str| {
            bindings
                .get(Self::normalize_variable(variable))
                .copied()
                .filter(|id| *id != UNBOUND)
        };
        self.evaluate_filter_with_ids(&self.expression, &lookup, dictionary)
            .keeps_solution()
    }

    fn evaluate_filter_with_ids(
        &self,
        expression: &ConditionExpression,
        lookup: &dyn Fn(&str) -> Option<u32>,
        dictionary: &Dictionary,
    ) -> Truth {
        match expression {
            ConditionExpression::Comparison(variable, operator, value) => {
                let Some(id) = lookup(variable) else {
                    return Truth::Error;
                };
                if Self::is_variable(value) {
                    let Some(rhs) = lookup(value) else {
                        return Truth::Error;
                    };
                    return match operator.as_str() {
                        "=" => Truth::from_bool(id == rhs),
                        "!=" => Truth::from_bool(id != rhs),
                        _ => {
                            let lhs = Self::normalize_lexical(dictionary.decode(id).unwrap_or(""));
                            let rhs = Self::normalize_lexical(dictionary.decode(rhs).unwrap_or(""));
                            Self::compare_lexical(lhs, operator, rhs)
                        }
                    };
                }

                let lhs = Self::normalize_lexical(dictionary.decode(id).unwrap_or(""));
                let rhs = Self::normalize_lexical(value);
                Self::compare_lexical(lhs, operator, rhs)
            }
            ConditionExpression::ArithmeticComparison(left, operator, right) => {
                let resolver = |variable: &str| {
                    let id = lookup(variable)?;
                    crate::rdf_term::numeric_value(dictionary.decode(id)?)
                };
                let (Ok(left), Ok(right)) = (
                    Self::evaluate_arithmetic(left, &resolver),
                    Self::evaluate_arithmetic(right, &resolver),
                ) else {
                    return Truth::Error;
                };
                Self::compare_numeric(left, operator, right)
            }
            ConditionExpression::And(left, right) => self
                .evaluate_filter_with_ids(left, lookup, dictionary)
                .and(|| self.evaluate_filter_with_ids(right, lookup, dictionary)),
            ConditionExpression::Or(left, right) => self
                .evaluate_filter_with_ids(left, lookup, dictionary)
                .or(|| self.evaluate_filter_with_ids(right, lookup, dictionary)),
            ConditionExpression::Not(inner) => self
                .evaluate_filter_with_ids(inner, lookup, dictionary)
                .negate(),
            ConditionExpression::ArithmeticExpr(expression) => {
                let resolver = |variable: &str| {
                    let id = lookup(variable)?;
                    crate::rdf_term::numeric_value(dictionary.decode(id)?)
                };
                Self::evaluate_arithmetic(expression, &resolver)
                    .map(|value| Truth::from_bool(value != 0.0))
                    .unwrap_or(Truth::Error)
            }
            ConditionExpression::FunctionCall(name, arguments) => {
                use crate::quoted_triple_store::is_quoted_triple_id;
                if name != "isTRIPLE" {
                    return Truth::Error;
                }
                let Some(argument) = arguments.first() else {
                    return Truth::Error;
                };
                match lookup(argument) {
                    Some(id) => Truth::from_bool(is_quoted_triple_id(id)),
                    None => Truth::Error,
                }
            }
            ConditionExpression::Sparql(expression) => {
                struct Lookup<'l> {
                    lookup: &'l dyn Fn(&str) -> Option<u32>,
                    terms: TermCache<'l>,
                }
                impl crate::expr::Solution for Lookup<'_> {
                    fn term(&self, name: &str) -> Option<crate::expr::Node> {
                        self.terms.node((self.lookup)(name)?)
                    }

                    fn operand(&self, name: &str) -> Option<crate::expr::Operand<'_>> {
                        let id = (self.lookup)(name)?;
                        self.terms.shared(id).map(crate::expr::Operand::Shared)
                    }
                }
                let solution = Lookup {
                    lookup,
                    terms: TermCache::new(dictionary),
                };
                match expression.test_solution(&solution, || 0, &NoHost) {
                    Ok(true) => Truth::True,
                    Ok(false) => Truth::False,
                    Err(_) => Truth::Error,
                }
            }
        }
    }
}
