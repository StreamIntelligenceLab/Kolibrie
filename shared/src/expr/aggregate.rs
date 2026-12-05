/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! SPARQL's set functions (§18.5.1) over the values of one group
//!
//! Each value is the argument's value for one solution of the group, or `None` where the
//! argument is unbound or an error; every function passes over those. A value the function cannot
//! take, such as a string in a `SUM`, makes the aggregate an error, which leaves its variable
//! unbound.

use super::eval::{sort_order, Error, Value};
use super::node::{Node, XSD, XSD_INTEGER};
use super::value::{Arith, Num, INTEGER_TYPES};
use crate::query::AggregateFunction;
use num_bigint::BigInt;
use std::cmp::Ordering;
use std::collections::HashSet;

/// The aggregate of one group's values
pub fn aggregate(
    function: AggregateFunction,
    distinct: bool,
    separator: Option<&str>,
    values: Vec<Option<Node>>,
) -> Value {
    let mut accumulator = Accumulator::new(function, distinct, separator);
    for value in values {
        accumulator.add(value);
    }
    accumulator.finish()
}

/// A set function's running state over a group's values. Workers may each accumulate one run of
/// a group's solutions and [`merge`](Self::merge) their states in the runs' order, which gives
/// what one pass over the whole group gives
#[derive(Debug, Clone)]
pub struct Accumulator {
    function: AggregateFunction,
    separator: Option<String>,
    state: State,
}

#[derive(Debug, Clone)]
enum State {
    Count(usize),
    /// The running sum, its integers that fit 64 bits added apart in `small` so the common case
    /// needs no big number, and the count; `big` is `None` once a value is not a number
    Sum {
        small: i128,
        big: Option<Num>,
        count: usize,
    },
    Extreme(Option<Node>),
    Sample(Option<Node>),
    /// The text so far, or `None` once a value is not a string
    Concat(Option<Option<String>>),
    /// `DISTINCT`: the distinct values in first-seen order, aggregated at the end
    Distinct(Vec<Node>, HashSet<Node>),
}

impl Accumulator {
    /// An empty state for `function`; `separator` is `GROUP_CONCAT`'s, a space when `None`
    pub fn new(function: AggregateFunction, distinct: bool, separator: Option<&str>) -> Self {
        let state = if distinct {
            State::Distinct(Vec::new(), HashSet::new())
        } else {
            match function {
                AggregateFunction::Count => State::Count(0),
                AggregateFunction::Sum | AggregateFunction::Avg => State::Sum {
                    small: 0,
                    big: Some(Num::Integer(BigInt::from(0))),
                    count: 0,
                },
                AggregateFunction::Min | AggregateFunction::Max => State::Extreme(None),
                AggregateFunction::Sample => State::Sample(None),
                AggregateFunction::GroupConcat => State::Concat(Some(None)),
            }
        };
        Self {
            function,
            separator: separator.map(str::to_string),
            state,
        }
    }

    /// Takes one solution's value; `None`, an unbound value or an error, is passed over
    pub fn add(&mut self, value: Option<Node>) {
        self.add_ref(value.as_ref());
    }

    /// [`add`](Self::add), cloning the value only where the state keeps it
    pub fn add_ref(&mut self, value: Option<&Node>) {
        let Some(value) = value else {
            return;
        };
        let keep = self.keep();
        let separator = self.separator.as_deref().unwrap_or(" ");
        match &mut self.state {
            State::Count(count) => *count += 1,
            State::Sum { small, big, count } => {
                *count += 1;
                match small_integer(value).and_then(|n| small.checked_add(i128::from(n))) {
                    Some(sum) => *small = sum,
                    None => {
                        *big = big
                            .take()
                            .zip(Num::of(value))
                            .and_then(|(total, number)| total.apply(Arith::Add, &number));
                    }
                }
            }
            State::Extreme(best) => {
                if best
                    .as_ref()
                    .is_none_or(|best| sort_order(value, best) == keep)
                {
                    *best = Some(value.clone());
                }
            }
            State::Sample(sample) => {
                if sample.is_none() {
                    *sample = Some(value.clone());
                }
            }
            State::Concat(text) => {
                *text = match (text.take(), string_value(value)) {
                    (Some(None), Ok(next)) => Some(Some(next.to_string())),
                    (Some(Some(mut so_far)), Ok(next)) => {
                        so_far.push_str(separator);
                        so_far.push_str(next);
                        Some(Some(so_far))
                    }
                    _ => None,
                };
            }
            State::Distinct(values, seen) => {
                if seen.insert(value.clone()) {
                    values.push(value.clone());
                }
            }
        }
    }

    /// The state of this run followed by `later`'s
    pub fn merge(mut self, later: Accumulator) -> Accumulator {
        let keep = self.keep();
        let separator = self.separator.clone().unwrap_or_else(|| " ".to_string());
        self.state = match (self.state, later.state) {
            (State::Count(a), State::Count(b)) => State::Count(a + b),
            (
                State::Sum {
                    small: a,
                    big: big_a,
                    count: m,
                },
                State::Sum {
                    small: b,
                    big: big_b,
                    count: n,
                },
            ) => {
                let big = big_a.zip(big_b).and_then(|(a, b)| a.apply(Arith::Add, &b));
                match a.checked_add(b) {
                    Some(small) => State::Sum {
                        small,
                        big,
                        count: m + n,
                    },
                    None => State::Sum {
                        small: 0,
                        big: big
                            .and_then(|total| {
                                total.apply(Arith::Add, &Num::Integer(BigInt::from(a)))
                            })
                            .and_then(|total| {
                                total.apply(Arith::Add, &Num::Integer(BigInt::from(b)))
                            }),
                        count: m + n,
                    },
                }
            }
            (State::Extreme(a), State::Extreme(b)) => State::Extreme(match (a, b) {
                (Some(a), Some(b)) => Some(if sort_order(&b, &a) == keep { b } else { a }),
                (a, b) => a.or(b),
            }),
            (State::Sample(a), State::Sample(b)) => State::Sample(a.or(b)),
            (State::Concat(a), State::Concat(b)) => State::Concat(match (a, b) {
                (Some(Some(mut a)), Some(Some(b))) => {
                    a.push_str(&separator);
                    a.push_str(&b);
                    Some(Some(a))
                }
                (Some(a), Some(b)) => Some(a.or(b)),
                _ => None,
            }),
            (State::Distinct(mut values, mut seen), State::Distinct(later, _)) => {
                for value in later {
                    if seen.insert(value.clone()) {
                        values.push(value);
                    }
                }
                State::Distinct(values, seen)
            }
            (state, _) => state,
        };
        self
    }

    /// The aggregate's value
    pub fn finish(self) -> Value {
        match self.state {
            State::Count(count) => Ok(integer(count)),
            State::Sum { small, big, count } => {
                let total = big
                    .ok_or(Error)?
                    .apply(Arith::Add, &Num::Integer(BigInt::from(small)))
                    .ok_or(Error)?;
                if self.function == AggregateFunction::Sum {
                    return Ok(total.literal());
                }
                if count == 0 {
                    return Ok(integer(0));
                }
                total
                    .apply(Arith::Divide, &Num::Integer(BigInt::from(count)))
                    .map(|mean| mean.literal())
                    .ok_or(Error)
            }
            State::Extreme(best) | State::Sample(best) => best.ok_or(Error),
            State::Concat(text) => Ok(Node::Literal {
                lexical: text.ok_or(Error)?.unwrap_or_default(),
                datatype: None,
                language: None,
            }),
            State::Distinct(values, _) => {
                let mut plain = Accumulator::new(self.function, false, self.separator.as_deref());
                for value in values {
                    plain.add(Some(value));
                }
                plain.finish()
            }
        }
    }

    /// Which way `MIN` and `MAX` keep a value
    fn keep(&self) -> Ordering {
        if self.function == AggregateFunction::Max {
            Ordering::Greater
        } else {
            Ordering::Less
        }
    }
}

/// An `xsd:integer`, or a type derived from it, whose value fits 64 bits
fn small_integer(node: &Node) -> Option<i64> {
    let Node::Literal {
        lexical,
        datatype: Some(datatype),
        language: None,
    } = node
    else {
        return None;
    };
    if !INTEGER_TYPES.contains(&datatype.strip_prefix(XSD)?) {
        return None;
    }
    let digits = lexical.strip_prefix(['+', '-']).unwrap_or(lexical);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    lexical.parse().ok()
}

/// `COUNT(*)`: the number of solutions in the group
pub fn count_rows(rows: usize) -> Node {
    integer(rows)
}

fn integer(count: usize) -> Node {
    Node::typed(count.to_string(), XSD_INTEGER)
}

/// The text of a string literal, which `GROUP_CONCAT` joins; another term is an error
fn string_value(node: &Node) -> Result<&str, Error> {
    match node {
        Node::Literal {
            lexical,
            datatype: None,
            ..
        } => Ok(lexical),
        Node::Literal {
            lexical,
            datatype: Some(datatype),
            ..
        } if datatype == super::node::XSD_STRING => Ok(lexical),
        // Numbers and other typed values join by their lexical form, as most engines do
        Node::Literal { lexical, .. } => Ok(lexical),
        _ => Err(Error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr::node::XSD_DECIMAL;

    fn int(value: i64) -> Option<Node> {
        Some(Node::typed(value.to_string(), XSD_INTEGER))
    }

    #[test]
    fn sums_and_means_keep_the_numeric_type() {
        let values = vec![int(1), int(2), int(4)];
        assert_eq!(
            aggregate(AggregateFunction::Sum, false, None, values.clone()),
            Ok(Node::typed("7", XSD_INTEGER))
        );
        let mean = aggregate(AggregateFunction::Avg, false, None, values).unwrap();
        assert_eq!(Num::of(&mean).map(|n| n.to_f64()), Some(7.0 / 3.0));
        assert_eq!(
            aggregate(
                AggregateFunction::Sum,
                false,
                None,
                vec![int(1), Some(Node::typed("0.5", XSD_DECIMAL))]
            ),
            Ok(Node::typed("1.5", XSD_DECIMAL))
        );
        assert_eq!(
            aggregate(AggregateFunction::Sum, false, None, vec![int(1), None]),
            Ok(Node::typed("1", XSD_INTEGER)),
            "an unbound value is passed over"
        );
        let text = Some(Node::Literal {
            lexical: "x".to_string(),
            datatype: None,
            language: None,
        });
        assert_eq!(
            aggregate(AggregateFunction::Sum, false, None, vec![int(1), text]),
            Err(Error),
            "a value a sum cannot take is an error"
        );
    }

    #[test]
    fn counts_and_extremes_pass_over_unbound_values() {
        let values = vec![int(3), None, int(3), int(1)];
        assert_eq!(
            aggregate(AggregateFunction::Count, false, None, values.clone()),
            Ok(integer(3))
        );
        assert_eq!(
            aggregate(AggregateFunction::Count, true, None, values.clone()),
            Ok(integer(2))
        );
        assert_eq!(
            aggregate(AggregateFunction::Min, false, None, values.clone()),
            Ok(int(1).unwrap())
        );
        assert_eq!(
            aggregate(AggregateFunction::Max, false, None, values),
            Ok(int(3).unwrap())
        );
        assert_eq!(
            aggregate(AggregateFunction::Max, false, None, Vec::new()),
            Err(Error)
        );
    }

    #[test]
    fn runs_merged_in_order_equal_one_pass() {
        let values: Vec<Option<Node>> = (0..10).map(|n| int(n % 4)).chain([None]).collect();
        for function in [
            AggregateFunction::Count,
            AggregateFunction::Sum,
            AggregateFunction::Avg,
            AggregateFunction::Min,
            AggregateFunction::Max,
            AggregateFunction::Sample,
            AggregateFunction::GroupConcat,
        ] {
            for distinct in [false, true] {
                let whole = aggregate(function, distinct, Some(","), values.clone());
                let mut runs = values.chunks(3).map(|run| {
                    let mut accumulator = Accumulator::new(function, distinct, Some(","));
                    for value in run {
                        accumulator.add(value.clone());
                    }
                    accumulator
                });
                let first = runs.next().unwrap();
                let merged = runs.fold(first, Accumulator::merge).finish();
                assert_eq!(merged, whole, "{function:?} distinct={distinct}");
            }
        }
    }

    #[test]
    fn group_concat_joins_with_its_separator() {
        let plain = |text: &str| {
            Some(Node::Literal {
                lexical: text.to_string(),
                datatype: None,
                language: None,
            })
        };
        assert_eq!(
            aggregate(
                AggregateFunction::GroupConcat,
                false,
                Some(", "),
                vec![plain("a"), plain("b")]
            ),
            Ok(plain("a, b").unwrap())
        );
    }
}
