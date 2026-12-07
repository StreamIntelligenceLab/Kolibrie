/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! A fast path for the commonest FILTER: a variable compared with a numeric constant, and
//! `&&`, `||` and `!` over such comparisons
//!
//! It reads the number straight from the dictionary's spelling of the term, with no allocation:
//! an `xsd:integer` (or a type derived from it) that fits in 64 bits, or an `xsd:double` in plain
//! decimal or exponent notation. Any row it cannot decide exactly that way (another datatype, a
//! larger integer, whitespace in the lexical form, a quoted triple) it leaves undecided, and the
//! general evaluator decides it, so the two always agree.

use super::ast::{BinaryOp, Expr};
use super::eval::Error;
use super::node::{Node, XSD};
use super::value::INTEGER_TYPES;
use std::cmp::Ordering;

/// A number as the fast path compares it
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Number {
    Integer(i64),
    Double(f64),
}

impl Number {
    /// SPARQL's numeric order: integers exactly, a double against anything as doubles
    fn compare(self, other: Number) -> Option<Ordering> {
        match (self, other) {
            (Number::Integer(a), Number::Integer(b)) => Some(a.cmp(&b)),
            (a, b) => a.to_f64().partial_cmp(&b.to_f64()),
        }
    }

    fn to_f64(self) -> f64 {
        match self {
            Number::Integer(i) => i as f64,
            Number::Double(d) => d,
        }
    }

    /// The number a lexical form of the XSD type `local` denotes, where the fast path reads it
    fn read(lexical: &str, local: &str) -> Option<Number> {
        if INTEGER_TYPES.contains(&local) {
            let digits = lexical.strip_prefix(['+', '-']).unwrap_or(lexical);
            if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            return lexical.parse().ok().map(Number::Integer);
        }
        if local == "double"
            && !lexical.is_empty()
            && lexical
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'+' | b'-' | b'.' | b'e' | b'E'))
        {
            return lexical.parse().ok().map(Number::Double);
        }
        None
    }

    /// The number a constant denotes, if the fast path reads it
    fn of_node(node: &Node) -> Option<Number> {
        let Node::Literal {
            lexical,
            datatype: Some(datatype),
            language: None,
        } = node
        else {
            return None;
        };
        Number::read(lexical, datatype.strip_prefix(XSD)?)
    }

    /// The number a canonical spelling (`"12"^^<…#integer>`) denotes, if the fast path reads it
    fn of_spelling(spelling: &str) -> Option<Number> {
        let rest = spelling.strip_prefix('"')?;
        let close = rest.find('"')?;
        let local = rest[close + 1..]
            .strip_prefix("^^<")?
            .strip_suffix('>')?
            .strip_prefix(XSD)?;
        Number::read(&rest[..close], local)
    }
}

// Constants are read from plain digits, signs, points and exponents, never `NaN`, so equality
// is reflexive
impl Eq for Number {}

/// A filter the fast path evaluates
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Fast {
    /// `?variable op constant`, or `constant op ?variable` when `flipped`
    Compare {
        op: BinaryOp,
        /// The variable's index in the expression's variable list
        variable: usize,
        constant: Number,
        flipped: bool,
    },
    And(Box<Fast>, Box<Fast>),
    Or(Box<Fast>, Box<Fast>),
    Not(Box<Fast>),
}

/// How one row reads: its variables' ids, and their spellings
pub(crate) trait FastRow {
    /// The id bound to the variable at `index` of the expression's list, `None` when unbound
    fn id(&self, index: usize) -> Option<u32>;
    /// The spelling of an id, `None` when the fast path cannot read it
    fn spelling(&self, id: u32) -> Option<&str>;
}

impl Fast {
    /// The fast form of `expr`, whose variables are `variables`, or `None` if it has none
    pub(crate) fn compile(expr: &Expr, variables: &[String]) -> Option<Fast> {
        match expr {
            Expr::And(a, b) => Some(Fast::And(
                Box::new(Fast::compile(a, variables)?),
                Box::new(Fast::compile(b, variables)?),
            )),
            Expr::Or(a, b) => Some(Fast::Or(
                Box::new(Fast::compile(a, variables)?),
                Box::new(Fast::compile(b, variables)?),
            )),
            Expr::Not(a) => Some(Fast::Not(Box::new(Fast::compile(a, variables)?))),
            Expr::Binary(op, a, b) => {
                if !matches!(
                    op,
                    BinaryOp::Eq
                        | BinaryOp::NotEq
                        | BinaryOp::Lt
                        | BinaryOp::Gt
                        | BinaryOp::Le
                        | BinaryOp::Ge
                ) {
                    return None;
                }
                let (name, constant, flipped) = match (a.as_ref(), b.as_ref()) {
                    (Expr::Var(name), Expr::Const(node)) => (name, node, false),
                    (Expr::Const(node), Expr::Var(name)) => (name, node, true),
                    _ => return None,
                };
                Some(Fast::Compare {
                    op: *op,
                    variable: variables.iter().position(|v| v == name)?,
                    constant: Number::of_node(constant)?,
                    flipped,
                })
            }
            _ => None,
        }
    }

    /// The filter's value for one row: `Some(Ok(_))` or `Some(Err(_))` where the fast path
    /// decides it, `None` where the general evaluator must
    pub(crate) fn evaluate(&self, row: &dyn FastRow) -> Option<Result<bool, Error>> {
        match self {
            Fast::Compare {
                op,
                variable,
                constant,
                flipped,
            } => {
                // An unbound variable is an error, as in the general evaluator
                let Some(id) = row.id(*variable) else {
                    return Some(Err(Error));
                };
                let spelling = row.spelling(id)?;
                let Some(value) = Number::of_spelling(spelling) else {
                    // Ordering a number against a term that is no number is an error; equality
                    // is left to the evaluator, which knows when two terms may still be equal
                    let ordering = !matches!(op, BinaryOp::Eq | BinaryOp::NotEq);
                    return (ordering && never_numeric(spelling)).then_some(Err(Error));
                };
                let order = if *flipped {
                    constant.compare(value)
                } else {
                    value.compare(*constant)
                };
                Some(match (op, order) {
                    (BinaryOp::Eq, order) => Ok(order == Some(Ordering::Equal)),
                    (BinaryOp::NotEq, order) => Ok(order != Some(Ordering::Equal)),
                    // NaN is unordered: an error for `<` and its relatives
                    (_, None) => Err(Error),
                    (BinaryOp::Lt, Some(o)) => Ok(o == Ordering::Less),
                    (BinaryOp::Gt, Some(o)) => Ok(o == Ordering::Greater),
                    (BinaryOp::Le, Some(o)) => Ok(o != Ordering::Greater),
                    (BinaryOp::Ge, Some(o)) => Ok(o != Ordering::Less),
                    _ => unreachable!("compile keeps comparisons only"),
                })
            }
            Fast::And(a, b) => {
                let left = a.evaluate(row);
                if left == Some(Ok(false)) {
                    return left;
                }
                match (left, b.evaluate(row)) {
                    (_, Some(Ok(false))) => Some(Ok(false)),
                    (Some(Ok(true)), Some(Ok(true))) => Some(Ok(true)),
                    (Some(_), Some(_)) => Some(Err(Error)),
                    _ => None,
                }
            }
            Fast::Or(a, b) => {
                let left = a.evaluate(row);
                if left == Some(Ok(true)) {
                    return left;
                }
                match (left, b.evaluate(row)) {
                    (_, Some(Ok(true))) => Some(Ok(true)),
                    (Some(Ok(false)), Some(Ok(false))) => Some(Ok(false)),
                    (Some(_), Some(_)) => Some(Err(Error)),
                    _ => None,
                }
            }
            Fast::Not(a) => a.evaluate(row).map(|value| value.map(|b| !b)),
        }
    }
}

/// Whether a spelling denotes a term that is no number whatever its text: an IRI, a blank node,
/// a simple literal (bare or quoted) or a language-tagged string. A literal of any other datatype
/// may be numeric, and is left to the evaluator
fn never_numeric(spelling: &str) -> bool {
    let Some(rest) = spelling.strip_prefix('"') else {
        return true;
    };
    // Quotes inside the lexical form are escaped, so the last one closes it
    match rest.rfind('"') {
        Some(close) => {
            let suffix = &rest[close + 1..];
            suffix.is_empty() || suffix.starts_with('@')
        }
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_only_what_it_can_read_exactly() {
        let integer = format!("\"42\"^^<{XSD}integer>");
        assert_eq!(Number::of_spelling(&integer), Some(Number::Integer(42)));
        let int = format!("\"-7\"^^<{XSD}int>");
        assert_eq!(Number::of_spelling(&int), Some(Number::Integer(-7)));
        let double = format!("\"1.5e3\"^^<{XSD}double>");
        assert_eq!(Number::of_spelling(&double), Some(Number::Double(1500.0)));
        for undecided in [
            "42".to_string(),
            "\"42\"".to_string(),
            format!("\"1.5\"^^<{XSD}decimal>"),
            format!("\"INF\"^^<{XSD}double>"),
            format!("\" 4\"^^<{XSD}integer>"),
            format!("\"99999999999999999999\"^^<{XSD}integer>"),
            "\"42\"@en".to_string(),
        ] {
            assert_eq!(Number::of_spelling(&undecided), None, "{undecided}");
        }
    }

    struct Row(Vec<Option<String>>);

    impl FastRow for Row {
        fn id(&self, index: usize) -> Option<u32> {
            self.0.get(index)?.as_ref().map(|_| index as u32)
        }
        fn spelling(&self, id: u32) -> Option<&str> {
            self.0.get(id as usize)?.as_deref()
        }
    }

    #[test]
    fn decides_like_sparql() {
        let variables = vec!["v".to_string()];
        let gt = Expr::Binary(
            BinaryOp::Gt,
            Box::new(Expr::Var("v".to_string())),
            Box::new(Expr::Const(Node::typed(
                "10",
                super::super::node::XSD_INTEGER,
            ))),
        );
        let fast = Fast::compile(&gt, &variables).expect("a comparison with a constant");
        let row = |spelling: &str| Row(vec![Some(spelling.to_string())]);
        assert_eq!(
            fast.evaluate(&row(&format!("\"11\"^^<{XSD}integer>"))),
            Some(Ok(true))
        );
        assert_eq!(
            fast.evaluate(&row(&format!("\"9.5e0\"^^<{XSD}double>"))),
            Some(Ok(false))
        );
        assert_eq!(fast.evaluate(&Row(vec![None])), Some(Err(Error)));
        assert_eq!(
            fast.evaluate(&row(&format!("\"1.5\"^^<{XSD}decimal>"))),
            None,
            "left to the evaluator"
        );
        let either = Fast::Or(Box::new(fast.clone()), Box::new(fast));
        assert_eq!(either.evaluate(&Row(vec![None])), Some(Err(Error)));
    }

    /// Where the fast path decides a comparison with a term that is no number, it decides as
    /// the general evaluator does
    #[test]
    fn decides_non_numbers_like_the_evaluator() {
        use super::super::eval::{evaluate, Context, NoHost};
        use std::collections::HashMap;
        let variables = vec!["v".to_string()];
        let ten = || {
            Box::new(Expr::Const(Node::typed(
                "10",
                super::super::node::XSD_INTEGER,
            )))
        };
        let var = || Box::new(Expr::Var("v".to_string()));
        let spellings = [
            "40000",
            "\"40000\"",
            "\"a \\\"quoted\\\" word\"",
            "\"\"",
            "\"chat\"@fr",
            "http://example.org/x",
            "_:b0",
            &format!("\"40000\"^^<{XSD}string>"),
            &format!("\"1.5\"^^<{XSD}decimal>"),
            &format!("\"true\"^^<{XSD}boolean>"),
            &format!("\"40000\"^^<{XSD}integer>"),
        ];
        for op in [
            BinaryOp::Lt,
            BinaryOp::Gt,
            BinaryOp::Le,
            BinaryOp::Ge,
            BinaryOp::Eq,
            BinaryOp::NotEq,
        ] {
            for expr in [
                Expr::Binary(op, var(), ten()),
                Expr::Binary(op, ten(), var()),
            ] {
                let fast = Fast::compile(&expr, &variables).expect("a comparison with a number");
                for spelling in spellings {
                    let Some(decided) = fast.evaluate(&Row(vec![Some(spelling.to_string())]))
                    else {
                        continue;
                    };
                    let solution =
                        HashMap::from([("v".to_string(), Node::from_spelling(spelling))]);
                    let mut fresh = 0;
                    let mut cx = Context {
                        base: None,
                        now: "2026-01-01T00:00:00Z",
                        fresh: &mut fresh,
                        nonce: "test",
                        bnodes: HashMap::new(),
                        host: &NoHost,
                    };
                    let general = evaluate(&expr, &solution, &mut cx)
                        .and_then(|value| super::super::eval::ebv(&value));
                    assert_eq!(decided, general, "{expr} with ?v = {spelling}");
                }
            }
        }
        let lt = Fast::compile(&Expr::Binary(BinaryOp::Lt, var(), ten()), &variables).unwrap();
        for spelling in ["40000", "\"chat\"@fr", "http://example.org/x", "_:b0"] {
            assert_eq!(
                lt.evaluate(&Row(vec![Some(spelling.to_string())])),
                Some(Err(Error))
            );
        }
        let typed_string = format!("\"4\"^^<{XSD}string>");
        assert_eq!(lt.evaluate(&Row(vec![Some(typed_string)])), None);
    }
}
