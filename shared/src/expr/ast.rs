/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! The expression tree SPARQL and SPARQL 1.2 RL evaluate

use super::node::{Node, XSD_BOOLEAN, XSD_DECIMAL, XSD_DOUBLE, XSD_INTEGER};

/// The literal a bare SPARQL number reads as: `1` an integer, `1.5` a decimal, `1e0` a double
pub fn number_literal(text: &str) -> Node {
    let datatype = if text.contains(['e', 'E']) {
        XSD_DOUBLE
    } else if text.contains('.') {
        XSD_DECIMAL
    } else {
        XSD_INTEGER
    };
    Node::typed(text, datatype)
}

/// Whether a literal of a numeric or boolean datatype is written back exactly by its bare
/// lexical form, as SPARQL reads `1`, `1.5`, `1e0` and `true`
pub fn is_bare_literal(lexical: &str, datatype: &str) -> bool {
    matches!(lexical, "true" | "false") && datatype == XSD_BOOLEAN
        || number_literal(lexical) == Node::typed(lexical, datatype)
            && lexical.starts_with(|c: char| c.is_ascii_digit() || c == '.' || c == '-' || c == '+')
}

/// A binary operator
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinaryOp {
    /// `=`
    Eq,
    /// `!=`
    NotEq,
    /// `<`
    Lt,
    /// `>`
    Gt,
    /// `<=`
    Le,
    /// `>=`
    Ge,
    /// `+`
    Add,
    /// `-`
    Subtract,
    /// `*`
    Multiply,
    /// `/`
    Divide,
}

/// A SPARQL expression
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Expr {
    /// A variable, without `?`
    Var(String),
    /// An IRI or literal
    Const(Node),
    /// `a || b`
    Or(Box<Expr>, Box<Expr>),
    /// `a && b`
    And(Box<Expr>, Box<Expr>),
    /// `!a`
    Not(Box<Expr>),
    /// `-a`
    Negate(Box<Expr>),
    /// `+a`
    Plus(Box<Expr>),
    /// A comparison or arithmetic operation
    Binary(BinaryOp, Box<Expr>, Box<Expr>),
    /// `a IN (…)`, or `a NOT IN (…)` when negated
    In {
        /// The value tested
        value: Box<Expr>,
        /// The candidates
        list: Vec<Expr>,
        /// Whether it is `NOT IN`
        negated: bool,
    },
    /// A built-in call, by its upper-case name
    Builtin(String, Vec<Expr>),
    /// A call of a function or cast named by an IRI
    Function(String, Vec<Expr>),
    /// `<<( s p o )>>`
    Triple(Box<Expr>, Box<Expr>, Box<Expr>),
    /// `EXISTS { ... }`, or `NOT EXISTS` when negated; the pattern is kept by the engine that
    /// runs the expression, by number (see [`super::eval::Host::exists`])
    Exists {
        /// The engine's number for the graph pattern
        pattern: usize,
        /// Whether it is `NOT EXISTS`
        negated: bool,
    },
}

impl Expr {
    /// This expression with `f` applied to every expression in it, children before parents
    pub fn rewrite(self, f: &mut impl FnMut(Expr) -> Expr) -> Expr {
        let mut inner = |e: Box<Expr>| Box::new(e.rewrite(f));
        let rewritten = match self {
            Expr::Or(a, b) => Expr::Or(inner(a), inner(b)),
            Expr::And(a, b) => Expr::And(inner(a), inner(b)),
            Expr::Not(a) => Expr::Not(inner(a)),
            Expr::Negate(a) => Expr::Negate(inner(a)),
            Expr::Plus(a) => Expr::Plus(inner(a)),
            Expr::Binary(op, a, b) => Expr::Binary(op, inner(a), inner(b)),
            Expr::In {
                value,
                list,
                negated,
            } => Expr::In {
                value: inner(value),
                list: list.into_iter().map(|e| *inner(Box::new(e))).collect(),
                negated,
            },
            Expr::Builtin(name, arguments) => Expr::Builtin(
                name,
                arguments.into_iter().map(|e| *inner(Box::new(e))).collect(),
            ),
            Expr::Function(name, arguments) => Expr::Function(
                name,
                arguments.into_iter().map(|e| *inner(Box::new(e))).collect(),
            ),
            Expr::Triple(s, p, o) => Expr::Triple(inner(s), inner(p), inner(o)),
            leaf @ (Expr::Var(_) | Expr::Const(_) | Expr::Exists { .. }) => leaf,
        };
        f(rewritten)
    }

    /// Calls `visit` on this expression and every expression inside it, parents first
    pub fn visit(&self, visit: &mut impl FnMut(&Expr)) {
        visit(self);
        match self {
            Expr::Var(_) | Expr::Const(_) | Expr::Exists { .. } => {}
            Expr::Or(a, b) | Expr::And(a, b) | Expr::Binary(_, a, b) => {
                a.visit(visit);
                b.visit(visit);
            }
            Expr::Not(a) | Expr::Negate(a) | Expr::Plus(a) => a.visit(visit),
            Expr::In { value, list, .. } => {
                value.visit(visit);
                list.iter().for_each(|item| item.visit(visit));
            }
            Expr::Builtin(_, arguments) | Expr::Function(_, arguments) => {
                arguments.iter().for_each(|argument| argument.visit(visit));
            }
            Expr::Triple(s, p, o) => {
                s.visit(visit);
                p.visit(visit);
                o.visit(visit);
            }
        }
    }

    /// The variables the expression reads, without `?`, in first-seen order; those of an
    /// `EXISTS` pattern are the engine's and are left out
    pub fn variables(&self) -> Vec<String> {
        let mut out: Vec<String> = Vec::new();
        self.visit(&mut |expr| {
            if let Expr::Var(name) = expr {
                if !out.contains(name) {
                    out.push(name.clone());
                }
            }
        });
        out
    }

    /// Whether evaluating the expression can mint a fresh term: `BNODE`, `UUID`, `STRUUID` or
    /// `RAND`
    pub fn makes_fresh(&self) -> bool {
        let mut fresh = false;
        self.visit(&mut |expr| {
            fresh |= matches!(expr, Expr::Builtin(name, _)
                if matches!(name.as_str(), "BNODE" | "UUID" | "STRUUID" | "RAND"));
        });
        fresh
    }

    /// Whether the expression contains `EXISTS` or `NOT EXISTS`
    pub fn has_exists(&self) -> bool {
        let mut found = false;
        self.visit(&mut |expr| found |= matches!(expr, Expr::Exists { .. }));
        found
    }
}

impl std::fmt::Display for BinaryOp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            BinaryOp::Eq => "=",
            BinaryOp::NotEq => "!=",
            BinaryOp::Lt => "<",
            BinaryOp::Gt => ">",
            BinaryOp::Le => "<=",
            BinaryOp::Ge => ">=",
            BinaryOp::Add => "+",
            BinaryOp::Subtract => "-",
            BinaryOp::Multiply => "*",
            BinaryOp::Divide => "/",
        })
    }
}

/// The expression in SPARQL syntax, every operation in brackets
impl std::fmt::Display for Expr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let list = |items: &[Expr]| {
            items
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        };
        match self {
            Expr::Var(name) => write!(f, "?{name}"),
            Expr::Const(node) => match node {
                // Numbers and booleans as SPARQL writes them bare
                Node::Literal {
                    lexical,
                    datatype: Some(datatype),
                    language: None,
                } if [XSD_INTEGER, XSD_DECIMAL, XSD_DOUBLE, XSD_BOOLEAN]
                    .contains(&datatype.as_str())
                    && is_bare_literal(lexical, datatype) =>
                {
                    f.write_str(lexical)
                }
                other => write!(f, "{other}"),
            },
            Expr::Or(a, b) => write!(f, "({a} || {b})"),
            Expr::And(a, b) => write!(f, "({a} && {b})"),
            Expr::Not(a) => write!(f, "!{a}"),
            Expr::Negate(a) => write!(f, "-{a}"),
            Expr::Plus(a) => write!(f, "+{a}"),
            Expr::Binary(op, a, b) => write!(f, "({a} {op} {b})"),
            Expr::In {
                value,
                list: items,
                negated,
            } => {
                let not = if *negated { "NOT " } else { "" };
                write!(f, "({value} {not}IN ({}))", list(items))
            }
            Expr::Builtin(name, arguments) => write!(f, "{name}({})", list(arguments)),
            Expr::Function(iri, arguments) => write!(f, "<{iri}>({})", list(arguments)),
            Expr::Triple(s, p, o) => write!(f, "<<( {s} {p} {o} )>>"),
            Expr::Exists { pattern, negated } => {
                let not = if *negated { "NOT " } else { "" };
                write!(f, "{not}EXISTS {{ #{pattern} }}")
            }
        }
    }
}
