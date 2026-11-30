/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! The parsed form of a SPARQL 1.2 RL rule set: rules, data blocks and expressions

use super::{Node, Statement, XSD_BOOLEAN, XSD_DECIMAL, XSD_DOUBLE, XSD_INTEGER};

/// A rule set as written, after prefixes and the base are resolved
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RuleSet {
    /// The rules, in source order
    pub rules: Vec<Rule>,
    /// The triples of every `DATA` block, in source order
    pub data: Vec<Statement>,
    /// The `IMPORTS` IRIs, in source order
    pub imports: Vec<String>,
    /// The prefixes the rule set declares, in source order
    pub prefixes: Vec<(String, String)>,
    /// The base IRI in force at the end of the rule set, which `IRI()` resolves against
    pub base: Option<String>,
}

/// One `RULE { head } WHERE { body }`
#[derive(Debug, Clone, PartialEq)]
pub struct Rule {
    /// The IRI naming the rule, if it has one
    pub name: Option<String>,
    /// The head template's triples
    pub head: Vec<Statement>,
    /// The head's `WINDOW` blocks, a Kolibrie extension for stream reasoning; empty in a rule
    /// set read by [`parse_ruleset`](crate::srl::parse_ruleset)
    pub head_windows: Vec<WindowTemplate>,
    /// Whether the body is `WHERE GROUND`, matched against the base graph only
    pub ground: bool,
    /// The body's elements, in source order
    pub body: Vec<Element>,
}

/// One element of a rule body, a negation or a group pattern
#[derive(Debug, Clone, PartialEq)]
pub enum Element {
    /// A block of triple patterns
    Triples(TriplesBlock),
    /// `FILTER expression`
    Filter(Expr),
    /// `NOT { … }`
    Negation(Negation),
    /// `SET ( ?var := expression )`
    Assign {
        /// The variable assigned, without `?`
        var: String,
        /// The expression assigned to it
        expr: Expr,
    },
    /// `GROUP BY … { … } [ … ]`
    Group(Group),
    /// `WINDOW <name> { … }`, elements read in a window of a stream query, a Kolibrie extension
    Window {
        /// The IRI naming the window
        window: String,
        /// The elements read in it
        elements: Vec<Element>,
    },
}

/// `WINDOW <name> { … }` in a rule head: triples concluded into a window of a stream query
#[derive(Debug, Clone, PartialEq)]
pub struct WindowTemplate {
    /// The IRI naming the window
    pub window: String,
    /// The triples concluded into it
    pub triples: Vec<Statement>,
}

/// A block of triple patterns, written without another element between them
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TriplesBlock {
    /// The triple patterns, with paths, lists and reifiers spelled out as triples
    pub triples: Vec<Statement>,
    /// The blank node labels the block spells, as written
    pub labels: Vec<String>,
}

/// `NOT [GROUND] { … }`
#[derive(Debug, Clone, PartialEq)]
pub struct Negation {
    /// Whether it is `NOT GROUND`, matched against the base graph only
    pub ground: bool,
    /// Its triple blocks and filters
    pub elements: Vec<Element>,
}

/// `GROUP [BY ?k …] { … } [ ?v := AGG(…), … ]`
#[derive(Debug, Clone, PartialEq)]
pub struct Group {
    /// The grouping variables, without `?`
    pub keys: Vec<String>,
    /// The group pattern's triple blocks, filters and assignments
    pub pattern: Vec<Element>,
    /// The aggregation assignments
    pub aggregates: Vec<Aggregate>,
}

/// `?var := FUNCTION([DISTINCT] arg)`
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Aggregate {
    /// The variable assigned, without `?`
    pub var: String,
    /// The set function
    pub function: AggregateFunction,
    /// Whether duplicates are removed first
    pub distinct: bool,
    /// The argument variable, without `?`; absent for `*`
    pub argument: Option<String>,
}

/// A set function SPARQL 1.2 RL allows
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregateFunction {
    /// `COUNT`
    Count,
    /// `MIN`
    Min,
    /// `MAX`
    Max,
    /// `SUM`
    Sum,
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
#[derive(Debug, Clone, PartialEq)]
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
                    && super::super::parser::srl::is_bare_literal(lexical, datatype) =>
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
        }
    }
}

impl std::fmt::Display for AggregateFunction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            AggregateFunction::Count => "COUNT",
            AggregateFunction::Min => "MIN",
            AggregateFunction::Max => "MAX",
            AggregateFunction::Sum => "SUM",
        })
    }
}
