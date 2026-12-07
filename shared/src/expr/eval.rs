/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Evaluates SPARQL expressions over one solution, with SPARQL's error semantics

use super::ast::{BinaryOp, Expr};
use super::iri::resolve_iri;
use super::node::{
    Node, Statement, RDF_DIR_LANG_STRING, RDF_LANG_STRING, XSD, XSD_BOOLEAN, XSD_DATE_TIME,
    XSD_INTEGER, XSD_STRING,
};
use super::numeric::datetime_seconds;
use super::text::{md5_hex, rust_replacement, sha1_hex, sha2_hex, uuid_of, with_regex};
use super::value::{float_lexical, Arith, Decimal, Num, INTEGER_TYPES};
use std::cmp::Ordering;
use std::collections::HashMap;
use std::rc::Rc;

/// An expression evaluation error, which SPARQL treats as neither true nor false
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Error;

/// What evaluating an expression gives: a term, or an error
pub type Value = Result<Node, Error>;

/// What the evaluator asks of the engine running it: functions named by IRI, and `EXISTS`
pub trait Host: Sync {
    /// Calls the function named `iri` on evaluated arguments; `None` when no such function is
    /// registered, so the call is read as an XSD cast
    fn call(&self, _iri: &str, _arguments: &[Node]) -> Option<Value> {
        None
    }

    /// Whether the graph pattern numbered `pattern` has a solution compatible with `solution`
    ///
    /// # Errors
    /// [`Error`] when the engine evaluates no such pattern
    fn exists(&self, _pattern: usize, _solution: &dyn Solution) -> Result<bool, Error> {
        Err(Error)
    }
}

/// A host with no functions and no patterns
#[derive(Debug, Clone, Copy, Default)]
pub struct NoHost;

impl Host for NoHost {}

/// What evaluating an expression reads besides the solution: the base IRI, the run's instant,
/// the state `BNODE`, `UUID` and `RAND` keep, and the host engine
pub struct Context<'a> {
    /// The base IRI `IRI()` resolves relative references against
    pub base: Option<&'a str>,
    /// The run's instant as `xsd:dateTime` text
    pub now: &'a str,
    /// Counts the blank nodes, UUIDs and random numbers minted, so each is fresh
    pub fresh: &'a mut usize,
    /// Distinguishes this run's blank nodes, UUIDs and random numbers from another's
    pub nonce: &'a str,
    /// The blank node `BNODE(label)` gave each label for the current solution
    pub bnodes: HashMap<String, Node>,
    /// The engine's functions and patterns
    pub host: &'a dyn Host,
}

impl std::fmt::Debug for Context<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Context")
            .field("base", &self.base)
            .field("now", &self.now)
            .field("fresh", &self.fresh)
            .field("nonce", &self.nonce)
            .field("bnodes", &self.bnodes)
            .finish_non_exhaustive()
    }
}

impl Context<'_> {
    fn mint(&mut self) -> usize {
        *self.fresh += 1;
        *self.fresh
    }
}

/// A solution an expression reads its variables from
pub trait Solution {
    /// The term the variable is bound to, if any
    fn term(&self, name: &str) -> Option<Node>;

    /// The term the variable is bound to, lent or shared where the solution holds it, so reading
    /// a variable need not copy its term
    fn operand(&self, name: &str) -> Option<Operand<'_>> {
        self.term(name).map(Operand::Owned)
    }

    /// Whether the variable is bound, without reading its term
    fn is_bound(&self, name: &str) -> bool {
        self.operand(name).is_some()
    }
}

impl Solution for HashMap<String, Node> {
    fn term(&self, name: &str) -> Option<Node> {
        self.get(name).cloned()
    }

    fn operand(&self, name: &str) -> Option<Operand<'_>> {
        self.get(name).map(Operand::Borrowed)
    }

    fn is_bound(&self, name: &str) -> bool {
        self.contains_key(name)
    }
}

/// A term an expression reads: lent by the expression or the solution, shared with a solution's
/// term cache, or computed. Constants and variables are read without copying their terms
#[derive(Debug, Clone)]
pub enum Operand<'a> {
    /// A term held elsewhere for at least as long as the evaluation
    Borrowed(&'a Node),
    /// A term held by a cache that other rows read too
    Shared(Rc<Node>),
    /// A term computed for this evaluation
    Owned(Node),
}

impl Operand<'_> {
    /// The term, copied only where it is held elsewhere
    pub fn into_node(self) -> Node {
        match self {
            Operand::Borrowed(node) => node.clone(),
            Operand::Shared(node) => Rc::try_unwrap(node).unwrap_or_else(|node| (*node).clone()),
            Operand::Owned(node) => node,
        }
    }
}

impl std::ops::Deref for Operand<'_> {
    type Target = Node;

    fn deref(&self) -> &Node {
        match self {
            Operand::Borrowed(node) => node,
            Operand::Shared(node) => node,
            Operand::Owned(node) => node,
        }
    }
}

/// Evaluates an expression under a solution
pub fn evaluate(expr: &Expr, binding: &dyn Solution, cx: &mut Context<'_>) -> Value {
    operand(expr, binding, cx).map(Operand::into_node)
}

/// The effective boolean value of an expression under a solution, as `ebv` of [`evaluate`]'s
/// value, without building the boolean literals that comparisons and tests would return
///
/// # Errors
/// [`Error`] where the expression is an error or its value has no effective boolean value
pub fn truth(expr: &Expr, binding: &dyn Solution, cx: &mut Context<'_>) -> Result<bool, Error> {
    match expr {
        Expr::Or(a, b) => {
            let left = truth(a, binding, cx);
            if left == Ok(true) {
                return Ok(true);
            }
            match (left, truth(b, binding, cx)) {
                (_, Ok(true)) => Ok(true),
                (Ok(false), Ok(false)) => Ok(false),
                _ => Err(Error),
            }
        }
        Expr::And(a, b) => {
            let left = truth(a, binding, cx);
            if left == Ok(false) {
                return Ok(false);
            }
            match (left, truth(b, binding, cx)) {
                (_, Ok(false)) => Ok(false),
                (Ok(true), Ok(true)) => Ok(true),
                _ => Err(Error),
            }
        }
        Expr::Not(a) => Ok(!truth(a, binding, cx)?),
        Expr::Binary(op, a, b) if is_comparison(*op) => {
            let left = operand(a, binding, cx)?;
            let right = operand(b, binding, cx)?;
            compare(*op, &left, &right)
        }
        Expr::In {
            value,
            list,
            negated,
        } => {
            let value = operand(value, binding, cx)?;
            let mut error = false;
            for candidate in list {
                match operand(candidate, binding, cx).and_then(|c| equals(&value, &c)) {
                    Ok(true) => return Ok(!negated),
                    Ok(false) => {}
                    Err(_) => error = true,
                }
            }
            if error {
                Err(Error)
            } else {
                Ok(*negated)
            }
        }
        Expr::Builtin(name, arguments) => match builtin(name, arguments, binding, cx)? {
            Out::Bool(value) => Ok(value),
            Out::Term(term) => ebv(&term),
        },
        Expr::Exists { pattern, negated } => Ok(cx.host.exists(*pattern, binding)? != *negated),
        _ => ebv(&*operand(expr, binding, cx)?),
    }
}

/// The value of an expression, lent where it is a constant or a variable the solution holds
fn operand<'e>(
    expr: &'e Expr,
    binding: &'e dyn Solution,
    cx: &mut Context<'_>,
) -> Result<Operand<'e>, Error> {
    Ok(match expr {
        Expr::Var(name) => binding.operand(name).ok_or(Error)?,
        Expr::Const(node) => Operand::Borrowed(node),
        Expr::Or(..) | Expr::And(..) | Expr::Not(_) | Expr::In { .. } | Expr::Exists { .. } => {
            Operand::Owned(boolean(truth(expr, binding, cx)?))
        }
        Expr::Negate(a) => Operand::Owned(number(&*operand(a, binding, cx)?)?.negate().literal()),
        Expr::Plus(a) => Operand::Owned(number(&*operand(a, binding, cx)?)?.literal()),
        Expr::Binary(op, a, b) => {
            let left = operand(a, binding, cx)?;
            let right = operand(b, binding, cx)?;
            Operand::Owned(binary(*op, &left, &right)?)
        }
        Expr::Builtin(name, arguments) => match builtin(name, arguments, binding, cx)? {
            Out::Bool(value) => Operand::Owned(boolean(value)),
            Out::Term(term) => term,
        },
        Expr::Function(iri, arguments) => {
            let values: Vec<Node> = arguments
                .iter()
                .map(|a| evaluate(a, binding, cx))
                .collect::<Result<_, _>>()?;
            if let Some(result) = cx.host.call(iri, &values) {
                return result.map(Operand::Owned);
            }
            let [argument] = values.as_slice() else {
                return Err(Error);
            };
            Operand::Owned(cast(iri, argument)?)
        }
        Expr::Triple(s, p, o) => {
            let subject = evaluate(s, binding, cx)?;
            let predicate = evaluate(p, binding, cx)?;
            let object = evaluate(o, binding, cx)?;
            Operand::Owned(triple(subject, predicate, object)?)
        }
    })
}

/// What a built-in returns: a truth value, kept apart so a filter reads it without a literal,
/// or a term
enum Out<'e> {
    Bool(bool),
    Term(Operand<'e>),
}

/// The effective boolean value of a term
pub fn ebv(node: &Node) -> Result<bool, Error> {
    if let Some(value) = boolean_value(node) {
        return Ok(value);
    }
    if let Some(num) = Num::of(node) {
        return Ok(!num.is_zero_or_nan());
    }
    match node {
        Node::Literal {
            datatype: Some(datatype),
            ..
        } if datatype == XSD_BOOLEAN => Ok(false),
        Node::Literal {
            datatype: Some(datatype),
            ..
        } if is_numeric_type(datatype) => Ok(false),
        Node::Literal {
            lexical,
            datatype: None,
            language: None,
        } => Ok(!lexical.is_empty()),
        _ => Err(Error),
    }
}

fn is_numeric_type(datatype: &str) -> bool {
    datatype.strip_prefix(XSD).is_some_and(|local| {
        INTEGER_TYPES.contains(&local) || matches!(local, "decimal" | "double" | "float")
    })
}

fn boolean(value: bool) -> Node {
    Node::typed(if value { "true" } else { "false" }, XSD_BOOLEAN)
}

fn boolean_value(node: &Node) -> Option<bool> {
    match node {
        Node::Literal {
            lexical,
            datatype: Some(datatype),
            ..
        } if datatype == XSD_BOOLEAN => match lexical.as_str() {
            "true" | "1" => Some(true),
            "false" | "0" => Some(false),
            _ => None,
        },
        _ => None,
    }
}

fn number(node: &Node) -> Result<Num, Error> {
    Num::of(node).ok_or(Error)
}

fn plain(text: impl Into<String>) -> Node {
    Node::Literal {
        lexical: text.into(),
        datatype: None,
        language: None,
    }
}

/// A string literal's text and language tag (with any direction), or `None` for another term
fn string_of(node: &Node) -> Option<(&str, Option<&str>)> {
    match node {
        Node::Literal {
            lexical,
            datatype: None,
            language,
        } => Some((lexical, language.as_deref())),
        Node::Literal {
            lexical,
            datatype: Some(datatype),
            language: None,
        } if datatype == XSD_STRING => Some((lexical, None)),
        _ => None,
    }
}

/// A string result carrying the language tag of the argument it came from
fn like(text: impl Into<String>, language: Option<&str>) -> Node {
    Node::Literal {
        lexical: text.into(),
        datatype: None,
        language: language.map(str::to_string),
    }
}

fn date_time(node: &Node) -> Option<&str> {
    match node {
        Node::Literal {
            lexical,
            datatype: Some(datatype),
            ..
        } if datatype == XSD_DATE_TIME => Some(lexical),
        _ => None,
    }
}

/// SPARQL `=`: by value for the types it knows, by term otherwise
pub fn equals(left: &Node, right: &Node) -> Result<bool, Error> {
    if let (Some(a), Some(b)) = (small_integer(left), small_integer(right)) {
        return Ok(a == b);
    }
    if let (Some(a), Some(b)) = (Num::of(left), Num::of(right)) {
        return Ok(a.compare(&b) == Some(Ordering::Equal));
    }
    if let (Some(a), Some(b)) = (string_of(left), string_of(right)) {
        return Ok(a.0 == b.0 && same_tag(a.1, b.1));
    }
    if let (Some(a), Some(b)) = (boolean_value(left), boolean_value(right)) {
        return Ok(a == b);
    }
    if let (Some(_), Some(_)) = (date_time(left), date_time(right)) {
        let (a, b) = (datetime_seconds(left), datetime_seconds(right));
        return match (a, b) {
            (Some(a), Some(b)) => Ok(a == b),
            _ => Err(Error),
        };
    }
    if left == right {
        return Ok(true);
    }
    if let (Node::Formula(a), Node::Formula(b)) = (left, right) {
        return match (a.as_slice(), b.as_slice()) {
            ([x], [y]) => Ok(equals(&x.subject, &y.subject)?
                && equals(&x.predicate, &y.predicate)?
                && equals(&x.object, &y.object)?),
            _ => Ok(false),
        };
    }
    match (left, right) {
        (Node::Literal { .. }, Node::Literal { .. }) => Err(Error),
        _ => Ok(false),
    }
}

/// Whether two optional language tags are the same, tags being case-insensitive
fn same_tag(a: Option<&str>, b: Option<&str>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => a.eq_ignore_ascii_case(b),
        _ => false,
    }
}

/// The value of an integer literal that fits in 64 bits, read without the numeric tower, so the
/// most common comparisons allocate nothing; `None` leaves the literal to [`Num::of`], which
/// reads it to the same value where this does
fn small_integer(node: &Node) -> Option<i64> {
    let Node::Literal {
        lexical,
        datatype: Some(datatype),
        ..
    } = node
    else {
        return None;
    };
    if !INTEGER_TYPES.contains(&datatype.strip_prefix(XSD)?) {
        return None;
    }
    lexical.trim().parse().ok()
}

/// The order `<` and its relatives compare by
fn order(left: &Node, right: &Node) -> Result<Ordering, Error> {
    if let (Some(a), Some(b)) = (small_integer(left), small_integer(right)) {
        return Ok(a.cmp(&b));
    }
    if let (Some(a), Some(b)) = (Num::of(left), Num::of(right)) {
        return a.compare(&b).ok_or(Error);
    }
    if let (Some((a, None)), Some((b, None))) = (string_of(left), string_of(right)) {
        return Ok(a.cmp(b));
    }
    if let (Some(a), Some(b)) = (boolean_value(left), boolean_value(right)) {
        return Ok(a.cmp(&b));
    }
    if let (Some(a), Some(b)) = (datetime_seconds(left), datetime_seconds(right)) {
        if date_time(left).is_some() && date_time(right).is_some() {
            return a.partial_cmp(&b).ok_or(Error);
        }
    }
    Err(Error)
}

/// The order `MIN` and `MAX` use: SPARQL's `ORDER BY` order, which never fails
pub fn sort_order(left: &Node, right: &Node) -> Ordering {
    sort_rank(left)
        .cmp(&sort_rank(right))
        .then_with(|| order(left, right).unwrap_or_else(|_| left.cmp(right)))
}

/// Where a term sorts before its value is compared: blank nodes, IRIs, literals, then quoted
/// triples, and among literals numbers, booleans, dates and times, strings, then the rest.
/// Literals of different kinds have no order of their own (§15.1); ranking the kinds keeps the
/// order total, which sorting needs: comparing a number with a string by text would let
/// 9 < 100 < "50x" < 9
fn sort_rank(node: &Node) -> (u8, u8) {
    let kind = match node {
        Node::Blank(_) => 0,
        Node::Iri(_) => 1,
        Node::Formula(_) => 3,
        _ => 2,
    };
    let literal_kind = if Num::of(node).is_some() {
        0
    } else if boolean_value(node).is_some() {
        1
    } else if date_time(node).is_some() {
        2
    } else if matches!(string_of(node), Some((_, None))) {
        3
    } else {
        4
    };
    (kind, literal_kind)
}

/// A term prepared for sorting many times: its rank and, for a number, its value are read once,
/// so comparing two keys orders them as [`sort_order`] does without parsing either again
#[derive(Debug, Clone)]
pub struct SortKey {
    rank: (u8, u8),
    number: Option<Num>,
    node: Node,
}

impl SortKey {
    /// The key of `node`
    pub fn new(node: Node) -> Self {
        Self {
            rank: sort_rank(&node),
            number: Num::of(&node),
            node,
        }
    }

    /// The order of two keys, as [`sort_order`] orders their terms
    pub fn compare(&self, other: &SortKey) -> Ordering {
        self.rank.cmp(&other.rank).then_with(|| {
            let by_value = match (&self.number, &other.number) {
                (Some(a), Some(b)) => a.compare(b),
                _ => order(&self.node, &other.node).ok(),
            };
            by_value.unwrap_or_else(|| self.node.cmp(&other.node))
        })
    }
}

fn is_comparison(op: BinaryOp) -> bool {
    matches!(
        op,
        BinaryOp::Eq | BinaryOp::NotEq | BinaryOp::Lt | BinaryOp::Gt | BinaryOp::Le | BinaryOp::Ge
    )
}

/// A comparison's truth value
fn compare(op: BinaryOp, left: &Node, right: &Node) -> Result<bool, Error> {
    let ordered = |test: fn(Ordering) -> bool| Ok(test(order(left, right)?));
    match op {
        BinaryOp::Eq => equals(left, right),
        BinaryOp::NotEq => Ok(!equals(left, right)?),
        BinaryOp::Lt => ordered(|o| o == Ordering::Less),
        BinaryOp::Gt => ordered(|o| o == Ordering::Greater),
        BinaryOp::Le => ordered(|o| o != Ordering::Greater),
        _ => ordered(|o| o != Ordering::Less),
    }
}

fn binary(op: BinaryOp, left: &Node, right: &Node) -> Value {
    // Integers that fit in 64 bits add, subtract and multiply without the numeric tower, while
    // the result fits too; division gives a decimal, which the tower computes
    if let (Some(a), Some(b)) = (small_integer(left), small_integer(right)) {
        let result = match op {
            BinaryOp::Add => a.checked_add(b),
            BinaryOp::Subtract => a.checked_sub(b),
            BinaryOp::Multiply => a.checked_mul(b),
            _ => None,
        };
        if let Some(result) = result {
            return Ok(Node::typed(result.to_string(), XSD_INTEGER));
        }
    }
    let arith = |op: Arith| -> Value {
        Ok(number(left)?
            .apply(op, &number(right)?)
            .ok_or(Error)?
            .literal())
    };
    match op {
        BinaryOp::Add => arith(Arith::Add),
        BinaryOp::Subtract => arith(Arith::Subtract),
        BinaryOp::Multiply => arith(Arith::Multiply),
        BinaryOp::Divide => arith(Arith::Divide),
        comparison => Ok(boolean(compare(comparison, left, right)?)),
    }
}

fn triple(subject: Node, predicate: Node, object: Node) -> Value {
    if !matches!(subject, Node::Iri(_) | Node::Blank(_)) || !matches!(predicate, Node::Iri(_)) {
        return Err(Error);
    }
    Ok(Node::Formula(vec![Statement::new(
        subject, predicate, object,
    )]))
}

/// Splits a language tag from its base direction
fn direction(language: &str) -> (&str, &str) {
    language.split_once("--").unwrap_or((language, ""))
}

/// Whether the second argument of a string test is compatible with the first
fn compatible(first: Option<&str>, second: Option<&str>) -> bool {
    second.is_none() || same_tag(first, second)
}

fn builtin<'e>(
    name: &str,
    arguments: &'e [Expr],
    binding: &'e dyn Solution,
    cx: &mut Context<'_>,
) -> Result<Out<'e>, Error> {
    let computed = |node: Node| Ok(Out::Term(Operand::Owned(node)));
    // Functional forms read only the arguments they need, so an error elsewhere is no error
    match name {
        "BOUND" => {
            return match arguments {
                [Expr::Var(name)] => Ok(Out::Bool(binding.is_bound(name))),
                _ => Err(Error),
            };
        }
        "COALESCE" => {
            return arguments
                .iter()
                .find_map(|a| operand(a, binding, cx).ok())
                .map(Out::Term)
                .ok_or(Error);
        }
        "RAND" => {
            let n = cx.mint();
            let hex = sha1_hex(format!("{}:rand:{n}", cx.nonce).as_bytes());
            let bits = u64::from_str_radix(&hex[..14], 16).map_err(|_| Error)? >> 3;
            let value = bits as f64 / (1u64 << 53) as f64;
            return computed(Num::Double(value).literal());
        }
        "IF" => {
            let condition = truth(&arguments[0], binding, cx)?;
            return operand(&arguments[if condition { 1 } else { 2 }], binding, cx).map(Out::Term);
        }
        "BNODE" if arguments.is_empty() => {
            let n = cx.mint();
            return computed(Node::Blank(format!("kolibrie-srl-{}-.b{n}", cx.nonce)));
        }
        "NOW" => return computed(Node::typed(cx.now, XSD_DATE_TIME)),
        "UUID" | "STRUUID" => {
            let n = cx.mint();
            let uuid = uuid_of(&format!("{}:{n}", cx.nonce));
            return computed(if name == "UUID" {
                Node::Iri(format!("urn:uuid:{uuid}"))
            } else {
                plain(uuid)
            });
        }
        _ => {}
    }
    let values: Vec<Operand<'e>> = arguments
        .iter()
        .map(|a| operand(a, binding, cx))
        .collect::<Result<_, _>>()?;
    if let Some(result) = test(name, &values) {
        return result.map(Out::Bool);
    }
    let arg = |i: usize| -> &Node { &values[i] };
    let text = |i: usize| string_of(&values[i]).ok_or(Error);
    let simple = |i: usize| match string_of(&values[i]) {
        Some((text, None)) => Ok(text),
        _ => Err(Error),
    };
    computed(match name {
        "STR" => match arg(0) {
            Node::Iri(iri) => plain(iri.clone()),
            Node::Literal { lexical, .. } => plain(lexical.clone()),
            _ => return Err(Error),
        },
        "LANG" => match arg(0) {
            Node::Literal { language, .. } => {
                plain(language.as_deref().map(|l| direction(l).0).unwrap_or(""))
            }
            _ => return Err(Error),
        },
        "LANGDIR" => match arg(0) {
            Node::Literal { language, .. } => {
                plain(language.as_deref().map(|l| direction(l).1).unwrap_or(""))
            }
            _ => return Err(Error),
        },
        "DATATYPE" => match arg(0) {
            Node::Literal {
                datatype: Some(datatype),
                ..
            } => Node::Iri(datatype.clone()),
            Node::Literal {
                language: Some(language),
                ..
            } => Node::iri(if direction(language).1.is_empty() {
                RDF_LANG_STRING
            } else {
                RDF_DIR_LANG_STRING
            }),
            Node::Literal { .. } => Node::iri(XSD_STRING),
            _ => return Err(Error),
        },
        "IRI" | "URI" => match arg(0) {
            Node::Iri(iri) => Node::Iri(iri.clone()),
            _ => {
                let reference = simple(0)?;
                Node::Iri(match cx.base {
                    Some(base) => resolve_iri(base, reference),
                    None => reference.to_string(),
                })
            }
        },
        "BNODE" => {
            let label = simple(0)?.to_string();
            if let Some(node) = cx.bnodes.get(&label) {
                return computed(node.clone());
            }
            let n = cx.mint();
            let node = Node::Blank(format!("kolibrie-srl-{}-.b{n}", cx.nonce));
            cx.bnodes.insert(label, node.clone());
            node
        }
        "ABS" | "CEIL" | "FLOOR" | "ROUND" => number(arg(0))?.rounding(name).literal(),
        "CONCAT" => {
            let parts: Vec<(&str, Option<&str>)> =
                (0..values.len()).map(text).collect::<Result<_, _>>()?;
            let language = parts.first().and_then(|p| p.1);
            let shared = parts.iter().all(|p| p.1 == language);
            like(
                parts.iter().map(|p| p.0).collect::<String>(),
                if shared { language } else { None },
            )
        }
        "STRLEN" => Node::typed(text(0)?.0.chars().count().to_string(), XSD_INTEGER),
        "UCASE" => {
            let (s, l) = text(0)?;
            like(s.to_uppercase(), l)
        }
        "LCASE" => {
            let (s, l) = text(0)?;
            like(s.to_lowercase(), l)
        }
        "SUBSTR" => {
            let (s, l) = text(0)?;
            let start = number(arg(1))?.to_f64();
            let length = match values.get(2) {
                Some(length) => number(length)?.to_f64(),
                None => f64::INFINITY,
            };
            let first = (start + 0.5).floor();
            let end = first + (length + 0.5).floor();
            let kept: String = s
                .chars()
                .enumerate()
                .filter(|(i, _)| {
                    let position = (*i + 1) as f64;
                    position >= first && position < end
                })
                .map(|(_, c)| c)
                .collect();
            like(kept, l)
        }
        "ENCODE_FOR_URI" => {
            let s = text(0)?.0;
            let mut out = String::new();
            for byte in s.bytes() {
                if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
                    out.push(byte as char);
                } else {
                    out.push_str(&format!("%{byte:02X}"));
                }
            }
            plain(out)
        }
        "STRBEFORE" | "STRAFTER" => {
            let ((s, l), (t, m)) = (text(0)?, text(1)?);
            if !compatible(l, m) {
                return Err(Error);
            }
            match name {
                "STRBEFORE" => match s.find(t) {
                    Some(i) => like(&s[..i], if t.is_empty() && i == 0 { None } else { l }),
                    None => plain(""),
                },
                _ => match s.find(t) {
                    Some(i) => like(&s[i + t.len()..], l),
                    None => plain(""),
                },
            }
        }
        "YEAR" | "MONTH" | "DAY" | "HOURS" | "MINUTES" | "SECONDS" | "TIMEZONE" | "TZ" => {
            date_part(name, date_time(arg(0)).ok_or(Error)?)?
        }
        "STRLANG" => {
            let (s, tag) = (simple(0)?, simple(1)?);
            if tag.is_empty() || tag.contains("--") {
                return Err(Error);
            }
            like(s, Some(&tag.to_ascii_lowercase()))
        }
        "STRLANGDIR" => {
            let (s, tag, dir) = (simple(0)?, simple(1)?, simple(2)?);
            if tag.is_empty() || !matches!(dir, "ltr" | "rtl") {
                return Err(Error);
            }
            like(s, Some(&format!("{}--{dir}", tag.to_ascii_lowercase())))
        }
        "STRDT" => {
            let s = simple(0)?;
            let Node::Iri(datatype) = arg(1) else {
                return Err(Error);
            };
            if datatype == XSD_STRING {
                plain(s)
            } else {
                Node::typed(s, datatype)
            }
        }
        "MD5" | "SHA1" | "SHA256" | "SHA384" | "SHA512" => {
            let data = simple(0)?.as_bytes();
            plain(match name {
                "MD5" => md5_hex(data),
                "SHA1" => sha1_hex(data),
                _ => sha2_hex(name[3..].parse().map_err(|_| Error)?, data).ok_or(Error)?,
            })
        }
        "TRIPLE" => triple(arg(0).clone(), arg(1).clone(), arg(2).clone())?,
        "SUBJECT" | "PREDICATE" | "OBJECT" => match arg(0) {
            Node::Formula(statements) if statements.len() == 1 => match name {
                "SUBJECT" => statements[0].subject.clone(),
                "PREDICATE" => statements[0].predicate.clone(),
                _ => statements[0].object.clone(),
            },
            _ => return Err(Error),
        },
        "REPLACE" => {
            let ((s, l), pattern, replacement) = (text(0)?, simple(1)?, simple(2)?);
            let flags = values.get(3).map(|_| simple(3)).transpose()?.unwrap_or("");
            let pattern = regex_pattern(pattern, flags)?;
            let replacement = if flags.contains('q') {
                replacement.replace('$', "$$")
            } else {
                rust_replacement(replacement)
            };
            let replaced = with_regex(&pattern, |re| {
                if re.is_match("") {
                    None
                } else {
                    Some(re.replace_all(s, replacement.as_str()).into_owned())
                }
            })
            .flatten()
            .ok_or(Error)?;
            like(replaced, l)
        }
        _ => return Err(Error),
    })
}

/// The built-ins that return a truth value, on evaluated arguments; `None` for another built-in
fn test(name: &str, values: &[Operand<'_>]) -> Option<Result<bool, Error>> {
    let arg = |i: usize| -> Result<&Node, Error> { values.get(i).map(|v| &**v).ok_or(Error) };
    let text = |i: usize| string_of(arg(i)?).ok_or(Error);
    let simple = |i: usize| match string_of(arg(i)?) {
        Some((text, None)) => Ok(text),
        _ => Err(Error),
    };
    let result = || -> Result<bool, Error> {
        Ok(match name {
            "ISIRI" | "ISURI" => matches!(arg(0)?, Node::Iri(_)),
            "ISBLANK" => matches!(arg(0)?, Node::Blank(_)),
            "ISLITERAL" => matches!(arg(0)?, Node::Literal { .. }),
            "ISNUMERIC" => Num::of(arg(0)?).is_some(),
            "ISTRIPLE" => matches!(arg(0)?, Node::Formula(_)),
            "SAMETERM" => arg(0)? == arg(1)?,
            "HASLANG" => match arg(0)? {
                Node::Literal { language, .. } => language.is_some(),
                _ => return Err(Error),
            },
            "HASLANGDIR" => match arg(0)? {
                Node::Literal { language, .. } => language
                    .as_deref()
                    .is_some_and(|l| !direction(l).1.is_empty()),
                _ => return Err(Error),
            },
            "LANGMATCHES" => {
                let (tag, range) = (simple(0)?.as_bytes(), simple(1)?.as_bytes());
                if range == b"*" {
                    !tag.is_empty()
                } else {
                    tag.eq_ignore_ascii_case(range)
                        || (tag.len() > range.len()
                            && tag[range.len()] == b'-'
                            && tag[..range.len()].eq_ignore_ascii_case(range))
                }
            }
            "CONTAINS" | "STRSTARTS" | "STRENDS" => {
                let ((s, l), (t, m)) = (text(0)?, text(1)?);
                if !compatible(l, m) {
                    return Err(Error);
                }
                match name {
                    "CONTAINS" => s.contains(t),
                    "STRSTARTS" => s.starts_with(t),
                    _ => s.ends_with(t),
                }
            }
            "REGEX" => {
                let ((s, _), pattern) = (text(0)?, simple(1)?);
                let flags = values.get(2).map(|_| simple(2)).transpose()?.unwrap_or("");
                // Without flags the pattern is the regex as written, so no text is built per row
                let written;
                let pattern = if flags.is_empty() {
                    pattern
                } else {
                    written = regex_pattern(pattern, flags)?;
                    written.as_str()
                };
                with_regex(pattern, |re| re.is_match(s)).ok_or(Error)?
            }
            _ => unreachable!("only the tests are evaluated here"),
        })
    };
    matches!(
        name,
        "ISIRI"
            | "ISURI"
            | "ISBLANK"
            | "ISLITERAL"
            | "ISNUMERIC"
            | "ISTRIPLE"
            | "SAMETERM"
            | "HASLANG"
            | "HASLANGDIR"
            | "LANGMATCHES"
            | "CONTAINS"
            | "STRSTARTS"
            | "STRENDS"
            | "REGEX"
    )
    .then(result)
}

/// An XPath pattern with its flags, written for the regex crate
fn regex_pattern(pattern: &str, flags: &str) -> Result<String, Error> {
    let mut inline = String::new();
    let mut quoted = false;
    for flag in flags.chars() {
        match flag {
            'i' | 's' | 'm' | 'x' => inline.push(flag),
            'q' => quoted = true,
            _ => return Err(Error),
        }
    }
    let body = if quoted {
        regex::escape(pattern)
    } else {
        pattern.to_string()
    };
    Ok(if inline.is_empty() {
        body
    } else {
        format!("(?{inline}){body}")
    })
}

/// A part of an `xsd:dateTime` lexical form, `YYYY-MM-DDThh:mm:ss[.s][zone]`
fn date_part(name: &str, lexical: &str) -> Value {
    let negative = lexical.starts_with('-');
    let body = lexical.trim_start_matches('-');
    let (date, time) = body.split_once('T').ok_or(Error)?;
    let mut fields = date.splitn(3, '-');
    let year: i64 = fields.next().ok_or(Error)?.parse().map_err(|_| Error)?;
    let month: i64 = fields.next().ok_or(Error)?.parse().map_err(|_| Error)?;
    let day: i64 = fields.next().ok_or(Error)?.parse().map_err(|_| Error)?;
    let zone_at = time
        .find(['Z', '+'])
        .or_else(|| time.rfind('-'))
        .unwrap_or(time.len());
    let (clock, zone) = time.split_at(zone_at);
    let mut parts = clock.splitn(3, ':');
    let hours: i64 = parts.next().ok_or(Error)?.parse().map_err(|_| Error)?;
    let minutes: i64 = parts.next().ok_or(Error)?.parse().map_err(|_| Error)?;
    let seconds = parts.next().ok_or(Error)?;
    let integer = |v: i64| Num::Integer(v.into()).literal();
    Ok(match name {
        "YEAR" => integer(if negative { -year } else { year }),
        "MONTH" => integer(month),
        "DAY" => integer(day),
        "HOURS" => integer(hours),
        "MINUTES" => integer(minutes),
        "SECONDS" => Num::Decimal(Decimal::parse(seconds).ok_or(Error)?).literal(),
        "TZ" => plain(zone),
        _ => {
            if zone.is_empty() {
                return Err(Error);
            }
            if zone == "Z" {
                return Ok(Node::typed(
                    "PT0S",
                    "http://www.w3.org/2001/XMLSchema#dayTimeDuration",
                ));
            }
            let sign = if zone.starts_with('-') { "-" } else { "" };
            let (h, m) = zone[1..].split_once(':').ok_or(Error)?;
            let (h, m): (i64, i64) = (h.parse().map_err(|_| Error)?, m.parse().map_err(|_| Error)?);
            let text = match (h, m) {
                (0, 0) => "PT0S".to_string(),
                (h, 0) => format!("{sign}PT{h}H"),
                (0, m) => format!("{sign}PT{m}M"),
                (h, m) => format!("{sign}PT{h}H{m}M"),
            };
            Node::typed(text, "http://www.w3.org/2001/XMLSchema#dayTimeDuration")
        }
    })
}

/// A number cast to `xsd:string`, as XPath casts it: an integral decimal without a fraction, a
/// float or double of moderate size through `xsd:decimal`, else in exponent form
fn number_string(number: &Num) -> String {
    let lexical = |node: Node| match node {
        Node::Literal { lexical, .. } => lexical,
        other => other.to_string(),
    };
    let decimal = |d: &Decimal| {
        let text = d.lexical();
        text.strip_suffix(".0").map(str::to_string).unwrap_or(text)
    };
    match number {
        Num::Integer(_) => lexical(number.literal()),
        Num::Decimal(d) => decimal(d),
        Num::Float(_) | Num::Double(_) => {
            let value = number.to_f64().abs();
            if value == 0.0 || (1e-6..1e6).contains(&value) {
                match number.to_decimal() {
                    Some(d) => decimal(&d),
                    None => lexical(number.literal()),
                }
            } else {
                lexical(number.literal())
            }
        }
    }
}

/// A cast to an XSD datatype, `xsd:integer(?x)`
fn cast(iri: &str, value: &Node) -> Value {
    let Some(target) = iri.strip_prefix(XSD) else {
        return Err(Error);
    };
    let Node::Literal { lexical, .. } = value else {
        return match (target, value) {
            ("string", Node::Iri(iri)) => Ok(plain(iri.clone())),
            _ => Err(Error),
        };
    };
    let numeric = Num::of(value);
    let flag = boolean_value(value);
    let source_string = string_of(value).map(|(s, _)| s.trim());
    let is_string = matches!(
        value,
        Node::Literal {
            datatype: None,
            language: None,
            ..
        }
    ) || matches!(value, Node::Literal { datatype: Some(d), .. } if d == XSD_STRING);
    let from_text = |text: &str, datatype: &str| Num::of(&Node::typed(text, datatype));
    Ok(match target {
        "string" => plain(match &numeric {
            Some(n) => number_string(n),
            None => lexical.clone(),
        }),
        "integer" => Num::Integer(match (&numeric, flag) {
            (Some(n), _) => n.to_integer().ok_or(Error)?,
            (None, Some(b)) => u8::from(b).into(),
            _ if is_string => match from_text(source_string.unwrap_or(""), XSD_INTEGER) {
                Some(Num::Integer(i)) => i,
                _ => return Err(Error),
            },
            _ => return Err(Error),
        })
        .literal(),
        "decimal" => Num::Decimal(match (&numeric, flag) {
            (Some(n), _) => n.to_decimal().ok_or(Error)?,
            (None, Some(b)) => Decimal::parse(if b { "1" } else { "0" }).ok_or(Error)?,
            _ if is_string => Decimal::parse(source_string.unwrap_or("")).ok_or(Error)?,
            _ => return Err(Error),
        })
        .literal(),
        "double" | "float" => {
            let v = match (&numeric, flag) {
                (Some(n), _) => n.to_f64(),
                (None, Some(b)) => f64::from(u8::from(b)),
                _ if is_string => float_lexical(source_string.unwrap_or("")).ok_or(Error)?,
                _ => return Err(Error),
            };
            if target == "double" {
                Num::Double(v).literal()
            } else {
                Num::Float(v as f32).literal()
            }
        }
        "boolean" => boolean(match (&numeric, flag) {
            (Some(n), _) => !n.is_zero_or_nan(),
            (None, Some(b)) => b,
            _ if is_string => match source_string.unwrap_or("") {
                "true" | "1" => true,
                "false" | "0" => false,
                _ => return Err(Error),
            },
            _ => return Err(Error),
        }),
        "dateTime" => {
            let text = date_time(value).or(if is_string { source_string } else { None });
            let text = text.ok_or(Error)?;
            let candidate = Node::typed(text, XSD_DATE_TIME);
            datetime_seconds(&candidate).ok_or(Error)?;
            candidate
        }
        _ => return Err(Error),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr::node::XSD_DECIMAL;

    fn call(name: &str, arguments: Vec<Expr>) -> Expr {
        Expr::Builtin(name.to_string(), arguments)
    }

    fn text(value: &str) -> Expr {
        Expr::Const(plain(value))
    }

    fn var(name: &str) -> Expr {
        Expr::Var(name.to_string())
    }

    fn run(expr: &Expr, solution: &HashMap<String, Node>, host: &dyn Host) -> Value {
        let mut fresh = 0;
        let mut cx = Context {
            base: None,
            now: "2026-01-01T00:00:00Z",
            fresh: &mut fresh,
            nonce: "test",
            bnodes: HashMap::new(),
            host,
        };
        evaluate(expr, solution, &mut cx)
    }

    fn eval(expr: &Expr) -> Value {
        let solution = HashMap::from([("x".to_string(), plain("abc"))]);
        run(expr, &solution, &NoHost)
    }

    #[test]
    fn bound_and_coalesce_read_unbound_variables_without_error() {
        assert_eq!(eval(&call("BOUND", vec![var("x")])), Ok(boolean(true)));
        assert_eq!(eval(&call("BOUND", vec![var("y")])), Ok(boolean(false)));
        assert_eq!(
            eval(&call("COALESCE", vec![var("y"), var("x")])),
            Ok(plain("abc"))
        );
        assert_eq!(eval(&call("COALESCE", vec![var("y")])), Err(Error));
    }

    #[test]
    fn digests_are_hex_of_the_string() {
        assert_eq!(
            eval(&call("MD5", vec![text("abc")])),
            Ok(plain("900150983cd24fb0d6963f7d28e17f72"))
        );
        assert_eq!(
            eval(&call("SHA1", vec![text("abc")])),
            Ok(plain("a9993e364706816aba3e25717850c26c9cd0d89d"))
        );
        assert_eq!(
            eval(&call("SHA256", vec![text("abc")])),
            Ok(plain(
                "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
            ))
        );
        // A language-tagged string is not a simple literal
        assert_eq!(
            eval(&call("MD5", vec![Expr::Const(like("abc", Some("en")))])),
            Err(Error)
        );
    }

    #[test]
    fn rand_gives_a_fresh_double_in_the_unit_interval() {
        let mut fresh = 0;
        let mut cx = Context {
            base: None,
            now: "2026-01-01T00:00:00Z",
            fresh: &mut fresh,
            nonce: "test",
            bnodes: HashMap::new(),
            host: &NoHost,
        };
        let solution = HashMap::new();
        let first = evaluate(&call("RAND", vec![]), &solution, &mut cx).unwrap();
        let second = evaluate(&call("RAND", vec![]), &solution, &mut cx).unwrap();
        assert_ne!(first, second);
        let value = Num::of(&first).unwrap().to_f64();
        assert!((0.0..1.0).contains(&value));
    }

    struct Answers;

    impl Host for Answers {
        fn call(&self, iri: &str, arguments: &[Node]) -> Option<Value> {
            (iri == "urn:twice").then(|| match arguments {
                [Node::Literal { lexical, .. }] => Ok(plain(lexical.repeat(2))),
                _ => Err(Error),
            })
        }

        fn exists(&self, pattern: usize, solution: &dyn Solution) -> Result<bool, Error> {
            Ok(pattern == 1 && solution.term("x").is_some())
        }
    }

    #[test]
    fn the_host_answers_functions_and_exists() {
        let solution = HashMap::from([("x".to_string(), plain("ab"))]);
        let twice = Expr::Function("urn:twice".to_string(), vec![var("x")]);
        assert_eq!(run(&twice, &solution, &Answers), Ok(plain("abab")));
        let exists = Expr::Exists {
            pattern: 1,
            negated: false,
        };
        assert_eq!(run(&exists, &solution, &Answers), Ok(boolean(true)));
        let not_exists = Expr::Exists {
            pattern: 1,
            negated: true,
        };
        assert_eq!(run(&not_exists, &solution, &Answers), Ok(boolean(false)));
        // Without a host, EXISTS is an error and an unknown IRI is a failed cast
        assert_eq!(run(&exists, &solution, &NoHost), Err(Error));
        assert_eq!(run(&twice, &solution, &NoHost), Err(Error));
    }

    fn integer(value: &str) -> Expr {
        Expr::Const(Node::typed(value, XSD_INTEGER))
    }

    fn binary_expr(op: BinaryOp, a: Expr, b: Expr) -> Expr {
        Expr::Binary(op, Box::new(a), Box::new(b))
    }

    /// A filter's truth value is the effective boolean value of the expression's value, for
    /// every form `truth` decides without building that value
    #[test]
    fn truth_is_the_effective_boolean_value() {
        let solution = HashMap::from([
            ("s".to_string(), plain("p1@example.org")),
            ("n".to_string(), like("Hallo", Some("de-AT"))),
            ("i".to_string(), Node::iri("http://example.org/x")),
            ("a".to_string(), Node::typed("41", XSD_INTEGER)),
        ]);
        let expressions = vec![
            call("BOUND", vec![var("s")]),
            call("BOUND", vec![var("missing")]),
            call("ISIRI", vec![var("i")]),
            call("ISLITERAL", vec![var("i")]),
            call("ISNUMERIC", vec![var("a")]),
            call("SAMETERM", vec![var("s"), text("p1@example.org")]),
            call("HASLANG", vec![var("n")]),
            call("HASLANG", vec![var("i")]),
            call(
                "LANGMATCHES",
                vec![call("LANG", vec![var("n")]), text("de")],
            ),
            call(
                "LANGMATCHES",
                vec![call("LANG", vec![var("n")]), text("DE-at")],
            ),
            call("LANGMATCHES", vec![call("LANG", vec![var("n")]), text("d")]),
            call("LANGMATCHES", vec![call("LANG", vec![var("n")]), text("*")]),
            call("LANGMATCHES", vec![text(""), text("*")]),
            call("STRSTARTS", vec![var("s"), text("p1")]),
            call("CONTAINS", vec![var("n"), text("all")]),
            call("CONTAINS", vec![var("s"), var("n")]),
            call("STRENDS", vec![var("i"), text("x")]),
            call("REGEX", vec![var("s"), text("^P1"), text("i")]),
            call("REGEX", vec![var("s"), text("^P1")]),
            call("REGEX", vec![var("s"), text("(")]),
            call("STRLEN", vec![var("s")]),
            call(
                "IF",
                vec![call("BOUND", vec![var("a")]), var("a"), text("")],
            ),
            call("COALESCE", vec![var("missing"), integer("0")]),
            binary_expr(BinaryOp::Gt, call("STRLEN", vec![var("s")]), integer("13")),
            binary_expr(
                BinaryOp::Eq,
                var("a"),
                Expr::Const(Node::typed("41.0", XSD_DECIMAL)),
            ),
            binary_expr(BinaryOp::Lt, var("a"), var("s")),
            binary_expr(BinaryOp::NotEq, var("n"), var("s")),
            binary_expr(BinaryOp::Add, var("a"), integer("1")),
            binary_expr(BinaryOp::Subtract, var("a"), integer("41")),
            Expr::Not(Box::new(call("BOUND", vec![var("missing")]))),
            Expr::And(
                Box::new(call("BOUND", vec![var("missing")])),
                Box::new(binary_expr(BinaryOp::Lt, var("a"), var("s"))),
            ),
            Expr::Or(
                Box::new(binary_expr(BinaryOp::Lt, var("a"), var("s"))),
                Box::new(call("ISIRI", vec![var("i")])),
            ),
            Expr::In {
                value: Box::new(var("a")),
                list: vec![var("s"), integer("41")],
                negated: false,
            },
            Expr::In {
                value: Box::new(var("a")),
                list: vec![var("s"), integer("40")],
                negated: true,
            },
        ];
        for expr in &expressions {
            let mut fresh = 0;
            let mut cx = Context {
                base: None,
                now: "2026-01-01T00:00:00Z",
                fresh: &mut fresh,
                nonce: "test",
                bnodes: HashMap::new(),
                host: &NoHost,
            };
            let decided = truth(expr, &solution, &mut cx);
            let value = run(expr, &solution, &NoHost).and_then(|v| ebv(&v));
            assert_eq!(decided, value, "{expr}");
        }
        let lang = call(
            "LANGMATCHES",
            vec![call("LANG", vec![var("n")]), text("DE-at")],
        );
        assert_eq!(run(&lang, &solution, &NoHost), Ok(boolean(true)));
        let prefix = call("LANGMATCHES", vec![call("LANG", vec![var("n")]), text("d")]);
        assert_eq!(run(&prefix, &solution, &NoHost), Ok(boolean(false)));
        let flags = call("REGEX", vec![var("s"), text("^P1"), text("i")]);
        assert_eq!(run(&flags, &solution, &NoHost), Ok(boolean(true)));
        let broken = call("REGEX", vec![var("s"), text("(")]);
        assert_eq!(run(&broken, &solution, &NoHost), Err(Error));
    }

    /// Integers past 64 bits are computed and compared by the numeric tower
    #[test]
    fn integer_arithmetic_past_64_bits() {
        let max = integer("9223372036854775807");
        let sum = binary_expr(BinaryOp::Add, max.clone(), integer("1"));
        assert_eq!(
            eval(&sum),
            Ok(Node::typed("9223372036854775808", XSD_INTEGER))
        );
        let product = binary_expr(BinaryOp::Multiply, max.clone(), integer("-2"));
        assert_eq!(
            eval(&product),
            Ok(Node::typed("-18446744073709551614", XSD_INTEGER))
        );
        let more = binary_expr(BinaryOp::Gt, sum, max.clone());
        assert_eq!(eval(&more), Ok(boolean(true)));
        let small = binary_expr(BinaryOp::Subtract, integer("+5"), integer("7"));
        assert_eq!(eval(&small), Ok(Node::typed("-2", XSD_INTEGER)));
        let quotient = binary_expr(BinaryOp::Divide, integer("7"), integer("2"));
        assert_eq!(eval(&quotient), Ok(Node::typed("3.5", XSD_DECIMAL)));
        let equal = binary_expr(BinaryOp::Eq, integer("007"), integer("7"));
        assert_eq!(eval(&equal), Ok(boolean(true)));
    }
}
