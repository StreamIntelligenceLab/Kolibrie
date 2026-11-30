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

use super::value::{float_lexical, Arith, Decimal, Num};
use crate::numeric::datetime_seconds;
use crate::parser::resolve_iri;
use crate::strings::{rust_replacement, uuid_of, with_regex};
use crate::syntax::srl::{BinaryOp, Expr};
use crate::syntax::{Node, Statement, XSD_BOOLEAN, XSD_INTEGER};
use crate::terms::TermStore;
use shared::terms::Binding;
use std::cmp::Ordering;
use std::collections::HashMap;

const XSD: &str = "http://www.w3.org/2001/XMLSchema#";
const XSD_STRING: &str = "http://www.w3.org/2001/XMLSchema#string";
const XSD_DATE_TIME: &str = "http://www.w3.org/2001/XMLSchema#dateTime";
const RDF_LANG_STRING: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#langString";
const RDF_DIR_LANG_STRING: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#dirLangString";

/// An expression evaluation error, which SPARQL treats as neither true nor false
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Error;

type Value = Result<Node, Error>;

/// What evaluating an expression reads besides the solution: the terms, the base IRI, the
/// run's instant, and the state `BNODE` and `UUID` keep
pub(crate) struct Context<'a> {
    pub(crate) store: &'a TermStore,
    pub(crate) base: Option<&'a str>,
    /// The run's instant as `xsd:dateTime` text
    pub(crate) now: &'a str,
    /// Counts the blank nodes and UUIDs minted, so each is fresh
    pub(crate) fresh: &'a mut usize,
    /// Distinguishes this run's UUIDs from another's
    pub(crate) nonce: &'a str,
    /// The blank node `BNODE(label)` gave each label for the current solution
    pub(crate) bnodes: HashMap<String, Node>,
}

impl Context<'_> {
    fn mint(&mut self) -> usize {
        *self.fresh += 1;
        *self.fresh
    }
}

/// A solution an expression reads its variables from
pub(crate) trait Solution {
    /// The id the variable is bound to, if any
    fn value(&self, name: &str) -> Option<u32>;
}

impl Solution for Binding {
    fn value(&self, name: &str) -> Option<u32> {
        self.get(name).copied()
    }
}

/// Evaluates an expression under a solution
pub(crate) fn evaluate(expr: &Expr, binding: &dyn Solution, cx: &mut Context<'_>) -> Value {
    match expr {
        Expr::Var(name) => binding.value(name).map(|id| cx.store.node(id)).ok_or(Error),
        Expr::Const(node) => Ok(node.clone()),
        Expr::Or(a, b) => {
            let left = evaluate(a, binding, cx).and_then(|v| ebv(&v));
            if left == Ok(true) {
                return Ok(boolean(true));
            }
            let right = evaluate(b, binding, cx).and_then(|v| ebv(&v));
            match (left, right) {
                (_, Ok(true)) => Ok(boolean(true)),
                (Ok(false), Ok(false)) => Ok(boolean(false)),
                _ => Err(Error),
            }
        }
        Expr::And(a, b) => {
            let left = evaluate(a, binding, cx).and_then(|v| ebv(&v));
            if left == Ok(false) {
                return Ok(boolean(false));
            }
            let right = evaluate(b, binding, cx).and_then(|v| ebv(&v));
            match (left, right) {
                (_, Ok(false)) => Ok(boolean(false)),
                (Ok(true), Ok(true)) => Ok(boolean(true)),
                _ => Err(Error),
            }
        }
        Expr::Not(a) => Ok(boolean(!ebv(&evaluate(a, binding, cx)?)?)),
        Expr::Negate(a) => Ok(number(&evaluate(a, binding, cx)?)?.negate().literal()),
        Expr::Plus(a) => Ok(number(&evaluate(a, binding, cx)?)?.literal()),
        Expr::Binary(op, a, b) => {
            let left = evaluate(a, binding, cx)?;
            let right = evaluate(b, binding, cx)?;
            binary(*op, &left, &right)
        }
        Expr::In {
            value,
            list,
            negated,
        } => {
            let value = evaluate(value, binding, cx)?;
            let mut error = false;
            for candidate in list {
                match evaluate(candidate, binding, cx).and_then(|c| equals(&value, &c)) {
                    Ok(true) => return Ok(boolean(!negated)),
                    Ok(false) => {}
                    Err(_) => error = true,
                }
            }
            if error {
                Err(Error)
            } else {
                Ok(boolean(*negated))
            }
        }
        Expr::Builtin(name, arguments) => builtin(name, arguments, binding, cx),
        Expr::Function(iri, arguments) => {
            let [argument] = arguments.as_slice() else {
                return Err(Error);
            };
            cast(iri, &evaluate(argument, binding, cx)?)
        }
        Expr::Triple(s, p, o) => {
            let subject = evaluate(s, binding, cx)?;
            let predicate = evaluate(p, binding, cx)?;
            let object = evaluate(o, binding, cx)?;
            triple(subject, predicate, object)
        }
    }
}

/// The effective boolean value of a term
pub(crate) fn ebv(node: &Node) -> Result<bool, Error> {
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
    Num::of(&Node::typed("0", datatype)).is_some()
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
pub(crate) fn equals(left: &Node, right: &Node) -> Result<bool, Error> {
    if let (Some(a), Some(b)) = (Num::of(left), Num::of(right)) {
        return Ok(a.compare(&b) == Some(Ordering::Equal));
    }
    if let (Some(a), Some(b)) = (string_of(left), string_of(right)) {
        return Ok(
            a.0 == b.0 && a.1.map(str::to_ascii_lowercase) == b.1.map(str::to_ascii_lowercase)
        );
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

/// The order `<` and its relatives compare by
fn order(left: &Node, right: &Node) -> Result<Ordering, Error> {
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
pub(crate) fn sort_order(left: &Node, right: &Node) -> Ordering {
    fn kind(node: &Node) -> u8 {
        match node {
            Node::Blank(_) => 0,
            Node::Iri(_) => 1,
            Node::Formula(_) => 3,
            _ => 2,
        }
    }
    match kind(left).cmp(&kind(right)) {
        Ordering::Equal => order(left, right).unwrap_or_else(|_| left.cmp(right)),
        other => other,
    }
}

fn binary(op: BinaryOp, left: &Node, right: &Node) -> Value {
    let arith = |op: Arith| -> Value {
        Ok(number(left)?
            .apply(op, &number(right)?)
            .ok_or(Error)?
            .literal())
    };
    let compare = |test: fn(Ordering) -> bool| Ok(boolean(test(order(left, right)?)));
    match op {
        BinaryOp::Eq => Ok(boolean(equals(left, right)?)),
        BinaryOp::NotEq => Ok(boolean(!equals(left, right)?)),
        BinaryOp::Lt => compare(|o| o == Ordering::Less),
        BinaryOp::Gt => compare(|o| o == Ordering::Greater),
        BinaryOp::Le => compare(|o| o != Ordering::Greater),
        BinaryOp::Ge => compare(|o| o != Ordering::Less),
        BinaryOp::Add => arith(Arith::Add),
        BinaryOp::Subtract => arith(Arith::Subtract),
        BinaryOp::Multiply => arith(Arith::Multiply),
        BinaryOp::Divide => arith(Arith::Divide),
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
    second.is_none() || first.map(str::to_ascii_lowercase) == second.map(str::to_ascii_lowercase)
}

fn builtin(name: &str, arguments: &[Expr], binding: &dyn Solution, cx: &mut Context<'_>) -> Value {
    // Functional forms read only the arguments they need, so an error elsewhere is no error
    match name {
        "IF" => {
            let condition = ebv(&evaluate(&arguments[0], binding, cx)?)?;
            return evaluate(&arguments[if condition { 1 } else { 2 }], binding, cx);
        }
        "BNODE" if arguments.is_empty() => {
            let n = cx.mint();
            return Ok(Node::Blank(format!("kolibrie-srl-{}-.b{n}", cx.nonce)));
        }
        "NOW" => return Ok(Node::typed(cx.now, XSD_DATE_TIME)),
        "UUID" | "STRUUID" => {
            let n = cx.mint();
            let uuid = uuid_of(&format!("{}:{n}", cx.nonce));
            return Ok(if name == "UUID" {
                Node::Iri(format!("urn:uuid:{uuid}"))
            } else {
                plain(uuid)
            });
        }
        _ => {}
    }
    let values: Vec<Node> = arguments
        .iter()
        .map(|a| evaluate(a, binding, cx))
        .collect::<Result<_, _>>()?;
    let arg = |i: usize| &values[i];
    let text = |i: usize| string_of(&values[i]).ok_or(Error);
    let simple = |i: usize| match string_of(&values[i]) {
        Some((text, None)) => Ok(text),
        _ => Err(Error),
    };
    Ok(match name {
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
        "HASLANG" => match arg(0) {
            Node::Literal { language, .. } => boolean(language.is_some()),
            _ => return Err(Error),
        },
        "HASLANGDIR" => match arg(0) {
            Node::Literal { language, .. } => boolean(
                language
                    .as_deref()
                    .is_some_and(|l| !direction(l).1.is_empty()),
            ),
            _ => return Err(Error),
        },
        "LANGMATCHES" => {
            let (tag, range) = (simple(0)?, simple(1)?);
            let (tag, range) = (tag.to_ascii_lowercase(), range.to_ascii_lowercase());
            boolean(if range == "*" {
                !tag.is_empty()
            } else {
                tag == range || tag.starts_with(&format!("{range}-"))
            })
        }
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
                return Ok(node.clone());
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
        "STRLEN" => Num::Integer(text(0)?.0.chars().count().into()).literal(),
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
        "CONTAINS" | "STRSTARTS" | "STRENDS" | "STRBEFORE" | "STRAFTER" => {
            let ((s, l), (t, m)) = (text(0)?, text(1)?);
            if !compatible(l, m) {
                return Err(Error);
            }
            match name {
                "CONTAINS" => boolean(s.contains(t)),
                "STRSTARTS" => boolean(s.starts_with(t)),
                "STRENDS" => boolean(s.ends_with(t)),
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
        "SAMETERM" => boolean(arg(0) == arg(1)),
        "ISIRI" | "ISURI" => boolean(matches!(arg(0), Node::Iri(_))),
        "ISBLANK" => boolean(matches!(arg(0), Node::Blank(_))),
        "ISLITERAL" => boolean(matches!(arg(0), Node::Literal { .. })),
        "ISNUMERIC" => boolean(Num::of(arg(0)).is_some()),
        "ISTRIPLE" => boolean(matches!(arg(0), Node::Formula(_))),
        "TRIPLE" => return triple(arg(0).clone(), arg(1).clone(), arg(2).clone()),
        "SUBJECT" | "PREDICATE" | "OBJECT" => match arg(0) {
            Node::Formula(statements) if statements.len() == 1 => match name {
                "SUBJECT" => statements[0].subject.clone(),
                "PREDICATE" => statements[0].predicate.clone(),
                _ => statements[0].object.clone(),
            },
            _ => return Err(Error),
        },
        "REGEX" => {
            let ((s, _), pattern) = (text(0)?, simple(1)?);
            let flags = values.get(2).map(|_| simple(2)).transpose()?.unwrap_or("");
            let pattern = regex_pattern(pattern, flags)?;
            boolean(with_regex(&pattern, |re| re.is_match(s)).ok_or(Error)?)
        }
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
    use crate::srl::parse_ruleset;
    use crate::syntax::srl::Element;

    fn eval(expression: &str) -> Value {
        let text = format!(
            "PREFIX xsd: <http://www.w3.org/2001/XMLSchema#> RULE {{}} WHERE {{ SET(?x := {expression}) }}"
        );
        let set = parse_ruleset(&text, Some("http://example/")).expect("parses");
        let Element::Assign { expr, .. } = &set.rules[0].body[0] else {
            panic!("SET");
        };
        let store = TermStore::default();
        let mut fresh = 0;
        let mut cx = Context {
            store: &store,
            base: Some("http://example/"),
            now: "2026-01-01T00:00:00Z",
            fresh: &mut fresh,
            nonce: "test",
            bnodes: HashMap::new(),
        };
        evaluate(expr, &Binding::new(), &mut cx)
    }

    fn lexical(expression: &str) -> String {
        match eval(expression) {
            Ok(Node::Literal { lexical, .. }) => lexical,
            other => panic!("{expression} gave {other:?}"),
        }
    }

    #[test]
    fn arithmetic_and_casts() {
        assert_eq!(lexical("xsd:integer(10 * 1.60934)"), "16");
        assert_eq!(lexical("1+2+3 * (4/5 + FLOOR(13.5))"), "44.4");
        assert!(eval("1/0").is_err());
        assert_eq!(lexical("1.0e0 / 0"), "INF");
    }

    #[test]
    fn errors_follow_three_valued_logic() {
        assert_eq!(lexical("true || 1/0"), "true");
        assert!(eval("false || 1/0").is_err());
        assert_eq!(lexical("false && 1/0"), "false");
        assert!(eval("\"a\" = 1").is_err());
    }

    #[test]
    fn strings_keep_their_language() {
        assert_eq!(eval("UCASE(\"abc\"@en)"), Ok(like("ABC", Some("en"))));
        assert_eq!(lexical("STRLEN(\"日本\")"), "2");
        assert_eq!(lexical("SUBSTR(\"motor\", 2, 3)"), "oto");
        assert_eq!(lexical("REPLACE(\"abab\", \"b\", \"c\")"), "acac");
        assert_eq!(lexical("LANG(\"x\"@en--ltr)"), "en");
        assert_eq!(lexical("LANGDIR(\"x\"@en--ltr)"), "ltr");
    }

    #[test]
    fn iris_resolve_against_the_base() {
        assert_eq!(
            eval("IRI(CONCAT(\"lang/\", \"en\"))"),
            Ok(Node::iri("http://example/lang/en"))
        );
    }
}
