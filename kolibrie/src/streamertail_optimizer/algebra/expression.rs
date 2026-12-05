/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Compiling parsed expressions for the shared evaluator (`shared::expr`)
//!
//! The parser keeps an expression's terms as written. Compiling resolves prefixed names and
//! relative IRIs against the query's prologue, reads literals into typed terms, numbers the
//! `EXISTS` patterns the engine evaluates on the evaluator's behalf, and replaces each aggregate
//! with a variable the grouping step binds, as SPARQL's algebra does (§18.2.4.1).

use shared::expr::ast::number_literal;
use shared::expr::iri::resolve_iri;
use shared::expr::node::XSD_BOOLEAN;
use shared::expr::{Expr, Node, Statement};
use shared::query::{
    Aggregate, ArithmeticExpression, BinaryOp, Expression, FilterExpression, GroupGraphPattern,
};
use std::collections::HashMap;

/// What resolving an expression's terms needs: the declared prefixes and the base IRI
#[derive(Debug, Clone, Copy)]
pub struct Prologue<'p> {
    /// Prefix to namespace IRI
    pub prefixes: &'p HashMap<String, String>,
    /// The base IRI relative references resolve against
    pub base: Option<&'p str>,
}

/// An expression ready for evaluation, with what the engine supplies for it
#[derive(Debug, Clone)]
pub struct CompiledExpression<'a> {
    /// The evaluator's tree
    pub expr: Expr,
    /// The `EXISTS` patterns, by the number [`Expr::Exists`] holds
    pub patterns: Vec<GroupGraphPattern<'a>>,
    /// The aggregates, each replaced in [`Self::expr`] by the variable
    /// [`aggregate_variable`] names for its position here
    pub aggregates: Vec<Aggregate<'a>>,
}

/// The variable standing for the `index`-th aggregate of a query; its name cannot be written in
/// SPARQL, so it never clashes with the query's own
pub fn aggregate_variable(index: usize) -> String {
    format!(" agg{index}")
}

/// Why an expression cannot be compiled
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompileError(pub String);

impl std::fmt::Display for CompileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for CompileError {}

/// Compiles one expression; aggregates are numbered from `first_aggregate`, so the
/// expressions of one query can share one numbering
///
/// # Errors
/// [`CompileError`] for a prefix the prologue does not declare or a term that does not read
pub fn compile<'a>(
    expression: &Expression<'a>,
    prologue: Prologue<'_>,
    first_aggregate: usize,
) -> Result<CompiledExpression<'a>, CompileError> {
    let mut compiler = Compiler {
        prologue,
        patterns: Vec::new(),
        aggregates: Vec::new(),
        first_aggregate,
    };
    let expr = compiler.expr(expression)?;
    Ok(CompiledExpression {
        expr,
        patterns: compiler.patterns,
        aggregates: compiler.aggregates,
    })
}

/// The RDF-star functions Kolibrie accepts by bare name, which the evaluator knows as built-ins
const STAR_BUILTINS: [&str; 5] = ["isTRIPLE", "TRIPLE", "SUBJECT", "PREDICATE", "OBJECT"];

struct Compiler<'p, 'a> {
    prologue: Prologue<'p>,
    patterns: Vec<GroupGraphPattern<'a>>,
    aggregates: Vec<Aggregate<'a>>,
    first_aggregate: usize,
}

impl<'a> Compiler<'_, 'a> {
    fn expr(&mut self, expression: &Expression<'a>) -> Result<Expr, CompileError> {
        let mut boxed = |e: &Expression<'a>| self.expr(e).map(Box::new);
        Ok(match expression {
            Expression::Var(name) => Expr::Var(name[1..].to_string()),
            Expression::Term(term) => Expr::Const(lexical_node(term, self.prologue)?),
            Expression::Or(a, b) => {
                let a = boxed(a)?;
                Expr::Or(a, self.expr(b).map(Box::new)?)
            }
            Expression::And(a, b) => {
                let a = boxed(a)?;
                Expr::And(a, self.expr(b).map(Box::new)?)
            }
            Expression::Not(a) => Expr::Not(boxed(a)?),
            Expression::Negate(a) => Expr::Negate(boxed(a)?),
            Expression::Plus(a) => Expr::Plus(boxed(a)?),
            Expression::Binary(op, a, b) => {
                let a = boxed(a)?;
                Expr::Binary(*op, a, self.expr(b).map(Box::new)?)
            }
            Expression::In {
                value,
                list,
                negated,
            } => Expr::In {
                value: boxed(value)?,
                list: self.list(list)?,
                negated: *negated,
            },
            Expression::Builtin(name, arguments) => {
                Expr::Builtin(name.to_ascii_uppercase(), self.list(arguments)?)
            }
            Expression::Function {
                name, arguments, ..
            } => {
                let arguments = self.list(arguments)?;
                match STAR_BUILTINS.iter().find(|b| b.eq_ignore_ascii_case(name)) {
                    Some(builtin) => Expr::Builtin(builtin.to_ascii_uppercase(), arguments),
                    None => Expr::Function(self.function_name(name)?, arguments),
                }
            }
            Expression::Exists { pattern, negated } => {
                self.patterns.push((**pattern).clone());
                Expr::Exists {
                    pattern: self.patterns.len() - 1,
                    negated: *negated,
                }
            }
            Expression::Aggregate(aggregate) => {
                self.aggregates.push((**aggregate).clone());
                Expr::Var(aggregate_variable(
                    self.first_aggregate + self.aggregates.len() - 1,
                ))
            }
        })
    }

    fn list(&mut self, items: &[Expression<'a>]) -> Result<Vec<Expr>, CompileError> {
        items.iter().map(|item| self.expr(item)).collect()
    }

    /// A function's IRI; a bare name (a host-registered function) stays as written
    fn function_name(&self, name: &str) -> Result<String, CompileError> {
        if name.starts_with('<') || name.contains(':') {
            iri(name, self.prologue)
        } else {
            Ok(name.to_string())
        }
    }
}

/// The tree of a filter held in the older lexical form (`FilterExpression`), which rule bodies,
/// RSP-QL windows and SPARQL groups keep: each leaf is the source text of a whole
/// sub-expression, read again with the same grammar
///
/// # Errors
/// [`CompileError`] for a leaf that does not read as an expression, or a call of an aggregate
pub fn filter_tree<'a>(filter: &FilterExpression<'a>) -> Result<Expression<'a>, CompileError> {
    let leaf = |text: &'a str| -> Result<Expression<'a>, CompileError> {
        crate::parser::parse_expression(text).map_err(CompileError)
    };
    let boxed = |e: Expression<'a>| Box::new(e);
    Ok(match filter {
        FilterExpression::Comparison(left, operator, right) => Expression::Binary(
            comparison(operator)?,
            boxed(leaf(left)?),
            boxed(leaf(right)?),
        ),
        FilterExpression::And(a, b) => {
            Expression::And(boxed(filter_tree(a)?), boxed(filter_tree(b)?))
        }
        FilterExpression::Or(a, b) => {
            Expression::Or(boxed(filter_tree(a)?), boxed(filter_tree(b)?))
        }
        FilterExpression::Not(a) => Expression::Not(boxed(filter_tree(a)?)),
        FilterExpression::ArithmeticExpr(arithmetic) => arithmetic_tree(arithmetic)?,
        FilterExpression::FunctionCall(name, arguments) => {
            let arguments = arguments
                .iter()
                .map(|argument| leaf(argument))
                .collect::<Result<Vec<_>, _>>()?;
            if shared::query::AggregateFunction::from_keyword(name).is_some() {
                return Err(CompileError(format!("the aggregate {name} in a filter")));
            }
            let builtin = !name.starts_with('<') && !name.contains(':');
            match crate::parser::sparql_builtin_name(name).filter(|_| builtin) {
                Some(canonical) => Expression::Builtin(canonical, arguments),
                None => Expression::Function {
                    name,
                    arguments,
                    distinct: false,
                },
            }
        }
        FilterExpression::Exists(pattern) => Expression::Exists {
            pattern: pattern.clone(),
            negated: false,
        },
        FilterExpression::NotExists(pattern) => Expression::Exists {
            pattern: pattern.clone(),
            negated: true,
        },
        FilterExpression::In {
            expression,
            list,
            negated,
        } => Expression::In {
            value: boxed(leaf(expression)?),
            list: list
                .iter()
                .map(|item| leaf(item))
                .collect::<Result<Vec<_>, _>>()?,
            negated: *negated,
        },
    })
}

fn arithmetic_tree<'a>(
    arithmetic: &ArithmeticExpression<'a>,
) -> Result<Expression<'a>, CompileError> {
    let binary = |op, a: &ArithmeticExpression<'a>, b: &ArithmeticExpression<'a>| {
        Ok::<_, CompileError>(Expression::Binary(
            op,
            Box::new(arithmetic_tree(a)?),
            Box::new(arithmetic_tree(b)?),
        ))
    };
    match arithmetic {
        ArithmeticExpression::Operand(text) => {
            crate::parser::parse_expression(text).map_err(CompileError)
        }
        ArithmeticExpression::Add(a, b) => binary(BinaryOp::Add, a, b),
        ArithmeticExpression::Subtract(a, b) => binary(BinaryOp::Subtract, a, b),
        ArithmeticExpression::Multiply(a, b) => binary(BinaryOp::Multiply, a, b),
        ArithmeticExpression::Divide(a, b) => binary(BinaryOp::Divide, a, b),
    }
}

fn comparison(operator: &str) -> Result<BinaryOp, CompileError> {
    Ok(match operator {
        "=" => BinaryOp::Eq,
        "!=" => BinaryOp::NotEq,
        "<" => BinaryOp::Lt,
        ">" => BinaryOp::Gt,
        "<=" => BinaryOp::Le,
        ">=" => BinaryOp::Ge,
        other => return Err(CompileError(format!("`{other}` is not a comparison"))),
    })
}

/// Reads one lexical term of a query into a typed term
///
/// # Errors
/// [`CompileError`] for an undeclared prefix or text that is no term
pub fn lexical_node(term: &str, prologue: Prologue<'_>) -> Result<Node, CompileError> {
    let term = term.trim();
    if let Some(inner) = term.strip_prefix("<<").and_then(|t| t.strip_suffix(">>")) {
        return quoted_triple(inner, prologue);
    }
    if term.starts_with('<') {
        return iri(term, prologue).map(Node::Iri);
    }
    if term.starts_with(['"', '\'']) {
        return literal(term, prologue);
    }
    if let Some(label) = term.strip_prefix("_:") {
        return Ok(Node::Blank(label.to_string()));
    }
    // Keywords are case-insensitive, `true` and `false` among them
    if term.eq_ignore_ascii_case("true") || term.eq_ignore_ascii_case("false") {
        return Ok(Node::typed(term.to_ascii_lowercase(), XSD_BOOLEAN));
    }
    if term.starts_with(|c: char| c.is_ascii_digit() || matches!(c, '+' | '-' | '.')) {
        return Ok(number_literal(term));
    }
    if term == "a" {
        return Ok(Node::iri(shared::expr::node::RDF_TYPE));
    }
    iri(term, prologue).map(Node::Iri)
}

/// An `<iri>` resolved against the base, or a prefixed name expanded
fn iri(term: &str, prologue: Prologue<'_>) -> Result<String, CompileError> {
    if let Some(reference) = term.strip_prefix('<').and_then(|t| t.strip_suffix('>')) {
        let reference = unescape(reference);
        return Ok(match prologue.base {
            Some(base) => resolve_iri(base, &reference),
            None => reference,
        });
    }
    let (prefix, local) = term
        .split_once(':')
        .ok_or_else(|| CompileError(format!("`{term}` is not a term")))?;
    let namespace = prologue
        .prefixes
        .get(prefix)
        .ok_or_else(|| CompileError(format!("the prefix `{prefix}:` is not declared")))?;
    Ok(format!("{namespace}{}", unescape_local(local)))
}

/// `\uXXXX` and `\UXXXXXXXX` read in an IRI
fn unescape(text: &str) -> String {
    if !text.contains('\\') {
        return text.to_string();
    }
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some(escape @ ('u' | 'U')) => {
                let digits: String = chars
                    .by_ref()
                    .take(if escape == 'u' { 4 } else { 8 })
                    .collect();
                match u32::from_str_radix(&digits, 16)
                    .ok()
                    .and_then(char::from_u32)
                {
                    Some(decoded) => out.push(decoded),
                    None => {
                        out.push('\\');
                        out.push(escape);
                        out.push_str(&digits);
                    }
                }
            }
            Some(other) => {
                out.push('\\');
                out.push(other);
            }
            None => out.push('\\'),
        }
    }
    out
}

/// A prefixed name's local part with its `\`-escaped characters read
fn unescape_local(local: &str) -> String {
    let mut out = String::with_capacity(local.len());
    let mut chars = local.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            if let Some(escaped) = chars.next() {
                out.push(escaped);
            }
        } else {
            out.push(c);
        }
    }
    out
}

/// A quoted literal with any language tag or datatype
fn literal(term: &str, prologue: Prologue<'_>) -> Result<Node, CompileError> {
    let bad = || CompileError(format!("`{term}` is not a literal"));
    let quote = term.chars().next().ok_or_else(bad)?;
    let long: String = std::iter::repeat_n(quote, 3).collect();
    let delimiter = if term.starts_with(&long) && term.len() >= 6 {
        long.as_str()
    } else {
        &term[..1]
    };
    let body = &term[delimiter.len()..];
    let mut lexical = String::new();
    let mut chars = body.char_indices();
    let mut rest = None;
    while let Some((offset, c)) = chars.next() {
        if body[offset..].starts_with(delimiter) {
            rest = Some(&body[offset + delimiter.len()..]);
            break;
        }
        if c != '\\' {
            lexical.push(c);
            continue;
        }
        let (_, escaped) = chars.next().ok_or_else(bad)?;
        match escaped {
            't' => lexical.push('\t'),
            'n' => lexical.push('\n'),
            'r' => lexical.push('\r'),
            'b' => lexical.push('\u{0008}'),
            'f' => lexical.push('\u{000c}'),
            'u' | 'U' => {
                let count = if escaped == 'u' { 4 } else { 8 };
                let digits: String = chars.by_ref().take(count).map(|(_, d)| d).collect();
                let decoded = u32::from_str_radix(&digits, 16)
                    .ok()
                    .and_then(char::from_u32)
                    .ok_or_else(bad)?;
                lexical.push(decoded);
            }
            other => lexical.push(other),
        }
    }
    let rest = rest.ok_or_else(bad)?.trim();
    if rest.is_empty() {
        return Ok(Node::Literal {
            lexical,
            datatype: None,
            language: None,
        });
    }
    if let Some(tag) = rest.strip_prefix('@') {
        return Ok(Node::Literal {
            lexical,
            datatype: None,
            language: Some(tag.to_ascii_lowercase()),
        });
    }
    if let Some(datatype) = rest.strip_prefix("^^") {
        let datatype = iri(datatype.trim(), prologue)?;
        if datatype == shared::expr::node::XSD_STRING {
            return Ok(Node::Literal {
                lexical,
                datatype: None,
                language: None,
            });
        }
        return Ok(Node::Literal {
            lexical,
            datatype: Some(datatype),
            language: None,
        });
    }
    Err(bad())
}

/// `<< s p o >>`: a quoted triple, its three terms separated by whitespace outside quotes and
/// nested `<< >>`
fn quoted_triple(inner: &str, prologue: Prologue<'_>) -> Result<Node, CompileError> {
    let parts = split_terms(inner);
    let [s, p, o] = parts.as_slice() else {
        return Err(CompileError(format!(
            "`<<{inner}>>` is not a quoted triple"
        )));
    };
    Ok(Node::Formula(vec![Statement::new(
        lexical_node(s, prologue)?,
        lexical_node(p, prologue)?,
        lexical_node(o, prologue)?,
    )]))
}

/// The whitespace-separated terms of a quoted triple's body
fn split_terms(text: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut depth = 0usize;
    let mut quote: Option<char> = None;
    let mut escaped = false;
    let mut start: Option<usize> = None;
    let bytes = text.as_bytes();
    for (offset, c) in text.char_indices() {
        if let Some(q) = quote {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == q {
                quote = None;
            }
            continue;
        }
        match c {
            '"' | '\'' => {
                quote = Some(c);
                start.get_or_insert(offset);
            }
            '<' if bytes.get(offset + 1) == Some(&b'<') => {
                depth += 1;
                start.get_or_insert(offset);
            }
            '>' if depth > 0 && offset > 0 && bytes[offset - 1] == b'>' => depth -= 1,
            c if c.is_whitespace() && depth == 0 => {
                if let Some(begin) = start.take() {
                    parts.push(&text[begin..offset]);
                }
            }
            _ => {
                start.get_or_insert(offset);
            }
        }
    }
    if let Some(begin) = start {
        parts.push(&text[begin..]);
    }
    parts
}

#[cfg(test)]
mod tests {
    use super::*;
    use shared::expr::node::{XSD_DECIMAL, XSD_INTEGER};
    use shared::query::AggregateFunction;

    fn prologue(prefixes: &HashMap<String, String>) -> Prologue<'_> {
        Prologue {
            prefixes,
            base: Some("http://example.org/dir/"),
        }
    }

    #[test]
    fn terms_resolve_against_the_prologue() {
        let prefixes = HashMap::from([("ex".to_string(), "http://ex/".to_string())]);
        let p = prologue(&prefixes);
        assert_eq!(lexical_node("ex:a", p), Ok(Node::iri("http://ex/a")));
        assert_eq!(
            lexical_node("<x>", p),
            Ok(Node::iri("http://example.org/dir/x"))
        );
        assert_eq!(lexical_node("12", p), Ok(Node::typed("12", XSD_INTEGER)));
        assert_eq!(lexical_node("1.5", p), Ok(Node::typed("1.5", XSD_DECIMAL)));
        assert_eq!(
            lexical_node("\"a\\tb\"@EN", p),
            Ok(Node::Literal {
                lexical: "a\tb".to_string(),
                datatype: None,
                language: Some("en".to_string()),
            })
        );
        assert_eq!(
            lexical_node("'''x'''^^ex:t", p),
            Ok(Node::typed("x", "http://ex/t"))
        );
        assert_eq!(
            lexical_node("\"s\"^^<http://www.w3.org/2001/XMLSchema#string>", p),
            Ok(Node::Literal {
                lexical: "s".to_string(),
                datatype: None,
                language: None,
            })
        );
        assert!(lexical_node("nope:a", p).is_err());
        assert_eq!(
            lexical_node("<< ex:a ex:b \"c d\" >>", p),
            Ok(Node::Formula(vec![Statement::new(
                Node::iri("http://ex/a"),
                Node::iri("http://ex/b"),
                Node::Literal {
                    lexical: "c d".to_string(),
                    datatype: None,
                    language: None,
                },
            )]))
        );
    }

    #[test]
    fn aggregates_become_variables_and_exists_patterns_are_numbered() {
        let prefixes = HashMap::new();
        let expression = Expression::And(
            Box::new(Expression::Binary(
                BinaryOp::Gt,
                Box::new(Expression::Aggregate(Box::new(Aggregate {
                    function: AggregateFunction::Count,
                    distinct: false,
                    argument: None,
                    separator: None,
                }))),
                Box::new(Expression::Term("1")),
            )),
            Box::new(Expression::Exists {
                pattern: Box::new(GroupGraphPattern::Unit),
                negated: true,
            }),
        );
        let compiled = compile(&expression, prologue(&prefixes), 3).unwrap();
        assert_eq!(compiled.aggregates.len(), 1);
        assert_eq!(compiled.patterns, vec![GroupGraphPattern::Unit]);
        assert_eq!(
            compiled.expr.to_string(),
            "((? agg3 > 1) && NOT EXISTS { #0 })"
        );
    }

    fn evaluate(text: &str, solution: &[(&str, Node)]) -> shared::expr::Value {
        let prefixes = HashMap::from([(
            "xsd".to_string(),
            "http://www.w3.org/2001/XMLSchema#".to_string(),
        )]);
        let tree = crate::parser::parse_expression(text).expect("parses");
        let compiled = compile(&tree, prologue(&prefixes), 0).expect("compiles");
        let solution: HashMap<String, Node> = solution
            .iter()
            .map(|(name, node)| (name.to_string(), node.clone()))
            .collect();
        let mut fresh = 0;
        let mut cx = shared::expr::Context {
            base: Some("http://example.org/dir/"),
            now: "2026-01-01T00:00:00Z",
            fresh: &mut fresh,
            nonce: "test",
            bnodes: HashMap::new(),
            host: &shared::expr::NoHost,
        };
        shared::expr::evaluate(&compiled.expr, &solution, &mut cx)
    }

    fn integer(value: &str) -> Node {
        Node::typed(value, XSD_INTEGER)
    }

    #[test]
    fn parsed_expressions_evaluate_with_sparql_semantics() {
        let truth = |value: &str| Node::typed(value, XSD_BOOLEAN);
        // Precedence: * before +, comparison before &&, && before ||
        assert_eq!(evaluate("1 + 2 * 3 = 7", &[]), Ok(truth("true")));
        // Typed equality, which the old textual `=` got wrong
        assert_eq!(evaluate("1 = 1.0", &[]), Ok(truth("true")));
        assert_eq!(evaluate("\"1\"^^xsd:integer = 01", &[]), Ok(truth("true")));
        // Unbound variables: BOUND and COALESCE read them, other uses are errors
        assert_eq!(
            evaluate("!BOUND(?y) && COALESCE(?y, ?x) = 5", &[("x", integer("5"))]),
            Ok(truth("true"))
        );
        assert!(evaluate("?y + 1", &[]).is_err());
        // Errors are absorbed by || when the other side is true
        assert_eq!(evaluate("?y > 1 || true", &[]), Ok(truth("true")));
        assert_eq!(evaluate("-?x", &[("x", integer("5"))]), Ok(integer("-5")));
        assert_eq!(
            evaluate("?x IN (1, 2, 5)", &[("x", integer("5"))]),
            Ok(truth("true"))
        );
        assert_eq!(
            evaluate("?x NOT IN (1, 2)", &[("x", integer("5"))]),
            Ok(truth("true"))
        );
        assert_eq!(evaluate("xsd:integer(\"12\") + 1", &[]), Ok(integer("13")));
        assert_eq!(
            evaluate("STR(IRI(\"x\"))", &[]),
            Ok(Node::Literal {
                lexical: "http://example.org/dir/x".to_string(),
                datatype: None,
                language: None,
            })
        );
        assert_eq!(
            evaluate(
                "sameTerm(?x, 5) && isNUMERIC(?x) && !isIRI(?x)",
                &[("x", integer("5"))]
            ),
            Ok(truth("true"))
        );
        assert_eq!(
            evaluate("IF(?x > 3, \"big\", \"small\")", &[("x", integer("5"))]),
            Ok(Node::Literal {
                lexical: "big".to_string(),
                datatype: None,
                language: None,
            })
        );
    }

    #[test]
    fn the_parser_keeps_aggregate_details_and_exists_patterns() {
        let tree = crate::parser::parse_expression("GROUP_CONCAT(DISTINCT ?x; SEPARATOR = \", \")")
            .unwrap();
        assert_eq!(
            tree,
            Expression::Aggregate(Box::new(Aggregate {
                function: AggregateFunction::GroupConcat,
                distinct: true,
                argument: Some(Expression::Var("?x")),
                separator: Some("\", \""),
            }))
        );
        let tree =
            crate::parser::parse_expression("COUNT(*) > 1 && NOT EXISTS { ?s ?p ?o }").unwrap();
        assert!(tree.has_aggregate());
        let prefixes = HashMap::new();
        let compiled = compile(&tree, prologue(&prefixes), 0).unwrap();
        assert_eq!(compiled.aggregates.len(), 1);
        assert_eq!(compiled.patterns.len(), 1);
        assert_eq!(tree.variables(), Vec::<&str>::new());
        let tree = crate::parser::parse_expression("?a + $b * ?a").unwrap();
        assert_eq!(tree.variables(), vec!["?a", "$b"]);
    }
}
