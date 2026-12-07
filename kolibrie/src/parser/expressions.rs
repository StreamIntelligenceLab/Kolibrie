/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! The SPARQL 1.1 expression grammar, mapped onto the lexical `FilterExpression` and
//! `ArithmeticExpression` trees, plus FILTER and BIND

use super::lexer::{
    sparql_char, sparql_consumed, sparql_error, sparql_failure, sparql_iri, sparql_keyword,
    sparql_numeric_literal, sparql_prefixed_name, sparql_quoted_literal, sparql_skip_ws,
    sparql_strict, sparql_variable, sparql_whole,
};
use super::patterns::parse_group_graph_pattern;
use super::terms::{
    sparql_boolean, sparql_iri_or_prefixed, sparql_lenient_identifier, sparql_nil,
    sparql_quoted_triple,
};
use nom::branch::alt;
use nom::{IResult, Parser};
use shared::condition::ConditionArithmetic;
use shared::query::*;

/// How an expression was written at its top level, where that matters to the AST mapping
pub(super) enum SparqlShape<'a> {
    /// Anything without a more specific shape
    Other,
    /// A function call: a built-in, an IRI function, or a bare name, as written
    Call {
        written: &'a str,
        arguments: Vec<&'a str>,
    },
    /// An aggregate call; `argument` is `None` for `COUNT(*)`
    Aggregate {
        name: &'static str,
        distinct: bool,
        argument: Option<&'a str>,
    },
}

/// One parsed expression: its source text and its forms in the shared AST
pub(super) struct SparqlExpr<'a> {
    pub(super) source: &'a str,
    pub(super) filter: FilterExpression<'a>,
    pub(super) arithmetic: Option<ArithmeticExpression<'a>>,
    pub(super) aggregate: bool,
    pub(super) shape: SparqlShape<'a>,
    /// The expression's full tree
    pub(super) tree: Expression<'a>,
}

impl<'a> SparqlExpr<'a> {
    fn operand(source: &'a str) -> Self {
        Self {
            source,
            filter: FilterExpression::ArithmeticExpr(Box::new(ArithmeticExpression::Operand(
                source,
            ))),
            arithmetic: Some(ArithmeticExpression::Operand(source)),
            aggregate: false,
            shape: SparqlShape::Other,
            tree: if source.starts_with(['?', '$']) {
                Expression::Var(source)
            } else {
                Expression::Term(source)
            },
        }
    }

    fn arithmetic_or_operand(&self) -> ArithmeticExpression<'a> {
        self.arithmetic
            .clone()
            .unwrap_or(ArithmeticExpression::Operand(self.source))
    }

    fn from_arithmetic(
        source: &'a str,
        arithmetic: ArithmeticExpression<'a>,
        aggregate: bool,
        tree: Expression<'a>,
    ) -> Self {
        Self {
            source,
            filter: FilterExpression::ArithmeticExpr(Box::new(arithmetic.clone())),
            arithmetic: Some(arithmetic),
            aggregate,
            shape: SparqlShape::Other,
            tree,
        }
    }
}

/// `Expression`: the full SPARQL 1.1 expression grammar
pub(super) fn sparql_expression(input: &str) -> IResult<&str, SparqlExpr<'_>> {
    let start = sparql_skip_ws(input);
    let (mut remaining, mut expression) = sparql_and_expression(start)?;
    while let Some(after_operator) = sparql_skip_ws(remaining).strip_prefix("||") {
        let (next, right) = sparql_and_expression(after_operator)?;
        expression = SparqlExpr {
            source: sparql_consumed(start, next),
            filter: FilterExpression::Or(Box::new(expression.filter), Box::new(right.filter)),
            arithmetic: None,
            aggregate: expression.aggregate || right.aggregate,
            shape: SparqlShape::Other,
            tree: Expression::Or(Box::new(expression.tree), Box::new(right.tree)),
        };
        remaining = next;
    }
    Ok((remaining, expression))
}

pub(super) fn sparql_and_expression(input: &str) -> IResult<&str, SparqlExpr<'_>> {
    let start = sparql_skip_ws(input);
    let (mut remaining, mut expression) = sparql_relational_expression(start)?;
    while let Some(after_operator) = sparql_skip_ws(remaining).strip_prefix("&&") {
        let (next, right) = sparql_relational_expression(after_operator)?;
        expression = SparqlExpr {
            source: sparql_consumed(start, next),
            filter: FilterExpression::And(Box::new(expression.filter), Box::new(right.filter)),
            arithmetic: None,
            aggregate: expression.aggregate || right.aggregate,
            shape: SparqlShape::Other,
            tree: Expression::And(Box::new(expression.tree), Box::new(right.tree)),
        };
        remaining = next;
    }
    Ok((remaining, expression))
}

pub(super) fn sparql_relational_operator(input: &str) -> IResult<&str, &str> {
    let input = sparql_skip_ws(input);
    for operator in ["!=", ">=", "<=", "=", ">", "<"] {
        if let Some(remaining) = input.strip_prefix(operator) {
            // Longest token wins: `<?a&&?b>` is an IRI, not a comparison
            if operator.starts_with('<') && sparql_iri(input).is_ok() {
                break;
            }
            return Ok((remaining, &input[..operator.len()]));
        }
    }
    sparql_error(input, nom::error::ErrorKind::Tag)
}

/// The operator a relational token names
fn relational_op(operator: &str) -> BinaryOp {
    match operator {
        "=" => BinaryOp::Eq,
        "!=" => BinaryOp::NotEq,
        "<" => BinaryOp::Lt,
        ">" => BinaryOp::Gt,
        "<=" => BinaryOp::Le,
        _ => BinaryOp::Ge,
    }
}

/// `ExpressionList`: `( )` or a parenthesised, comma-separated list
pub(super) fn sparql_expression_list(input: &str) -> IResult<&str, Vec<SparqlExpr<'_>>> {
    if let Ok((remaining, _)) = sparql_nil(input) {
        return Ok((remaining, Vec::new()));
    }
    let (mut input, _) = sparql_char(input, '(')?;
    let mut expressions = Vec::new();
    loop {
        let (remaining, expression) = sparql_expression(input)?;
        expressions.push(expression);
        match sparql_skip_ws(remaining).strip_prefix(',') {
            Some(after_comma) => input = after_comma,
            None => {
                let (remaining, _) = sparql_char(remaining, ')')?;
                return Ok((remaining, expressions));
            }
        }
    }
}

pub(super) fn sparql_relational_expression(input: &str) -> IResult<&str, SparqlExpr<'_>> {
    let start = sparql_skip_ws(input);
    let (remaining, left) = sparql_numeric_expression(start)?;
    if let Ok((after_operator, operator)) = sparql_relational_operator(remaining) {
        let (remaining, right) = sparql_numeric_expression(after_operator)?;
        return Ok((
            remaining,
            SparqlExpr {
                source: sparql_consumed(start, remaining),
                filter: FilterExpression::Comparison(left.source, operator, right.source),
                arithmetic: None,
                aggregate: left.aggregate || right.aggregate,
                shape: SparqlShape::Other,
                tree: Expression::Binary(
                    relational_op(operator),
                    Box::new(left.tree),
                    Box::new(right.tree),
                ),
            },
        ));
    }
    let (after_in, negated) = if let Ok((after_not, _)) = sparql_keyword(remaining, "NOT") {
        match sparql_keyword(after_not, "IN") {
            Ok((after_in, _)) => (Some(after_in), true),
            Err(_) => (None, false),
        }
    } else {
        match sparql_keyword(remaining, "IN") {
            Ok((after_in, _)) => (Some(after_in), false),
            Err(_) => (None, false),
        }
    };
    let Some(after_in) = after_in else {
        return Ok((remaining, left));
    };
    let (remaining, list) = sparql_expression_list(after_in)?;
    let aggregate = left.aggregate || list.iter().any(|member| member.aggregate);
    let filter = FilterExpression::In {
        expression: left.source,
        list: list.iter().map(|member| member.source).collect(),
        negated,
    };
    Ok((
        remaining,
        SparqlExpr {
            source: sparql_consumed(start, remaining),
            filter,
            arithmetic: None,
            aggregate,
            shape: SparqlShape::Other,
            tree: Expression::In {
                value: Box::new(left.tree),
                list: list.into_iter().map(|member| member.tree).collect(),
                negated,
            },
        },
    ))
}

pub(super) fn sparql_numeric_expression(input: &str) -> IResult<&str, SparqlExpr<'_>> {
    let start = sparql_skip_ws(input);
    let (mut remaining, mut expression) = sparql_multiplicative_expression(start)?;
    loop {
        let operator_input = sparql_skip_ws(remaining);
        let Some(operator) = operator_input
            .chars()
            .next()
            .filter(|operator| matches!(operator, '+' | '-'))
        else {
            break;
        };
        let (next, right) = sparql_multiplicative_expression(&operator_input[1..])?;
        let left_arithmetic = Box::new(expression.arithmetic_or_operand());
        let right_arithmetic = Box::new(right.arithmetic_or_operand());
        let (arithmetic, op) = if operator == '+' {
            (
                ArithmeticExpression::Add(left_arithmetic, right_arithmetic),
                BinaryOp::Add,
            )
        } else {
            (
                ArithmeticExpression::Subtract(left_arithmetic, right_arithmetic),
                BinaryOp::Subtract,
            )
        };
        expression = SparqlExpr::from_arithmetic(
            sparql_consumed(start, next),
            arithmetic,
            expression.aggregate || right.aggregate,
            Expression::Binary(op, Box::new(expression.tree), Box::new(right.tree)),
        );
        remaining = next;
    }
    Ok((remaining, expression))
}

pub(super) fn sparql_multiplicative_expression(input: &str) -> IResult<&str, SparqlExpr<'_>> {
    let start = sparql_skip_ws(input);
    let (mut remaining, mut expression) = sparql_unary_expression(start)?;
    loop {
        let operator_input = sparql_skip_ws(remaining);
        let Some(operator) = operator_input
            .chars()
            .next()
            .filter(|operator| matches!(operator, '*' | '/'))
        else {
            break;
        };
        let (next, right) = sparql_unary_expression(&operator_input[1..])?;
        let left_arithmetic = Box::new(expression.arithmetic_or_operand());
        let right_arithmetic = Box::new(right.arithmetic_or_operand());
        let (arithmetic, op) = if operator == '*' {
            (
                ArithmeticExpression::Multiply(left_arithmetic, right_arithmetic),
                BinaryOp::Multiply,
            )
        } else {
            (
                ArithmeticExpression::Divide(left_arithmetic, right_arithmetic),
                BinaryOp::Divide,
            )
        };
        expression = SparqlExpr::from_arithmetic(
            sparql_consumed(start, next),
            arithmetic,
            expression.aggregate || right.aggregate,
            Expression::Binary(op, Box::new(expression.tree), Box::new(right.tree)),
        );
        remaining = next;
    }
    Ok((remaining, expression))
}

pub(super) fn sparql_unary_expression(input: &str) -> IResult<&str, SparqlExpr<'_>> {
    let start = sparql_skip_ws(input);
    if let Some(after_bang) = start.strip_prefix('!') {
        if !after_bang.starts_with('=') {
            let (remaining, inner) = sparql_primary_expression(after_bang)?;
            let source = sparql_consumed(start, remaining);
            return Ok((
                remaining,
                SparqlExpr {
                    source,
                    filter: FilterExpression::Not(Box::new(inner.filter)),
                    arithmetic: Some(ArithmeticExpression::Operand(source)),
                    aggregate: inner.aggregate,
                    shape: SparqlShape::Other,
                    tree: Expression::Not(Box::new(inner.tree)),
                },
            ));
        }
    }
    if let Some(sign) = start
        .chars()
        .next()
        .filter(|sign| matches!(sign, '+' | '-'))
    {
        let after_sign = &start[1..];
        let signed_number = after_sign.starts_with(|next: char| next.is_ascii_digit())
            || (after_sign.starts_with('.')
                && after_sign[1..].starts_with(|next: char| next.is_ascii_digit()));
        if !signed_number {
            let (remaining, inner) = sparql_primary_expression(after_sign)?;
            let source = sparql_consumed(start, remaining);
            let (arithmetic, tree) = if sign == '-' {
                (
                    ArithmeticExpression::Subtract(
                        Box::new(ArithmeticExpression::Operand("0")),
                        Box::new(inner.arithmetic_or_operand()),
                    ),
                    Expression::Negate(Box::new(inner.tree.clone())),
                )
            } else {
                (
                    inner.arithmetic_or_operand(),
                    Expression::Plus(Box::new(inner.tree.clone())),
                )
            };
            return Ok((
                remaining,
                SparqlExpr::from_arithmetic(source, arithmetic, inner.aggregate, tree),
            ));
        }
    }
    sparql_primary_expression(start)
}

/// `( Expression )`, returning the inner expression unchanged
pub(super) fn sparql_bracketted_inner(input: &str) -> IResult<&str, SparqlExpr<'_>> {
    let (input, _) = sparql_char(input, '(')?;
    let (input, expression) = sparql_expression(input)?;
    let (input, _) = sparql_char(input, ')')?;
    Ok((input, expression))
}

pub(super) fn sparql_primary_expression(input: &str) -> IResult<&str, SparqlExpr<'_>> {
    let start = sparql_skip_ws(input);
    if start.starts_with('(') {
        let (remaining, inner) = sparql_bracketted_inner(start)?;
        let source = sparql_consumed(start, remaining);
        return Ok((
            remaining,
            SparqlExpr {
                source,
                filter: inner.filter,
                arithmetic: Some(
                    inner
                        .arithmetic
                        .unwrap_or(ArithmeticExpression::Operand(source)),
                ),
                aggregate: inner.aggregate,
                shape: SparqlShape::Other,
                tree: inner.tree,
            },
        ));
    }
    // A call starts with a name or an IRI, so a variable, string or number skips the ~60
    // keyword attempts
    let may_be_call = !start.starts_with(['?', '$', '"', '\'', '.', '+', '-'])
        && !start.starts_with(|character: char| character.is_ascii_digit());
    if may_be_call {
        match sparql_call_expression(start) {
            Ok(parsed) => return Ok(parsed),
            Err(nom::Err::Error(_)) => {}
            Err(error) => return Err(error),
        }
    }
    alt((
        sparql_variable,
        sparql_quoted_literal,
        sparql_numeric_literal,
        sparql_boolean,
        sparql_iri,
        sparql_prefixed_name,
        sparql_quoted_triple,
    ))
    .parse(start)
    .map(|(remaining, operand)| (remaining, SparqlExpr::operand(operand)))
}

/// Built-in functions taking ordinary expression arguments: `(keyword, fewest, most arguments)`
pub(super) const SPARQL_BUILTINS: &[(&str, usize, usize)] = &[
    ("STR", 1, 1),
    ("LANGMATCHES", 2, 2),
    ("LANG", 1, 1),
    ("DATATYPE", 1, 1),
    ("IRI", 1, 1),
    ("URI", 1, 1),
    ("BNODE", 0, 1),
    ("RAND", 0, 0),
    ("ABS", 1, 1),
    ("CEIL", 1, 1),
    ("FLOOR", 1, 1),
    ("ROUND", 1, 1),
    ("CONCAT", 0, usize::MAX),
    ("STRLEN", 1, 1),
    ("UCASE", 1, 1),
    ("LCASE", 1, 1),
    ("ENCODE_FOR_URI", 1, 1),
    ("CONTAINS", 2, 2),
    ("STRSTARTS", 2, 2),
    ("STRENDS", 2, 2),
    ("STRBEFORE", 2, 2),
    ("STRAFTER", 2, 2),
    ("YEAR", 1, 1),
    ("MONTH", 1, 1),
    ("DAY", 1, 1),
    ("HOURS", 1, 1),
    ("MINUTES", 1, 1),
    ("SECONDS", 1, 1),
    ("TIMEZONE", 1, 1),
    ("TZ", 1, 1),
    ("NOW", 0, 0),
    ("UUID", 0, 0),
    ("STRUUID", 0, 0),
    ("MD5", 1, 1),
    ("SHA1", 1, 1),
    ("SHA256", 1, 1),
    ("SHA384", 1, 1),
    ("SHA512", 1, 1),
    ("COALESCE", 0, usize::MAX),
    ("IF", 3, 3),
    ("STRLANG", 2, 2),
    ("STRDT", 2, 2),
    ("sameTerm", 2, 2),
    ("isIRI", 1, 1),
    ("isURI", 1, 1),
    ("isBLANK", 1, 1),
    ("isLITERAL", 1, 1),
    ("isNUMERIC", 1, 1),
    ("REGEX", 2, 3),
    ("SUBSTR", 2, 3),
    ("REPLACE", 3, 4),
];

/// Kolibrie's RDF-star functions, accepted outside strict mode: `(name, fewest, most arguments)`
pub(super) const SPARQL_STAR_FUNCTIONS: &[(&str, usize, usize)] = &[
    ("isTRIPLE", 1, 1),
    ("TRIPLE", 3, 3),
    ("SUBJECT", 1, 1),
    ("PREDICATE", 1, 1),
    ("OBJECT", 1, 1),
];

pub(super) const SPARQL_AGGREGATES: &[&str] = &[
    "COUNT",
    "SUM",
    "MIN",
    "MAX",
    "AVG",
    "SAMPLE",
    "GROUP_CONCAT",
];

/// Matches one of `names` as a keyword, returning `(remaining, as written, canonical)`
pub(super) fn sparql_match_keyword(
    input: &str,
    names: impl IntoIterator<Item = &'static str>,
) -> Option<(&str, &str, &'static str)> {
    let start = sparql_skip_ws(input);
    names.into_iter().find_map(|name| {
        let head = start.as_bytes().get(..name.len())?;
        if !head.eq_ignore_ascii_case(name.as_bytes()) {
            return None;
        }
        sparql_keyword(start, name)
            .ok()
            .map(|(remaining, written)| (remaining, written, name))
    })
}

/// Arguments in parentheses with an optional leading `DISTINCT` when `allow_distinct`
pub(super) fn sparql_argument_list(
    input: &str,
    allow_distinct: bool,
) -> IResult<&str, (Vec<SparqlExpr<'_>>, bool)> {
    if let Ok((remaining, _)) = sparql_nil(input) {
        return Ok((remaining, (Vec::new(), false)));
    }
    let (input, _) = sparql_char(input, '(')?;
    let (input, distinct) = match sparql_keyword(input, "DISTINCT") {
        Ok((remaining, _)) if allow_distinct => (remaining, true),
        _ => (input, false),
    };
    let mut input = input;
    let mut arguments = Vec::new();
    loop {
        let (remaining, argument) = sparql_expression(input)?;
        arguments.push(argument);
        match sparql_skip_ws(remaining).strip_prefix(',') {
            Some(after_comma) => input = after_comma,
            None => {
                let (remaining, _) = sparql_char(remaining, ')')?;
                return Ok((remaining, (arguments, distinct)));
            }
        }
    }
}

/// How a call names its function
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum CallKind {
    /// A built-in of the grammar
    Builtin,
    /// A function named by an IRI, a prefixed name, or a bare name
    Function {
        /// Whether `DISTINCT` was written before the arguments
        distinct: bool,
    },
}

pub(super) fn sparql_call<'a>(
    start: &'a str,
    remaining: &'a str,
    written: &'a str,
    canonical: &'a str,
    arguments: Vec<SparqlExpr<'a>>,
    kind: CallKind,
) -> SparqlExpr<'a> {
    let source = sparql_consumed(start, remaining);
    let sources: Vec<&str> = arguments.iter().map(|argument| argument.source).collect();
    let distinct = matches!(kind, CallKind::Function { distinct: true });
    let aggregate = distinct || arguments.iter().any(|argument| argument.aggregate);
    let trees: Vec<Expression<'a>> = arguments
        .into_iter()
        .map(|argument| argument.tree)
        .collect();
    SparqlExpr {
        source,
        filter: FilterExpression::FunctionCall(canonical, sources.clone()),
        arithmetic: Some(ArithmeticExpression::Operand(source)),
        aggregate,
        shape: SparqlShape::Call {
            written,
            arguments: sources,
        },
        tree: match kind {
            CallKind::Builtin => Expression::Builtin(canonical, trees),
            CallKind::Function { distinct } => Expression::Function {
                name: canonical,
                arguments: trees,
                distinct,
            },
        },
    }
}

/// A built-in call, an aggregate, `[NOT] EXISTS`, an IRI function call, or a bare-name call
pub(super) fn sparql_call_expression(input: &str) -> IResult<&str, SparqlExpr<'_>> {
    let start = sparql_skip_ws(input);

    let exists = if let Ok((after, _)) = sparql_keyword(start, "EXISTS") {
        Some((after, false))
    } else if let Ok((after_not, _)) = sparql_keyword(start, "NOT") {
        sparql_keyword(after_not, "EXISTS")
            .ok()
            .map(|(after, _)| (after, true))
    } else {
        None
    };
    if let Some((after, negated)) = exists {
        let (remaining, pattern) = parse_group_graph_pattern(after)?;
        let source = sparql_consumed(start, remaining);
        let tree = Expression::Exists {
            pattern: Box::new(pattern.clone()),
            negated,
        };
        let pattern = Box::new(pattern);
        return Ok((
            remaining,
            SparqlExpr {
                source,
                filter: if negated {
                    FilterExpression::NotExists(pattern)
                } else {
                    FilterExpression::Exists(pattern)
                },
                arithmetic: Some(ArithmeticExpression::Operand(source)),
                aggregate: false,
                shape: SparqlShape::Other,
                tree,
            },
        ));
    }

    if let Some((after, _, name)) = sparql_match_keyword(start, SPARQL_AGGREGATES.iter().copied()) {
        return sparql_aggregate_call(start, after, name);
    }

    if let Ok((after, written)) = sparql_keyword(start, "BOUND") {
        let (remaining, _) = sparql_char(after, '(')?;
        let (remaining, variable) = sparql_variable(remaining)?;
        let (remaining, _) = sparql_char(remaining, ')')?;
        let source = sparql_consumed(start, remaining);
        return Ok((
            remaining,
            SparqlExpr {
                source,
                filter: FilterExpression::FunctionCall("BOUND", vec![variable]),
                arithmetic: Some(ArithmeticExpression::Operand(source)),
                aggregate: false,
                shape: SparqlShape::Call {
                    written,
                    arguments: vec![variable],
                },
                tree: Expression::Builtin("BOUND", vec![Expression::Var(variable)]),
            },
        ));
    }

    if let Some((after, written, canonical)) =
        sparql_match_keyword(start, SPARQL_BUILTINS.iter().map(|(name, _, _)| *name))
    {
        let (_, fewest, most) = SPARQL_BUILTINS
            .iter()
            .find(|(name, _, _)| *name == canonical)
            .expect("matched from this table");
        let (fewest, most) = (*fewest, *most);
        let (remaining, (arguments, _)) = sparql_argument_list(after, false)?;
        if arguments.len() < fewest || arguments.len() > most {
            return sparql_failure(after);
        }
        return Ok((
            remaining,
            sparql_call(
                start,
                remaining,
                written,
                canonical,
                arguments,
                CallKind::Builtin,
            ),
        ));
    }

    if let Ok((after_name, name)) = sparql_iri_or_prefixed(start) {
        if sparql_skip_ws(after_name).starts_with('(') {
            let (remaining, (arguments, distinct)) = sparql_argument_list(after_name, true)?;
            return Ok((
                remaining,
                sparql_call(
                    start,
                    remaining,
                    name,
                    name,
                    arguments,
                    CallKind::Function { distinct },
                ),
            ));
        }
        return sparql_error(start, nom::error::ErrorKind::Char);
    }

    if !sparql_strict() {
        if let Ok((after_name, name)) = sparql_lenient_identifier(start) {
            if sparql_skip_ws(after_name).starts_with('(') {
                let canonical = SPARQL_STAR_FUNCTIONS
                    .iter()
                    .find(|(function, _, _)| function.eq_ignore_ascii_case(name))
                    .map_or(name, |(function, _, _)| *function);
                let (remaining, (arguments, _)) = sparql_argument_list(after_name, false)?;
                return Ok((
                    remaining,
                    sparql_call(
                        start,
                        remaining,
                        name,
                        canonical,
                        arguments,
                        CallKind::Function { distinct: false },
                    ),
                ));
            }
        }
    }
    sparql_error(start, nom::error::ErrorKind::Alt)
}

/// The rest of an aggregate call after its keyword
pub(super) fn sparql_aggregate_call<'a>(
    start: &'a str,
    after_keyword: &'a str,
    name: &'static str,
) -> IResult<&'a str, SparqlExpr<'a>> {
    let (input, _) = sparql_char(after_keyword, '(')?;
    let (input, distinct) = match sparql_keyword(input, "DISTINCT") {
        Ok((remaining, _)) => (remaining, true),
        Err(_) => (input, false),
    };
    let (input, argument, argument_tree) = match sparql_skip_ws(input).strip_prefix('*') {
        Some(after_star) if name == "COUNT" => (after_star, None, None),
        _ => {
            let (remaining, argument) = sparql_expression(input)?;
            if argument.aggregate {
                return sparql_failure(argument.source);
            }
            (remaining, Some(argument.source), Some(argument.tree))
        }
    };
    let mut input = input;
    let mut separator_literal = None;
    if name == "GROUP_CONCAT" {
        if let Some(after_semicolon) = sparql_skip_ws(input).strip_prefix(';') {
            let (remaining, _) = sparql_keyword(after_semicolon, "SEPARATOR")?;
            let (remaining, _) = sparql_char(remaining, '=')?;
            let (remaining, separator) = sparql_quoted_literal(remaining)?;
            if separator.ends_with(|last: char| !matches!(last, '"' | '\'')) {
                return sparql_failure(separator);
            }
            separator_literal = Some(separator);
            input = remaining;
        }
    }
    let (remaining, _) = sparql_char(input, ')')?;
    let source = sparql_consumed(start, remaining);
    Ok((
        remaining,
        SparqlExpr {
            source,
            filter: FilterExpression::FunctionCall(name, vec![argument.unwrap_or("*")]),
            arithmetic: Some(ArithmeticExpression::Operand(source)),
            aggregate: true,
            shape: SparqlShape::Aggregate {
                name,
                distinct,
                argument,
            },
            tree: Expression::Aggregate(Box::new(Aggregate {
                function: AggregateFunction::from_keyword(name)
                    .expect("SPARQL_AGGREGATES names set functions"),
                distinct,
                argument: argument_tree,
                separator: separator_literal,
            })),
        },
    ))
}

/// `Constraint`: a bracketted expression, a built-in call, or a function call
pub(super) fn sparql_constraint(input: &str) -> IResult<&str, SparqlExpr<'_>> {
    let start = sparql_skip_ws(input);
    if start.starts_with('(') {
        return sparql_bracketted_inner(start);
    }
    sparql_call_expression(start)
}

pub(super) fn sparql_filter_clause(input: &str) -> IResult<&str, FilterExpression<'_>> {
    let (input, _) = sparql_keyword(input, "FILTER")?;
    let (remaining, constraint) = sparql_constraint(input)?;
    if constraint.aggregate {
        return sparql_failure(constraint.source);
    }
    Ok((remaining, constraint.filter))
}

/// An arithmetic expression, as the rule and RSP-QL parsers use it
pub(crate) fn parse_arithmetic_expression(input: &str) -> IResult<&str, ArithmeticExpression<'_>> {
    sparql_numeric_expression(input)
        .map(|(remaining, expression)| (remaining, expression.arithmetic_or_operand()))
}

/// An operand such as `?a + ?b`, owned for evaluation, or `None` unless the whole text parses
pub(crate) fn parse_arithmetic_operand(expression: &str) -> Option<ConditionArithmetic> {
    let (remaining, expression) = parse_arithmetic_expression(expression).ok()?;
    if !remaining.trim().is_empty() {
        return None;
    }
    Some(ConditionArithmetic::from_parsed(&expression))
}

/// The `BindClause` tuple for a function call over variables and plain literals, as the
/// historical BIND form wrote it
pub(super) fn sparql_bind_tuple<'a>(
    expression: &SparqlExpr<'a>,
    variable: &'a str,
) -> Option<BindClause<'a>> {
    let SparqlShape::Call { written, arguments } = &expression.shape else {
        return None;
    };
    let mut simple = Vec::with_capacity(arguments.len());
    for argument in arguments {
        if sparql_whole(argument, sparql_variable) || sparql_whole(argument, sparql_numeric_literal)
        {
            simple.push(*argument);
        } else if sparql_whole(argument, sparql_quoted_literal) {
            let quoted = (argument.starts_with('"') && argument.ends_with('"'))
                || (argument.starts_with('\'') && argument.ends_with('\''));
            simple.push(if quoted {
                &argument[1..argument.len() - 1]
            } else {
                argument
            });
        } else {
            return None;
        }
    }
    let name = if written.eq_ignore_ascii_case("concat") {
        "CONCAT"
    } else {
        written
    };
    Some((name, simple, variable))
}

/// `BIND ( Expression AS Var )`: the expression and the variable
fn sparql_bind_parts(input: &str) -> IResult<&str, (SparqlExpr<'_>, &str)> {
    let (input, _) = sparql_keyword(input, "BIND")?;
    let (input, _) = sparql_char(input, '(')?;
    let (input, expression) = sparql_expression(input)?;
    if expression.aggregate {
        return sparql_failure(expression.source);
    }
    let (input, _) = sparql_keyword(input, "AS")?;
    let (input, variable) = sparql_variable(input)?;
    let (input, _) = sparql_char(input, ')')?;
    Ok((input, (expression, variable)))
}

/// `BIND ( Expression AS Var )` in a SPARQL group: the expression, which the engine compiles
pub(super) fn sparql_bind_pattern(input: &str) -> IResult<&str, GroupGraphPattern<'_>> {
    let (input, (expression, variable)) = sparql_bind_parts(input)?;
    Ok((
        input,
        GroupGraphPattern::BindExpression {
            expression: expression.source,
            variable,
        },
    ))
}

/// The historical BIND tuple form the rule parser accepts: a function call over variables and
/// plain literals
pub(super) fn sparql_bind_clause(input: &str) -> IResult<&str, BindClause<'_>> {
    let (remaining, (expression, variable)) = sparql_bind_parts(input)?;
    match sparql_bind_tuple(&expression, variable) {
        Some(bind) => Ok((remaining, bind)),
        None => sparql_error(input, nom::error::ErrorKind::Verify),
    }
}

/// The tree of one whole expression, such as the source text a projection, a `GROUP BY` or
/// `ORDER BY` key, or a `BIND` keeps
///
/// # Errors
/// The text that does not read as one expression
pub fn parse_expression(text: &str) -> Result<Expression<'_>, String> {
    match sparql_expression(text) {
        Ok((remaining, expression)) if remaining.trim().is_empty() => Ok(expression.tree),
        Ok((remaining, _)) => Err(format!("unexpected text after the expression: {remaining}")),
        Err(error) => Err(format!("not an expression: {error}")),
    }
}

/// Whether `name` is a SPARQL built-in or one of Kolibrie's RDF-star functions, by the grammar's
/// tables, case-insensitively
pub(crate) fn sparql_builtin_name(name: &str) -> Option<&'static str> {
    if name.eq_ignore_ascii_case("BOUND") {
        return Some("BOUND");
    }
    SPARQL_BUILTINS
        .iter()
        .chain(SPARQL_STAR_FUNCTIONS)
        .find(|(builtin, _, _)| builtin.eq_ignore_ascii_case(name))
        .map(|(builtin, _, _)| *builtin)
}
