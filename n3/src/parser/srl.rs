/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Parser for SPARQL 1.2 RL rule sets, on the N3 parser's SPARQL reading

use super::{number_literal, Parser, Reading};
use crate::error::N3Error;
use crate::lexer::{tokenize_with, Mode, TokenKind};
use crate::syntax::srl::*;
use crate::syntax::{Document, Node, Statement, RDF_TYPE, XSD_BOOLEAN};
use std::collections::HashMap;

const RDF_FIRST: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#first";
const RDF_REST: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#rest";
const RDF_NIL: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#nil";
const RDF_REIFIES: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#reifies";

/// Parses a SPARQL 1.2 RL rule set, resolving relative IRIs against `base`
///
/// # Errors
/// Returns [`N3Error::Syntax`] for text the SPARQL 1.2 RL grammar does not accept
pub fn parse_ruleset(text: &str, base: Option<&str>) -> Result<RuleSet, N3Error> {
    parse_rules(text, base, false)
}

/// Parses a SPARQL 1.2 RL rule set that may also hold `WINDOW <name> { … }` blocks, in rule
/// bodies and heads, placing what they hold in a window of a stream query: Kolibrie's extension
/// for cross-window stream reasoning
///
/// # Errors
/// As [`parse_ruleset`]
pub fn parse_ruleset_with_windows(text: &str, base: Option<&str>) -> Result<RuleSet, N3Error> {
    parse_rules(text, base, true)
}

fn parse_rules(text: &str, base: Option<&str>, windows: bool) -> Result<RuleSet, N3Error> {
    let tokens = tokenize_with(text, Mode::Sparql)?;
    let reading = Reading {
        sparql: true,
        ..Reading::default()
    };
    let mut parser = Parser::new(tokens, base, reading);
    parser.windows = windows;
    let mut set = RuleSet::default();
    parser.parse_rule_set(&mut set)?;
    set.prefixes = std::mem::take(&mut parser.document.prefixes);
    set.base = parser.base;
    Ok(set)
}

/// Parses Turtle 1.2 as SPARQL 1.2 RL reads data: lists as `rdf:first`/`rdf:rest` triples and
/// `<< s p o >>` as a reifier, with no prefixes predefined
///
/// # Errors
/// Returns [`N3Error::Syntax`] for text that is not Turtle 1.2
pub fn parse_turtle(text: &str, base: Option<&str>) -> Result<Document, N3Error> {
    let tokens = tokenize_with(text, Mode::Sparql)?;
    let reading = Reading {
        sparql: true,
        ..Reading::default()
    };
    let mut parser = Parser::new(tokens, base, reading);
    parser.at_directives = true;
    parser.parse()?;
    Ok(parser.document)
}

/// Whether a literal of a numeric or boolean datatype is written back exactly by its bare
/// lexical form, as SPARQL reads `1`, `1.5`, `1e0` and `true`
pub(crate) fn is_bare_literal(lexical: &str, datatype: &str) -> bool {
    matches!(lexical, "true" | "false") && datatype == XSD_BOOLEAN
        || number_literal(lexical) == Node::typed(lexical, datatype)
            && lexical.starts_with(|c: char| c.is_ascii_digit() || c == '.' || c == '-' || c == '+')
}

/// Whether `tag` is a language tag with an optional base direction, `en`, `en-GB`, `en--ltr`
pub(crate) fn is_lang_dir(tag: &str) -> bool {
    let (language, direction) = match tag.split_once("--") {
        Some((language, direction)) => (language, Some(direction)),
        None => (tag, None),
    };
    if direction.is_some_and(|d| d != "ltr" && d != "rtl") {
        return false;
    }
    let mut parts = language.split('-');
    let primary = parts.next().unwrap_or("");
    !primary.is_empty()
        && primary.chars().all(|c| c.is_ascii_alphabetic())
        && parts.all(|p| !p.is_empty() && p.chars().all(|c| c.is_ascii_alphanumeric()))
}

/// A predicate as SPARQL writes it: one term, or a property path of steps
enum Verb {
    Simple(Node),
    /// Each step's predicate and whether it is traversed backwards
    Path(Vec<(Node, bool)>),
}

/// Where a list of body elements stands, which decides the elements it allows
#[derive(Clone, Copy, PartialEq, Eq)]
enum Context {
    Body,
    Negation,
    Group,
}

/// A built-in's argument count, as `(least, most)`; `None` for most is unbounded
fn builtin_arity(name: &str) -> Option<(usize, Option<usize>)> {
    Some(match name {
        "NOW" | "UUID" | "STRUUID" => (0, Some(0)),
        "BNODE" => (0, Some(1)),
        "CONCAT" => (0, None),
        "STR" | "LANG" | "LANGDIR" | "DATATYPE" | "IRI" | "URI" | "ABS" | "CEIL" | "FLOOR"
        | "ROUND" | "STRLEN" | "UCASE" | "LCASE" | "ENCODE_FOR_URI" | "YEAR" | "MONTH" | "DAY"
        | "HOURS" | "MINUTES" | "SECONDS" | "TIMEZONE" | "TZ" | "ISIRI" | "ISURI" | "ISBLANK"
        | "ISLITERAL" | "ISNUMERIC" | "HASLANG" | "HASLANGDIR" | "ISTRIPLE" | "SUBJECT"
        | "PREDICATE" | "OBJECT" => (1, Some(1)),
        "LANGMATCHES" | "CONTAINS" | "STRSTARTS" | "STRENDS" | "STRBEFORE" | "STRAFTER"
        | "STRLANG" | "STRDT" | "SAMETERM" => (2, Some(2)),
        "SUBSTR" | "REGEX" => (2, Some(3)),
        "REPLACE" => (3, Some(4)),
        "IF" | "STRLANGDIR" | "TRIPLE" => (3, Some(3)),
        _ => return None,
    })
}

fn has_var(node: &Node) -> bool {
    match node {
        Node::Var(_) => true,
        Node::List(items) => items.iter().any(has_var),
        Node::Formula(statements) => statements
            .iter()
            .any(|s| has_var(&s.subject) || has_var(&s.predicate) || has_var(&s.object)),
        _ => false,
    }
}

impl Parser {
    fn is_keyword(&self, word: &str) -> bool {
        super::is_word_ignore_case(self.peek(), word)
    }

    fn next_kind(&self) -> Option<&TokenKind> {
        self.tokens.get(self.pos + 1).map(|t| &t.kind)
    }

    fn error<T>(&self, message: impl Into<String>) -> Result<T, N3Error> {
        Err(N3Error::at(message, self.offset()))
    }

    fn expect_keyword(&mut self, word: &str) -> Result<(), N3Error> {
        if !self.is_keyword(word) {
            return self.error(format!("expected {word}, found {:?}", self.peek()));
        }
        self.advance();
        Ok(())
    }

    fn expect_var(&mut self, what: &str) -> Result<String, N3Error> {
        match self.peek().clone() {
            TokenKind::Var(name) => {
                self.advance();
                Ok(name)
            }
            other => self.error(format!("expected {what}, found {other:?}")),
        }
    }

    fn enter_scope(&mut self) {
        self.formulas += 1;
        self.blank_scopes.push(HashMap::new());
    }

    fn leave_scope(&mut self) {
        self.blank_scopes.pop();
    }

    /// An IRI written as an IRIREF or a prefixed name
    fn parse_iri(&mut self) -> Result<String, N3Error> {
        let offset = self.offset();
        match self.advance() {
            TokenKind::Iri(iri) => Ok(self.resolve(&iri)),
            TokenKind::PName(name) if name.contains(':') => self.expand(&name, offset),
            other => Err(N3Error::at(
                format!("expected an IRI, found {other:?}"),
                offset,
            )),
        }
    }

    fn parse_rule_set(&mut self, set: &mut RuleSet) -> Result<(), N3Error> {
        while *self.peek() != TokenKind::Eof {
            if self.parse_directive()? {
                continue;
            }
            if self.is_keyword("IMPORTS") {
                self.advance();
                let iri = self.parse_iri()?;
                set.imports.push(iri);
            } else if self.is_keyword("RULE") {
                self.advance();
                let rule = self.parse_rule()?;
                set.rules.push(rule);
            } else if self.is_keyword("DATA") {
                self.advance();
                self.expect(&TokenKind::LBrace, "'{' after DATA")?;
                let offset = self.offset();
                let triples = self.parse_template_block()?;
                if triples
                    .iter()
                    .any(|s| has_var(&s.subject) || has_var(&s.predicate) || has_var(&s.object))
                {
                    return Err(N3Error::at("a DATA block has no variables", offset));
                }
                self.labels.clear();
                set.data.extend(triples);
            } else {
                return self.error(format!(
                    "expected RULE, DATA or a declaration, found {:?}",
                    self.peek()
                ));
            }
        }
        Ok(())
    }

    fn parse_rule(&mut self) -> Result<Rule, N3Error> {
        let name = match self.peek() {
            TokenKind::Iri(_) => Some(self.parse_iri()?),
            TokenKind::PName(name) if name.contains(':') => Some(self.parse_iri()?),
            _ => None,
        };
        self.expect(&TokenKind::LBrace, "'{' starting a rule head")?;
        self.enter_scope();
        let head = self.parse_head();
        self.leave_scope();
        let (head, head_windows) = head?;
        self.labels.clear();
        self.expect_keyword("WHERE")?;
        let ground = self.is_keyword("GROUND");
        if ground {
            self.advance();
        }
        self.expect(&TokenKind::LBrace, "'{' starting a rule body")?;
        self.enter_scope();
        self.paths = true;
        let body = self.parse_elements(Context::Body);
        self.paths = false;
        self.leave_scope();
        Ok(Rule {
            name,
            head,
            head_windows,
            ground,
            body: body?,
        })
    }

    /// Reads a rule head up to and including its closing `}`: triples, and `WINDOW` blocks
    /// when the rule set may hold them
    fn parse_head(&mut self) -> Result<(Vec<Statement>, Vec<WindowTemplate>), N3Error> {
        if !self.windows {
            return Ok((self.parse_template_block()?, Vec::new()));
        }
        let (mut head, mut windows) = (Vec::new(), Vec::new());
        loop {
            match self.peek() {
                TokenKind::RBrace => {
                    self.advance();
                    return Ok((head, windows));
                }
                TokenKind::Eof => return self.error("unterminated rule head"),
                _ => {}
            }
            if self.is_keyword("WINDOW") {
                self.advance();
                let window = self.parse_iri()?;
                self.expect(&TokenKind::LBrace, "'{' after WINDOW and its name")?;
                let triples = self.parse_template_block()?;
                windows.push(WindowTemplate { window, triples });
                self.optional_dot();
                continue;
            }
            self.parse_triples(&mut head)?;
            match self.peek() {
                TokenKind::Dot => {
                    self.advance();
                }
                TokenKind::RBrace => {}
                _ if self.is_keyword("WINDOW") => {}
                other => return self.error(format!("expected '.' or '}}', found {other:?}")),
            }
        }
    }

    /// Reads triples up to and including the closing `}`, as a head template or DATA block
    fn parse_template_block(&mut self) -> Result<Vec<Statement>, N3Error> {
        let mut out = Vec::new();
        loop {
            if *self.peek() == TokenKind::RBrace {
                self.advance();
                return Ok(out);
            }
            if *self.peek() == TokenKind::Eof {
                return self.error("unterminated block");
            }
            self.parse_triples(&mut out)?;
            match self.peek() {
                TokenKind::Dot => {
                    self.advance();
                }
                TokenKind::RBrace => {}
                other => return self.error(format!("expected '.' or '}}', found {other:?}")),
            }
        }
    }

    fn optional_dot(&mut self) {
        if *self.peek() == TokenKind::Dot {
            self.advance();
        }
    }

    /// Whether the next token can start a triple
    fn starts_triples(&self) -> bool {
        match self.peek() {
            TokenKind::PName(name) => name.contains(':') || name == "true" || name == "false",
            TokenKind::Iri(_)
            | TokenKind::Var(_)
            | TokenKind::Blank(_)
            | TokenKind::Str(_)
            | TokenKind::Number(_)
            | TokenKind::LBracket
            | TokenKind::LParen
            | TokenKind::LTriple => true,
            _ => false,
        }
    }

    /// Whether the next token can start a verb
    fn starts_verb(&self) -> bool {
        match self.peek() {
            TokenKind::PName(name) => name == "a" || name.contains(':'),
            TokenKind::Iri(_) | TokenKind::Var(_) => true,
            TokenKind::Caret | TokenKind::LParen => self.paths,
            _ => false,
        }
    }

    /// Reads body elements up to and including the closing `}`
    fn parse_elements(&mut self, context: Context) -> Result<Vec<Element>, N3Error> {
        let mut elements = Vec::new();
        loop {
            match self.peek() {
                TokenKind::RBrace => {
                    self.advance();
                    return Ok(elements);
                }
                TokenKind::Eof => return self.error("unterminated rule body"),
                _ => {}
            }
            if self.is_keyword("FILTER") {
                self.advance();
                elements.push(Element::Filter(self.parse_constraint()?));
                self.optional_dot();
                continue;
            }
            if self.is_keyword("SET") && context != Context::Negation {
                self.advance();
                self.expect(&TokenKind::LParen, "'(' after SET")?;
                let var = self.expect_var("the variable SET assigns")?;
                self.expect(&TokenKind::Assign, "':='")?;
                let expr = self.parse_expression()?;
                self.expect(&TokenKind::RParen, "')'")?;
                elements.push(Element::Assign { var, expr });
                self.optional_dot();
                continue;
            }
            if self.is_keyword("NOT") && context == Context::Body {
                self.advance();
                let ground = self.is_keyword("GROUND");
                if ground {
                    self.advance();
                }
                self.expect(&TokenKind::LBrace, "'{' after NOT")?;
                let inner = self.parse_elements(Context::Negation)?;
                elements.push(Element::Negation(Negation {
                    ground,
                    elements: inner,
                }));
                self.optional_dot();
                continue;
            }
            if self.windows && self.is_keyword("WINDOW") {
                self.advance();
                let window = self.parse_iri()?;
                self.expect(&TokenKind::LBrace, "'{' after WINDOW and its name")?;
                let inner = self.parse_elements(context)?;
                elements.push(Element::Window {
                    window,
                    elements: inner,
                });
                self.optional_dot();
                continue;
            }
            if self.is_keyword("GROUP") && context == Context::Body {
                self.advance();
                elements.push(Element::Group(self.parse_group()?));
                self.optional_dot();
                continue;
            }
            self.labels.clear();
            let mut triples = Vec::new();
            loop {
                self.parse_triples(&mut triples)?;
                if *self.peek() != TokenKind::Dot {
                    break;
                }
                self.advance();
                if !self.starts_triples() {
                    break;
                }
            }
            let follows_element = *self.peek() == TokenKind::RBrace
                || ["FILTER", "SET", "NOT", "GROUP", "WINDOW"]
                    .iter()
                    .any(|word| self.is_keyword(word));
            let ended_with_dot = matches!(
                self.tokens.get(self.pos.wrapping_sub(1)).map(|t| &t.kind),
                Some(TokenKind::Dot)
            );
            if !follows_element && !ended_with_dot {
                return self.error(format!("expected '.' or '}}', found {:?}", self.peek()));
            }
            elements.push(Element::Triples(TriplesBlock {
                triples,
                labels: std::mem::take(&mut self.labels),
            }));
        }
    }

    fn parse_group(&mut self) -> Result<Group, N3Error> {
        let mut keys = Vec::new();
        if self.is_keyword("BY") {
            self.advance();
            while let TokenKind::Var(name) = self.peek().clone() {
                self.advance();
                keys.push(name);
            }
            if keys.is_empty() {
                return self.error("GROUP BY names at least one variable");
            }
        }
        self.expect(&TokenKind::LBrace, "'{' starting a group pattern")?;
        let pattern = self.parse_elements(Context::Group)?;
        self.expect(&TokenKind::LBracket, "'[' starting the aggregations")?;
        let mut aggregates = Vec::new();
        if *self.peek() != TokenKind::RBracket {
            loop {
                aggregates.push(self.parse_aggregate()?);
                if *self.peek() != TokenKind::Comma {
                    break;
                }
                self.advance();
            }
        }
        self.expect(&TokenKind::RBracket, "']' closing the aggregations")?;
        Ok(Group {
            keys,
            pattern,
            aggregates,
        })
    }

    fn parse_aggregate(&mut self) -> Result<Aggregate, N3Error> {
        let var = self.expect_var("the variable an aggregation assigns")?;
        self.expect(&TokenKind::Assign, "':='")?;
        let function = match self.peek() {
            TokenKind::PName(name) => match name.to_ascii_uppercase().as_str() {
                "COUNT" => AggregateFunction::Count,
                "MIN" => AggregateFunction::Min,
                "MAX" => AggregateFunction::Max,
                "SUM" => AggregateFunction::Sum,
                _ => return self.error(format!("'{name}' is not an aggregate SPARQL RL allows")),
            },
            other => return self.error(format!("expected an aggregate, found {other:?}")),
        };
        self.advance();
        self.expect(&TokenKind::LParen, "'('")?;
        let count = function == AggregateFunction::Count;
        let distinct = self.is_keyword("DISTINCT");
        if distinct {
            if !count {
                return self.error("only COUNT takes DISTINCT");
            }
            self.advance();
        }
        let argument = match self.peek().clone() {
            TokenKind::Star if count => {
                self.advance();
                None
            }
            TokenKind::Var(name) => {
                self.advance();
                Some(name)
            }
            other => return self.error(format!("expected a variable, found {other:?}")),
        };
        self.expect(&TokenKind::RParen, "')'")?;
        Ok(Aggregate {
            var,
            function,
            distinct,
            argument,
        })
    }

    /// `FILTER`'s constraint: a bracketted expression or a call
    fn parse_constraint(&mut self) -> Result<Expr, N3Error> {
        if *self.peek() == TokenKind::LParen {
            self.advance();
            let expr = self.parse_expression()?;
            self.expect(&TokenKind::RParen, "')'")?;
            return Ok(expr);
        }
        let offset = self.offset();
        match self.parse_primary()? {
            call @ (Expr::Builtin(..) | Expr::Function(..)) => Ok(call),
            _ => Err(N3Error::at(
                "FILTER takes a bracketted expression or a call",
                offset,
            )),
        }
    }

    fn parse_expression(&mut self) -> Result<Expr, N3Error> {
        let mut left = self.parse_and()?;
        while *self.peek() == TokenKind::OrOr {
            self.advance();
            let right = self.parse_and()?;
            left = Expr::Or(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn parse_and(&mut self) -> Result<Expr, N3Error> {
        let mut left = self.parse_relational()?;
        while *self.peek() == TokenKind::AndAnd {
            self.advance();
            let right = self.parse_relational()?;
            left = Expr::And(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn parse_relational(&mut self) -> Result<Expr, N3Error> {
        let left = self.parse_additive()?;
        let op = match self.peek() {
            TokenKind::Equals => BinaryOp::Eq,
            TokenKind::NotEq => BinaryOp::NotEq,
            TokenKind::Lt => BinaryOp::Lt,
            TokenKind::Gt => BinaryOp::Gt,
            TokenKind::Le => BinaryOp::Le,
            TokenKind::Ge => BinaryOp::Ge,
            _ => {
                let negated = self.is_keyword("NOT")
                    && self
                        .next_kind()
                        .is_some_and(|k| super::is_word_ignore_case(k, "IN"));
                if negated {
                    self.advance();
                }
                if !self.is_keyword("IN") {
                    return Ok(left);
                }
                self.advance();
                let list = self.parse_expression_list()?;
                return Ok(Expr::In {
                    value: Box::new(left),
                    list,
                    negated,
                });
            }
        };
        self.advance();
        let right = self.parse_additive()?;
        Ok(Expr::Binary(op, Box::new(left), Box::new(right)))
    }

    fn parse_additive(&mut self) -> Result<Expr, N3Error> {
        let mut left = self.parse_multiplicative()?;
        loop {
            let op = match self.peek().clone() {
                TokenKind::Plus => BinaryOp::Add,
                TokenKind::Minus => BinaryOp::Subtract,
                TokenKind::Number(text) if text.starts_with(['+', '-']) => {
                    // `?a -1` adds the signed literal, as SPARQL's grammar reads it
                    self.advance();
                    let mut right = Expr::Const(number_literal(&text));
                    while let Some(op) = self.multiplicative_op() {
                        self.advance();
                        let operand = self.parse_unary()?;
                        right = Expr::Binary(op, Box::new(right), Box::new(operand));
                    }
                    left = Expr::Binary(BinaryOp::Add, Box::new(left), Box::new(right));
                    continue;
                }
                _ => return Ok(left),
            };
            self.advance();
            let right = self.parse_multiplicative()?;
            left = Expr::Binary(op, Box::new(left), Box::new(right));
        }
    }

    fn multiplicative_op(&self) -> Option<BinaryOp> {
        match self.peek() {
            TokenKind::Star => Some(BinaryOp::Multiply),
            TokenKind::Slash => Some(BinaryOp::Divide),
            _ => None,
        }
    }

    fn parse_multiplicative(&mut self) -> Result<Expr, N3Error> {
        let mut left = self.parse_unary()?;
        while let Some(op) = self.multiplicative_op() {
            self.advance();
            let right = self.parse_unary()?;
            left = Expr::Binary(op, Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn parse_unary(&mut self) -> Result<Expr, N3Error> {
        let wrap: fn(Box<Expr>) -> Expr = match self.peek() {
            TokenKind::Bang => Expr::Not,
            TokenKind::Plus => Expr::Plus,
            TokenKind::Minus => Expr::Negate,
            _ => return self.parse_primary(),
        };
        self.advance();
        Ok(wrap(Box::new(self.parse_primary()?)))
    }

    fn parse_arguments(&mut self) -> Result<Vec<Expr>, N3Error> {
        self.expect(&TokenKind::LParen, "'('")?;
        let mut arguments = Vec::new();
        if *self.peek() == TokenKind::RParen {
            self.advance();
            return Ok(arguments);
        }
        loop {
            arguments.push(self.parse_expression()?);
            match self.advance() {
                TokenKind::Comma => {}
                TokenKind::RParen => return Ok(arguments),
                other => return self.error(format!("expected ',' or ')', found {other:?}")),
            }
        }
    }

    fn parse_expression_list(&mut self) -> Result<Vec<Expr>, N3Error> {
        self.parse_arguments()
    }

    fn parse_primary(&mut self) -> Result<Expr, N3Error> {
        let offset = self.offset();
        match self.advance() {
            TokenKind::LParen => {
                let expr = self.parse_expression()?;
                self.expect(&TokenKind::RParen, "')'")?;
                Ok(expr)
            }
            TokenKind::Var(name) => Ok(Expr::Var(name)),
            TokenKind::Str(lexical) => Ok(Expr::Const(self.finish_literal(lexical)?)),
            TokenKind::Number(text) => Ok(Expr::Const(number_literal(&text))),
            TokenKind::Iri(iri) => {
                let iri = self.resolve(&iri);
                self.function_or_iri(iri)
            }
            TokenKind::PName(name) if name == "true" || name == "false" => {
                Ok(Expr::Const(Node::typed(name, XSD_BOOLEAN)))
            }
            TokenKind::PName(name) if name.contains(':') => {
                let iri = self.expand(&name, offset)?;
                self.function_or_iri(iri)
            }
            TokenKind::PName(name) => {
                let upper = name.to_ascii_uppercase();
                let Some((least, most)) = builtin_arity(&upper) else {
                    return Err(N3Error::at(
                        format!("'{name}' is not a function SPARQL RL allows"),
                        offset,
                    ));
                };
                let arguments = self.parse_arguments()?;
                if arguments.len() < least || most.is_some_and(|m| arguments.len() > m) {
                    return Err(N3Error::at(
                        format!("{upper} takes a different number of arguments"),
                        offset,
                    ));
                }
                Ok(Expr::Builtin(upper, arguments))
            }
            TokenKind::LTriple => {
                self.expect(&TokenKind::LParen, "'(' after '<<' in an expression")?;
                let subject = self.parse_triple_term_part(false)?;
                let predicate = match self.peek().clone() {
                    TokenKind::Var(name) => {
                        self.advance();
                        Expr::Var(name)
                    }
                    TokenKind::PName(name) if name == "a" => {
                        self.advance();
                        Expr::Const(Node::iri(RDF_TYPE))
                    }
                    _ => Expr::Const(Node::Iri(self.parse_iri()?)),
                };
                let object = self.parse_triple_term_part(true)?;
                self.expect(&TokenKind::RParen, "')'")?;
                self.expect(&TokenKind::RTriple, "'>>'")?;
                Ok(Expr::Triple(
                    Box::new(subject),
                    Box::new(predicate),
                    Box::new(object),
                ))
            }
            other => Err(N3Error::at(
                format!("expected an expression, found {other:?}"),
                offset,
            )),
        }
    }

    /// A triple term expression's subject, or its object when `object` is set
    fn parse_triple_term_part(&mut self, object: bool) -> Result<Expr, N3Error> {
        match self.peek() {
            TokenKind::LTriple if object => self.parse_primary(),
            TokenKind::Var(_)
            | TokenKind::Str(_)
            | TokenKind::Number(_)
            | TokenKind::Iri(_)
            | TokenKind::PName(_) => {
                let offset = self.offset();
                match self.parse_primary()? {
                    Expr::Function(..) => Err(N3Error::at("a call is not a term", offset)),
                    term => Ok(term),
                }
            }
            other => self.error(format!("expected a term, found {other:?}")),
        }
    }

    fn function_or_iri(&mut self, iri: String) -> Result<Expr, N3Error> {
        if *self.peek() == TokenKind::LParen {
            let arguments = self.parse_arguments()?;
            return Ok(Expr::Function(iri, arguments));
        }
        Ok(Expr::Const(Node::Iri(iri)))
    }

    pub(super) fn parse_sparql_triples(&mut self, out: &mut Vec<Statement>) -> Result<(), N3Error> {
        let standalone = matches!(
            (self.peek(), self.next_kind()),
            (TokenKind::LTriple, Some(k)) if *k != TokenKind::LParen
        ) || matches!(
            (self.peek(), self.next_kind()),
            (TokenKind::LBracket | TokenKind::LParen, Some(k))
                if *k != TokenKind::RBracket && *k != TokenKind::RParen
        );
        let subject = self.parse_sparql_term(out)?;
        if standalone && !self.starts_verb() {
            return Ok(());
        }
        self.parse_sparql_predicate_object_list(&subject, out)
    }

    pub(super) fn parse_sparql_predicate_object_list(
        &mut self,
        subject: &Node,
        out: &mut Vec<Statement>,
    ) -> Result<(), N3Error> {
        loop {
            let verb = self.parse_sparql_verb()?;
            loop {
                let mut nested = Vec::new();
                let object = self.parse_sparql_term(&mut nested)?;
                match &verb {
                    Verb::Simple(predicate) => {
                        let statement = Statement::new(subject.clone(), predicate.clone(), object);
                        self.parse_annotations(&statement, &mut nested)?;
                        out.push(statement);
                    }
                    Verb::Path(steps) => {
                        if matches!(self.peek(), TokenKind::Tilde | TokenKind::LAnnotation) {
                            return self.error("a property path cannot be annotated");
                        }
                        self.expand_path(subject, steps, object, out);
                    }
                }
                out.append(&mut nested);
                if *self.peek() != TokenKind::Comma {
                    break;
                }
                self.advance();
            }
            if *self.peek() != TokenKind::Semicolon {
                return Ok(());
            }
            while *self.peek() == TokenKind::Semicolon {
                self.advance();
            }
            if !self.starts_verb() {
                return Ok(());
            }
        }
    }

    /// Reads the `~ reifier` and `{| … |}` annotations after a triple
    fn parse_annotations(
        &mut self,
        statement: &Statement,
        out: &mut Vec<Statement>,
    ) -> Result<(), N3Error> {
        let mut reifier: Option<Node> = None;
        loop {
            match self.peek() {
                TokenKind::Tilde => {
                    self.advance();
                    let node = self.parse_reifier()?;
                    self.reify(node.clone(), statement, out);
                    reifier = Some(node);
                }
                TokenKind::LAnnotation => {
                    self.advance();
                    let about = match reifier.take() {
                        Some(node) => node,
                        None => {
                            let node = self.fresh_blank("reif");
                            self.reify(node.clone(), statement, out);
                            node
                        }
                    };
                    if *self.peek() == TokenKind::RAnnotation {
                        return self.error("an annotation is not empty");
                    }
                    let saved = std::mem::replace(&mut self.paths, false);
                    let annotation = self.parse_sparql_predicate_object_list(&about, out);
                    self.paths = saved;
                    annotation?;
                    self.expect(&TokenKind::RAnnotation, "'|}'")?;
                }
                _ => return Ok(()),
            }
        }
    }

    /// The reifier after `~`: the one named, or a fresh blank node when none is
    fn parse_reifier(&mut self) -> Result<Node, N3Error> {
        let named = match self.peek() {
            TokenKind::Iri(_) | TokenKind::Var(_) | TokenKind::Blank(_) => true,
            TokenKind::PName(name) => name.contains(':'),
            TokenKind::LBracket => self.next_kind() == Some(&TokenKind::RBracket),
            _ => false,
        };
        if named {
            let mut ignored = Vec::new();
            self.parse_sparql_term(&mut ignored)
        } else {
            Ok(self.fresh_blank("reif"))
        }
    }

    fn reify(&mut self, reifier: Node, statement: &Statement, out: &mut Vec<Statement>) {
        out.push(Statement::new(
            reifier,
            Node::iri(RDF_REIFIES),
            Node::Formula(vec![statement.clone()]),
        ));
    }

    fn expand_path(
        &mut self,
        subject: &Node,
        steps: &[(Node, bool)],
        object: Node,
        out: &mut Vec<Statement>,
    ) {
        let mut from = subject.clone();
        for (index, (predicate, inverse)) in steps.iter().enumerate() {
            let to = if index + 1 == steps.len() {
                object.clone()
            } else {
                self.fresh_blank("path")
            };
            out.push(if *inverse {
                Statement::new(to.clone(), predicate.clone(), from)
            } else {
                Statement::new(from, predicate.clone(), to.clone())
            });
            from = to;
        }
    }

    fn parse_sparql_verb(&mut self) -> Result<Verb, N3Error> {
        match self.peek().clone() {
            TokenKind::Var(name) => {
                self.advance();
                Ok(Verb::Simple(Node::Var(name)))
            }
            TokenKind::PName(name) if name == "a" && !self.paths => {
                self.advance();
                Ok(Verb::Simple(Node::iri(RDF_TYPE)))
            }
            TokenKind::Iri(_) | TokenKind::PName(_) if !self.paths => {
                Ok(Verb::Simple(Node::Iri(self.parse_iri()?)))
            }
            TokenKind::Iri(_) | TokenKind::PName(_) | TokenKind::Caret | TokenKind::LParen
                if self.paths =>
            {
                let steps = self.parse_path_sequence()?;
                Ok(match steps.as_slice() {
                    [(predicate, false)] => Verb::Simple(predicate.clone()),
                    _ => Verb::Path(steps),
                })
            }
            other => self.error(format!("expected a predicate, found {other:?}")),
        }
    }

    fn parse_path_sequence(&mut self) -> Result<Vec<(Node, bool)>, N3Error> {
        let mut steps = self.parse_path_step()?;
        while *self.peek() == TokenKind::Slash {
            self.advance();
            steps.extend(self.parse_path_step()?);
        }
        Ok(steps)
    }

    fn parse_path_step(&mut self) -> Result<Vec<(Node, bool)>, N3Error> {
        let inverse = *self.peek() == TokenKind::Caret;
        if inverse {
            self.advance();
        }
        let mut steps = match self.peek().clone() {
            TokenKind::PName(name) if name == "a" => {
                self.advance();
                vec![(Node::iri(RDF_TYPE), false)]
            }
            TokenKind::LParen => {
                self.advance();
                let steps = self.parse_path_sequence()?;
                self.expect(&TokenKind::RParen, "')' closing a path")?;
                steps
            }
            _ => vec![(Node::Iri(self.parse_iri()?), false)],
        };
        if inverse {
            steps.reverse();
            for step in &mut steps {
                step.1 = !step.1;
            }
        }
        Ok(steps)
    }

    pub(super) fn parse_sparql_term(&mut self, out: &mut Vec<Statement>) -> Result<Node, N3Error> {
        let offset = self.offset();
        match self.advance() {
            TokenKind::Iri(iri) => Ok(Node::Iri(self.resolve(&iri))),
            TokenKind::PName(name) if name == "true" || name == "false" => {
                Ok(Node::typed(name, XSD_BOOLEAN))
            }
            TokenKind::PName(name) if name == "a" => Err(N3Error::at(
                "'a' stands for rdf:type only as a predicate",
                offset,
            )),
            TokenKind::PName(name) => Ok(Node::Iri(self.expand(&name, offset)?)),
            TokenKind::Var(name) => Ok(Node::Var(name)),
            TokenKind::Blank(label) => Ok(self.scoped_blank(&label)),
            TokenKind::Str(lexical) => self.finish_literal(lexical),
            TokenKind::Number(text) => Ok(number_literal(&text)),
            TokenKind::LBracket => {
                let blank = self.fresh_blank("b");
                if *self.peek() == TokenKind::RBracket {
                    self.advance();
                    return Ok(blank);
                }
                self.parse_sparql_predicate_object_list(&blank, out)?;
                self.expect(&TokenKind::RBracket, "']'")?;
                Ok(blank)
            }
            TokenKind::LTriple => self.parse_sparql_triple_term(out),
            TokenKind::LParen => {
                let mut items = Vec::new();
                while *self.peek() != TokenKind::RParen {
                    if *self.peek() == TokenKind::Eof {
                        return Err(N3Error::at("unterminated list", offset));
                    }
                    items.push(self.parse_sparql_term(out)?);
                }
                self.advance();
                Ok(self.list_triples(items, out))
            }
            other => Err(N3Error::at(
                format!("expected a term, found {other:?}"),
                offset,
            )),
        }
    }

    /// `<<( s p o )>>` as the triple term, `<< s p o [~ r] >>` as its reifier
    fn parse_sparql_triple_term(&mut self, out: &mut Vec<Statement>) -> Result<Node, N3Error> {
        let parenthesised = *self.peek() == TokenKind::LParen;
        if parenthesised {
            self.advance();
        }
        let saved = std::mem::replace(&mut self.paths, false);
        let triple = (|| {
            let subject = self.parse_sparql_term(out)?;
            let Verb::Simple(predicate) = self.parse_sparql_verb()? else {
                return self.error("a triple term has no property path");
            };
            let object = self.parse_sparql_term(out)?;
            Ok(Statement::new(subject, predicate, object))
        })();
        self.paths = saved;
        let statement = triple?;
        if parenthesised {
            self.expect(&TokenKind::RParen, "')'")?;
            self.expect(&TokenKind::RTriple, "'>>'")?;
            return Ok(Node::Formula(vec![statement]));
        }
        let reifier = if *self.peek() == TokenKind::Tilde {
            self.advance();
            self.parse_reifier()?
        } else {
            self.fresh_blank("reif")
        };
        self.expect(&TokenKind::RTriple, "'>>'")?;
        self.reify(reifier.clone(), &statement, out);
        Ok(reifier)
    }

    /// A collection's head node, its `rdf:first`/`rdf:rest` triples written to `out`
    fn list_triples(&mut self, items: Vec<Node>, out: &mut Vec<Statement>) -> Node {
        let nodes: Vec<Node> = items.iter().map(|_| self.fresh_blank("list")).collect();
        for (index, item) in items.into_iter().enumerate() {
            let rest = nodes
                .get(index + 1)
                .cloned()
                .unwrap_or_else(|| Node::iri(RDF_NIL));
            out.push(Statement::new(
                nodes[index].clone(),
                Node::iri(RDF_FIRST),
                item,
            ));
            out.push(Statement::new(
                nodes[index].clone(),
                Node::iri(RDF_REST),
                rest,
            ));
        }
        nodes
            .into_iter()
            .next()
            .unwrap_or_else(|| Node::iri(RDF_NIL))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rules(text: &str) -> RuleSet {
        parse_ruleset(text, None).expect("parses")
    }

    #[test]
    fn reads_a_rule_with_every_body_element() {
        let set = rules(
            "PREFIX : <http://example/>
             RULE :r { ?s :n ?n } WHERE {
               ?s a :T . FILTER(?s != :x)
               NOT { ?s :q ?o }
               SET(?m := 1 + 2 * 3)
               GROUP BY ?s { ?s :p ?o } [ ?n := COUNT(DISTINCT *) ]
             }",
        );
        let rule = &set.rules[0];
        assert_eq!(rule.name.as_deref(), Some("http://example/r"));
        assert!(matches!(rule.body[0], Element::Triples(_)));
        assert!(matches!(rule.body[1], Element::Filter(_)));
        assert!(matches!(rule.body[2], Element::Negation(_)));
        assert!(matches!(rule.body[3], Element::Assign { .. }));
        let Element::Group(group) = &rule.body[4] else {
            panic!("expected a group");
        };
        assert_eq!(group.keys, vec!["s".to_string()]);
        assert!(group.aggregates[0].distinct && group.aggregates[0].argument.is_none());
    }

    #[test]
    fn expands_a_path_into_a_chain() {
        let set = rules("PREFIX : <http://example/> RULE {} WHERE { ?x ^:p/:q ?o }");
        let Element::Triples(block) = &set.rules[0].body[0] else {
            panic!("expected triples");
        };
        assert_eq!(block.triples.len(), 2);
        assert_eq!(block.triples[0].object, Node::Var("x".into()));
        assert_eq!(block.triples[1].object, Node::Var("o".into()));
    }

    #[test]
    fn spells_lists_as_first_and_rest_triples() {
        let set = rules("PREFIX : <http://example/> DATA { :s :p (1 2) }");
        assert_eq!(set.data.len(), 5);
    }

    #[test]
    fn signed_literal_continues_a_sum() {
        let set = rules("RULE {} WHERE { SET(?z := ?o +1) }");
        let Element::Assign { expr, .. } = &set.rules[0].body[0] else {
            panic!("expected SET");
        };
        assert!(matches!(expr, Expr::Binary(BinaryOp::Add, _, _)));
    }

    #[test]
    fn rejects_what_the_grammar_does_not_allow() {
        for text in [
            "RULE {} WHERE { :s :p :o }",
            "PREFIX : <http://example/> DATA { :s :p ?o }",
            "PREFIX : <http://example/> RULE {} WHERE { :s :p \"x\"@en--LTR }",
            "PREFIX : <http://example/> RULE { :s :p1/:p2 :o } WHERE {}",
            "PREFIX : <http://example/> RULE {} WHERE { ?s ?p ?o ?a ?b ?c }",
            "RULE {} WHERE { GROUP { ?s ?p ?o } [ ?N := SUM(*) ] }",
            "RULE {} WHERE { ?s ?p ?o FILTER(COUNT(?o) > 1) }",
        ] {
            assert!(parse_ruleset(text, None).is_err(), "accepted {text}");
        }
    }
}
