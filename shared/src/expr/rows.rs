/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Evaluating expressions over rows of dictionary ids, as the query engine and the reasoners hold
//! solutions
//!
//! A [`RowExpression`] is compiled once per query. Before a batch of rows it resolves its
//! variables to the batch's columns ([`RowExpression::columns`]); each worker thread then reads
//! terms through its own [`TermCache`], so a term is decoded once per thread however many rows
//! repeat it.

use super::ast::Expr;
use super::eval::{evaluate, truth, Context, Error, Host, Operand, Solution, Value};
use super::fast::{Fast, FastRow};
use super::node::Node;
use crate::dictionary::Dictionary;
use crate::quoted_triple_store::is_quoted_triple_id;
use crate::terms::UNBOUND;
use std::cell::RefCell;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::rc::Rc;

/// Reads the term a dictionary id stands for
pub trait TermDecoder: Sync {
    /// The term, or `None` for an id the decoder does not know
    fn node(&self, id: u32) -> Option<Node>;

    /// The term's canonical spelling, without decoding it, where the decoder holds one; filters
    /// read numbers from it directly
    fn spelling(&self, _id: u32) -> Option<&str> {
        None
    }
}

/// A dictionary alone decodes every term but quoted triples, which live in a separate store
impl TermDecoder for Dictionary {
    fn node(&self, id: u32) -> Option<Node> {
        if is_quoted_triple_id(id) {
            return None;
        }
        self.decode(id).map(Node::from_spelling)
    }

    fn spelling(&self, id: u32) -> Option<&str> {
        if is_quoted_triple_id(id) {
            return None;
        }
        self.decode(id)
    }
}

/// One thread's decoded terms, so a term repeated across rows is decoded once; expressions share
/// the cached terms rather than copying them
pub struct TermCache<'d> {
    decoder: &'d dyn TermDecoder,
    decoded: RefCell<crate::id_hash::TermMap<Option<Rc<Node>>>>,
}

impl std::fmt::Debug for TermCache<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TermCache")
            .field("decoded", &self.decoded.borrow().len())
            .finish_non_exhaustive()
    }
}

impl<'d> TermCache<'d> {
    /// An empty cache over `decoder`
    pub fn new(decoder: &'d dyn TermDecoder) -> Self {
        Self {
            decoder,
            decoded: RefCell::new(crate::id_hash::TermMap::default()),
        }
    }

    /// The term `id` stands for
    pub fn node(&self, id: u32) -> Option<Node> {
        self.shared(id).map(|node| (*node).clone())
    }

    /// The term `id` stands for, shared with the cache
    pub fn shared(&self, id: u32) -> Option<Rc<Node>> {
        if let Some(node) = self.decoded.borrow().get(&id) {
            return node.clone();
        }
        let node = self.decoder.node(id).map(Rc::new);
        self.decoded.borrow_mut().insert(id, node.clone());
        node
    }

    /// Runs `f` on the term `id` stands for, lent rather than cloned
    pub fn with_node<R>(&self, id: u32, f: impl FnOnce(Option<&Node>) -> R) -> R {
        f(self.shared(id).as_deref())
    }

    /// The canonical spelling of `id`, where the decoder holds one
    pub fn spelling(&self, id: u32) -> Option<&'d str> {
        self.decoder.spelling(id)
    }
}

/// Where each of an expression's variables sits in one batch's rows
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Columns(Vec<(String, Option<usize>)>);

/// An expression ready to evaluate over rows of ids
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowExpression {
    expr: Expr,
    variables: Vec<String>,
    base: Option<String>,
    now: String,
    makes_fresh: bool,
    /// The fast path for a comparison with a numeric constant, where the expression is one
    fast: Option<Fast>,
}

impl RowExpression {
    /// Prepares `expr`; `base` is what `IRI()` resolves against, and `now` the query's instant as
    /// `xsd:dateTime` text, which every `NOW()` of the query returns
    pub fn new(expr: Expr, base: Option<String>, now: String) -> Self {
        let variables = expr.variables();
        Self {
            fast: Fast::compile(&expr, &variables),
            variables,
            makes_fresh: expr.makes_fresh(),
            expr,
            base,
            now,
        }
    }

    /// The expression
    pub fn expr(&self) -> &Expr {
        &self.expr
    }

    /// The conjuncts of `a && b && …`, each prepared on its own; a filter keeps a solution
    /// exactly when every one of them is true, so they may be applied one after another
    pub fn conjuncts(&self) -> Vec<RowExpression> {
        fn split(expr: &Expr, out: &mut Vec<Expr>) {
            match expr {
                Expr::And(a, b) => {
                    split(a, out);
                    split(b, out);
                }
                other => out.push(other.clone()),
            }
        }
        if !matches!(self.expr, Expr::And(..)) {
            return vec![self.clone()];
        }
        let mut parts = Vec::new();
        split(&self.expr, &mut parts);
        parts
            .into_iter()
            .map(|expr| Self::new(expr, self.base.clone(), self.now.clone()))
            .collect()
    }

    /// The variables the expression reads, without `?`
    pub fn variables(&self) -> &[String] {
        &self.variables
    }

    /// Resolves the variables against a batch's schema, once per batch
    pub fn columns(&self, schema: &[String]) -> Columns {
        Columns(
            self.variables
                .iter()
                .map(|variable| {
                    let column = schema
                        .iter()
                        .position(|name| name.strip_prefix(['?', '$']).unwrap_or(name) == variable);
                    (variable.clone(), column)
                })
                .collect(),
        )
    }

    /// Evaluates the expression over one row
    pub fn evaluate(
        &self,
        row: &[u32],
        columns: &Columns,
        terms: &TermCache<'_>,
        host: &dyn Host,
    ) -> Value {
        let solution = RowSolution {
            row,
            columns,
            terms,
        };
        self.evaluate_solution(&solution, || row_seed(row), host)
    }

    /// Evaluates the expression over a solution read by name, `seed` distinguishing the terms
    /// `BNODE`, `UUID` and `RAND` mint for it from another solution's
    pub fn evaluate_solution(
        &self,
        solution: &dyn Solution,
        seed: impl FnOnce() -> u64,
        host: &dyn Host,
    ) -> Value {
        self.with_context(seed, host, |cx| evaluate(&self.expr, solution, cx))
    }

    /// The expression's effective boolean value over a solution read by name, as a `FILTER`
    /// reads it; `seed` is as for [`RowExpression::evaluate_solution`]
    ///
    /// # Errors
    /// [`Error`] where the expression is an error or has no effective boolean value
    pub fn test_solution(
        &self,
        solution: &dyn Solution,
        seed: impl FnOnce() -> u64,
        host: &dyn Host,
    ) -> Result<bool, Error> {
        self.with_context(seed, host, |cx| truth(&self.expr, solution, cx))
    }

    /// Runs `f` with an evaluation context for one solution
    fn with_context<R>(
        &self,
        seed: impl FnOnce() -> u64,
        host: &dyn Host,
        f: impl FnOnce(&mut Context<'_>) -> R,
    ) -> R {
        // Hex only, so the blank-node labels BNODE() makes from it are valid in every syntax
        let nonce = if self.makes_fresh {
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            self.now.hash(&mut hasher);
            format!("{:016x}{:016x}", hasher.finish(), seed())
        } else {
            String::new()
        };
        let mut fresh = 0;
        let mut cx = Context {
            base: self.base.as_deref(),
            now: &self.now,
            fresh: &mut fresh,
            nonce: &nonce,
            bnodes: HashMap::new(),
            host,
        };
        f(&mut cx)
    }

    /// Whether the row satisfies the expression as a `FILTER`: its effective boolean value is
    /// true; an error, like false, rejects the row
    pub fn holds(
        &self,
        row: &[u32],
        columns: &Columns,
        terms: &TermCache<'_>,
        host: &dyn Host,
    ) -> bool {
        if let Some(fast) = &self.fast {
            let read = FastRowIds {
                row,
                columns,
                terms,
            };
            if let Some(value) = fast.evaluate(&read) {
                return value == Ok(true);
            }
        }
        let solution = RowSolution {
            row,
            columns,
            terms,
        };
        self.test_solution(&solution, || row_seed(row), host) == Ok(true)
    }
}

impl std::fmt::Display for RowExpression {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.expr)
    }
}

/// A hash of a row's ids, distinguishing one row's minted terms from another's
fn row_seed(row: &[u32]) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    row.hash(&mut hasher);
    hasher.finish()
}

/// One row read as a solution
struct RowSolution<'r> {
    row: &'r [u32],
    columns: &'r Columns,
    terms: &'r TermCache<'r>,
}

impl RowSolution<'_> {
    /// The id the variable is bound to in this row
    fn id(&self, name: &str) -> Option<u32> {
        let (_, column) = self
            .columns
            .0
            .iter()
            .find(|(variable, _)| variable == name)?;
        let id = *self.row.get((*column)?)?;
        (id != UNBOUND).then_some(id)
    }
}

impl Solution for RowSolution<'_> {
    fn term(&self, name: &str) -> Option<Node> {
        self.terms.node(self.id(name)?)
    }

    fn operand(&self, name: &str) -> Option<Operand<'_>> {
        self.terms.shared(self.id(name)?).map(Operand::Shared)
    }

    fn is_bound(&self, name: &str) -> bool {
        // Bound to an id the store cannot decode is unbound, as `term` reads it; a spelling is
        // read without decoding, and only a term without one (a quoted triple) is decoded
        self.id(name).is_some_and(|id| {
            self.terms.spelling(id).is_some() || self.terms.with_node(id, |node| node.is_some())
        })
    }
}

/// One row as the fast path reads it: the columns are in the expression's variable order
struct FastRowIds<'r> {
    row: &'r [u32],
    columns: &'r Columns,
    terms: &'r TermCache<'r>,
}

impl FastRow for FastRowIds<'_> {
    fn id(&self, index: usize) -> Option<u32> {
        let column = self.columns.0.get(index)?.1?;
        let id = *self.row.get(column)?;
        (id != UNBOUND).then_some(id)
    }

    fn spelling(&self, id: u32) -> Option<&str> {
        self.terms.spelling(id)
    }
}

/// A solution of term spellings by variable name, as the string-based filter path holds one
#[derive(Debug, Clone, Copy)]
pub struct SpelledSolution<'s>(pub &'s HashMap<String, String>);

impl Solution for SpelledSolution<'_> {
    fn term(&self, name: &str) -> Option<Node> {
        self.0
            .get(name)
            .map(|spelling| Node::from_spelling(spelling))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr::ast::BinaryOp;
    use crate::expr::eval::NoHost;
    use crate::expr::node::XSD_INTEGER;

    #[test]
    fn rows_read_typed_terms_through_the_dictionary() {
        let mut dictionary = Dictionary::new();
        let five = dictionary.encode("\"5\"^^<http://www.w3.org/2001/XMLSchema#integer>");
        let name = dictionary.encode("http://example/alice");
        let expr = Expr::And(
            Box::new(Expr::Binary(
                BinaryOp::Gt,
                Box::new(Expr::Var("n".to_string())),
                Box::new(Expr::Const(Node::typed(
                    "4.5",
                    super::super::node::XSD_DECIMAL,
                ))),
            )),
            Box::new(Expr::Builtin(
                "ISIRI".to_string(),
                vec![Expr::Var("who".to_string())],
            )),
        );
        let prepared = RowExpression::new(expr, None, "2026-01-01T00:00:00Z".to_string());
        let schema = vec!["who".to_string(), "?n".to_string()];
        let columns = prepared.columns(&schema);
        let cache = TermCache::new(&dictionary);
        assert!(prepared.holds(&[name, five], &columns, &cache, &NoHost));
        // An unbound variable is an error, which rejects the row
        assert!(!prepared.holds(&[name, UNBOUND], &columns, &cache, &NoHost));
        assert_eq!(
            cache.node(five),
            Some(Node::typed("5", XSD_INTEGER)),
            "decoded once and kept"
        );
    }

    #[test]
    fn spellings_round_trip() {
        for node in [
            Node::iri("http://example/a"),
            Node::Blank("b0".to_string()),
            Node::Literal {
                lexical: "urn:not-an-iri".to_string(),
                datatype: None,
                language: None,
            },
            Node::Literal {
                lexical: "chat".to_string(),
                datatype: None,
                language: Some("fr".to_string()),
            },
            Node::typed("1.5", super::super::node::XSD_DECIMAL),
        ] {
            let spelling = node.spelling().unwrap();
            assert_eq!(Node::from_spelling(&spelling), node, "{spelling}");
        }
    }
}
