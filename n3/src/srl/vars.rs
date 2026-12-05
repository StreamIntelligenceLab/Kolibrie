/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! The variables a SPARQL 1.2 RL triple pattern or expression mentions

use crate::syntax::srl::Expr;
use crate::syntax::{Node, Statement};
use std::collections::BTreeSet;

/// Adds the variables of a term, triple terms included, to `out`
pub(crate) fn node_vars(node: &Node, out: &mut BTreeSet<String>) {
    match node {
        Node::Var(name) => {
            out.insert(name.clone());
        }
        Node::List(items) => items.iter().for_each(|item| node_vars(item, out)),
        Node::Formula(statements) => statements.iter().for_each(|s| statement_vars(s, out)),
        _ => {}
    }
}

/// Adds the variables of a triple pattern to `out`
pub(crate) fn statement_vars(statement: &Statement, out: &mut BTreeSet<String>) {
    for node in [&statement.subject, &statement.predicate, &statement.object] {
        node_vars(node, out);
    }
}

/// Adds the variables an expression reads to `out`
pub(crate) fn expr_vars(expr: &Expr, out: &mut BTreeSet<String>) {
    match expr {
        Expr::Var(name) => {
            out.insert(name.clone());
        }
        Expr::Const(_) => {}
        Expr::Or(a, b) | Expr::And(a, b) | Expr::Binary(_, a, b) => {
            expr_vars(a, out);
            expr_vars(b, out);
        }
        Expr::Not(a) | Expr::Negate(a) | Expr::Plus(a) => expr_vars(a, out),
        Expr::In { value, list, .. } => {
            expr_vars(value, out);
            list.iter().for_each(|e| expr_vars(e, out));
        }
        Expr::Builtin(_, arguments) | Expr::Function(_, arguments) => {
            arguments.iter().for_each(|e| expr_vars(e, out));
        }
        Expr::Triple(s, p, o) => {
            expr_vars(s, out);
            expr_vars(p, out);
            expr_vars(o, out);
        }
        // SPARQL 1.2 RL has no EXISTS; the pattern's variables are the host engine's
        Expr::Exists { .. } => {}
    }
}
