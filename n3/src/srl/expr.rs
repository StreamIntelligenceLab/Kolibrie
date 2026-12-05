/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Evaluates SPARQL expressions over one solution of ids, through the shared evaluator
//! (`shared::expr`), reading each id's term from the store

use crate::syntax::srl::Expr;
use crate::syntax::Node;
use crate::terms::TermStore;
use shared::expr::NoHost;
use shared::terms::Binding;
use std::collections::HashMap;

pub(crate) use shared::expr::{ebv, sort_order, Error};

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

/// A solution an expression reads its variables from, as ids
pub(crate) trait Solution {
    /// The id the variable is bound to, if any
    fn value(&self, name: &str) -> Option<u32>;
}

impl Solution for Binding {
    fn value(&self, name: &str) -> Option<u32> {
        self.get(name).copied()
    }
}

/// A solution of ids read as terms
struct Terms<'a> {
    ids: &'a dyn Solution,
    store: &'a TermStore,
}

impl shared::expr::Solution for Terms<'_> {
    fn term(&self, name: &str) -> Option<Node> {
        self.ids.value(name).map(|id| self.store.node(id))
    }
}

/// Evaluates an expression under a solution
pub(crate) fn evaluate(
    expr: &Expr,
    binding: &dyn Solution,
    cx: &mut Context<'_>,
) -> Result<Node, Error> {
    let terms = Terms {
        ids: binding,
        store: cx.store,
    };
    let mut shared_cx = shared::expr::Context {
        base: cx.base,
        now: cx.now,
        fresh: &mut *cx.fresh,
        nonce: cx.nonce,
        bnodes: std::mem::take(&mut cx.bnodes),
        host: &NoHost,
    };
    let result = shared::expr::evaluate(expr, &terms, &mut shared_cx);
    cx.bnodes = shared_cx.bnodes;
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::srl::parse_ruleset;
    use crate::syntax::srl::Element;

    fn eval(expression: &str) -> Result<Node, Error> {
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

    fn language(text: &str, tag: &str) -> Node {
        Node::Literal {
            lexical: text.to_string(),
            datatype: None,
            language: Some(tag.to_string()),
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
        assert_eq!(eval("UCASE(\"abc\"@en)"), Ok(language("ABC", "en")));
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
