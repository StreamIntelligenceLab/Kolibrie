/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Built-ins over text: regular expressions, digests and generated identifiers

use crate::matcher::Matcher;
use crate::rules::PTerm;
use crate::syntax::Node;
pub(crate) use shared::expr::text::{rust_replacement, sha1_hex, uuid_of, with_regex};
use shared::terms::Binding;

/// A built-in over text
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TextOp {
    /// `string:matches`
    Matches,
    /// `string:notMatches`
    NotMatches,
    /// `string:replace`
    Replace,
    /// `string:scrape`
    Scrape,
    /// `crypto:sha`, the SHA-1 digest in hex
    Sha,
    /// `log:uuid`, a UUID-shaped string derived from the term's SHA-1
    Uuid,
}

impl TextOp {
    /// Whether the atom can run with what is bound
    pub(crate) fn ready(
        self,
        subject: &PTerm,
        object: &PTerm,
        ground: &dyn Fn(&PTerm) -> bool,
    ) -> bool {
        match self {
            TextOp::Matches | TextOp::NotMatches => ground(subject) && ground(object),
            _ => ground(subject),
        }
    }

    /// Every extension of `binding` under which the atom holds
    pub(crate) fn evaluate(
        self,
        m: &mut Matcher<'_>,
        subject: &PTerm,
        object: &PTerm,
        binding: Binding,
    ) -> Vec<Binding> {
        let s = m.ground(subject, &binding);
        let o = m.ground(object, &binding);
        let text = |m: &Matcher<'_>, id: Option<u32>| match m.node(id?) {
            Node::Literal { lexical, .. } => Some(lexical),
            Node::Iri(iri) => Some(iri),
            _ => None,
        };
        let parts = |m: &Matcher<'_>, id: Option<u32>| -> Option<Vec<String>> {
            m.list_items(id?)?
                .into_iter()
                .map(|item| text(m, Some(item)))
                .collect()
        };
        let result = match self {
            TextOp::Matches | TextOp::NotMatches => {
                let (Some(subject_text), Some(pattern)) = (text(m, s), text(m, o)) else {
                    return Vec::new();
                };
                let Some(matched) = with_regex(&pattern, |re| re.is_match(&subject_text)) else {
                    return Vec::new();
                };
                return if matched == (self == TextOp::Matches) {
                    vec![binding]
                } else {
                    Vec::new()
                };
            }
            TextOp::Replace => {
                let Some([input, from, to]) =
                    parts(m, s).and_then(|p| <[String; 3]>::try_from(p).ok())
                else {
                    return Vec::new();
                };
                let replacement = rust_replacement(&to);
                match with_regex(&from, |re| {
                    re.replace_all(&input, replacement.as_str()).into_owned()
                }) {
                    Some(replaced) => replaced,
                    None => input.replace(&from, &to),
                }
            }
            TextOp::Scrape => {
                let Some([input, pattern]) =
                    parts(m, s).and_then(|p| <[String; 2]>::try_from(p).ok())
                else {
                    return Vec::new();
                };
                let scraped = with_regex(&pattern, |re| {
                    re.captures(&input).and_then(|captures| {
                        (1..captures.len())
                            .find_map(|index| captures.get(index))
                            .or_else(|| captures.get(0))
                            .map(|found| found.as_str().to_string())
                    })
                });
                match scraped.flatten() {
                    Some(found) => found,
                    None => return Vec::new(),
                }
            }
            TextOp::Sha => match text(m, s) {
                Some(input) => sha1_hex(input.as_bytes()),
                None => return Vec::new(),
            },
            TextOp::Uuid => match text(m, s) {
                Some(input) => uuid_of(&input),
                None => return Vec::new(),
            },
        };
        let id = m.intern(&Node::Literal {
            lexical: result,
            datatype: None,
            language: None,
        });
        m.unify_value(object, id, binding)
    }
}
