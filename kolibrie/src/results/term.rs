/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! A result value taken apart, so each writer spells it in its own syntax

use crate::database::KolibrieDB;
use shared::rdf_term::{escape_lexical, kind_of, read_literal, TermKind, XSD_STRING};

/// One RDF term of a result, read from the spelling [`super::Solutions`] gives it
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResultTerm {
    /// An IRI
    Iri(String),
    /// A blank node, by its label without `_:`
    BlankNode(String),
    /// A literal
    Literal {
        /// The lexical form, unescaped
        lexical: String,
        /// The datatype IRI; absent for a simple or language-tagged literal
        datatype: Option<String>,
        /// The language tag
        language: Option<String>,
    },
    /// A quoted triple (RDF-star)
    Triple(Box<[ResultTerm; 3]>),
}

impl ResultTerm {
    /// Reads a term from its canonical spelling
    pub fn parse(spelling: &str) -> Self {
        let spelling = spelling.trim();
        if let Some(inner) = spelling
            .strip_prefix("<<")
            .and_then(|rest| rest.strip_suffix(">>"))
        {
            let (subject, predicate, object) = KolibrieDB::split_quoted_triple_content(inner);
            return Self::Triple(Box::new([
                Self::parse(&subject),
                Self::parse(&predicate),
                Self::parse(&object),
            ]));
        }
        match kind_of(spelling) {
            TermKind::Iri => Self::Iri(spelling.to_string()),
            TermKind::BlankNode => Self::BlankNode(spelling[2..].to_string()),
            TermKind::Literal => match read_literal(spelling) {
                Some(literal) => Self::Literal {
                    lexical: literal.lexical,
                    datatype: literal.datatype.filter(|datatype| datatype != XSD_STRING),
                    language: literal.language,
                },
                None => Self::Literal {
                    lexical: spelling.to_string(),
                    datatype: None,
                    language: None,
                },
            },
        }
    }

    /// The term in N-Triples (and Turtle) syntax
    pub fn to_ntriples(&self) -> String {
        match self {
            Self::Iri(iri) => format!("<{iri}>"),
            Self::BlankNode(label) => format!("_:{label}"),
            Self::Literal {
                lexical,
                datatype,
                language,
            } => {
                let quoted = format!("\"{}\"", escape_lexical(lexical));
                match (language, datatype) {
                    (Some(language), _) => format!("{quoted}@{language}"),
                    (None, Some(datatype)) => format!("{quoted}^^<{datatype}>"),
                    (None, None) => quoted,
                }
            }
            Self::Triple(terms) => format!(
                "<< {} {} {} >>",
                terms[0].to_ntriples(),
                terms[1].to_ntriples(),
                terms[2].to_ntriples()
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spellings_read_back_as_their_terms() {
        assert_eq!(
            ResultTerm::parse("urn:x"),
            ResultTerm::Iri("urn:x".to_string())
        );
        assert_eq!(
            ResultTerm::parse("\"urn:x\""),
            ResultTerm::Literal {
                lexical: "urn:x".to_string(),
                datatype: None,
                language: None
            }
        );
        assert_eq!(
            ResultTerm::parse("_:b1"),
            ResultTerm::BlankNode("b1".to_string())
        );
        assert_eq!(
            ResultTerm::parse("\"chat\"@fr").to_ntriples(),
            "\"chat\"@fr"
        );
        assert_eq!(
            ResultTerm::parse("\"1\"^^<http://www.w3.org/2001/XMLSchema#integer>").to_ntriples(),
            "\"1\"^^<http://www.w3.org/2001/XMLSchema#integer>"
        );
        assert_eq!(ResultTerm::parse("plain").to_ntriples(), "\"plain\"");
        assert_eq!(
            ResultTerm::parse("<< urn:s urn:p \"o\" >>").to_ntriples(),
            "<< <urn:s> <urn:p> \"o\" >>"
        );
    }
}
