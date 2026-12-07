/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! What a query answers with, and the standard formats it is written in
//!
//! A `SELECT` answers with [`Solutions`], an `ASK` with a boolean, and a `CONSTRUCT` or
//! `DESCRIBE` with a graph. Solutions and booleans are written as SPARQL Query Results JSON,
//! XML, CSV or TSV; graphs as N-Triples or Turtle.
//!
//! ```
//! use kolibrie::database::KolibrieDB;
//! use kolibrie::execute_query::execute_query_results;
//! use kolibrie::results::{QueryResults, ResultFormat};
//!
//! let mut database = KolibrieDB::new();
//! database.add_triple_parts("urn:a", "urn:p", "urn:b");
//! let results = execute_query_results("ASK { <urn:a> <urn:p> ?o }", &mut database).unwrap();
//! assert_eq!(results.boolean(), Some(true));
//! assert_eq!(
//!     results.write(ResultFormat::Json).unwrap(),
//!     r#"{"head":{},"boolean":true}"#
//! );
//! ```

mod delimited;
mod graph;
mod json;
mod solutions;
mod term;
mod xml;

pub use shared::rdf_term::TermTriple;
pub use solutions::{Solution, Solutions};
pub use term::ResultTerm;

/// The answer to a query, by its form
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueryResults {
    /// A `SELECT`'s solutions
    Solutions(Solutions),
    /// An `ASK`'s answer: whether the pattern has a solution
    Boolean(bool),
    /// A `CONSTRUCT`'s or `DESCRIBE`'s graph, each triple once, with terms spelled as
    /// [`Solutions`] spells them
    Graph(Vec<TermTriple>),
}

impl QueryResults {
    /// The solutions, if this answers a `SELECT`
    pub fn solutions(&self) -> Option<&Solutions> {
        match self {
            Self::Solutions(solutions) => Some(solutions),
            _ => None,
        }
    }

    /// The answer, if this answers an `ASK`
    pub fn boolean(&self) -> Option<bool> {
        match self {
            Self::Boolean(answer) => Some(*answer),
            _ => None,
        }
    }

    /// The triples, if this answers a `CONSTRUCT` or `DESCRIBE`
    pub fn graph(&self) -> Option<&[TermTriple]> {
        match self {
            Self::Graph(triples) => Some(triples),
            _ => None,
        }
    }

    /// The format written when the caller names none: JSON for solutions and booleans,
    /// N-Triples for a graph
    pub fn default_format(&self) -> ResultFormat {
        match self {
            Self::Graph(_) => ResultFormat::NTriples,
            _ => ResultFormat::Json,
        }
    }

    /// Writes the results in `format`, or says why that format cannot hold them: a graph is not
    /// written as a results table, nor solutions as a graph
    pub fn write(&self, format: ResultFormat) -> Result<String, String> {
        if !format.holds(self) {
            return Err(format!(
                "{} results cannot be written as {}",
                self.form_name(),
                format.media_type()
            ));
        }
        Ok(match (self, format) {
            (Self::Solutions(solutions), ResultFormat::Json) => json::solutions(solutions),
            (Self::Boolean(answer), ResultFormat::Json) => json::boolean(*answer),
            (Self::Solutions(solutions), ResultFormat::Xml) => xml::solutions(solutions),
            (Self::Boolean(answer), ResultFormat::Xml) => xml::boolean(*answer),
            (Self::Solutions(solutions), ResultFormat::Csv) => delimited::csv(solutions),
            (Self::Solutions(solutions), ResultFormat::Tsv) => delimited::tsv(solutions),
            (Self::Graph(triples), ResultFormat::NTriples | ResultFormat::Turtle) => {
                graph::ntriples(triples)
            }
            _ => unreachable!("holds() admits only the pairs above"),
        })
    }

    fn form_name(&self) -> &'static str {
        match self {
            Self::Solutions(_) => "SELECT",
            Self::Boolean(_) => "ASK",
            Self::Graph(_) => "graph",
        }
    }
}

impl From<Solutions> for QueryResults {
    fn from(solutions: Solutions) -> Self {
        Self::Solutions(solutions)
    }
}

/// A format results are written in
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ResultFormat {
    /// SPARQL 1.1 Query Results JSON, `application/sparql-results+json`
    Json,
    /// SPARQL Query Results XML, `application/sparql-results+xml`
    Xml,
    /// SPARQL 1.1 Query Results CSV, `text/csv`: values only, so IRIs and literals look alike
    Csv,
    /// SPARQL 1.1 Query Results TSV, `text/tab-separated-values`: terms in Turtle syntax
    Tsv,
    /// N-Triples, `application/n-triples`
    NTriples,
    /// Turtle, `text/turtle`, written as N-Triples, which every Turtle reader reads
    Turtle,
}

impl ResultFormat {
    /// Every format, in the order content negotiation prefers them when the client accepts
    /// several equally
    pub const ALL: [ResultFormat; 6] = [
        Self::Json,
        Self::Xml,
        Self::Csv,
        Self::Tsv,
        Self::NTriples,
        Self::Turtle,
    ];

    /// The media type the format is served as
    pub fn media_type(self) -> &'static str {
        match self {
            Self::Json => "application/sparql-results+json",
            Self::Xml => "application/sparql-results+xml",
            Self::Csv => "text/csv",
            Self::Tsv => "text/tab-separated-values",
            Self::NTriples => "application/n-triples",
            Self::Turtle => "text/turtle",
        }
    }

    /// The format a media type names, parameters such as `charset` ignored
    pub fn from_media_type(media_type: &str) -> Option<Self> {
        let essence = media_type.split(';').next()?.trim().to_ascii_lowercase();
        Some(match essence.as_str() {
            "application/sparql-results+json" | "application/json" => Self::Json,
            "application/sparql-results+xml" | "application/xml" | "text/xml" => Self::Xml,
            "text/csv" => Self::Csv,
            "text/tab-separated-values" => Self::Tsv,
            "application/n-triples" => Self::NTriples,
            "text/turtle" | "application/x-turtle" => Self::Turtle,
            _ => return None,
        })
    }

    /// Whether this format can hold `results`
    pub fn holds(self, results: &QueryResults) -> bool {
        match results {
            QueryResults::Solutions(_) => {
                matches!(self, Self::Json | Self::Xml | Self::Csv | Self::Tsv)
            }
            QueryResults::Boolean(_) => matches!(self, Self::Json | Self::Xml),
            QueryResults::Graph(_) => matches!(self, Self::NTriples | Self::Turtle),
        }
    }

    /// The format to answer an HTTP `Accept` header with: the acceptable format with the highest
    /// quality that holds `results`, `None` when the header accepts none of them. A wildcard
    /// (`*/*`, `text/*`, `application/*`) accepts the form's default first.
    pub fn negotiate(accept: &str, results: &QueryResults) -> Option<Self> {
        let mut best: Option<(f32, usize, Self)> = None;
        for (position, range) in accept.split(',').enumerate() {
            let mut parameters = range.split(';');
            let media = parameters.next().unwrap_or("").trim().to_ascii_lowercase();
            let quality = parameters
                .filter_map(|parameter| parameter.trim().strip_prefix("q="))
                .find_map(|value| value.trim().parse::<f32>().ok())
                .unwrap_or(1.0);
            if quality <= 0.0 {
                continue;
            }
            let candidates: Vec<Self> = match media.as_str() {
                "*/*" => vec![results.default_format()],
                "text/*" | "application/*" => {
                    let kind = media.trim_end_matches("/*");
                    let mut fits: Vec<Self> = std::iter::once(results.default_format())
                        .chain(Self::ALL)
                        .filter(|format| format.media_type().starts_with(kind))
                        .collect();
                    fits.truncate(1);
                    fits
                }
                _ => Self::from_media_type(&media).into_iter().collect(),
            };
            for format in candidates {
                if !format.holds(results) {
                    continue;
                }
                let better = match best {
                    None => true,
                    Some((best_quality, best_position, _)) => {
                        quality > best_quality
                            || (quality == best_quality && position < best_position)
                    }
                };
                if better {
                    best = Some((quality, position, format));
                }
            }
        }
        best.map(|(_, _, format)| format)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn negotiation_takes_the_best_format_the_results_fit() {
        let graph = QueryResults::Graph(Vec::new());
        let boolean = QueryResults::Boolean(true);
        assert_eq!(
            ResultFormat::negotiate("text/turtle;q=0.5, application/n-triples", &graph),
            Some(ResultFormat::NTriples)
        );
        assert_eq!(
            ResultFormat::negotiate("text/csv, application/sparql-results+xml;q=0.2", &boolean),
            Some(ResultFormat::Xml),
            "CSV holds no boolean"
        );
        assert_eq!(
            ResultFormat::negotiate("*/*", &graph),
            Some(ResultFormat::NTriples)
        );
        assert_eq!(
            ResultFormat::negotiate("text/*", &boolean),
            None,
            "no text format holds a boolean"
        );
        assert_eq!(ResultFormat::negotiate("image/png", &boolean), None);
        assert_eq!(
            ResultFormat::negotiate("text/csv;q=0", &QueryResults::Boolean(false)),
            None
        );
    }
}
