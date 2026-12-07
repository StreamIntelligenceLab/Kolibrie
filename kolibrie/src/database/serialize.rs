/*
 * Copyright © 2025 Volodymyr Kadzhaia
 * Copyright © 2025 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Writing the store out as RDF/XML, N-Triples, N-Quads, Turtle and TriG

use super::KolibrieDB;
use shared::dataset_index::GraphId;
use shared::dictionary::Dictionary;
use shared::quoted_triple_store::{is_quoted_triple_id, QuotedTripleStore};
use shared::rdf_term;
use std::collections::BTreeMap;

impl KolibrieDB {
    /// Serialises the default graph as RDF/XML
    pub fn generate_rdf_xml(&mut self) -> String {
        let mut xml = String::new();
        xml.push_str("<?xml version=\"1.0\"?>\n");
        xml.push_str("<rdf:RDF");

        for (prefix, uri) in &self.prefixes {
            if prefix.is_empty() {
                xml.push_str(&format!(" xmlns=\"{}\"", uri));
            } else {
                xml.push_str(&format!(" xmlns:{}=\"{}\"", prefix, uri));
            }
        }
        xml.push_str(" xmlns:rdf=\"http://www.w3.org/1999/02/22-rdf-syntax-ns#\"");
        xml.push_str(">\n");

        let dict = self.dictionary.read();
        let mut subjects: BTreeMap<String, Vec<(String, String)>> = BTreeMap::new();
        let default_triples = self.query_default_triples(None, None, None);
        for triple in &default_triples {
            let subject = dict.decode(triple.subject);
            let predicate = dict.decode(triple.predicate);
            let object = dict.decode(triple.object);
            subjects
                .entry(subject.unwrap().to_string())
                .or_default()
                .push((predicate.unwrap().to_string(), object.unwrap().to_string()));
        }
        drop(dict);

        for (subject, po_pairs) in subjects {
            xml.push_str(&format!("  <rdf:Description rdf:about=\"{}\">\n", subject));
            for (predicate, object) in po_pairs {
                xml.push_str(&format!("    <{}>{}</{}>\n", predicate, object, predicate));
            }
            xml.push_str("  </rdf:Description>\n");
        }

        xml.push_str("</rdf:RDF>\n");
        xml
    }

    /// Serializes all triples as N-Triples-star format
    pub fn generate_ntriples(&self) -> String {
        self.write_ntriples(None)
    }

    fn write_ntriples(&self, skolem_base: Option<&str>) -> String {
        let dictionary = self.dictionary.read();
        let quoted = self.quoted_triples_for_writing();
        let write = |id| Self::written_term(id, &dictionary, &quoted, skolem_base);
        let mut output = String::new();
        for triple in self.query_default_triples(None, None, None) {
            output.push_str(&format!(
                "{} {} {} .\n",
                write(triple.subject),
                write(triple.predicate),
                write(triple.object)
            ));
        }
        output
    }

    /// Serialises every graph as N-Quads, replacing blank nodes with Skolem IRIs under `base`
    pub fn generate_nquads_skolemised(&self, base: &str) -> String {
        self.write_nquads(Some(base))
    }

    /// Serialises the default graph as N-Triples, replacing blank nodes with Skolem IRIs under
    /// `base`
    pub fn generate_ntriples_skolemised(&self, base: &str) -> String {
        self.write_ntriples(Some(base))
    }

    /// Serialises every graph as N-Quads, which unlike N-Triples preserves named graphs
    pub fn generate_nquads(&self) -> String {
        self.write_nquads(None)
    }

    fn write_nquads(&self, skolem_base: Option<&str>) -> String {
        let dictionary = self.dictionary.read();
        let quoted = self.quoted_triples_for_writing();
        let write = |id| Self::written_term(id, &dictionary, &quoted, skolem_base);
        let mut output = String::new();
        for quad in self.dataset_index.all_quads() {
            output.push_str(&write(quad.subject));
            output.push(' ');
            output.push_str(&write(quad.predicate));
            output.push(' ');
            output.push_str(&write(quad.object));
            if let GraphId::Named(graph) = quad.graph {
                output.push(' ');
                output.push_str(&write(graph));
            }
            output.push_str(" .\n");
        }
        output
    }

    /// Serializes all triples as Turtle-star format with prefix declarations
    pub fn generate_turtle(&self) -> String {
        let mut output = self.prefix_header();
        self.write_turtle_triples(GraphId::Default, "", &mut output);
        output
    }

    /// Serialises every graph as TriG: the default graph's triples at the top level and each
    /// named graph, empty ones included, in its own `<g> { … }` block
    pub fn generate_trig(&self) -> String {
        let mut output = self.prefix_header();
        self.write_turtle_triples(GraphId::Default, "", &mut output);
        for graph in self.dataset_index.named_graphs() {
            let GraphId::Named(name) = graph else {
                continue;
            };
            let name = self.decode_any(name).unwrap_or_default();
            if !output.is_empty() {
                output.push('\n');
            }
            output.push_str(&rdf_term::to_ntriples_term(&name));
            output.push_str(" {\n");
            self.write_turtle_triples(graph, "    ", &mut output);
            output.push_str("}\n");
        }
        output
    }

    /// The store's prefixes as `@prefix` lines, followed by a blank line when there are any
    fn prefix_header(&self) -> String {
        let mut output = String::new();
        for (prefix, uri) in &self.prefixes {
            output.push_str(&format!("@prefix {}: <{}> .\n", prefix, uri));
        }
        if !self.prefixes.is_empty() {
            output.push('\n');
        }
        output
    }

    /// Writes one graph's triples as Turtle, grouped by subject and predicate, each line
    /// starting with `indent`
    fn write_turtle_triples(&self, graph: GraphId, indent: &str, output: &mut String) {
        let mut subjects: BTreeMap<String, BTreeMap<String, Vec<String>>> = BTreeMap::new();
        let dictionary = self.dictionary.read();
        let quoted = self.quoted_triples_for_writing();
        let write = |id| Self::written_term(id, &dictionary, &quoted, None);
        self.dataset_index
            .for_each_quad_in_graph(graph, |subject, predicate, object| {
                subjects
                    .entry(write(subject))
                    .or_default()
                    .entry(write(predicate))
                    .or_default()
                    .push(write(object));
            });

        for (subject, predicates) in &subjects {
            output.push_str(indent);
            output.push_str(subject);

            let pred_count = predicates.len();
            for (i, (predicate, objects)) in predicates.iter().enumerate() {
                if i == 0 {
                    output.push(' ');
                } else {
                    output.push_str(" ;\n");
                    output.push_str(indent);
                    output.push_str("    ");
                }
                output.push_str(predicate);

                for (j, obj) in objects.iter().enumerate() {
                    if j > 0 {
                        output.push_str(" ,");
                    }
                    output.push(' ');
                    output.push_str(obj);
                }

                if i == pred_count - 1 {
                    output.push_str(" .\n");
                }
            }
        }
    }

    /// The quoted-triple store, read for the length of one serialisation
    fn quoted_triples_for_writing(&self) -> std::sync::RwLockReadGuard<'_, QuotedTripleStore> {
        self.quoted_triple_store
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// One term in N-Triples syntax, which Turtle and TriG write too: a quoted triple's own
    /// terms are written the same way, unlike
    /// [`shared::dictionary::Dictionary::decode_term`], which spells them bare, and with a
    /// `skolem_base` every blank node, a quoted triple's included, becomes a Skolem IRI under it
    fn written_term(
        id: u32,
        dictionary: &Dictionary,
        quoted: &QuotedTripleStore,
        skolem_base: Option<&str>,
    ) -> String {
        if is_quoted_triple_id(id) {
            if let Some((s, p, o)) = quoted.decode(id) {
                return format!(
                    "<< {} {} {} >>",
                    Self::written_term(s, dictionary, quoted, skolem_base),
                    Self::written_term(p, dictionary, quoted, skolem_base),
                    Self::written_term(o, dictionary, quoted, skolem_base)
                );
            }
        }
        let spelling = dictionary.decode(id).unwrap_or_default();
        match skolem_base {
            Some(base) => rdf_term::to_ntriples_term(&rdf_term::skolemise(spelling, base)),
            None => rdf_term::to_ntriples_term(spelling),
        }
    }
}
