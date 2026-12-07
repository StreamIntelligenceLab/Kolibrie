/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! SPARQL 1.1 Query Results JSON Format, with RDF-star's `triple` terms

use super::term::ResultTerm;
use super::Solutions;
use serde_json::{json, Map, Value};

pub(super) fn solutions(solutions: &Solutions) -> String {
    let bindings: Vec<Value> = solutions
        .iter()
        .map(|solution| {
            let mut binding = Map::new();
            for (variable, value) in solutions.variables().iter().zip(solution.values()) {
                if let Some(value) = value {
                    binding.insert(variable.clone(), term(&ResultTerm::parse(value)));
                }
            }
            Value::Object(binding)
        })
        .collect();
    json!({
        "head": { "vars": solutions.variables() },
        "results": { "bindings": bindings },
    })
    .to_string()
}

pub(super) fn boolean(answer: bool) -> String {
    // Written by hand so `head` comes first, as in the specification's examples
    format!(r#"{{"head":{{}},"boolean":{answer}}}"#)
}

fn term(value: &ResultTerm) -> Value {
    match value {
        ResultTerm::Iri(iri) => json!({ "type": "uri", "value": iri }),
        ResultTerm::BlankNode(label) => json!({ "type": "bnode", "value": label }),
        ResultTerm::Literal {
            lexical,
            datatype,
            language,
        } => {
            let mut object = Map::new();
            object.insert("type".to_string(), json!("literal"));
            object.insert("value".to_string(), json!(lexical));
            if let Some(language) = language {
                object.insert("xml:lang".to_string(), json!(language));
            } else if let Some(datatype) = datatype {
                object.insert("datatype".to_string(), json!(datatype));
            }
            Value::Object(object)
        }
        ResultTerm::Triple(terms) => json!({
            "type": "triple",
            "value": {
                "subject": term(&terms[0]),
                "predicate": term(&terms[1]),
                "object": term(&terms[2]),
            },
        }),
    }
}
