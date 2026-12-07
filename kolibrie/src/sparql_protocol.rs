/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! The SPARQL 1.1 Protocol over HTTP: request text in, response text out
//!
//! A query's answer is written in the format the `Accept` header asks for: SPARQL Query Results
//! JSON, XML, CSV or TSV for `SELECT` and `ASK`, N-Triples or Turtle for `CONSTRUCT` and
//! `DESCRIBE`; `406 Not Acceptable` when it accepts none that fits. Without an `Accept` header
//! the answer is plain text, as before content negotiation: one tab-separated line per solution,
//! `true` or `false`, or N-Triples.
//!
//! ```no_run
//! use kolibrie::database::KolibrieDB;
//! use kolibrie::sparql_protocol::answer;
//!
//! let mut database = KolibrieDB::new();
//! let response = answer(
//!     &mut database,
//!     "GET /sparql?query=SELECT%20%3Fs%20WHERE%20%7B%20%3Fs%20%3Fp%20%3Fo%20%7D HTTP/1.1\r\n\r\n",
//! );
//! assert!(response.starts_with("HTTP/1.1 200 OK"));
//! ```

use crate::database::KolibrieDB;
use crate::results::{QueryResults, ResultFormat};
use percent_encoding::percent_decode;
use std::collections::HashMap;
use url::Url;

/// The media type of a plain-text answer
const TEXT_PLAIN: &str = "text/plain";

/// Answers one request against `database`, returning a complete HTTP response
pub fn answer(database: &mut KolibrieDB, request: &str) -> String {
    let context = database.ml_context().for_http();
    let (status, content_type, body) =
        crate::execute_query::with_ml_context(database, &context, |database| {
            dispatch(database, request)
        });
    format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
}

/// Which operation the request asks for, and the outcome of running it: status, media type and
/// body
fn dispatch(database: &mut KolibrieDB, request: &str) -> (&'static str, &'static str, String) {
    let mut headers = [httparse::EMPTY_HEADER; 16];
    let mut parsed = httparse::Request::new(&mut headers);
    parsed.parse(request.as_bytes()).unwrap();
    let accept = parsed
        .headers
        .iter()
        .find(|header| header.name.eq_ignore_ascii_case("Accept"))
        .map(|header| String::from_utf8_lossy(header.value).into_owned());
    let accept = accept.as_deref();
    let plain = |(status, body): (&'static str, String)| (status, TEXT_PLAIN, body);

    match parsed.method.unwrap_or("") {
        "GET" => {
            let url =
                Url::parse(&("http://localhost".to_owned() + parsed.path.unwrap_or("/"))).unwrap();
            let pairs: HashMap<_, _> = url.query_pairs().into_owned().collect();
            if let Some(query) = pairs.get("query") {
                return query_result(database, query, accept);
            }
        }
        "POST" => {
            let content_type = parsed
                .headers
                .iter()
                .find(|header| header.name.eq_ignore_ascii_case("Content-Type"))
                .map(|header| header.value);
            let body = request.split("\r\n\r\n").nth(1);
            match (content_type, body) {
                (Some(b"application/sparql-query"), Some(body)) => {
                    return query_result(database, body, accept)
                }
                (Some(b"application/sparql-update"), Some(body)) => {
                    return plain(update_result(database, body))
                }
                (Some(b"application/x-www-form-urlencoded"), Some(body)) => {
                    let params = form_parameters(body);
                    if let Some(query) = params.get("query") {
                        return query_result(database, query, accept);
                    }
                    if let Some(update) = params.get("update") {
                        return plain(update_result(database, update));
                    }
                }
                _ => {}
            }
        }
        _ => {}
    }

    ("400 Bad Request", TEXT_PLAIN, "Bad Request".to_string())
}

/// The status, media type and body for one query, written as `accept` asks
fn query_result(
    database: &mut KolibrieDB,
    query: &str,
    accept: Option<&str>,
) -> (&'static str, &'static str, String) {
    match crate::execute_query::execute_query_request(query, database) {
        Ok(results) => match accept {
            None => ("200 OK", TEXT_PLAIN, plain_text(&results)),
            Some(accept) => match ResultFormat::negotiate(accept, &results) {
                Some(format) => match results.write(format) {
                    Ok(body) => ("200 OK", format.media_type(), body),
                    Err(error) => ("500 Internal Server Error", TEXT_PLAIN, error),
                },
                None => (
                    "406 Not Acceptable",
                    TEXT_PLAIN,
                    format!(
                        "NOT_ACCEPTABLE: no format in Accept holds these results; offered: {}",
                        ResultFormat::ALL
                            .iter()
                            .filter(|format| format.holds(&results))
                            .map(|format| format.media_type())
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                ),
            },
        },
        Err(error) => {
            let (status, code) = query_error_status(&error);
            (status, TEXT_PLAIN, code)
        }
    }
}

/// The answer as plain text: a tab-separated line per solution, `true` or `false`, or N-Triples
fn plain_text(results: &QueryResults) -> String {
    match results {
        QueryResults::Solutions(solutions) => solutions
            .clone()
            .into_rows()
            .into_iter()
            .map(|row| row.join("\t"))
            .collect::<Vec<_>>()
            .join("\n"),
        QueryResults::Boolean(answer) => answer.to_string(),
        QueryResults::Graph(_) => results
            .write(ResultFormat::NTriples)
            .unwrap_or_default(),
    }
}

/// The status and error code a failed query answers with
fn query_error_status(error: &crate::execute_query::QueryError) -> (&'static str, String) {
    use crate::execute_query::QueryError;
    use crate::ml_policy::MlError;
    match error {
        QueryError::Ml(MlError::Disabled) => {
            ("503 Service Unavailable", "ML_FEATURE_DISABLED".to_string())
        }
        QueryError::Ml(MlError::Forbidden) => ("403 Forbidden", "ML_FORBIDDEN".to_string()),
        QueryError::Ml(MlError::InvalidArtifact) => {
            ("403 Forbidden", "ML_INVALID_ARTIFACT".to_string())
        }
        QueryError::Ml(MlError::InvalidConfiguration) => (
            "503 Service Unavailable",
            "ML_INVALID_CONFIGURATION".to_string(),
        ),
        _ => ("400 Bad Request", "QUERY_EXECUTION_FAILED".to_string()),
    }
}

/// The status and body for one update request, which is applied whole or not at all; the
/// standalone `INSERT { ... }` and `DELETE { ... }` forms are read as `INSERT DATA` and
/// `DELETE DATA`
pub fn update_result(database: &mut KolibrieDB, update: &str) -> (&'static str, String) {
    match crate::execute_query::execute_sparql_update_compat(update, database) {
        Ok(summary) => (
            "200 OK",
            format!(
                "Update Successful (inserted {}, deleted {})",
                summary.inserted_quads, summary.deleted_quads
            ),
        ),
        Err(error) => ("400 Bad Request", format!("Update Failed: {error}")),
    }
}

/// `name=value` pairs from a form-encoded body, with `+` read as a space
fn form_parameters(body: &str) -> HashMap<String, String> {
    body.split('&')
        .map(|pair| {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            (decode_component(name), decode_component(value))
        })
        .collect()
}

fn decode_component(component: &str) -> String {
    let normalized = component
        .bytes()
        .map(|byte| if byte == b'+' { b' ' } else { byte })
        .collect::<Vec<_>>();
    percent_decode(&normalized).decode_utf8_lossy().into_owned()
}
