/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! The Kolibrie HTTP server: a REST surface and the browser playground, on port 8080

use datalog::parser_n3_logic::parse_n3_rule;
use datalog::reasoning::Reasoner;
use datalogmtl::automata::{
    self,
    interval::{TInterval, NEG_INF, POS_INF},
};
use datalogmtl::evaluator::DatalogMTLEvaluator;
use datalogmtl::meteor_fmt;
use datalogmtl::parser::{parse_data, parse_program};
use datalogmtl::rdf_parser::{
    parse_interval as parse_dmtl_interval, parse_rules as parse_dmtl_rules, parse_stream_shapes,
};
use datalogmtl::store::IntervalFactStore;
use datalogmtl::stream::{RdfEvent, ShapeIngester};
use datalogmtl::syntax::{DatalogMTLRule, Mode};
use kolibrie::database::KolibrieDB;
use kolibrie::execute_query::QueryError;
use kolibrie::rsp_engine::{
    CrossWindowReasoningMode, OperationMode, QueryExecutionMode, RSPBuilder, ResultConsumer,
    SimpleR2R, WindowReasoningMode,
};
use kolibrie::rule_execution::process_rule_definition;
use serde::{Deserialize, Serialize};
use shared::dictionary::Dictionary;
use shared::term_encoder::SharedTerms;
use shared::triple::Triple;
use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

struct EngineSession {
    engine: kolibrie::rsp_engine::RSPEngine<Triple, Vec<(String, String)>>,
    sse_sender: Arc<Mutex<Option<Sender<String>>>>,
}

type Sessions = Arc<Mutex<HashMap<String, EngineSession>>>;

struct DmtlSession {
    evaluator: DatalogMTLEvaluator<IntervalFactStore>,
    shape_ingester: Option<ShapeIngester>,
    sse_sender: Arc<Mutex<Option<Sender<String>>>>,
}

type DmtlSessions = Arc<Mutex<HashMap<String, DmtlSession>>>;

static SESSION_COUNTER: AtomicU64 = AtomicU64::new(1);

const READ_CHUNK_SIZE: usize = 8 * 1024;
const MAX_REQUEST_SIZE: usize = 64 * 1024 * 1024;
const INCOMPLETE_JSON_GRACE_PERIOD: Duration = Duration::from_millis(750);

struct HttpRequest {
    method: String,
    path: String,
    body: Vec<u8>,
}

#[derive(Debug, Deserialize)]
struct QueryRequest {
    #[serde(default)]
    sparql: Option<String>,
    #[serde(default)]
    queries: Option<Vec<String>>,
    #[serde(default)]
    rdf: Option<String>,
    #[serde(default)]
    n3logic: Option<String>,
    /// A SPARQL 1.2 RL rule set, materialised into the data before the queries run
    #[serde(default)]
    srl: Option<String>,
    /// `chains` for chain stratification; the specification's algorithm otherwise
    #[serde(default)]
    srl_strategy: Option<String>,
    /// The graphs the `srl` rules read together, each an IRI or `DEFAULT` for the default
    /// graph; the default graph alone when left out
    #[serde(default)]
    srl_graphs: Option<Vec<String>>,
    /// The graph the `srl` rules add to, named as in `srl_graphs`; the first graph read when
    /// left out
    #[serde(default)]
    srl_into: Option<String>,
    #[serde(default)]
    rule: Option<String>,
    #[serde(default)]
    rules: Option<Vec<String>>,
    #[serde(default = "default_format")]
    format: String,
}

fn default_format() -> String {
    "rdfxml".to_string()
}

#[derive(Debug, Serialize)]
struct QueryResponse {
    results: Vec<QueryResult>,
}

#[derive(Debug, Serialize)]
struct QueryResult {
    query_index: usize,
    query: String,
    data: Vec<Vec<String>>,
    execution_time_ms: f64,
}

#[derive(Debug, Serialize)]
struct ErrorResponse {
    error: String,
}

#[derive(Debug, Deserialize)]
struct StreamEvent {
    stream: String,
    timestamp: usize,
    ntriples: String,
}

#[derive(Debug, Deserialize)]
struct RspQueryRequest {
    query: String,
    #[serde(default)]
    events: Vec<StreamEvent>,
    #[serde(default)]
    static_rdf: Option<String>,
    #[serde(default = "default_format")]
    static_format: String,
    /// A SPARQL 1.2 RL rule set: with `WINDOW` blocks it reasons across windows, otherwise over
    /// each window's content
    #[serde(default)]
    srl: Option<String>,
    /// `chains` for chain stratification of `srl`; the specification's algorithm otherwise
    #[serde(default)]
    srl_strategy: Option<String>,
    /// `incremental`, `naive` or `dred`: how cross-window rules are kept as windows slide; the
    /// engine chooses by the rules otherwise
    #[serde(default)]
    cross_window_reasoning: Option<String>,
    /// `from_scratch` (the default), `dred` or `expiration_time`: how rules over each window's
    /// content are kept across its firings
    #[serde(default)]
    window_reasoning: Option<String>,
}

#[derive(Debug, Serialize)]
struct RspQueryResponse {
    data: Vec<Vec<String>>,
    total_results: usize,
    execution_time_ms: f64,
}

#[derive(Debug, Deserialize)]
struct RspRegisterRequest {
    query: String,
    #[serde(default)]
    static_rdf: Option<String>,
    #[serde(default = "default_format")]
    static_format: String,
    #[serde(default)]
    n3logic: Option<String>,
    #[serde(default)]
    sparql_rules: Option<Vec<String>>,
    /// A SPARQL 1.2 RL rule set: with `WINDOW` blocks it reasons across windows, otherwise over
    /// each window's content
    #[serde(default)]
    srl: Option<String>,
    /// `chains` for chain stratification of `srl`; the specification's algorithm otherwise
    #[serde(default)]
    srl_strategy: Option<String>,
    /// `incremental`, `naive` or `dred`: how cross-window rules are kept as windows slide; the
    /// engine chooses by the rules otherwise
    #[serde(default)]
    cross_window_reasoning: Option<String>,
    /// `from_scratch` (the default), `dred` or `expiration_time`: how rules over each window's
    /// content are kept across its firings
    #[serde(default)]
    window_reasoning: Option<String>,
}

#[derive(Debug, Serialize)]
struct RspRegisterResponse {
    session_id: String,
    streams: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct RspPushRequest {
    session_id: String,
    stream: String,
    timestamp: usize,
    ntriples: String,
}

#[derive(Debug, Deserialize)]
struct DmtlRegisterRequest {
    rules: String,
    #[serde(default)]
    background_ntriples: Option<String>,
    #[serde(default)]
    stream_shapes: Option<String>,
    #[serde(default)]
    horizon_ms: Option<u64>,
}

#[derive(Debug, Serialize)]
struct DmtlRegisterResponse {
    session_id: String,
    stream_iris: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct DmtlPushRequest {
    session_id: String,
    timestamp: u64,
    ntriples: String,
    #[serde(default)]
    stream_iri: Option<String>,
}

#[derive(Debug, Serialize)]
struct DmtlTickResult {
    timestamp: u64,
    derived: Vec<[String; 3]>,
    metrics: serde_json::Value,
}

#[derive(Debug, Deserialize)]
struct DmtlStaticRequest {
    program: String,
    data: String,
    #[serde(default)]
    strategy: Option<String>,
    #[serde(default)]
    queries: Option<String>,
    #[serde(default)]
    syntax: Option<String>,
}

#[derive(Debug, Deserialize)]
struct SrlReasonRequest {
    rules: String,
    #[serde(default)]
    data: String,
    #[serde(default)]
    strategy: Option<String>,
    #[serde(default)]
    proof: bool,
}

#[derive(Debug, Serialize)]
struct SrlReasonResponse {
    /// The inference graph as N-Triples 1.2
    triples: String,
    count: usize,
    /// Rule numbers, from 1, per stratum; for chain stratification, per rank
    strata: Vec<Vec<usize>>,
    execution_time_ms: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    proof: Option<String>,
}

#[derive(Debug, Serialize)]
struct DmtlEntailAnswer {
    query: String,
    holds: bool,
}

#[derive(Debug, Serialize)]
struct DmtlStaticResponse {
    facts: Vec<String>,
    entailment: Vec<DmtlEntailAnswer>,
    note: Option<String>,
}

/// Format a decoded dictionary term as an N-Triples token
fn term_to_ntriples_token(term: &str) -> String {
    if term.starts_with('"') || term.starts_with("_:") {
        term.to_string()
    } else {
        format!("<{}>", term)
    }
}

/// Export every triple in `db` as an N-Triples string
fn db_to_ntriples(db: &KolibrieDB) -> String {
    let dict = db.dictionary();
    let mut out = String::new();
    let triples = db.query_default_triples(None, None, None);
    for triple in &triples {
        if let (Some(s), Some(p), Some(o)) = (
            dict.decode(triple.subject),
            dict.decode(triple.predicate),
            dict.decode(triple.object),
        ) {
            out.push_str(&format!(
                "{} {} {} .\n",
                term_to_ntriples_token(s),
                term_to_ntriples_token(p),
                term_to_ntriples_token(o)
            ));
        }
    }
    out
}

/// Convert collected RSP result rows into a table (first row = headers)
fn results_to_table(results: &[Vec<(String, String)>]) -> Vec<Vec<String>> {
    if results.is_empty() {
        return vec![];
    }
    let mut headers: Vec<String> = Vec::new();
    for row in results {
        for (key, _) in row {
            if !headers.contains(key) {
                headers.push(key.clone());
            }
        }
    }
    let mut table: Vec<Vec<String>> = vec![headers.clone()];
    for row in results {
        let map: HashMap<String, String> = row.iter().cloned().collect();
        let values: Vec<String> = headers
            .iter()
            .map(|h| map.get(h).cloned().unwrap_or_default())
            .collect();
        table.push(values);
    }
    table
}

fn has_n3_rule_text(text: &str) -> bool {
    text.lines()
        .map(str::trim_start)
        .any(|line| !line.starts_with('#') && line.contains("=>"))
}

fn strip_hash_comments(text: &str) -> String {
    let mut output = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    let mut in_iri = false;
    let mut in_literal = false;
    let mut escaped = false;

    while let Some(ch) = chars.next() {
        match ch {
            '#' if !in_iri && !in_literal => {
                while let Some(next) = chars.next() {
                    if next == '\n' {
                        output.push('\n');
                        break;
                    }
                }
                escaped = false;
            }
            '<' if !in_literal => {
                in_iri = false;
                let mut lookahead = chars.clone();
                while let Some(next) = lookahead.next() {
                    if next == '>' {
                        in_iri = true;
                        break;
                    }
                    if next.is_whitespace() {
                        break;
                    }
                }
                output.push(ch);
                escaped = false;
            }
            '>' if in_iri && !escaped => {
                in_iri = false;
                output.push(ch);
                escaped = false;
            }
            '"' if !in_iri && !escaped => {
                in_literal = !in_literal;
                output.push(ch);
                escaped = false;
            }
            '\\' if in_literal && !escaped => {
                output.push(ch);
                escaped = true;
            }
            _ => {
                output.push(ch);
                escaped = false;
            }
        }
    }

    output
}

fn http_ml_context(
) -> Result<&'static kolibrie::ml_policy::MlExecutionContext, &'static kolibrie::ml_policy::MlError>
{
    static CONTEXT: std::sync::OnceLock<
        Result<kolibrie::ml_policy::MlExecutionContext, kolibrie::ml_policy::MlError>,
    > = std::sync::OnceLock::new();
    CONTEXT
        .get_or_init(|| {
            if cfg!(feature = "ml") {
                kolibrie::ml_policy::MlExecutionContext::from_environment()
            } else {
                Ok(kolibrie::ml_policy::MlExecutionContext::disabled())
            }
        })
        .as_ref()
}

/// The response for a failed query, mapping [`QueryError`] to this server's wire codes
fn query_error_response(error: &QueryError) -> String {
    let code = match error {
        QueryError::Ml(policy) => policy.to_string(),
        QueryError::Parse(_) | QueryError::Unsupported(_) | QueryError::Execution(_) => {
            "QUERY_EXECUTION_FAILED".to_string()
        }
    };
    ml_error_response(&code)
}

fn ml_error_response(error: &str) -> String {
    let (status, code) = match error {
        "ML_FEATURE_DISABLED" => ("503 Service Unavailable", "ML_FEATURE_DISABLED"),
        "ML_FORBIDDEN" => ("403 Forbidden", "ML_FORBIDDEN"),
        "ML_INVALID_ARTIFACT" => ("403 Forbidden", "ML_INVALID_ARTIFACT"),
        "ML_INVALID_CONFIGURATION" => ("503 Service Unavailable", "ML_INVALID_CONFIGURATION"),
        _ => ("400 Bad Request", "QUERY_EXECUTION_FAILED"),
    };
    let body = serde_json::json!({"error": code}).to_string();
    format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nAccess-Control-Allow-Origin: *\r\n\r\n{body}", body.len())
}

fn main() {
    if http_ml_context().is_err() {
        eprintln!("ML_INVALID_CONFIGURATION");
        std::process::exit(1);
    }
    println!("Starting Kolibrie HTTP Server on 0.0.0.0:8080");

    let sessions: Sessions = Arc::new(Mutex::new(HashMap::new()));
    let dmtl_sessions: DmtlSessions = Arc::new(Mutex::new(HashMap::new()));

    let listener = TcpListener::bind("0.0.0.0:8080").expect("Failed to bind to port 8080");

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let sessions = Arc::clone(&sessions);
                let dmtl_sessions = Arc::clone(&dmtl_sessions);
                thread::spawn(move || {
                    handle_client(stream, sessions, dmtl_sessions);
                });
            }
            Err(_e) => {
                eprintln!("HTTP_OPERATION_FAILED");
            }
        }
    }
}

fn handle_client(mut stream: TcpStream, sessions: Sessions, dmtl_sessions: DmtlSessions) {
    match read_http_request(&mut stream) {
        Ok(request) => {
            if request.method == "GET" && request.path.starts_with("/rsp/events/") {
                let session_id = request.path["/rsp/events/".len()..].to_string();
                rsp_events_sse(&session_id, stream, &sessions);
                return;
            }

            if request.method == "GET" && request.path.starts_with("/datalogmtl/events/") {
                let id = request.path["/datalogmtl/events/".len()..].to_string();
                handle_dmtl_sse(&id, stream, &dmtl_sessions);
                return;
            }

            let response = handle_request(&request, &sessions, &dmtl_sessions);
            let _ = stream.write_all(response.as_bytes());
            let _ = stream.flush();
        }
        Err(e) if e.kind() == io::ErrorKind::InvalidData => {
            eprintln!("HTTP_OPERATION_FAILED");
            let response = error_response(413, "Payload Too Large");
            let _ = stream.write_all(response.as_bytes());
            let _ = stream.flush();
        }
        Err(_e) => {
            eprintln!("HTTP_OPERATION_FAILED");
            let response = error_response(400, "Bad Request");
            let _ = stream.write_all(response.as_bytes());
            let _ = stream.flush();
        }
    }
}

fn read_http_request(stream: &mut TcpStream) -> io::Result<HttpRequest> {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
    let mut request = Vec::with_capacity(READ_CHUNK_SIZE);
    let mut buffer = [0u8; READ_CHUNK_SIZE];

    loop {
        let size = stream.read(&mut buffer)?;
        if size == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "connection closed before request headers were received",
            ));
        }
        request.extend_from_slice(&buffer[..size]);
        ensure_request_size(request.len())?;

        let Some(header_end) = header_delimiter_end(&request) else {
            continue;
        };

        let headers = String::from_utf8_lossy(&request[..header_end]).into_owned();
        let (method, path) = parse_request_line(&headers)?;

        if has_chunked_transfer_encoding(&headers) {
            loop {
                match decode_chunked_body(&request[header_end..])? {
                    Some(body) => return Ok(HttpRequest { method, path, body }),
                    None => {
                        let size = stream.read(&mut buffer)?;
                        if size == 0 {
                            return Err(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "connection closed before complete chunked body was received",
                            ));
                        }
                        request.extend_from_slice(&buffer[..size]);
                        ensure_request_size(request.len())?;
                    }
                }
            }
        }

        let content_length = parse_content_length(&headers);
        let mut body_end = if let Some(content_length) = content_length {
            let total_size = header_end.checked_add(content_length).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "request is too large")
            })?;
            ensure_request_size(total_size)?;
            total_size
        } else {
            request.len()
        };

        while request.len() < body_end {
            let size = stream.read(&mut buffer)?;
            if size == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "connection closed before complete request body was received",
                ));
            }
            request.extend_from_slice(&buffer[..size]);
            ensure_request_size(request.len())?;
        }

        if is_json_request(&headers) && json_body_needs_more_bytes(&request[header_end..body_end]) {
            if body_end < request.len() {
                body_end = request.len();
            }

            let extra_bytes =
                read_until_json_complete(stream, &mut request, header_end, &mut body_end)?;
            if extra_bytes > 0 {
                eprintln!(
                    "HTTP JSON body needed {} extra byte(s) beyond the initial framing",
                    extra_bytes
                );
            }
        }

        request.truncate(body_end);
        let body = request[header_end..].to_vec();
        return Ok(HttpRequest { method, path, body });
    }
}

fn parse_request_line(headers: &str) -> io::Result<(String, String)> {
    let request_line = headers.lines().next().unwrap_or("");
    let parts: Vec<&str> = request_line.split_whitespace().collect();

    if parts.len() < 2 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "request line is missing method or path",
        ));
    }

    Ok((parts[0].to_string(), parts[1].to_string()))
}

fn ensure_request_size(size: usize) -> io::Result<()> {
    if size > MAX_REQUEST_SIZE {
        Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("request exceeds {} byte limit", MAX_REQUEST_SIZE),
        ))
    } else {
        Ok(())
    }
}

fn header_delimiter_end(request: &[u8]) -> Option<usize> {
    request
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map(|position| position + 4)
        .or_else(|| {
            request
                .windows(2)
                .position(|window| window == b"\n\n")
                .map(|position| position + 2)
        })
}

fn parse_content_length(headers: &str) -> Option<usize> {
    headers.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        if name.eq_ignore_ascii_case("content-length") {
            value.trim().parse::<usize>().ok()
        } else {
            None
        }
    })
}

fn has_chunked_transfer_encoding(headers: &str) -> bool {
    headers.lines().any(|line| {
        let Some((name, value)) = line.split_once(':') else {
            return false;
        };
        name.eq_ignore_ascii_case("transfer-encoding")
            && value
                .split(',')
                .any(|encoding| encoding.trim().eq_ignore_ascii_case("chunked"))
    })
}

fn is_json_request(headers: &str) -> bool {
    headers.lines().any(|line| {
        let Some((name, value)) = line.split_once(':') else {
            return false;
        };
        name.eq_ignore_ascii_case("content-type")
            && value
                .split(';')
                .next()
                .map(|content_type| content_type.trim().eq_ignore_ascii_case("application/json"))
                .unwrap_or(false)
    })
}

fn json_body_needs_more_bytes(body: &[u8]) -> bool {
    match serde_json::from_slice::<serde_json::Value>(body) {
        Ok(_) => false,
        Err(e) => e.is_eof(),
    }
}

fn read_until_json_complete(
    stream: &mut TcpStream,
    request: &mut Vec<u8>,
    header_end: usize,
    body_end: &mut usize,
) -> io::Result<usize> {
    let previous_timeout = stream.read_timeout().ok().flatten();
    let _ = stream.set_read_timeout(Some(INCOMPLETE_JSON_GRACE_PERIOD));

    let mut buffer = [0u8; READ_CHUNK_SIZE];
    let mut extra_bytes = 0;

    while json_body_needs_more_bytes(&request[header_end..*body_end]) {
        match stream.read(&mut buffer) {
            Ok(0) => break,
            Ok(size) => {
                request.extend_from_slice(&buffer[..size]);
                ensure_request_size(request.len())?;
                *body_end = request.len();
                extra_bytes += size;
            }
            Err(e)
                if e.kind() == io::ErrorKind::WouldBlock || e.kind() == io::ErrorKind::TimedOut =>
            {
                break;
            }
            Err(e) => {
                let _ = stream.set_read_timeout(previous_timeout);
                return Err(e);
            }
        }
    }

    let _ = stream.set_read_timeout(previous_timeout);
    Ok(extra_bytes)
}

fn decode_chunked_body(body: &[u8]) -> io::Result<Option<Vec<u8>>> {
    let mut decoded = Vec::new();
    let mut position = 0;

    loop {
        let Some(line_end) = find_crlf(&body[position..]) else {
            return Ok(None);
        };
        let size_line = &body[position..position + line_end];
        let size_text = std::str::from_utf8(size_line)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid chunk size"))?;
        let size_hex = size_text.split(';').next().unwrap_or("").trim();
        let chunk_size = usize::from_str_radix(size_hex, 16)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid chunk size"))?;
        position += line_end + 2;

        if chunk_size == 0 {
            if body.len() < position + 2 {
                return Ok(None);
            }
            if body[position..].starts_with(b"\r\n") {
                return Ok(Some(decoded));
            }
            if let Some(trailer_end) = body[position..]
                .windows(4)
                .position(|window| window == b"\r\n\r\n")
            {
                position += trailer_end + 4;
                let _ = position;
                return Ok(Some(decoded));
            }
            return Ok(None);
        }

        let chunk_end = position
            .checked_add(chunk_size)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "chunk is too large"))?;
        if body.len() < chunk_end + 2 {
            return Ok(None);
        }
        if &body[chunk_end..chunk_end + 2] != b"\r\n" {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "chunk is missing trailing CRLF",
            ));
        }

        decoded.extend_from_slice(&body[position..chunk_end]);
        ensure_request_size(decoded.len())?;
        position = chunk_end + 2;
    }
}

fn find_crlf(bytes: &[u8]) -> Option<usize> {
    bytes.windows(2).position(|window| window == b"\r\n")
}

fn handle_request(
    request: &HttpRequest,
    sessions: &Sessions,
    dmtl_sessions: &DmtlSessions,
) -> String {
    let method = request.method.as_str();
    let path = request.path.as_str();

    if method == "GET" && path == "/" {
        return serve_playground();
    }

    if method == "POST" && path == "/query" {
        return match request_body(&request.body) {
            Some(body) => execute_sparql_with_context(body),
            None => json_error_response("Request body is not valid UTF-8"),
        };
    }

    if method == "POST" && path == "/rsp-query" {
        return match request_body(&request.body) {
            Some(body) => execute_rsp_query(body),
            None => json_error_response("Request body is not valid UTF-8"),
        };
    }

    if method == "POST" && path == "/rsp/register" {
        return match request_body(&request.body) {
            Some(body) => rsp_register(body, sessions),
            None => json_error_response("Request body is not valid UTF-8"),
        };
    }

    if method == "POST" && path == "/rsp/push" {
        return match request_body(&request.body) {
            Some(body) => rsp_push(body, sessions),
            None => json_error_response("Request body is not valid UTF-8"),
        };
    }

    if method == "POST" && path == "/datalogmtl/register" {
        return match request_body(&request.body) {
            Some(body) => handle_dmtl_register(body, dmtl_sessions),
            None => json_error_response("Request body is not valid UTF-8"),
        };
    }

    if method == "POST" && path == "/datalogmtl/push" {
        return match request_body(&request.body) {
            Some(body) => handle_dmtl_push(body, dmtl_sessions),
            None => json_error_response("Request body is not valid UTF-8"),
        };
    }

    if method == "POST" && path == "/datalogmtl/static" {
        return match request_body(&request.body) {
            Some(body) => handle_dmtl_static(body),
            None => json_error_response("Request body is not valid UTF-8"),
        };
    }

    if method == "POST" && path == "/srl/reason" {
        return match request_body(&request.body) {
            Some(body) => handle_srl_reason(body),
            None => json_error_response("Request body is not valid UTF-8"),
        };
    }

    if method == "OPTIONS" {
        return cors_response();
    }

    error_response(404, "Not Found")
}

fn request_body(body: &[u8]) -> Option<&str> {
    match std::str::from_utf8(body) {
        Ok(body) => Some(body),
        Err(_e) => {
            eprintln!("HTTP_OPERATION_FAILED");
            None
        }
    }
}

fn rsp_register(body: &str, sessions: &Sessions) -> String {
    let req: RspRegisterRequest = match serde_json::from_str(body) {
        Ok(r) => r,
        Err(_e) => {
            eprintln!("HTTP_OPERATION_FAILED");
            return json_error_response("INVALID_JSON");
        }
    };

    let policy_db = KolibrieDB::new();
    for text in std::iter::once(&req.query).chain(req.sparql_rules.iter().flatten()) {
        if let Err(error) =
            kolibrie::execute_query::validate_query_policy(&strip_hash_comments(text), &policy_db)
        {
            return query_error_response(&error);
        }
    }
    println!("RSP register: building engine for new session");

    let sse_sender: Arc<Mutex<Option<Sender<String>>>> = Arc::new(Mutex::new(None));
    let sse_sender_for_consumer = Arc::clone(&sse_sender);

    let result_consumer = ResultConsumer::<Vec<(String, String)>> {
        function: Arc::new(move |row: Vec<(String, String)>| {
            let map: serde_json::Map<String, serde_json::Value> = row
                .iter()
                .map(|(k, v)| (k.clone(), serde_json::Value::String(v.clone())))
                .collect();
            let json = serde_json::to_string(&map).unwrap_or_default();
            if let Some(tx) = sse_sender_for_consumer.lock().unwrap().as_ref() {
                let _ = tx.send(json);
            }
        }),
    };

    let r2r = Box::new(SimpleR2R::with_execution_mode(QueryExecutionMode::Volcano));

    let cleaned_query = strip_hash_comments(&req.query);
    let cleaned_n3logic = req.n3logic.as_deref().map(strip_hash_comments);
    let n3logic = cleaned_n3logic
        .as_deref()
        .filter(|text| has_n3_rule_text(text))
        .unwrap_or("");
    let sparql_rules = req
        .sparql_rules
        .clone()
        .unwrap_or_default()
        .into_iter()
        .map(|rule| strip_hash_comments(&rule))
        .collect::<Vec<_>>();

    let srl = req.srl.as_deref().filter(|text| !text.trim().is_empty());
    let mut builder = RSPBuilder::new()
        .add_rsp_ql_query(&cleaned_query)
        .set_operation_mode(OperationMode::SingleThread)
        .add_consumer(result_consumer)
        .add_r2r(r2r)
        .add_rules(n3logic)
        .add_sparql_rules(sparql_rules)
        .set_srl_stratification(srl_stratification(req.srl_strategy.as_deref()));
    if let Some(srl) = srl {
        builder = builder.add_srl_rules(srl);
    }
    let builder = match reasoning_modes(
        builder,
        req.cross_window_reasoning.as_deref(),
        req.window_reasoning.as_deref(),
    ) {
        Ok(builder) => builder,
        Err(error) => return json_error_response(&error),
    };
    let mut engine: kolibrie::rsp_engine::RSPEngine<Triple, Vec<(String, String)>> =
        match builder.build() {
            Ok(e) => e,
            Err(error) => {
                eprintln!("HTTP_OPERATION_FAILED");
                return json_error_response(&format!("RSP_BUILD_FAILED: {error}"));
            }
        };

    if let Some(static_rdf) = &req.static_rdf {
        if !static_rdf.trim().is_empty() {
            let cleaned_static_rdf;
            let static_rdf_for_parse = match req.static_format.as_str() {
                "ntriples" | "turtle" => {
                    cleaned_static_rdf = strip_hash_comments(static_rdf);
                    cleaned_static_rdf.as_str()
                }
                _ => static_rdf.as_str(),
            };
            let ntriples = match req.static_format.as_str() {
                "ntriples" => static_rdf_for_parse.to_string(),
                _ => {
                    let mut static_db = KolibrieDB::new();
                    match req.static_format.as_str() {
                        "turtle" => static_db.parse_turtle(static_rdf_for_parse),
                        _ => static_db.parse_rdf(static_rdf_for_parse),
                    }
                    db_to_ntriples(&static_db)
                }
            };
            if !ntriples.is_empty() {
                engine.add_static_ntriples(&ntriples);
                println!(
                    "RSP register: loaded static data ({} bytes)",
                    ntriples.len()
                );
            }
        }
    }

    let streams = engine.stream_iris();
    let session_id = SESSION_COUNTER.fetch_add(1, Ordering::Relaxed).to_string();

    sessions
        .lock()
        .unwrap()
        .insert(session_id.clone(), EngineSession { engine, sse_sender });

    println!("RSP_SESSION_CREATED stream_count={}", streams.len());

    let response = RspRegisterResponse {
        session_id,
        streams,
    };
    let json = serde_json::to_string(&response).unwrap_or_default();
    format!(
        "HTTP/1.1 200 OK\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         Access-Control-Allow-Origin: *\r\n\
         Access-Control-Allow-Methods: POST, OPTIONS\r\n\
         Access-Control-Allow-Headers: Content-Type\r\n\
         \r\n\
         {}",
        json.len(),
        json
    )
}

fn rsp_push(body: &str, sessions: &Sessions) -> String {
    let req: RspPushRequest = match serde_json::from_str(body) {
        Ok(r) => r,
        Err(_e) => {
            eprintln!("HTTP_OPERATION_FAILED");
            return json_error_response("INVALID_JSON");
        }
    };

    let ntriples = strip_hash_comments(&req.ntriples);
    if ntriples.trim().is_empty() {
        return json_ok();
    }

    let mut sessions_lock = sessions.lock().unwrap();
    let session = match sessions_lock.get_mut(&req.session_id) {
        Some(s) => s,
        None => {
            eprintln!("HTTP_OPERATION_FAILED");
            return json_error_response("Session not found");
        }
    };

    let triples = session.engine.parse_data(&ntriples);
    println!("RSP_PUSH triple_count={}", triples.len());

    for triple in triples {
        session
            .engine
            .add_to_stream(&req.stream, triple, req.timestamp);
    }

    session.engine.process_single_thread_window_results();

    if let Some(tx) = session.sse_sender.lock().unwrap().as_ref() {
        let _ = tx.send("__FIRING_END__".to_string());
    }

    json_ok()
}

/// SSE handler — writes the event-stream headers and then blocks, forwarding results to the browser
/// as they arrive via an in-process channel
fn rsp_events_sse(session_id: &str, mut stream: TcpStream, sessions: &Sessions) {
    let sse_sender_arc = {
        let lock = sessions.lock().unwrap();
        match lock.get(session_id) {
            Some(s) => Arc::clone(&s.sse_sender),
            None => {
                let resp = error_response(404, "Session not found");
                let _ = stream.write_all(resp.as_bytes());
                return;
            }
        }
    };

    let (tx, rx) = mpsc::channel::<String>();
    sse_sender_arc.lock().unwrap().replace(tx);

    if stream
        .write_all(
            b"HTTP/1.1 200 OK\r\n\
              Content-Type: text/event-stream\r\n\
              Cache-Control: no-cache\r\n\
              Access-Control-Allow-Origin: *\r\n\
              \r\n",
        )
        .is_err()
    {
        return;
    }
    stream.flush().ok();

    println!("RSP_CLIENT_CONNECTED");

    for received in rx {
        let msg = if received == "__FIRING_END__" {
            "event: firing\ndata: {}\n\n".to_string()
        } else {
            format!("data: {}\n\n", received)
        };
        if stream.write_all(msg.as_bytes()).is_err() {
            break;
        }
        stream.flush().ok();
    }

    println!("RSP_CLIENT_DISCONNECTED");
}

fn serve_playground() -> String {
    let html = include_str!("../../web/playground.html");
    format!(
        "HTTP/1.1 200 OK\r\n\
         Content-Type: text/html; charset=UTF-8\r\n\
         Content-Length: {}\r\n\
         Access-Control-Allow-Origin: *\r\n\
         \r\n\
         {}",
        html.len(),
        html
    )
}

fn execute_sparql_with_context(body: &str) -> String {
    match http_ml_context() {
        Ok(context) => execute_sparql_with_policy(body, context),
        Err(_) => ml_error_response("ML_INVALID_CONFIGURATION"),
    }
}

fn execute_sparql_with_policy(
    body: &str,
    context: &kolibrie::ml_policy::MlExecutionContext,
) -> String {
    let request: QueryRequest = match serde_json::from_str(body) {
        Ok(req) => req,
        Err(_e) => {
            eprintln!("INVALID_JSON");
            return json_error_response("INVALID_JSON");
        }
    };

    let mut queries = Vec::new();
    if let Some(single_query) = request.sparql {
        queries.push(single_query);
    }
    if let Some(multi_queries) = request.queries {
        queries.extend(multi_queries);
    }

    if queries.is_empty() {
        return json_error_response("No queries provided");
    }

    let mut rules = Vec::new();
    if let Some(single_rule) = request.rule {
        rules.push(single_rule);
    }
    if let Some(multi_rules) = request.rules {
        rules.extend(multi_rules);
    }

    println!(
        "Processing {} query(ies) and {} rule(s)",
        queries.len(),
        rules.len()
    );

    let mut database = KolibrieDB::new();
    database.set_ml_context(context.clone());
    for text in queries.iter().chain(rules.iter()) {
        if let Err(error) =
            kolibrie::execute_query::validate_query_policy(&strip_hash_comments(text), &database)
        {
            return query_error_response(&error);
        }
    }

    if let Some(rdf_data) = request.rdf {
        if !rdf_data.trim().is_empty() {
            let cleaned_rdf_data;
            let rdf_data_for_parse = match request.format.as_str() {
                "ntriples" | "turtle" => {
                    cleaned_rdf_data = strip_hash_comments(&rdf_data);
                    cleaned_rdf_data.as_str()
                }
                _ => rdf_data.as_str(),
            };
            match request.format.as_str() {
                "ntriples" => {
                    println!("Parsing N-Triples data with Streamertail optimizer...");
                    database.parse_ntriples_and_add(rdf_data_for_parse);
                    database.get_or_build_stats();
                    database.build_all_indexes();
                }
                "turtle" => {
                    println!("Parsing Turtle dataset...");
                    database.parse_turtle(rdf_data_for_parse);
                    database.get_or_build_stats();
                    database.build_all_indexes();
                }
                "trig" => {
                    println!("Parsing TriG dataset...");
                    if let Err(error) = database.try_parse_trig(rdf_data_for_parse) {
                        return json_error_response(&format!("TriG: {error}"));
                    }
                    database.get_or_build_stats();
                    database.build_all_indexes();
                }
                "nquads" => {
                    println!("Parsing N-Quads data...");
                    database.parse_nquads_and_add(rdf_data_for_parse);
                    database.get_or_build_stats();
                    database.build_all_indexes();
                }
                "rdfxml" | _ => {
                    println!("Parsing RDF/XML data...");
                    database.parse_rdf(rdf_data_for_parse);
                    database.get_or_build_stats();
                    database.build_all_indexes();
                }
            }
        }
    }

    if let Some(ref n3_rules_text) = request.n3logic {
        let n3_rules_text = strip_hash_comments(n3_rules_text);
        if has_n3_rule_text(&n3_rules_text) {
            println!("Processing N3 logic rules from N3 Logic sub-tab...");

            let mut kg = Reasoner::new();
            kg.adopt_terms(database.terms());

            let decoded_triples: Vec<(String, String, String)> = {
                let dict_guard = kg.term_view();
                database
                    .query_default_triples(None, None, None)
                    .into_iter()
                    .map(|triple| {
                        (
                            dict_guard.decode(triple.subject).unwrap_or("").to_string(),
                            dict_guard
                                .decode(triple.predicate)
                                .unwrap_or("")
                                .to_string(),
                            dict_guard.decode(triple.object).unwrap_or("").to_string(),
                        )
                    })
                    .collect()
            };

            println!("Decoded triple count: {}", decoded_triples.len());

            for (s, p, o) in &decoded_triples {
                kg.add_abox_triple(s, p, o);
            }

            let n3_text = n3_rules_text.trim();
            match parse_n3_rule(n3_text, &mut kg) {
                Ok((_, (prefixes, rule))) => {
                    println!(
                        "N3 rule parsed ({} prefix(es), {} premise(s), {} conclusion(s))",
                        prefixes.len(),
                        rule.premise.len(),
                        rule.conclusion.len(),
                    );

                    for (prefix, uri) in prefixes {
                        database.add_prefix(prefix.to_string(), uri.to_string());
                    }

                    kg.add_rule(rule);
                    let inferred = kg.infer_new_facts_semi_naive();
                    println!("N3 rule inferred {} fact(s)", inferred.len());

                    for triple in inferred {
                        database.add_triple(triple);
                    }

                    if database.default_triple_count() > 0 {
                        database.invalidate_stats_cache();
                        database.get_or_build_stats();
                        database.build_all_indexes();
                    }
                }
                Err(e) => {
                    let _ = e;
                    eprintln!("N3_PARSE_ERROR");
                }
            }
        }
    }

    if let Some(text) = request.srl.as_deref().filter(|t| !t.trim().is_empty()) {
        let stratification = srl_stratification(request.srl_strategy.as_deref());
        let graphs: Vec<&str> = request
            .srl_graphs
            .iter()
            .flatten()
            .map(String::as_str)
            .filter(|g| !g.trim().is_empty())
            .collect();
        let into = request.srl_into.as_deref().filter(|g| !g.trim().is_empty());
        let materialised = n3::srl::parse_ruleset(text, None).and_then(|set| {
            let scope = if graphs.is_empty() && into.is_none() {
                kolibrie::database::ReasoningScope::default_graph()
            } else if graphs.is_empty() {
                database.reasoning_scope_named(&["DEFAULT"], into)?
            } else {
                database.reasoning_scope_named(&graphs, into)?
            };
            database.materialize_srl_rules_in(&set, stratification, &scope)
        });
        match materialised {
            Ok(added) => {
                println!("SPARQL 1.2 RL inferred {added} triple(s)");
                database.invalidate_stats_cache();
                database.get_or_build_stats();
                database.build_all_indexes();
            }
            Err(error) => return json_error_response(&format!("SPARQL 1.2 RL: {error}")),
        }
    }

    for (idx, rule_def) in rules.iter().enumerate() {
        let rule_def = strip_hash_comments(rule_def);
        if !rule_def.trim().is_empty() {
            println!("Processing rule {}...", idx + 1);
            match process_rule_definition(&rule_def, &mut database) {
                Ok((_, inferred_facts)) => {
                    println!(
                        "Rule {} processed, inferred {} facts",
                        idx + 1,
                        inferred_facts.len()
                    );
                    if !inferred_facts.is_empty() {
                        database.invalidate_stats_cache();
                        database.get_or_build_stats();
                        database.build_all_indexes();
                    }
                }
                Err(e) => {
                    let _ = e;
                    return ml_error_response("RULE_EXECUTION_FAILED");
                }
            }
        }
    }

    let mut all_results = Vec::new();

    for (idx, query) in queries.iter().enumerate() {
        println!("Executing query {}/{}...", idx + 1, queries.len());
        let start_time = std::time::Instant::now();
        let executable_query = strip_hash_comments(query);

        let results = match kolibrie::execute_query::execute_sparql_with_ml_context(
            &executable_query,
            &mut database,
            context,
        ) {
            Ok(rows) => rows,
            Err(error) => return query_error_response(&error),
        };

        let execution_time = start_time.elapsed().as_secs_f64() * 1000.0;

        all_results.push(QueryResult {
            query_index: idx,
            query: query.clone(),
            data: results,
            execution_time_ms: execution_time,
        });
    }

    let response = QueryResponse {
        results: all_results,
    };
    let json = match serde_json::to_string(&response) {
        Ok(j) => j,
        Err(_e) => {
            eprintln!("HTTP_OPERATION_FAILED");
            return json_error_response("Failed to serialize results");
        }
    };

    format!(
        "HTTP/1.1 200 OK\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         Access-Control-Allow-Origin: *\r\n\
         Access-Control-Allow-Methods: POST, OPTIONS\r\n\
         Access-Control-Allow-Headers: Content-Type\r\n\
         \r\n\
         {}",
        json.len(),
        json
    )
}

fn execute_rsp_query(body: &str) -> String {
    let request: RspQueryRequest = match serde_json::from_str(body) {
        Ok(req) => req,
        Err(_e) => {
            eprintln!("HTTP_OPERATION_FAILED");
            return json_error_response("INVALID_JSON");
        }
    };

    if let Err(error) = kolibrie::execute_query::validate_query_policy(
        &strip_hash_comments(&request.query),
        &KolibrieDB::new(),
    ) {
        return query_error_response(&error);
    }
    println!("RSP_REQUEST event_count={}", request.events.len());

    let result_container: Arc<Mutex<Vec<Vec<(String, String)>>>> = Arc::new(Mutex::new(Vec::new()));
    let rc_clone = Arc::clone(&result_container);

    let result_consumer = ResultConsumer::<Vec<(String, String)>> {
        function: Arc::new(move |row| {
            rc_clone.lock().unwrap().push(row);
        }),
    };

    let r2r = Box::new(SimpleR2R::with_execution_mode(QueryExecutionMode::Volcano));

    let start_time = std::time::Instant::now();
    let cleaned_query = strip_hash_comments(&request.query);

    let mut builder = RSPBuilder::new()
        .add_rsp_ql_query(&cleaned_query)
        .set_operation_mode(OperationMode::SingleThread)
        .add_consumer(result_consumer)
        .add_r2r(r2r)
        .set_srl_stratification(srl_stratification(request.srl_strategy.as_deref()));
    if let Some(srl) = request
        .srl
        .as_deref()
        .filter(|text| !text.trim().is_empty())
    {
        builder = builder.add_srl_rules(srl);
    }
    let builder = match reasoning_modes(
        builder,
        request.cross_window_reasoning.as_deref(),
        request.window_reasoning.as_deref(),
    ) {
        Ok(builder) => builder,
        Err(error) => return json_error_response(&error),
    };
    let mut engine: kolibrie::rsp_engine::RSPEngine<Triple, Vec<(String, String)>> =
        match builder.build() {
            Ok(e) => e,
            Err(error) => {
                eprintln!("HTTP_OPERATION_FAILED");
                return json_error_response(&format!("RSP_BUILD_FAILED: {error}"));
            }
        };

    if let Some(static_rdf) = &request.static_rdf {
        if !static_rdf.trim().is_empty() {
            let cleaned_static_rdf;
            let static_rdf_for_parse = match request.static_format.as_str() {
                "ntriples" | "turtle" => {
                    cleaned_static_rdf = strip_hash_comments(static_rdf);
                    cleaned_static_rdf.as_str()
                }
                _ => static_rdf.as_str(),
            };
            let ntriples = match request.static_format.as_str() {
                "ntriples" => static_rdf_for_parse.to_string(),
                _ => {
                    let mut static_db = KolibrieDB::new();
                    match request.static_format.as_str() {
                        "turtle" => static_db.parse_turtle(static_rdf_for_parse),
                        _ => static_db.parse_rdf(static_rdf_for_parse),
                    }
                    db_to_ntriples(&static_db)
                }
            };
            if !ntriples.is_empty() {
                engine.add_static_ntriples(&ntriples);
                println!(
                    "RSP: loaded static data ({} bytes as N-Triples)",
                    ntriples.len()
                );
            }
        }
    }

    let mut events = request.events;
    events.sort_by_key(|e| e.timestamp);

    // Results are taken after the items of each timestamp, as /rsp/push takes them after each
    // push, so every report a window closes is returned, not only the last
    for (index, event) in events.iter().enumerate() {
        let ntriples = strip_hash_comments(&event.ntriples);
        if !ntriples.trim().is_empty() {
            let triples = engine.parse_data(&ntriples);
            println!("RSP_PUSH triple_count={}", triples.len());
            for triple in triples {
                engine.add_to_stream(&event.stream, triple, event.timestamp);
            }
        }
        let last_of_its_time = events
            .get(index + 1)
            .is_none_or(|next| next.timestamp != event.timestamp);
        if last_of_its_time {
            engine.process_single_thread_window_results();
        }
    }

    engine.stop();

    let execution_time = start_time.elapsed().as_secs_f64() * 1000.0;

    let results = result_container.lock().unwrap();
    let data = results_to_table(&results);
    let total_results = if data.len() > 1 { data.len() - 1 } else { 0 };

    println!(
        "RSP: done — {} result row(s) in {:.2}ms",
        total_results, execution_time
    );

    let response = RspQueryResponse {
        data,
        total_results,
        execution_time_ms: execution_time,
    };
    let json = match serde_json::to_string(&response) {
        Ok(j) => j,
        Err(_e) => {
            eprintln!("HTTP_OPERATION_FAILED");
            return json_error_response("Failed to serialize RSP results");
        }
    };

    format!(
        "HTTP/1.1 200 OK\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         Access-Control-Allow-Origin: *\r\n\
         Access-Control-Allow-Methods: POST, OPTIONS\r\n\
         Access-Control-Allow-Headers: Content-Type\r\n\
         \r\n\
         {}",
        json.len(),
        json
    )
}

#[cfg(test)]
mod tests {
    use super::strip_hash_comments;

    #[test]
    fn srl_reason_returns_the_inference_graph_and_strata() {
        let body = serde_json::json!({
            "rules": "PREFIX : <http://example/>\n\
                      RULE { ?x :q 1 } WHERE { ?x :p ?y NOT { ?x :r ?y } }\n\
                      RULE { ?x :r ?y } WHERE { ?x :s ?y }",
            "data": "PREFIX : <http://example/>\n:a :p 1 ; :s 2 . :b :p 3 ; :s 3 ."
        })
        .to_string();
        let response = super::handle_srl_reason(&body);
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        let json: serde_json::Value =
            serde_json::from_str(response.split("\r\n\r\n").nth(1).unwrap_or("")).unwrap();
        assert_eq!(json["strata"], serde_json::json!([[2], [1]]));
        assert_eq!(json["count"], 3);
        assert!(json["triples"]
            .as_str()
            .unwrap_or("")
            .contains("<http://example/a> <http://example/q>"));
    }

    #[test]
    fn srl_reason_returns_a_proof_when_asked() {
        let request = |proof: bool| {
            serde_json::json!({
                "rules": "PREFIX : <http://example/>\n\
                          RULE { ?x :q 1 } WHERE { ?x :p ?y NOT { ?x :r ?y } }",
                "data": "PREFIX : <http://example/>\n:a :p 1 .",
                "proof": proof
            })
            .to_string()
        };
        let body = |response: String| -> serde_json::Value {
            serde_json::from_str(response.split("\r\n\r\n").nth(1).unwrap_or("")).unwrap()
        };
        let proved = body(super::handle_srl_reason(&request(true)));
        let proof = proved["proof"].as_str().expect("a proof");
        assert!(proof.contains("pe:rule 1"), "{proof}");
        assert!(proof.contains("pe:fact \"the request's data\""), "{proof}");
        assert!(proof.contains("srlp:negation"), "{proof}");
        let plain = body(super::handle_srl_reason(&request(false)));
        assert!(plain.get("proof").is_none(), "{plain}");
    }

    #[test]
    fn srl_reason_reports_an_unstratifiable_rule_set() {
        let body = serde_json::json!({
            "rules": "PREFIX : <http://example/> RULE { ?s :p 1 } WHERE { ?s :d 0 NOT { ?s :p 1 } }"
        })
        .to_string();
        let response = super::handle_srl_reason(&body);
        assert!(response.starts_with("HTTP/1.1 400"), "{response}");
        assert!(response.contains("not stratifiable"), "{response}");
    }

    #[test]
    fn a_query_sees_a_materialised_srl_rule_set() {
        let body = serde_json::json!({
            "sparql": "PREFIX : <http://example/> SELECT ?x WHERE { ?x :q :yes }",
            "rdf": "@prefix : <http://example/> .\n:a :p :z .",
            "format": "turtle",
            "srl": "PREFIX : <http://example/> RULE { ?x :q :yes } WHERE { ?x :p :z }"
        })
        .to_string();
        let response = super::execute_sparql_with_context(&body);
        assert!(response.contains("http://example/a"), "{response}");
    }

    #[test]
    fn srl_rules_read_the_graphs_asked_for_into_the_graph_asked_for() {
        let body = |graphs: serde_json::Value, into: serde_json::Value| {
            serde_json::json!({
                "sparql": "PREFIX : <http://example/> \
                           SELECT ?g ?x WHERE { GRAPH ?g { ?x :q :yes } }",
                "rdf": "@prefix : <http://example/> .\n:d :p :z .\n\
                        :g1 { :a :p :z }\n:g2 { :b :p :z }\n:g3 { :c :p :z }",
                "format": "trig",
                "srl": "PREFIX : <http://example/> RULE { ?x :q :yes } WHERE { ?x :p :z }",
                "srl_graphs": graphs,
                "srl_into": into
            })
            .to_string()
        };
        let response = super::execute_sparql_with_context(&body(
            serde_json::json!(["http://example/g1", "DEFAULT"]),
            serde_json::json!("http://example/out"),
        ));
        for inferred in ["http://example/a", "http://example/d", "http://example/out"] {
            assert!(response.contains(inferred), "{inferred}: {response}");
        }
        for elsewhere in ["http://example/b", "http://example/c", "http://example/g1"] {
            assert!(!response.contains(elsewhere), "{elsewhere}: {response}");
        }

        let response = super::execute_sparql_with_context(&body(
            serde_json::json!(["http://example/g2"]),
            serde_json::Value::Null,
        ));
        assert!(response.contains("http://example/g2"), "{response}");
        assert!(!response.contains("http://example/a"), "{response}");
    }

    fn register(body: serde_json::Value) -> (String, usize) {
        let sessions: super::Sessions =
            std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashMap::new()));
        let response = super::rsp_register(&body.to_string(), &sessions);
        let count = sessions.lock().unwrap().len();
        (response, count)
    }

    const STALE_QUERY: &str = "REGISTER RSTREAM <urn:out> AS SELECT * \
        FROM NAMED WINDOW :used ON :stream1 [RANGE 10 STEP 10] \
        FROM NAMED WINDOW :reads ON :stream2 [RANGE 20 STEP 10] \
        WHERE { WINDOW :used { ?t <http://test/stale> ?flag } }";

    #[test]
    fn rsp_register_takes_a_cross_window_srl_rule_set() {
        let srl = "RULE { WINDOW :used { ?t <http://test/stale> <http://test/yes> } } WHERE { \
                   WINDOW :used { ?t <http://test/used> ?j } \
                   NOT { WINDOW :reads { ?t <http://test/read> ?r } } }";
        let (response, sessions) = register(serde_json::json!({"query": STALE_QUERY, "srl": srl}));
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert_eq!(sessions, 1);
    }

    #[test]
    fn rsp_register_reports_why_an_srl_rule_set_is_refused() {
        let srl = "RULE { WINDOW :used { ?t <http://test/stale> <http://test/yes> } } WHERE { \
                   WINDOW :used { ?t <http://test/used> ?j NOT { ?t <http://test/stale> ?x } } }";
        let (response, sessions) = register(serde_json::json!({"query": STALE_QUERY, "srl": srl}));
        assert!(response.starts_with("HTTP/1.1 400"), "{response}");
        assert!(response.contains("not stratifiable"), "{response}");
        assert_eq!(sessions, 0);
    }

    #[test]
    fn rsp_register_chooses_chain_stratification() {
        let query = "REGISTER RSTREAM <urn:out> AS SELECT * \
            FROM NAMED WINDOW :used ON :stream1 [RANGE 10 STEP 10] \
            WHERE { WINDOW :used { ?t <http://test/stale> ?flag } }";
        let srl = "RULE { ?t ?p ?o } WHERE { ?t <http://test/copyOf> ?u . ?u ?p ?o } \
                   RULE { ?t <http://test/stale> <http://test/yes> } WHERE { \
                   ?t <http://test/used> ?j NOT { ?t <http://test/read> ?r } }";
        let (spec, _) = register(serde_json::json!({"query": query, "srl": srl}));
        assert!(spec.contains("not stratifiable"), "{spec}");
        let (chains, sessions) =
            register(serde_json::json!({"query": query, "srl": srl, "srl_strategy": "chains"}));
        assert!(chains.starts_with("HTTP/1.1 200"), "{chains}");
        assert_eq!(sessions, 1);
    }

    #[test]
    fn rsp_query_returns_the_rows_of_every_window() {
        let query = "REGISTER RSTREAM <urn:out> AS SELECT * \
            FROM NAMED WINDOW :w ON :stream1 [RANGE 10 STEP 10] \
            WHERE { WINDOW :w { ?s <http://test/p> ?o } }";
        let events = [(1, "a"), (12, "b"), (25, "c")].map(|(ts, s)| {
            serde_json::json!({
                "stream": "stream1",
                "timestamp": ts,
                "ntriples": format!("<http://test/{s}> <http://test/p> <http://test/o> ."),
            })
        });
        let body = serde_json::json!({"query": query, "events": events});
        let response = super::execute_rsp_query(&body.to_string());
        for subject in ["a", "b", "c"] {
            assert!(
                response.contains(&format!("http://test/{subject}\"")),
                "{subject}: {response}"
            );
        }
    }

    #[test]
    fn rsp_query_reasons_with_a_cross_window_srl_rule_set() {
        let srl = "RULE { WINDOW :used { ?t <http://test/stale> <http://test/yes> } } WHERE { \
                   WINDOW :used { ?t <http://test/used> ?j } \
                   NOT { WINDOW :reads { ?t <http://test/read> ?r } } }";
        let event = |stream: &str, ts: usize, triple: &str| serde_json::json!({"stream": stream, "timestamp": ts, "ntriples": triple});
        let events = [
            event(
                "stream1",
                1,
                "<http://test/t1> <http://test/used> <http://test/j> .",
            ),
            event(
                "stream1",
                1,
                "<http://test/t2> <http://test/used> <http://test/j> .",
            ),
            event(
                "stream2",
                2,
                "<http://test/t1> <http://test/read> <http://test/r> .",
            ),
            event(
                "stream1",
                12,
                "<http://test/t9> <http://test/used> <http://test/j> .",
            ),
            event(
                "stream1",
                12,
                "<http://test/t5> <http://test/used> <http://test/j> .",
            ),
            event(
                "stream2",
                13,
                "<http://test/t5> <http://test/read> <http://test/r> .",
            ),
        ];
        let body = serde_json::json!({"query": STALE_QUERY, "events": events, "srl": srl});
        let response = super::execute_rsp_query(&body.to_string());
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        // Every report is returned: t2 is stale in the first, t9 in the last, while t1 and t5
        // are read in :reads
        assert!(response.contains("http://test/t2\""), "{response}");
        assert!(response.contains("http://test/t9\""), "{response}");
        assert!(!response.contains("http://test/t1\""), "{response}");
        assert!(!response.contains("http://test/t5\""), "{response}");
        let refused = serde_json::json!({
            "query": STALE_QUERY,
            "srl": srl.replace("WINDOW :reads", "WINDOW :nowhere"),
        });
        let response = super::execute_rsp_query(&refused.to_string());
        assert!(response.starts_with("HTTP/1.1 400"), "{response}");
        assert!(response.contains("names no window"), "{response}");
    }

    /// The rows of every report an `/rsp-query` response carries
    fn reported(response: &str) -> serde_json::Value {
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        let body = response.split("\r\n\r\n").nth(1).expect("a body");
        let parsed: serde_json::Value = serde_json::from_str(body).expect("JSON");
        parsed["data"].clone()
    }

    /// Reasoning modes kept across firings report what deriving from scratch reports
    #[test]
    fn rsp_query_reasoning_modes_report_what_deriving_from_scratch_does() {
        let event = |stream: &str, ts: usize, triple: &str| serde_json::json!({"stream": stream, "timestamp": ts, "ntriples": triple});
        let mut events = Vec::new();
        for tick in 0..6usize {
            for train in 0..3usize {
                if (train + tick) % 2 == 0 {
                    events.push(event(
                        "stream1",
                        tick * 10 + 1 + train,
                        &format!("<http://test/t{train}> <http://test/used> <http://test/j> ."),
                    ));
                }
                if (train + tick) % 3 == 0 {
                    events.push(event(
                        "stream2",
                        tick * 10 + 2 + train,
                        &format!("<http://test/t{train}> <http://test/read> <http://test/r> ."),
                    ));
                }
            }
        }
        let across = r#"
RULE { WINDOW :used { ?t <http://test/stale> <http://test/yes> } } WHERE {
  WINDOW :used { ?t <http://test/used> ?j }
  NOT { WINDOW :reads { ?t <http://test/read> ?r } } }"#;
        let run = |srl: &str, field: &str, mode: Option<&str>| {
            let mut body = serde_json::json!({"query": STALE_QUERY, "events": events, "srl": srl});
            if let Some(mode) = mode {
                body[field] = serde_json::Value::String(mode.to_string());
            }
            reported(&super::execute_rsp_query(&body.to_string()))
        };
        let naive = run(across, "cross_window_reasoning", None);
        assert!(naive.to_string().contains("http://test/t"), "{naive}");
        assert_eq!(run(across, "cross_window_reasoning", Some("dred")), naive);

        let over_each = r#"
RULE { ?t <http://test/stale> <http://test/yes> } WHERE { ?t <http://test/used> ?j }"#;
        let from_scratch = run(over_each, "window_reasoning", None);
        assert!(
            from_scratch.to_string().contains("http://test/t"),
            "{from_scratch}"
        );
        assert_eq!(
            run(over_each, "window_reasoning", Some("dred")),
            from_scratch
        );

        let unknown = serde_json::json!({
            "query": STALE_QUERY, "srl": over_each, "window_reasoning": "lazy"
        });
        let response = super::execute_rsp_query(&unknown.to_string());
        assert!(response.starts_with("HTTP/1.1 400"), "{response}");
        assert!(response.contains("expiration_time"), "{response}");
    }

    #[test]
    fn rsp_policy_rejection_precedes_session_creation() {
        let declaration =
            r#"MODEL "unapproved" { ARCH MLP { HIDDEN [4] } OUTPUT BINARY { true } }"#;
        let expected = if cfg!(feature = "ml") { "403" } else { "503" };
        let body = serde_json::json!({"query":declaration}).to_string();
        assert!(super::execute_rsp_query(&body).starts_with(&format!("HTTP/1.1 {expected}")));
        let sessions: super::Sessions =
            std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashMap::new()));
        let query = "REGISTER RSTREAM <urn:out> AS SELECT * FROM NAMED WINDOW :w ON <urn:in> [RANGE 3 STEP 1] WHERE { WINDOW :w { ?s ?p ?o } }";
        let body = serde_json::json!({"query":query,"sparql_rules":[declaration]}).to_string();
        let response = super::rsp_register(&body, &sessions);
        assert!(
            response.starts_with(&format!("HTTP/1.1 {expected}")),
            "{response}"
        );
        assert!(sessions.lock().unwrap().is_empty());
        assert!(
            super::execute_rsp_query(&serde_json::json!({"query":query}).to_string())
                .starts_with("HTTP/1.1 200")
        );
    }

    #[cfg(feature = "ml")]
    #[test]
    fn approved_native_http_inference_and_rule_inference() {
        use std::fs;
        let root = std::env::temp_dir().join(format!(
            "kolibrie-http-approved-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir(&root).unwrap();
        struct Cleanup(std::path::PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = Cleanup(root.clone());
        let artifact = root.join("approved.bin");
        fs::write(&artifact, br#"{"layers":[{"weights":[[1.0]],"bias":[0.0]}],"hidden_act":"Relu","output_type":"Binary"}"#).unwrap();
        let registry = root.join("registry.json");
        fs::write(
            &registry,
            serde_json::json!({"models":[{
                "name":"approved", "backend":"native", "artifact":artifact, "input_dim":1,
                "sha256":"beb88ebac80e89c0169a811f0f7043a61e43520ee3e180abfb0d40a946422806"
            }]})
            .to_string(),
        )
        .unwrap();
        let context = kolibrie::ml_policy::MlExecutionContext::from_registry(&registry).unwrap();
        let inference = r#"ML.PREDICT(MODEL "approved", INPUT { SELECT ?x WHERE { VALUES ?x { 0 } } }, OUTPUT ?prediction)"#;
        let response = super::execute_sparql_with_policy(
            &serde_json::json!({"sparql":inference}).to_string(),
            &context,
        );
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(response.contains("0.5"));
        let rule = format!("RULE :Predict :- CONSTRUCT {{ <urn:subject> <urn:score> ?prediction }} WHERE {{ VALUES ?x {{ 0 }} }} {inference}");
        let response = super::execute_sparql_with_policy(
            &serde_json::json!({
                "rule":rule, "sparql":"SELECT ?v WHERE { <urn:subject> <urn:score> ?v }"
            })
            .to_string(),
            &context,
        );
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(response.contains("0.5"));
        fs::write(&artifact, b"tampered").unwrap();
        let response = super::execute_sparql_with_policy(&serde_json::json!({
            "queries":[inference, "MODEL \"training\" { ARCH MLP { HIDDEN [4] } OUTPUT BINARY { true } }"]
        }).to_string(), &context);
        assert!(response.contains("ML_FORBIDDEN"), "{response}");
        assert!(!response.contains("ML_INVALID_ARTIFACT"));
    }

    #[test]
    fn captured_request_child() {
        if std::env::var_os("KOLIBRIE_CAPTURE_CHILD").is_none() {
            return;
        }
        let response = super::execute_sparql_with_context(
            r#"{"sparql":"SELECT ?x WHERE { VALUES ?x { \"SENSITIVE_LOG_CANARY\" } }"}"#,
        );
        assert!(response.starts_with("HTTP/1.1 200"));
        let rejected = super::execute_sparql_with_context(
            r#"{"sparql":"MODEL \"SENSITIVE_LOG_CANARY\" { ARCH MLP { HIDDEN [4] } OUTPUT BINARY { true } }"}"#,
        );
        assert!(!rejected.contains("SENSITIVE_LOG_CANARY"));
        let malformed =
            super::execute_sparql_with_context(r#"{"sparql":{"SENSITIVE_LOG_CANARY":1}}"#);
        assert!(!malformed.contains("SENSITIVE_LOG_CANARY"));
    }

    #[test]
    fn subprocess_output_does_not_contain_request_values() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "tests::captured_request_child", "--nocapture"])
            .env("KOLIBRIE_CAPTURE_CHILD", "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        for bytes in [&output.stdout, &output.stderr] {
            assert!(!String::from_utf8_lossy(bytes).contains("SENSITIVE_LOG_CANARY"));
        }
    }

    #[test]
    fn http_rejects_training_before_processing_the_batch() {
        let body = serde_json::json!({
            "queries": [
                "INSERT DATA { <urn:canary> <urn:p> <urn:o> }",
                "MODEL \"canary_model\" { ARCH MLP { HIDDEN [4] } OUTPUT BINARY { true } }"
            ]
        })
        .to_string();
        let response = super::execute_sparql_with_context(&body);
        let expected = if cfg!(feature = "ml") { "403" } else { "503" };
        assert!(
            response.starts_with(&format!("HTTP/1.1 {expected}")),
            "{response}"
        );
        assert!(!response.contains("canary"));
    }

    #[test]
    fn http_ordinary_select_still_works() {
        let response = super::execute_sparql_with_context(
            r#"{"sparql":"SELECT ?x WHERE { VALUES ?x { 7 } }"}"#,
        );
        assert!(response.starts_with("HTTP/1.1 200"));
        assert!(response.contains("7"));
    }

    #[test]
    fn query_error_responses_keep_their_wire_codes() {
        use kolibrie::execute_query::QueryError;
        use kolibrie::ml_policy::MlError;

        for (error, expected_code) in [
            (QueryError::Ml(MlError::Disabled), "ML_FEATURE_DISABLED"),
            (QueryError::Ml(MlError::Forbidden), "ML_FORBIDDEN"),
            (
                QueryError::Ml(MlError::InvalidArtifact),
                "ML_INVALID_ARTIFACT",
            ),
            (
                QueryError::Ml(MlError::InvalidConfiguration),
                "ML_INVALID_CONFIGURATION",
            ),
            (
                QueryError::Ml(MlError::ExecutionFailed),
                "QUERY_EXECUTION_FAILED",
            ),
            (QueryError::Parse("boom".into()), "QUERY_EXECUTION_FAILED"),
            (
                QueryError::Unsupported("boom".into()),
                "QUERY_EXECUTION_FAILED",
            ),
            (
                QueryError::Execution("boom".into()),
                "QUERY_EXECUTION_FAILED",
            ),
        ] {
            let actual = super::query_error_response(&error);
            assert_eq!(
                actual,
                super::ml_error_response(expected_code),
                "{error:?} should respond exactly as the code {expected_code} did"
            );
            assert!(actual.contains(expected_code), "{actual}");
        }
    }

    #[test]
    fn query_error_responses_do_not_leak_the_request() {
        use kolibrie::execute_query::QueryError;

        let error = QueryError::Parse("SELECT ?secret WHERE { canary }".to_string());
        let response = super::query_error_response(&error);
        assert!(!response.contains("canary"), "{response}");
        assert!(!response.contains("secret"), "{response}");
    }

    #[test]
    fn error_responses_never_echo_underlying_details() {
        let response = super::ml_error_response("sensitive/path traceback query canary");
        assert!(!response.contains("canary"));
        assert!(!response.contains("traceback"));
    }

    #[test]
    fn strips_hash_comments_without_touching_iris_or_literals() {
        let input = "PREFIX ex: <http://example.org#>\n\
SELECT ?s WHERE { ?s ex:p \"value # kept\" . # remove this\n\
FILTER(?s < 3) # remove too\n\
FILTER(?s<3) # remove compact comparison\n\
}";
        let expected = "PREFIX ex: <http://example.org#>\n\
SELECT ?s WHERE { ?s ex:p \"value # kept\" . \n\
FILTER(?s < 3) \n\
FILTER(?s<3) \n\
}";

        assert_eq!(strip_hash_comments(input), expected);
    }
}

fn json_ok() -> String {
    let json = r#"{"ok":true}"#;
    format!(
        "HTTP/1.1 200 OK\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         Access-Control-Allow-Origin: *\r\n\
         Access-Control-Allow-Methods: POST, OPTIONS\r\n\
         Access-Control-Allow-Headers: Content-Type\r\n\
         \r\n\
         {}",
        json.len(),
        json
    )
}

/// A 200 response carrying an arbitrary JSON body
fn json_response(json: &str) -> String {
    format!(
        "HTTP/1.1 200 OK\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         Access-Control-Allow-Origin: *\r\n\
         Access-Control-Allow-Methods: POST, OPTIONS\r\n\
         Access-Control-Allow-Headers: Content-Type\r\n\
         \r\n\
         {}",
        json.len(),
        json
    )
}

fn json_error_response(message: &str) -> String {
    let error = ErrorResponse {
        error: message.to_string(),
    };
    let json = serde_json::to_string(&error)
        .unwrap_or_else(|_| r#"{"error":"Internal server error"}"#.to_string());

    format!(
        "HTTP/1.1 400 Bad Request\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         Access-Control-Allow-Origin: *\r\n\
         \r\n\
         {}",
        json.len(),
        json
    )
}

fn cors_response() -> String {
    "HTTP/1.1 204 No Content\r\n\
     Access-Control-Allow-Origin: *\r\n\
     Access-Control-Allow-Methods: POST, GET, OPTIONS\r\n\
     Access-Control-Allow-Headers: Content-Type\r\n\
     \r\n"
        .to_string()
}

fn error_response(code: u16, message: &str) -> String {
    format!(
        "HTTP/1.1 {} {}\r\n\
         Content-Type: text/plain\r\n\
         Content-Length: {}\r\n\
         \r\n\
         {}",
        code,
        message,
        message.len(),
        message
    )
}

fn handle_dmtl_register(body: &str, dmtl_sessions: &DmtlSessions) -> String {
    let req: DmtlRegisterRequest = match serde_json::from_str(body) {
        Ok(r) => r,
        Err(e) => return json_error_response(&format!("Invalid JSON: {}", e)),
    };

    let mut dict = Dictionary::new();
    let rules = match parse_dmtl_rules(&req.rules, &mut dict, Mode::Streaming) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("DMTL rule parse error: {}", e);
            return json_error_response(&format!("Rule parse error: {}", e));
        }
    };

    println!("DMTL register: {} rule(s) parsed", rules.len());

    let (shapes, stream_iris) = if let Some(ref shape_text) = req.stream_shapes {
        if !shape_text.trim().is_empty() {
            match parse_stream_shapes(shape_text, &mut dict) {
                Ok(s) => {
                    let iris: Vec<String> = s.iter().map(|sh| sh.stream_iri.clone()).collect();
                    (s, iris)
                }
                Err(e) => return json_error_response(&format!("Shape parse error: {}", e)),
            }
        } else {
            (vec![], vec![])
        }
    } else {
        (vec![], vec![])
    };

    let horizon_ms = req.horizon_ms.unwrap_or(60_000);
    let dict_arc = SharedTerms::from_dictionary(dict);

    let shape_ingester = if shapes.is_empty() {
        None
    } else {
        Some(ShapeIngester::new(shapes))
    };

    let store = IntervalFactStore::new(horizon_ms);

    let mut eval = match DatalogMTLEvaluator::new(rules, store, dict_arc.clone()) {
        Ok(e) => e,
        Err(e) => {
            eprintln!("DMTL evaluator error: {}", e);
            return json_error_response(&format!("Evaluator error: {}", e));
        }
    };

    if let Some(bg) = &req.background_ntriples {
        if !bg.trim().is_empty() {
            let triples = tokenize_and_encode_ntriples(bg, &dict_arc);
            println!(
                "DMTL register: {} background triple(s) at t=0",
                triples.len()
            );
            eval.advance(0, triples);
        }
    }

    let session_id = SESSION_COUNTER.fetch_add(1, Ordering::Relaxed).to_string();
    dmtl_sessions.lock().unwrap().insert(
        session_id.clone(),
        DmtlSession {
            evaluator: eval,
            shape_ingester,
            sse_sender: Arc::new(Mutex::new(None)),
        },
    );
    println!(
        "DMTL register: session {} created, stream_iris: {:?}",
        session_id, stream_iris
    );

    let json = serde_json::to_string(&DmtlRegisterResponse {
        session_id,
        stream_iris,
    })
    .unwrap_or_default();
    format!(
        "HTTP/1.1 200 OK\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         Access-Control-Allow-Origin: *\r\n\
         Access-Control-Allow-Methods: POST, OPTIONS\r\n\
         Access-Control-Allow-Headers: Content-Type\r\n\
         \r\n\
         {}",
        json.len(),
        json
    )
}

fn handle_dmtl_push(body: &str, dmtl_sessions: &DmtlSessions) -> String {
    let req: DmtlPushRequest = match serde_json::from_str(body) {
        Ok(r) => r,
        Err(e) => return json_error_response(&format!("Invalid JSON: {}", e)),
    };

    let mut sessions_lock = dmtl_sessions.lock().unwrap();
    let session = match sessions_lock.get_mut(&req.session_id) {
        Some(s) => s,
        None => return json_error_response("Session not found"),
    };

    let dict_arc = session.evaluator.dictionary.clone();
    let triples = match (&mut session.shape_ingester, &req.stream_iri) {
        (Some(ingester), Some(iri)) => {
            let raw = tokenize_and_encode_ntriples(&req.ntriples, &dict_arc);
            let event = RdfEvent {
                stream_iri: iri.clone(),
                timestamp: req.timestamp,
                triples: raw,
            };
            let expired: Vec<Triple> = ingester
                .expiry_facts(req.timestamp)
                .into_iter()
                .map(|(t, _)| t)
                .collect();
            ingester.evict_expired(req.timestamp);
            let mut out = expired;
            out.extend(ingester.process_event(&event).into_iter().map(|(t, _)| t));
            out
        }
        _ => tokenize_and_encode_ntriples(&req.ntriples, &dict_arc),
    };
    println!(
        "DMTL push: {} triple(s) at t={} (session {})",
        triples.len(),
        req.timestamp,
        req.session_id
    );

    let (derived, metrics) = session.evaluator.advance(req.timestamp, triples);

    let decoded: Vec<[String; 3]> = {
        let dict = session.evaluator.dictionary.view();
        derived
            .iter()
            .map(|t| {
                [
                    decode_dmtl_term(dict.decode(t.subject)),
                    decode_dmtl_term(dict.decode(t.predicate)),
                    decode_dmtl_term(dict.decode(t.object)),
                ]
            })
            .collect()
    };

    let tick_result = DmtlTickResult {
        timestamp: req.timestamp,
        derived: decoded,
        metrics: serde_json::json!({
            "fixpoint_iters": metrics.fixpoint_iterations,
            "rules_fired": metrics.rules_fired,
            "new_triples": metrics.new_triples,
            "eval_time_us": metrics.eval_time_us,
            "diamond_evals": metrics.diamond_evals,
            "box_evals": metrics.box_evals,
            "since_evals": metrics.since_evals,
            "since_scan_depth": metrics.since_scan_depth,
            "snapshot_count": metrics.snapshot_count,
            "total_triples_in_store": metrics.total_triples_in_store,
        }),
    };

    let tick_json = serde_json::to_string(&tick_result).unwrap_or_default();
    if let Some(tx) = session.sse_sender.lock().unwrap().as_ref() {
        let _ = tx.send(tick_json);
        let _ = tx.send("__TICK_END__".to_string());
    }

    json_ok()
}

fn handle_dmtl_sse(session_id: &str, mut stream: TcpStream, dmtl_sessions: &DmtlSessions) {
    let sse_sender_arc = {
        let lock = dmtl_sessions.lock().unwrap();
        match lock.get(session_id) {
            Some(s) => Arc::clone(&s.sse_sender),
            None => {
                let resp = error_response(404, "Session not found");
                let _ = stream.write_all(resp.as_bytes());
                return;
            }
        }
    };

    let (tx, rx) = mpsc::channel::<String>();
    sse_sender_arc.lock().unwrap().replace(tx);

    if stream
        .write_all(
            b"HTTP/1.1 200 OK\r\n\
              Content-Type: text/event-stream\r\n\
              Cache-Control: no-cache\r\n\
              Access-Control-Allow-Origin: *\r\n\
              \r\n",
        )
        .is_err()
    {
        return;
    }
    stream.flush().ok();
    println!("DMTL SSE: client connected for session {}", session_id);

    for received in rx {
        let msg = if received == "__TICK_END__" {
            "event: tick\ndata: {}\n\n".to_string()
        } else {
            format!("data: {}\n\n", received)
        };
        if stream.write_all(msg.as_bytes()).is_err() {
            break;
        }
        stream.flush().ok();
    }
    println!("DMTL SSE: client disconnected for session {}", session_id);
}

/// Decode a dictionary term to an N-Triples token
fn decode_dmtl_term(val: Option<&str>) -> String {
    match val {
        None => "?".to_string(),
        Some(s) if s.starts_with('"') || s.starts_with("_:") => s.to_string(),
        Some(s) => format!("<{}>", s),
    }
}

/// Tokenize N-Triples text and encode each term into the shared dictionary
fn tokenize_and_encode_ntriples(ntriples: &str, dict_arc: &SharedTerms) -> Vec<Triple> {
    let mut triples = Vec::new();
    for line in ntriples.lines() {
        if let Some([s, p, o]) = tokenize_ntriples_line(line) {
            let (subject, predicate, object) = dict_arc.encode_triple(&s, &p, &o);
            triples.push(Triple {
                subject,
                predicate,
                object,
            });
        }
    }
    triples
}

/// Tokenise one N-Triples line
fn tokenize_ntriples_line(line: &str) -> Option<[String; 3]> {
    let line = line.trim();
    if line.is_empty() || line.starts_with('#') {
        return None;
    }
    let bytes = line.as_bytes();
    let mut i = 0;
    let mut tokens: Vec<String> = Vec::new();

    while tokens.len() < 3 && i < bytes.len() {
        while i < bytes.len() && (bytes[i] == b' ' || bytes[i] == b'\t') {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }

        match bytes[i] {
            b'<' => {
                i += 1;
                let start = i;
                while i < bytes.len() && bytes[i] != b'>' {
                    i += 1;
                }
                tokens.push(String::from_utf8_lossy(&bytes[start..i]).into_owned());
                if i < bytes.len() {
                    i += 1;
                }
            }
            b'"' => {
                let start = i;
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\\' {
                        i += 2;
                        continue;
                    }
                    if bytes[i] == b'"' {
                        i += 1;
                        break;
                    }
                    i += 1;
                }
                if i < bytes.len() && bytes[i] == b'@' {
                    while i < bytes.len() && bytes[i] != b' ' && bytes[i] != b'\t' {
                        i += 1;
                    }
                } else if i + 1 < bytes.len() && bytes[i] == b'^' && bytes[i + 1] == b'^' {
                    i += 2;
                    if i < bytes.len() && bytes[i] == b'<' {
                        i += 1;
                        while i < bytes.len() && bytes[i] != b'>' {
                            i += 1;
                        }
                        if i < bytes.len() {
                            i += 1;
                        }
                    }
                }
                tokens.push(String::from_utf8_lossy(&bytes[start..i]).into_owned());
            }
            b'_' if i + 1 < bytes.len() && bytes[i + 1] == b':' => {
                let start = i;
                while i < bytes.len() && bytes[i] != b' ' && bytes[i] != b'\t' && bytes[i] != b'.' {
                    i += 1;
                }
                tokens.push(String::from_utf8_lossy(&bytes[start..i]).into_owned());
            }
            b'.' => break,
            _ => {
                i += 1;
            }
        }
    }

    if tokens.len() >= 3 {
        Some([tokens[0].clone(), tokens[1].clone(), tokens[2].clone()])
    } else {
        None
    }
}

fn srl_stratification(strategy: Option<&str>) -> n3::srl::Stratification {
    match strategy {
        Some("chains") => n3::srl::Stratification::Chains,
        _ => n3::srl::Stratification::Spec,
    }
}

/// Applies the requested reasoning modes to an RSP builder, or says which value is unknown
fn reasoning_modes<'a>(
    builder: RSPBuilder<'a, Triple, Vec<(String, String)>>,
    cross_window: Option<&str>,
    window: Option<&str>,
) -> Result<RSPBuilder<'a, Triple, Vec<(String, String)>>, String> {
    let builder = match cross_window {
        None => builder,
        Some("incremental") => {
            builder.set_cross_window_reasoning_mode(CrossWindowReasoningMode::Incremental)
        }
        Some("naive") => builder.set_cross_window_reasoning_mode(CrossWindowReasoningMode::Naive),
        Some("dred") => builder.set_cross_window_reasoning_mode(CrossWindowReasoningMode::Dred),
        Some(other) => {
            return Err(format!(
                "unknown cross_window_reasoning {other:?}: use \"incremental\", \"naive\" or \
                 \"dred\""
            ))
        }
    };
    let mode = match window {
        None | Some("from_scratch") => WindowReasoningMode::FromScratch,
        Some("dred") => WindowReasoningMode::Dred,
        Some("expiration_time") => WindowReasoningMode::ExpirationTime,
        Some(other) => {
            return Err(format!(
                "unknown window_reasoning {other:?}: use \"from_scratch\", \"dred\" or \
                 \"expiration_time\""
            ))
        }
    };
    Ok(builder.set_window_reasoning_mode(mode))
}

/// Evaluates a SPARQL 1.2 RL rule set over Turtle data and returns its inference graph
fn handle_srl_reason(body: &str) -> String {
    let req: SrlReasonRequest = match serde_json::from_str(body) {
        Ok(r) => r,
        Err(e) => return json_error_response(&format!("Invalid JSON: {}", e)),
    };
    let stratification = srl_stratification(req.strategy.as_deref());
    let started = std::time::Instant::now();
    let reasoned = (|| {
        let set = n3::srl::parse_ruleset(&req.rules, None)?;
        let strata: Vec<Vec<usize>> = match stratification {
            n3::srl::Stratification::Spec => n3::srl::analyze::stratify(&set)?
                .into_iter()
                .map(|s| s.once.into_iter().chain(s.general).map(|i| i + 1).collect())
                .collect(),
            n3::srl::Stratification::Chains => {
                let ranks = n3::srl::analyze::chain_strata(&set)?;
                let top = ranks.iter().copied().max().unwrap_or(0);
                (0..=top)
                    .map(|r| {
                        (0..ranks.len())
                            .filter(|&i| ranks[i] == r)
                            .map(|i| i + 1)
                            .collect()
                    })
                    .filter(|rank: &Vec<usize>| !rank.is_empty())
                    .collect()
            }
        };
        let mut reasoner = n3::srl::SrlReasoner::new();
        if req.proof {
            reasoner.enable_proofs();
            reasoner.set_source_label("the request's data");
        }
        reasoner.load(&n3::srl::parse_turtle(&req.data, None)?)?;
        reasoner.infer_with(&set, stratification)?;
        let inferred = reasoner.inferred_statements();
        let proof = req.proof.then(|| reasoner.proof());
        Ok::<_, n3::N3Error>((
            n3::srl::output::ntriples(&inferred),
            inferred.len(),
            strata,
            proof,
        ))
    })();
    match reasoned {
        Ok((triples, count, strata, proof)) => {
            let response = SrlReasonResponse {
                triples,
                count,
                strata,
                execution_time_ms: started.elapsed().as_secs_f64() * 1000.0,
                proof,
            };
            json_response(&serde_json::to_string(&response).unwrap_or_default())
        }
        Err(error) => json_error_response(&error.to_string()),
    }
}

/// Batch materialisation over interval-valued data with the interval-native engine
fn handle_dmtl_static(body: &str) -> String {
    let req: DmtlStaticRequest = match serde_json::from_str(body) {
        Ok(r) => r,
        Err(e) => return json_error_response(&format!("Invalid JSON: {}", e)),
    };
    let strategy = req.strategy.as_deref().unwrap_or("interval");
    let rdf = req.syntax.as_deref().unwrap_or("rdf") != "meteor";
    let dict: SharedTerms = SharedTerms::new();

    let parsed = if rdf {
        parse_static_rdf(&req, &dict)
    } else {
        parse_static_meteor(&req, &dict)
    };
    let (rules, iv_facts, queries) = match parsed {
        Ok(v) => v,
        Err(e) => return json_error_response(&e),
    };

    let mut note = None;
    let mut entailment = Vec::new();

    let fact_map = if strategy == "omega" {
        let model = match automata::materialize_omega(&rules, iv_facts) {
            Ok(m) => m,
            Err(e) => return json_error_response(&format!("ω-materialization: {}", e)),
        };
        let g = dict.view();
        for (triple, iv) in &queries {
            entailment.push(DmtlEntailAnswer {
                query: fmt_fact(triple, iv, &g, rdf),
                holds: automata::entails(&model, triple, *iv),
            });
        }
        note = Some("ω: 'facts' shows the materialized prefix; entailment queries are answered over the full unbounded model.".to_string());
        model.db.facts
    } else {
        automata::materialize(&rules, iv_facts, 1000).facts
    };

    let g = dict.view();
    let mut lines: Vec<String> = Vec::new();
    for (triple, ivs) in &fact_map {
        for iv in ivs {
            lines.push(fmt_fact(triple, iv, &g, rdf));
        }
    }
    lines.sort();

    let resp = DmtlStaticResponse {
        facts: lines,
        entailment,
        note,
    };
    json_response(&serde_json::to_string(&resp).unwrap_or_default())
}

type StaticInput = (
    Vec<DatalogMTLRule>,
    Vec<(Triple, TInterval)>,
    Vec<(Triple, TInterval)>,
);

/// Parse the static request in RDF-style: triple-pattern rules + `<s> <p> <o> @[l,r]` facts
fn parse_static_rdf(req: &DmtlStaticRequest, dict: &SharedTerms) -> Result<StaticInput, String> {
    let rules = dict
        .try_with_terms(|d| parse_dmtl_rules(&req.program, d, Mode::Static))
        .map_err(|e| e.to_string())?
        .map_err(|e| format!("Program parse error: {}", e))?;
    let facts = parse_dmtl_interval_facts(&req.data, dict)?;
    let queries = match &req.queries {
        Some(q) if !q.trim().is_empty() => parse_dmtl_interval_facts(q, dict)?,
        _ => Vec::new(),
    };
    Ok((rules, facts, queries))
}

/// Parse the static request in MeTeoR-style: `Pred(args)` rules + `Pred(args)@[l,r]` facts
fn parse_static_meteor(req: &DmtlStaticRequest, dict: &SharedTerms) -> Result<StaticInput, String> {
    let rules = parse_program(&req.program, dict, Mode::Static)
        .map_err(|e| format!("Program parse error: {}", e))?;
    let to_iv = |fs: Vec<datalogmtl::parser::TemporalFact>| -> Vec<(Triple, TInterval)> {
        fs.into_iter()
            .map(|f| (f.triple, TInterval::closed(f.start as i64, f.end as i64)))
            .collect()
    };
    let facts = to_iv(parse_data(&req.data, dict).map_err(|e| format!("Data parse error: {}", e))?);
    let queries = match &req.queries {
        Some(q) if !q.trim().is_empty() => {
            to_iv(parse_data(q, dict).map_err(|e| format!("Query parse error: {}", e))?)
        }
        _ => Vec::new(),
    };
    Ok((rules, facts, queries))
}

/// Parse RDF interval facts: `<s> <p> <o> @[l,r] .` (one per line)
fn parse_dmtl_interval_facts(
    text: &str,
    dict: &SharedTerms,
) -> Result<Vec<(Triple, TInterval)>, String> {
    let mut out = Vec::new();
    for (i, raw) in text.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let at = line.find("@[").ok_or_else(|| {
            format!(
                "data line {}: interval fact needs '@[l,r]': '{}'",
                i + 1,
                line
            )
        })?;
        let iv_inner = &line[at + 2..];
        let rb = iv_inner
            .find(']')
            .ok_or_else(|| format!("data line {}: missing ']' in interval: '{}'", i + 1, line))?;
        let interval = parse_dmtl_interval(&iv_inner[..rb])?;
        let toks = tokenize_ntriples_line(&line[..at])
            .ok_or_else(|| format!("data line {}: could not parse triple: '{}'", i + 1, line))?;
        let (subject, predicate, object) = dict.encode_triple(&toks[0], &toks[1], &toks[2]);
        let triple = Triple {
            subject,
            predicate,
            object,
        };
        out.push((
            triple,
            TInterval::closed(interval.start as i64, interval.end as i64),
        ));
    }
    Ok(out)
}

/// Format a materialized fact as `<atom>@[l,r]` in the requested syntax
fn fmt_fact(triple: &Triple, iv: &TInterval, dict: &Dictionary, rdf: bool) -> String {
    let atom = if rdf {
        fmt_rdf_triple(triple, dict)
    } else {
        meteor_fmt::atom_string(triple, dict)
    };
    format!("{}@{}", atom, fmt_tinterval(iv))
}

/// Render a triple in RDF/N-Triples style: `<s> <p> <o>` (literals/blanks as-is)
fn fmt_rdf_triple(triple: &Triple, dict: &Dictionary) -> String {
    let d = |id| dict.decode(id).unwrap_or("?");
    format!(
        "{} {} {}",
        term_to_ntriples_token(d(triple.subject)),
        term_to_ntriples_token(d(triple.predicate)),
        term_to_ntriples_token(d(triple.object))
    )
}

/// Render a `TInterval` as `[l,r]` / `(l,r)` with `±inf` for unbounded tails
fn fmt_tinterval(iv: &TInterval) -> String {
    let l = if iv.start == NEG_INF {
        "-inf".to_string()
    } else {
        iv.start.to_string()
    };
    let r = if iv.end == POS_INF {
        "+inf".to_string()
    } else {
        iv.end.to_string()
    };
    format!(
        "{}{},{}{}",
        if iv.start_open { "(" } else { "[" },
        l,
        r,
        if iv.end_open { ")" } else { "]" }
    )
}
