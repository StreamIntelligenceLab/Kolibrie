/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Runs the W3C SPARQL 1.0 and 1.1 test suites against the strict SPARQL 1.1 parser
//!
//! Syntax tests check acceptance and rejection directly. Every query and update an evaluation
//! test uses must also parse, which covers the grammar far more widely than the syntax tests
//! alone. Only parsing is tested here; evaluation results are not compared.

use kolibrie::parser::{parse_combined_query, parse_sparql11_query, parse_sparql11_update};
use regex::Regex;
use shared::query::SparqlOperation;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

/// Tests excluded on purpose, as `directory/file`, each with the reason. Keep this empty unless a
/// test is known to be wrong.
const SKIPPED: &[(&str, &str)] = &[];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Expectation {
    QueryParses,
    QueryFails,
    UpdateParses,
    UpdateFails,
}

#[derive(Debug)]
struct Case {
    directory: String,
    file: PathBuf,
    expectation: Expectation,
}

fn suite_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("w3c")
}

/// The manifest with `#` comments removed, leaving IRIs and strings intact
fn strip_comments(text: &str) -> String {
    let mut output = String::with_capacity(text.len());
    let mut in_iri = false;
    let mut in_string: Option<char> = None;
    let mut in_comment = false;
    let mut previous = '\0';
    for character in text.chars() {
        if in_comment {
            if character == '\n' {
                in_comment = false;
                output.push(character);
            }
            continue;
        }
        match in_string {
            Some(quote) => {
                if character == quote && previous != '\\' {
                    in_string = None;
                }
            }
            None if in_iri => {
                if character == '>' {
                    in_iri = false;
                }
            }
            None => match character {
                '#' => {
                    in_comment = true;
                    previous = character;
                    continue;
                }
                '<' => in_iri = true,
                '"' | '\'' => in_string = Some(character),
                _ => {}
            },
        }
        output.push(character);
        previous = character;
    }
    output
}

/// The text of the Turtle statement starting at `start`: up to the `.` that ends it
fn statement_at(text: &str, start: usize) -> &str {
    let mut depth = 0i32;
    let mut in_iri = false;
    let mut in_string: Option<char> = None;
    let mut previous = '\0';
    for (offset, character) in text[start..].char_indices() {
        match in_string {
            Some(quote) => {
                if character == quote && previous != '\\' {
                    in_string = None;
                }
            }
            None if in_iri => {
                if character == '>' {
                    in_iri = false;
                }
            }
            None => match character {
                '<' => in_iri = true,
                '"' | '\'' => in_string = Some(character),
                '[' | '(' => depth += 1,
                ']' | ')' => depth -= 1,
                '.' if depth == 0 => {
                    let next = text[start + offset + 1..].chars().next();
                    if next.is_none_or(char::is_whitespace) {
                        return &text[start..start + offset];
                    }
                }
                _ => {}
            },
        }
        previous = character;
    }
    &text[start..]
}

/// Reads one manifest into cases; tests not listed in `mf:entries` are ignored, as the suite does
fn read_manifest(manifest: &Path, directory: &str) -> Vec<Case> {
    let text = strip_comments(&fs::read_to_string(manifest).expect("manifest is readable"));
    let entries_start = text.find("mf:entries").expect("manifest lists its entries");
    let list_open = entries_start + text[entries_start..].find('(').expect("entry list");
    let list_close = list_open + text[list_open..].find(')').expect("entry list closes");
    let entries: Vec<&str> = text[list_open + 1..list_close].split_whitespace().collect();

    let type_pattern = Regex::new(r"(?:rdf:type|\ba)\s+mf:(\w+)").unwrap();
    let action_pattern = Regex::new(r"(?:qt:query|ut:request|mf:action)\s*<([^>]+)>").unwrap();

    // Definitions follow the entry list: the entry as a subject, then a predicate such as
    // `rdf:type`, `mf:name` or `a`
    let definitions = &text[list_close..];
    let mut cases = Vec::new();
    for entry in entries {
        let definition = Regex::new(&format!(
            r"(?:^|\s){}\s+(?:a\s|[A-Za-z][\w-]*:)",
            regex::escape(entry)
        ))
        .unwrap();
        let Some(found) = definition.find(definitions) else {
            panic!("{directory}: entry {entry} has no definition");
        };
        let statement = statement_at(definitions, found.start());
        let test_type = type_pattern
            .captures(statement)
            .map(|captures| captures[1].to_string())
            .unwrap_or_default();
        let expectation = match test_type.as_str() {
            "PositiveSyntaxTest"
            | "PositiveSyntaxTest11"
            | "QueryEvaluationTest"
            | "CSVResultFormatTest" => Expectation::QueryParses,
            "NegativeSyntaxTest" | "NegativeSyntaxTest11" => Expectation::QueryFails,
            "PositiveUpdateSyntaxTest11" | "UpdateEvaluationTest" => Expectation::UpdateParses,
            "NegativeUpdateSyntaxTest11" => Expectation::UpdateFails,
            _ => continue,
        };
        let Some(action) = action_pattern.captures(statement) else {
            panic!("{directory}: entry {entry} names no query or update file");
        };
        cases.push(Case {
            directory: directory.to_string(),
            file: manifest.parent().unwrap().join(&action[1]),
            expectation,
        });
    }
    cases
}

fn all_cases() -> Vec<Case> {
    let mut cases = Vec::new();
    for suite in ["sparql10", "sparql11"] {
        let suite_directory = suite_root().join(suite);
        let mut directories: Vec<PathBuf> = fs::read_dir(&suite_directory)
            .expect("suite directory exists")
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.join("manifest.ttl").is_file())
            .collect();
        directories.sort();
        for directory in directories {
            let name = format!(
                "{suite}/{}",
                directory.file_name().unwrap().to_string_lossy()
            );
            cases.extend(read_manifest(&directory.join("manifest.ttl"), &name));
        }
    }
    cases
}

/// Whether the case behaved as the suite expects, or why it did not
fn run(case: &Case) -> Result<(), String> {
    let text = fs::read_to_string(&case.file)
        .map_err(|error| format!("cannot read {}: {error}", case.file.display()))?;
    let outcome = std::panic::catch_unwind(|| match case.expectation {
        Expectation::QueryParses | Expectation::QueryFails => parse_sparql11_query(&text)
            .map(|_| ())
            .map_err(|error| describe(&text, error.offset_in(&text))),
        Expectation::UpdateParses | Expectation::UpdateFails => parse_sparql11_update(&text)
            .map(|_| ())
            .map_err(|error| describe(&text, error.offset_in(&text))),
    })
    .map_err(|_| "the parser panicked".to_string())?;
    match (case.expectation, outcome) {
        (Expectation::QueryParses | Expectation::UpdateParses, Ok(())) => {
            // The default parser behind `execute` adds Kolibrie's extensions on top of SPARQL 1.1,
            // so it must accept everything the strict parser accepts. An update request with no
            // operation at all is the one exception: `execute` needs something to run.
            let empty_update = case.expectation == Expectation::UpdateParses
                && matches!(
                    parse_sparql11_update(&text).map(|(_, request)| request.sparql),
                    Ok(Some(SparqlOperation::UpdateSequence(ref operations))) if operations.is_empty()
                );
            match std::panic::catch_unwind(|| parse_combined_query(&text)) {
                Ok(Ok(_)) => Ok(()),
                _ if empty_update => Ok(()),
                Ok(Err(error)) => Err(format!(
                    "the default parser rejected valid input {}",
                    describe(&text, error.offset_in(&text))
                )),
                Err(_) => Err("the default parser panicked".to_string()),
            }
        }
        (Expectation::QueryFails | Expectation::UpdateFails, Err(_)) => Ok(()),
        (Expectation::QueryParses | Expectation::UpdateParses, Err(error)) => {
            Err(format!("rejected valid input {error}"))
        }
        (Expectation::QueryFails | Expectation::UpdateFails, Ok(())) => {
            Err("accepted invalid input".to_string())
        }
    }
}

fn describe(text: &str, offset: usize) -> String {
    let line = text[..offset].matches('\n').count() + 1;
    let rest: String = text[offset..].chars().take(40).collect();
    format!("at line {line}: {:?}", rest)
}

#[test]
fn the_parser_passes_the_w3c_sparql_syntax_and_evaluation_queries() {
    let cases = all_cases();
    assert!(cases.len() > 1000, "only {} cases found", cases.len());

    let mut per_directory: BTreeMap<&str, (usize, usize)> = BTreeMap::new();
    let mut failures = Vec::new();
    let mut skipped = 0;
    for case in &cases {
        let key = format!(
            "{}/{}",
            case.directory,
            case.file.file_name().unwrap().to_string_lossy()
        );
        if SKIPPED.iter().any(|(skip, _)| *skip == key) {
            skipped += 1;
            continue;
        }
        let counts = per_directory.entry(&case.directory).or_default();
        counts.1 += 1;
        match run(case) {
            Ok(()) => counts.0 += 1,
            Err(reason) => failures.push(format!("{key} ({:?}): {reason}", case.expectation)),
        }
    }

    for (directory, (passed, total)) in &per_directory {
        println!("{directory:<36} {passed:>4} / {total}");
    }
    let total: usize = per_directory.values().map(|(_, total)| total).sum();
    println!(
        "{} of {total} passed, {skipped} skipped",
        total - failures.len()
    );
    assert!(
        failures.is_empty(),
        "{} W3C cases failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}
