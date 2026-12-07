/*
 * Copyright © 2025 Volodymyr Kadzhaia
 * Copyright © 2025 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! `kolibrie-cli`: load one RDF file, run one SPARQL query, print the results

use clap::Parser;
use kolibrie_api::prelude::*;

#[derive(Parser)]
#[command(
    name = "kolibrie-cli",
    version,
    author = "Volodymyr Kadzhaia <vkadzhaia@gmail.com>",
    author = "Pieter Bonte <pieter.bonte@kuleuven.be>",
    about = "A CLI tool for Kolibrie",
    long_about = "Kolibrie CLI - A command-line interface for loading RDF/XML files and executing SPARQL queries against them. Built with Rust using the kolibrie library for high-performance RDF processing."
)]
struct Args {
    #[arg(short, long, help = "RDF file to query", value_name = "FILE")]
    file: String,

    #[arg(short, long, help = "SPARQL query string", value_name = "QUERY")]
    query: String,

    #[arg(
        long,
        help = "Write the answer as json, xml, csv or tsv (SELECT, ASK) or ntriples or turtle (CONSTRUCT, DESCRIBE); without it SELECT prints its rows, ASK true or false, and a graph N-Triples",
        value_name = "FORMAT"
    )]
    format: Option<String>,
}

/// The results format a `--format` name stands for
fn result_format(name: &str) -> Option<ResultFormat> {
    Some(match name.to_ascii_lowercase().as_str() {
        "json" => ResultFormat::Json,
        "xml" => ResultFormat::Xml,
        "csv" => ResultFormat::Csv,
        "tsv" => ResultFormat::Tsv,
        "ntriples" | "n-triples" | "nt" => ResultFormat::NTriples,
        "turtle" | "ttl" => ResultFormat::Turtle,
        other => return ResultFormat::from_media_type(other),
    })
}

fn fail(message: impl std::fmt::Display) -> ! {
    eprintln!("{message}");
    std::process::exit(1);
}

fn main() {
    let args = Args::parse();

    let mut database = KolibrieDB::new();
    database.parse_rdf_from_file(&args.file);

    let format = match args.format.as_deref() {
        Some(name) => {
            Some(result_format(name).unwrap_or_else(|| fail(format!("unknown format '{name}'"))))
        }
        None => None,
    };
    let results = execute_query_results(&args.query, &mut database).unwrap_or_else(|e| fail(e));
    match (format, results) {
        (Some(format), results) => {
            print!("{}", results.write(format).unwrap_or_else(|e| fail(e)))
        }
        (None, QueryResults::Solutions(solutions)) => {
            println!("Results: {:?}", solutions.into_rows())
        }
        (None, QueryResults::Boolean(answer)) => println!("{answer}"),
        (None, results @ QueryResults::Graph(_)) => print!(
            "{}",
            results
                .write(ResultFormat::NTriples)
                .unwrap_or_else(|e| fail(e))
        ),
    }
}
