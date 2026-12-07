# Kolibrie

<p align="center">
    <img src="docs/logo/kolibrie.jfif" width="400" height="400" />
</p>

<!-- ![GitHub Workflow Status](https://img.shields.io/github/commit-activity/t/StreamIntelligenceLab/Kolibri) -->
[![Status](https://img.shields.io/badge/status-stable-blue.svg)](https://github.com/StreamIntelligenceLab/Kolibrie/tree/main)
![License: MPL 2.0](https://img.shields.io/badge/License-MPL_2.0-brightgreen.svg)
![Rust Version](https://img.shields.io/badge/Rust-1.60+-blue.svg)
![Build Status](https://img.shields.io/badge/build-passing-brightgreen.svg)
[![Chat Server](https://img.shields.io/badge/chat-discord-7289da.svg)](https://discord.gg/KcFXrUUyYm)
<!--![Crates.io](https://img.shields.io/crates/v/sparql_database.svg)-->

**Kolibrie** is a high-performance, concurrent, and feature-rich SPARQL query engine implemented in Rust. Designed for scalability and efficiency, it leverages Rust's robust concurrency model and advanced optimizations, including SIMD (Single Instruction, Multiple Data) and parallel processing with Rayon, to handle large-scale RDF (Resource Description Framework) datasets seamlessly.

With a comprehensive API, **Kolibrie** facilitates parsing, storing, and querying RDF data using SPARQL, Turtle, and N3 formats. Its advanced filtering, aggregation, join operations, and sophisticated optimization strategies make it a suitable choice for applications requiring complex semantic data processing. Additionally, the integration of the Volcano Optimizer and Knowledge Graph capabilities empowers users to perform cost-effective query planning and leverage rule-based inference for enhanced data insights.

## Research Context

**Kolibrie** is developed within the [Stream Intelligence Lab](https://kulak.kuleuven.be/nl/onderzoek/Onderzoeksdomeinen/stream-intelligence-lab) at KU Leuven, under the supervision of Prof. Pieter Bonte. The Stream Intelligence Lab focuses on **Stream Reasoning**, an emerging research field that integrates logic-based techniques from artificial intelligence with data-driven machine learning approaches to derive timely and actionable insights from continuous data streams. Our research emphasizes applications in the Internet of Things (IoT) and Edge processing, enabling real-time decision-making in dynamic environments such as autonomous vehicles, robotics, and web analytics.

For more information about our research and ongoing projects, please visit the [Stream Intelligence Lab website](https://kulak.kuleuven.be/nl/onderzoek/Onderzoeksdomeinen/stream-intelligence-lab).

## Features

- **Efficient RDF Parsing**: Supports parsing RDF/XML, Turtle, and N3 formats with robust error handling and prefix management.
- **Concurrent Processing**: Utilizes Rayon and Crossbeam for parallel data processing, ensuring optimal performance on multi-core systems.
- **SIMD Optimizations**: Implements SIMD instructions for accelerated query filtering and aggregation.
- **SPARQL 1.1**: Runs SPARQL 1.1 Query and Update, all but `SERVICE`, which needs the network: `OPTIONAL`, `MINUS`, `EXISTS`, property paths, every built-in function, aggregates and solution modifiers, `ASK`, `CONSTRUCT` and `DESCRIBE`, and every Update operation. Operators run in parallel over dictionary ids, and results are written as SPARQL JSON, XML, CSV or TSV, or as N-Triples or Turtle.
- **Volcano Optimizer**: Incorporates a cost-based query optimizer based on the Volcano model to determine the most efficient execution plans.
- **SPARQL 1.2 RL**: Runs rule sets in the [SPARQL 1.2 Rules Language](https://www.w3.org/TR/sparql12-rl/), with negation, grouping and assignment, stratified as the specification says or by chain stratification; every test of the W3C test suite passes. The rules also run over stream windows, across windows too.
- **Reasoner**: Provides robust support for building and querying knowledge graphs, including ABox (instance-level) and TBox (schema-level) assertions, dynamic rule-based inference, and backward chaining.
- **Streaming and Sliding Windows**: Handles timestamped triples and sliding window operations for time-based data analysis.
- **Machine Learning Integration**: Seamlessly integrates with Python ML frameworks through PyO3 bindings.
- **Typed RDF terms**: Literals keep their datatype and language tag, blank node labels are scoped to the document they came from, and every reader spells a term the same way, so data loaded as Turtle joins against data loaded as N-Triples.
- **Data exchange**: Skolemisation replaces blank nodes with globally unique IRIs, so two systems can merge each other's graphs without fusing unrelated nodes.
- **Dictionary encoding**: Terms are interned as `u32` ids, which is what makes a join a comparison of integers rather than of strings.
- **One dependency**: [`kolibrie-api`](kolibrie-api) re-exports the workspace, so a consumer names one crate instead of four.
- **Python bindings**: The query API, the RSP engine, Datalog reasoning and the term helpers, all from Python.

## Installation

### Native Installation

Ensure you have [Rust](https://www.rust-lang.org/tools/install) installed (version 1.85 or higher).

Clone the repository:

```bash
git clone https://github.com/StreamIntelligenceLab/Kolibrie.git
cd Kolibrie
```

Build the project:

```bash
cargo build --release
```

Then, include it in your project:

```rust
use kolibrie::database::KolibrieDB;
```

### WebUI

To run webui:
```bash
cargo run --bin kolibrie-http-server
```

After that in the browser type `localhost:8080` or `0.0.0.0:8080`

### Python and Machine Learning

The `ml` feature runs Python models inside Kolibrie. Its Python packages are
declared in `pyproject.toml` and pinned in `uv.lock`, and are installed with
[uv](https://docs.astral.sh/uv/getting-started/installation/) and Python 3.10 or
newer:

```bash
uv sync
```

Then run anything built with the `ml` feature through `uv run`, so the embedded
interpreter loads the packages uv installed:

```bash
uv run cargo run --bin kolibrie-http-server --features ml
```

### Docker Installation

**Kolibrie** provides Docker support for running the web UI or opening a development shell. The Docker setup automatically handles Rust and Python ML dependencies which are fully integrated into Kolibrie.

#### Prerequisites

- [Docker](https://docs.docker.com/get-docker/) installed
- [Docker Compose](https://docs.docker.com/compose/install/) installed

#### Quick Start with Docker Compose

Kolibrie offers two deployment profiles:

**1. Web UI Build (Default)**

Runs with web UI on port 8080:
```bash
docker compose up --build
# or explicitly:
docker compose --profile cpu up --build
```

Access the web UI at `http://localhost:8080`

**2. Development Build**

Interactive shell for development:
```bash
docker compose --profile dev up --build
```

This drops you into a bash shell with full access to Kolibrie tools.

#### Running Without Docker Compose

If you prefer using Docker directly:

**CPU Build with Web UI:**

Build:
```bash
docker build \
  --build-arg ENABLE_WEB_UI=true \
  -t kolibrie:cpu \
  .
```

Run:
```bash
docker run -d \
  --name kolibrie \
  -p 8080:8080 \
  -v $(pwd)/data:/app/data \
  -v $(pwd)/models:/app/ml/examples/models \
  kolibrie:cpu
```

**Development Build (Shell Access):**

Build:
```bash
docker build \
  --build-arg ENABLE_WEB_UI=false \
  -t kolibrie:dev \
  .
```

Run:
```bash
docker run -it \
  --name kolibrie-dev \
  -v $(pwd):/app \
  kolibrie:dev \
  bash
```

## Usage

### Initializing the Database

Create a new instance of the `KolibrieDB`:

```rust
use kolibrie::database::KolibrieDB;

fn main() {
    let mut db = KolibrieDB::new();
    // Your code here
}
```

<!-- readme-examples: preamble
use kolibrie::prelude::*;
use kolibrie::database::KolibrieDB;
use kolibrie::execute_query::{execute, execute_sparql_update};
let mut db = KolibrieDB::new();
let mut other_db = KolibrieDB::new();
-->

The snippets that follow assume that `db`, and the imports above, are in scope.

### Parsing RDF Data

**Kolibrie** supports parsing RDF data from files or strings in various formats. 

#### Parsing RDF/XML from a File

```rust
db.parse_rdf_from_file("data.rdf");
```

#### Parsing RDF/XML from a String

```rust
let rdf_data = r#"
<?xml version="1.0" encoding="UTF-8"?>
<rdf:RDF 
    xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#"
    xmlns:foaf="http://xmlns.com/foaf/0. 1/">
    
    <rdf:Description rdf:about="http://example.org/alice">
        <foaf:name>Alice</foaf:name>
        <foaf:age>30</foaf:age>
    </rdf:Description>
</rdf:RDF>
"#;

db.parse_rdf(rdf_data);
```

#### Parsing Turtle Data from a String

```rust
let turtle_data = r#"
@prefix ex: <http://example.org/> .

ex:Alice ex:knows ex:Bob . 
ex:Bob ex:knows ex:Charlie .
"#;

db.parse_turtle(turtle_data);
```

#### Parsing N3 Data from a String

```rust
let n3_data = r#"
@prefix ex: <http://example.org/> .

ex:Alice ex:knows ex:Bob .
ex:Bob ex:knows ex:Charlie .
"#;

db.parse_n3(n3_data);
```

#### Parsing N-Triples from a String

```rust
let ntriples_data = r#"
<http://example.org/john> <http://example.org/hasFriend> <http://example.org/jane> . 
<http://example.org/jane> <http://example.org/name> "Jane Doe" . 
<http://example.org/john> <http://example.org/age> "30"^^<http://www.w3.org/2001/XMLSchema#integer> .
"#;

db.parse_ntriples_and_add(ntriples_data);
```

### Adding Triples Programmatically

Add individual triples directly to the database:

```rust
db.add_triple_parts(
    "http://example.org/alice",
    "http://xmlns.com/foaf/0.1/name",
    "Alice"
);

db.add_triple_parts(
    "http://example.org/alice",
    "http://xmlns.com/foaf/0.1/age",
    "30"
);
```

### Executing SPARQL Queries

Execute SPARQL queries to retrieve and manipulate data. 

#### Basic SELECT Query

```rust
let sparql_query = r#"
PREFIX ex: <http://example.org/>
SELECT ?s ?o
WHERE {
    ?s ex:knows ?o .
}
"#;

let results = execute(sparql_query, &mut db)
    .expect("the query should run")
    .into_rows();

for row in results {
    println!("Subject: {}, Object: {}", row[0], row[1]);
}
```

#### `ASK`, `CONSTRUCT`, `DESCRIBE` and result formats

`execute` returns the solutions of a `SELECT`. `execute_query_results` answers
any query form with a `QueryResults`: `Solutions` for a `SELECT`, `Boolean` for
an `ASK`, and `Graph` for a `CONSTRUCT` or `DESCRIBE`. Any of them can be
written in a standard format.

```rust
use kolibrie::execute_query::execute_query_results;
use kolibrie::results::ResultFormat;

let answer = execute_query_results(
    "PREFIX ex: <http://example.org/>
     CONSTRUCT { ?b ex:knownBy ?a } WHERE { ?a ex:knows ?b }",
    &mut db,
)
.expect("the query should run");
print!("{}", answer.write(ResultFormat::Turtle).unwrap());
```

- **`ASK`** stops at its first solution.
- **`CONSTRUCT`** fills its template in once per solution, with new blank nodes
  for each solution. It leaves out triples RDF does not allow, such as one with
  a literal subject, and adds nothing to the store.
- **`DESCRIBE`** gives each resource's Concise Bounded Description: the triples
  with the resource as subject and, through each blank node object, that blank
  node's own triples.
- **Formats:** `ResultFormat` writes solutions as SPARQL JSON, XML, CSV or
  TSV, an `ASK` answer as JSON or XML, and a graph as N-Triples or Turtle.
  `ResultFormat::negotiate` picks one from an HTTP `Accept` header.

The other front ends use the same results:

- The SPARQL protocol handler (`sparql_protocol::answer`) answers in the format
  the client's `Accept` header asks for, or with `406 Not Acceptable`. Without
  an `Accept` header it answers in plain text.
- The HTTP server's `/query` adds `vars`, `boolean` and `graph` to each result.
- Python has `KolibrieDB.query_results(query, format=None)`.
- The CLI takes `--format json|xml|csv|tsv|ntriples|turtle`.

#### Named graphs, `GRAPH`, and `UNION`

Kolibrie's standard SELECT and Update paths use one architecture: the existing
`nom` parser builds recursive group patterns, which are lowered into the same
logical plan, Streamertail optimizer, and physical executor. There is no
separate parser or evaluator for `GRAPH`, `UNION`, or Update `WHERE` patterns.
The unified path supports recursive `GRAPH` patterns with fixed or variable
graph names, nested groups, and multiset `UNION`:

```rust
let rows = execute(
    r#"
    PREFIX ex: <http://example.org/>
    SELECT DISTINCT ?g ?item WHERE {
        { GRAPH ?g { ?item ex:status "active" } }
        UNION
        { GRAPH ?g { { ?item ex:status "pending" } } }
    }
    "#,
    &mut db,
).expect("the query should run").into_rows();
```

`GRAPH <name>` reads only that named graph. `GRAPH ?g` iterates named graph
identities and binds `?g`; the default graph is never included. Without
`DISTINCT`, duplicate solutions contributed by `UNION` are retained.

Dataset clauses replace the query dataset. Multiple `FROM` graphs are merged
into the query default graph with duplicate triples suppressed. Once any
dataset clause is present, only graphs listed by `FROM NAMED` are visible to
`GRAPH`; `FROM NAMED` without `FROM` gives an empty query default, while
`FROM` without `FROM NAMED` exposes no named graphs. With no dataset clauses,
the physical default graph and all catalogued named graphs are visible.

#### SPARQL Update

`execute_sparql_update` runs every SPARQL 1.1 Update operation. Default and
named-graph templates can be mixed in the same operation, and each `WHERE` uses
the same parser, logical planner, optimizer, and executor as SELECT.

```rust
execute_sparql_update(
    r#"
    PREFIX ex: <http://example.org/>
    DELETE { ?s ex:oldValue ?value }
    INSERT { GRAPH ex:archive { ?s ex:value ?value } }
    WHERE  { ?s ex:oldValue ?value }
    "#,
    &mut db,
)
.expect("the update should run");
```

- **Changing triples:** `INSERT DATA`, `DELETE DATA`, `INSERT ... WHERE`,
  `DELETE ... WHERE`, combined `DELETE/INSERT ... WHERE` and `DELETE WHERE`.
  The `WHERE` pattern is evaluated once, both templates are filled in from its
  solutions, and then deletes are applied before inserts. Templates take `[ ]`,
  `( )` and quoted triples. An insert template makes new blank nodes for each
  solution.
- **Choosing graphs:** `WITH` names the graph the templates write to and the
  pattern reads from. `USING` and `USING NAMED` set the pattern's dataset, as
  `FROM` and `FROM NAMED` do in a query.
- **Managing graphs:** `CLEAR`, `DROP`, `CREATE`, `ADD`, `MOVE` and `COPY`.
  Naming a graph that does not exist (or, for `CREATE`, one that does) is an
  error. With `SILENT`, that error is ignored and the operation does nothing.
- **Loading files:** `LOAD` reads a Turtle, N-Triples or RDF/XML file from a
  `file:` IRI, into the default graph or `INTO GRAPH`. It is off until the
  application allows a directory with `KolibrieDB::allow_file_load`, so a
  client of the SPARQL endpoint cannot read the server's files. Kolibrie does
  not access the network, so `LOAD` of an `http:` IRI is an error.

`BASE` resolves relative IRIs in every operation. Several operations can be sent
in one request, separated by `;`, and run in order. A request is applied whole
or not at all: when an operation fails, every change the request made is
undone. Python exposes the same behavior as `KolibrieDB.update()`.

#### SPARQL 1.1 coverage

The parser covers the whole SPARQL 1.1 Query and Update grammar. It passes all
1,085 W3C SPARQL 1.0 and 1.1 syntax tests
(`cargo test -p kolibrie --test w3c_sparql11_syntax_test`).

The engine runs all of it, with two exceptions:

- **`SERVICE`:** it needs network access, which Kolibrie does not perform, so
  it is refused with `QUERY_UNSUPPORTED`. `SERVICE SILENT` gives the one
  solution that binds nothing, as the specification allows when an endpoint
  fails.
- **`EXISTS` in four places:** an `OPTIONAL`'s own `FILTER`, `HAVING`, and
  expressions in `SELECT`, `GROUP BY` or `ORDER BY`. These are refused with
  `QUERY_UNSUPPORTED: EXISTS is parsed but not yet executed`. `EXISTS` runs
  everywhere else.

A refused request is never answered with wrong rows.

The W3C SPARQL 1.0 and 1.1 evaluation tests run with
`cargo test -p kolibrie --test w3c_sparql11_eval_test`:

- 584 of the 637 pass, including every Update test.
- 13 of the rest are tests the test harness cannot read yet: results written
  as RDF result sets, and TriG data.
- One has a data file Kolibrie's Turtle reader refuses: a name with a
  combining accent.
- 39 give different answers. These are mostly sub-selects, casts and a few
  functions.

The tests still failing are listed in `kolibrie/tests/w3c_eval/known_failures.txt`.
The test fails if that list goes out of date, so it can only shrink.

| SPARQL 1.1 feature | Parsed | Executed |
|---|---|---|
| `SELECT`, `DISTINCT`, `REDUCED`, `FROM`, `FROM NAMED`, `BASE` | yes | yes |
| Basic graph patterns, `UNION`, `GRAPH`, `VALUES`, sub-`SELECT` | yes | yes |
| `OPTIONAL`, `MINUS`, `FILTER [NOT] EXISTS`, `IN`, `NOT IN` | yes | yes, except `EXISTS` in the four places above |
| Property paths, `[ ]` blank nodes, `( )` collections | yes | yes |
| Every built-in function, `BIND`, expressions in `SELECT` | yes | yes |
| All seven aggregates (with `DISTINCT`), `GROUP BY`, `HAVING` | yes | yes |
| `ORDER BY`, `LIMIT`, `OFFSET`, `VALUES` after `WHERE` | yes | yes |
| `ASK`, `CONSTRUCT`, `DESCRIBE` (through `execute_query_results`) | yes | yes |
| `INSERT DATA`, `DELETE DATA`, `DELETE/INSERT ... WHERE`, `DELETE WHERE`, `;` sequences | yes | yes |
| `WITH`, `USING`, `USING NAMED` | yes | yes |
| `CLEAR`, `DROP`, `CREATE`, `ADD`, `MOVE`, `COPY` | yes | yes |
| `LOAD` | yes | `file:` IRIs only, once allowed with `allow_file_load` |
| `SERVICE` | yes | `SERVICE SILENT` only |

`parse_sparql11_query` and `parse_sparql11_update` in `kolibrie::parser`
accept standard SPARQL 1.1 only. The default parser behind `execute` also
accepts Kolibrie's extensions: RDF-star `<< >>` triples, user-defined functions
called by a bare name, and aggregates written without `( ... AS ?x)`.

#### Query with FILTER

```rust
let sparql = r#"
PREFIX ex: <http://example.org/vocab#>

SELECT ?name ?attendees
WHERE {
    ?event ex:name ?name .
    ?event ex:attendees ?attendees . 
    FILTER (?attendees > 50)
}
"#;

let results = execute(sparql, &mut db).expect("the query should run").into_rows();

for row in results {
    println! ("Event: {}, Attendees: {}", row[0], row[1]);
}
```

#### Query with OR Operator

```rust
let sparql = r#"
PREFIX ex: <http://example.org/vocab#>

SELECT ?name ?type ?attendees
WHERE {
    ?event ex:name ?name . 
    ?event ex:type ?type .
    ?event ex:attendees ?attendees . 
    FILTER (?type = "Technical" || ?type = "Academic")
}
"#;

let results = execute(sparql, &mut db).expect("the query should run").into_rows();

for row in results {
    if let [name, type_, attendees] = &row[.. ] {
        println!("Name: {}, Type: {}, Attendees: {}", name, type_, attendees);
    }
}
```

#### Query with LIMIT

```rust
let sparql = r#"
PREFIX ex: <http://example.org/vocab#>

SELECT ?name ?type
WHERE {
    ?event ex:name ?name .
    ?event ex:type ?type .
    FILTER (?type = "Technical" || ?type = "Academic")
}
LIMIT 2
"#;

let results = execute(sparql, &mut db).expect("the query should run").into_rows();

for row in results {
    println!("Name: {}, Type: {}", row[0], row[1]);
}
```

#### Query with Aggregations

```rust
let sparql = r#"
PREFIX ds: <https://data.cityofchicago.org/resource/xzkq-xp2w/>

SELECT AVG(?salary) AS ?average_salary
WHERE {
    ?employee ds:annual_salary ?salary
}
GROUPBY ?average_salary
"#;

let results = execute(sparql, &mut db).expect("the query should run").into_rows();

for row in results {
    if let [avg_salary] = &row[.. ] {
        println!("Average Salary: {}", avg_salary);
    }
}
```

**Supported Aggregations:**
- `AVG(?var)` - Calculate average
- `COUNT(?var)` and `COUNT(*)` - Count occurrences
- `SUM(?var)` - Sum values
- `MIN(?var)` - Find minimum
- `MAX(?var)` - Find maximum
- `SAMPLE(?var)` - Pick any one value
- `GROUP_CONCAT(?var; SEPARATOR=", ")` - Join values into one string

Each takes `DISTINCT`, and any expression in place of `?var`. The example uses
Kolibrie's shorter syntax; standard SPARQL writes
`SELECT (AVG(?salary) AS ?average_salary)` with `GROUP BY`.

#### Query with String Functions

```rust
let sparql = r#"
PREFIX foaf: <http://xmlns.com/foaf/0.1/>

SELECT ?name
WHERE {
    ?person foaf:givenName ?first .
    ?person foaf:surname ?last
    BIND(CONCAT(?first, " ", ?last) AS ?name)
}
"#;

let results = execute(sparql, &mut db).expect("the query should run").into_rows();

for row in results {
    println!("Full Name: {}", row[0]);
}
```

#### Nested Queries

```rust
let sparql = r#"
PREFIX ex: <http://example.org/>

SELECT ?friendName
WHERE {
    ?person ex:name "Alice" .
    ?person ex:knows ?friend
    {
        SELECT ?friend ?friendName
        WHERE {
            ?friend ex:name ?friendName . 
        }
    }
}"#;

let results = execute(sparql, &mut db).expect("the query should run").into_rows();

for row in results {
    println!("Alice's Friend: {}", row[0]);
}
```

### Using the Query Builder API

The Query Builder provides a fluent interface for programmatic query construction. 

#### Basic Query Building

```rust
// Get all objects for a specific predicate
let results = db.query()
    .with_predicate("http://xmlns.com/foaf/0.1/name")
    .get_objects();

for object in results {
    println!("Name: {}", object);
}
```

#### Query with Filtering

```rust
let results = db.query()
    .with_predicate("http://xmlns.com/foaf/0.1/age")
    .filter(|triple| {
        // Custom filter logic
        db.dictionary().decode(triple.object)
            .and_then(|age| age.parse::<i32>().ok())
            .map(|age| age > 25)
            .unwrap_or(false)
    })
    .get_decoded_triples();

for (subject, predicate, object) in results {
    println!("{} is {} years old", subject, object);
}
```

#### Query with Joins

```rust
let other_db = KolibrieDB::new();
// ...  populate other_db ...

let results = db.query()
    .join(&other_db)
    .join_on_subject()
    .get_triples();
```

#### Query with Sorting, Limiting, and Distinct

```rust
let results = db.query()
    .with_predicate("http://xmlns.com/foaf/0.1/name")
    .order_by(|triple| {
        db.dictionary().decode(triple.object).unwrap().to_string()
    })
    .distinct()
    .limit(10)
    .offset(5)
    .get_decoded_triples();

for (subject, predicate, object) in results {
    println!("{} - {} - {}", subject, predicate, object);
}
```

### Using the Volcano Optimizer

The **Volcano Optimizer** is integrated within **Kolibrie** to optimize query execution plans based on cost estimation. It transforms logical query plans into efficient physical plans using various join strategies and applies cost-based decisions to select the most performant execution path.

#### Example: Optimized Query Execution

```rust
use kolibrie::execute_query::*;
use kolibrie::database::*;

fn main() {
    let mut db = KolibrieDB::new();

    // Parse N-Triples data
    let ntriples_data = r#"
<http://example.org/john> <http://example.org/hasFriend> <http://example.org/jane> .
<http://example.org/jane> <http://example.org/name> "Jane Doe" .
<http://example.org/john> <http://example.org/name> "John Smith" . 
<http://example.org/jane> <http://example.org/age> "25"^^<http://www.w3.org/2001/XMLSchema#integer> .
<http://example.org/john> <http://example.org/age> "30"^^<http://www. w3.org/2001/XMLSchema#integer> .
    "#;

    db.parse_ntriples_and_add(ntriples_data);
    
    // Build statistics for the optimizer
    db.get_or_build_stats();

    // Define the SPARQL query
    let sparql_query = r#"
    PREFIX ex: <http://example.org/>
    SELECT ?person ?friend ?friendName
    WHERE {
        ?person ex:hasFriend ?friend .
        ?friend ex:name ?friendName .
    }
    "#;

    // Execute the query with optimized plan
    let results = execute(sparql_query, &mut db).expect("the query should run").into_rows();

    for row in results {
        println!("Person: {}, Friend: {}, Friend's Name: {}", row[0], row[1], row[2]);
    }
}
```

### Working with RDF terms

A term is stored as the text that identifies it, and that text is its identity: two
terms spelled alike share one dictionary id and cannot be told apart again. So a
literal carries its datatype, and reading a *value* out of one is an operation rather
than a cast.

<!-- readme-examples: preamble none -->

```rust
use kolibrie::database::KolibrieDB;
use shared::rdf_term::{kind_of, numeric_value, spell_literal, TermKind};

fn main() {
    const XSD_INTEGER: &str = "http://www.w3.org/2001/XMLSchema#integer";

    // A literal is spelled bare where it can be and quoted where it must be, so a
    // plain literal and an IRI keep the text they always had.
    assert_eq!(spell_literal("25", None, None), "25");
    assert_eq!(
        spell_literal("25", Some(XSD_INTEGER), None),
        "\"25\"^^<http://www.w3.org/2001/XMLSchema#integer>"
    );

    // RDF 1.1 §3.3: a plain literal *is* an xsd:string literal, so they are one term.
    assert_eq!(
        spell_literal("25", Some("http://www.w3.org/2001/XMLSchema#string"), None),
        spell_literal("25", None, None)
    );

    // The number lives in the lexical form, not the spelling.
    let typed = spell_literal("30", Some(XSD_INTEGER), None);
    assert_eq!(numeric_value(&typed), Some(30.0));
    assert_eq!(kind_of(&typed), TermKind::Literal);
    assert_eq!(kind_of("http://example.org/alice"), TermKind::Iri);

    // Which is what lets the engine aggregate typed data.
    let mut db = KolibrieDB::new();
    db.parse_ntriples_and_add(&format!(
        "<urn:a> <urn:age> \"30\"^^<{XSD_INTEGER}> .\n<urn:b> <urn:age> \"12\"^^<{XSD_INTEGER}> .\n"
    ));
    let rows = kolibrie::execute_query::execute(
        "SELECT SUM(?age) WHERE { ?s <urn:age> ?age }",
        &mut db,
    )
    .expect("the query should run")
    .into_rows();
    assert_eq!(rows, vec![vec!["42".to_string()]]);
}
```

#### Blank nodes and exchanging data

A blank node label identifies a node only within the document it came from, so the
readers scope it. Publishing a graph for another system to merge means replacing
blank nodes with IRIs, which RDF 1.1 §3.5 calls skolemisation:

```rust
use kolibrie::database::KolibrieDB;

fn main() {
    let mut db = KolibrieDB::new();
    db.parse_ntriples_and_add("_:b <urn:reading> \"1\" .\n");

    // Document-local, and sound only inside this store: a second instance counts
    // its own scopes from one and would mint the same label.
    assert!(db.generate_ntriples().contains("_:kolibrie-doc-"));

    // Under an authority you control, the IRI is global, so a merge is safe. The
    // base is required for exactly that reason.
    let published = db.generate_ntriples_skolemised("http://alice.example");
    assert!(published.contains("<http://alice.example/.well-known/genid/"));
    assert!(!published.contains("_:"));
}
```

<!-- readme-examples: preamble
use kolibrie::prelude::*;
use kolibrie::database::KolibrieDB;
use kolibrie::execute_query::{execute, execute_sparql_update};
let mut db = KolibrieDB::new();
let mut other_db = KolibrieDB::new();
-->

### Working with the Reasoner

The **Reasoner** component allows you to build and manage semantic networks with instance-level (ABox) information. It supports dynamic rule-based inference using forward chaining, backward chaining, and semi-naive evaluation to derive new knowledge from existing data.

#### Example: Building and Querying a Reasoner

```rust
use datalog::reasoning::Reasoner;
use shared::terms::Term;
use shared::rule::Rule;

fn main() {
    let mut kg = Reasoner::new();

    // Add ABox triples (instance-level data)
    kg.add_abox_triple("Alice", "parentOf", "Bob");
    kg.add_abox_triple("Bob", "parentOf", "Charlie");

    // Define a transitivity rule for ancestorOf relationship
    // Rule: parentOf(X, Y) ∧ parentOf(Y, Z) → ancestorOf(X, Z)
    let ancestor_rule = Rule {
        negative_premise: vec![],
        builtins: Vec::new(),
        premise: vec![
            (
                Term::Variable("X".to_string()),
                Term::Constant(kg.encode_term("parentOf")),
                Term::Variable("Y".to_string()),
            ),
            (
                Term::Variable("Y". to_string()),
                Term::Constant(kg.encode_term("parentOf")),
                Term::Variable("Z".to_string()),
            ),
        ],
        conclusion: vec![
            (
                Term::Variable("X".to_string()),
                Term::Constant(kg.encode_term("ancestorOf")),
                Term::Variable("Z".to_string()),
            )
        ],
        filters: vec![],
    };

    kg.add_rule(ancestor_rule);

    // Infer new facts using forward chaining
    let inferred_facts = kg.infer_new_facts();
    
    println!("Inferred {} new facts", inferred_facts.len());

    // Query the Knowledge Graph for ancestorOf relationships
    let results = kg.query_abox(
        Some("Alice"),
        Some("ancestorOf"),
        None,
    );

    for triple in results {
        println!(
            "{} is ancestor of {}",
            kg.decode_term(triple.subject).unwrap(),
            kg.decode_term(triple.object).unwrap()
        );
    }
}
```

**Output:**
```
Inferred 1 new facts
Alice is ancestor of Charlie
```

### SPARQL under N3 Entailment

`materialize_n3` runs the forward rules (`=>`) of an N3 document over the store and adds what they entail, together with the document's own facts, so ordinary SPARQL queries see it. N3 built-ins, blank nodes in conclusions and lists (stored as `rdf:first`/`rdf:rest` chains) work. Backward rules (`<=`) and `log:query` are refused, since what they conclude is never stored and a query would silently miss it. A contradiction (`=> false`) is reported as an error. On any error the store is left unchanged. Facts added or deleted afterwards are not re-reasoned, so call it again when the data changes.

```rust
db.parse_turtle(r#"
@prefix ex: <http://example.org/> .
ex:alice a ex:Student ; ex:age 20 .
ex:bob a ex:Professor ; ex:age 47 .
"#);

let added = db.materialize_n3(r#"
@prefix ex: <http://example.org/> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix math: <http://www.w3.org/2000/10/swap/math#> .
ex:Student rdfs:subClassOf ex:Person .
ex:Professor rdfs:subClassOf ex:Person .
{ ?x a ?c . ?c rdfs:subClassOf ?d } => { ?x a ?d } .
{ ?x ex:age ?a . ?a math:greaterThan 40 } => { ?x a ex:Senior } .
"#).expect("the rules should run");
println!("Added {added} triples");

let people = execute(
    "PREFIX ex: <http://example.org/> SELECT ?x WHERE { ?x a ex:Person }",
    &mut db,
)
.expect("the query should run")
.into_rows();
```

### SPARQL 1.2 RL rules

Kolibrie implements the [SPARQL 1.2 Rules Language](https://www.w3.org/TR/sparql12-rl/)
(SPARQL 1.2 RL), the W3C rule language written in SPARQL syntax. Every syntax,
well-formedness, stratification and evaluation test of the W3C test suite passes.

A rule set holds `RULE { head } WHERE { body }` rules and `DATA { … }` blocks of facts.
A body takes triple patterns with property paths, plus these elements:

- `FILTER(…)`, with the SPARQL functions;
- `NOT { … }`, for negation;
- `SET(?v := …)`, for assignment;
- `GROUP BY ?k { … } [ ?n := COUNT(*) ]`, for aggregation with `COUNT`, `SUM`, `MIN` and `MAX`;
- `WHERE GROUND` and `NOT GROUND`, which read only the data the rules started from.

`materialize_srl` adds what a rule set infers to the store, so ordinary SPARQL queries
see it:

```rust
db.parse_turtle(r#"
@prefix ex: <http://example.org/> .
ex:alice ex:parent ex:bob . ex:bob ex:parent ex:carol .
ex:alice a ex:Person . ex:bob a ex:Person . ex:carol a ex:Person .
"#);

let added = db.materialize_srl(r#"
PREFIX ex: <http://example.org/>
RULE { ?x ex:ancestor ?y } WHERE { ?x ex:parent ?y }
RULE { ?x ex:ancestor ?z } WHERE { ?x ex:parent/ex:ancestor ?z }
RULE { ?x a ex:Root } WHERE { ?x a ex:Person NOT { ?x ex:parent ?p } }
RULE { ?x ex:ancestors ?n } WHERE {
    ?x a ex:Person
    GROUP BY ?x { ?x ex:ancestor ?a } [ ?n := COUNT(*) ]
}
"#).expect("the rule set should run");
println!("Added {added} triples");

let counts = execute(
    "PREFIX ex: <http://example.org/> SELECT ?x ?n WHERE { ?x ex:ancestors ?n }",
    &mut db,
)
.expect("the query should run")
.into_rows();
```

**Stratification.** Negation and aggregation read a graph that must be complete, so
the rules are evaluated in layers (strata). A rule that reads another rule's output
through `NOT`, `GROUP` or a run-once rule runs in a later stratum than that rule.
A run-once rule is one that assigns, groups, or creates blank nodes. A rule set where
such a dependency lies on a cycle is refused as unstratifiable, as the specification
says. In the example, `ex:Root` and `ex:ancestor` are derived in the first stratum and
the counts in the second.

Chain stratification is an opt-in alternative. It comes from Küchenmeister et al.,
*Stratified Negation in RDF Rules: A Correct Approach* (ISWC 2026). It also accepts a
cycle through negation when no chain of rule applications can make the negated pattern
hold:

```rust
use n3::srl::{parse_ruleset, Stratification};

let rules = parse_ruleset(r#"
PREFIX ex: <http://example.org/>
RULE { ?x ex:root true } WHERE { ?x ex:node true NOT { ?x ex:parent ?p } }
"#, None)
.expect("the rule set should parse");
db.materialize_srl_rules(&rules, Stratification::Chains)
    .expect("the rule set should run");
```

**Proofs.** `materialize_srl_proved` also returns a proof of what the rule set inferred.
It uses the `pe:` vocabulary of Kolibrie's N3 proofs. Each inferred triple gets a step
naming its rule, the solution the rule fired with and the triples it matched, down to
the input facts. A step also records the evidence for:

- a negation: the pattern that had no match;
- a group: its members and the aggregate values;
- assignments and filters;
- the stratum the rule ran in.

Proofs are off unless asked for.

The same engine is available in four other places:

- **Command line:** the `srl_reason` example (`cargo run -p n3 --example srl_reason --
  rules.srl data.ttl`) prints the inference graph. It takes `--strat chains` and
  `--proof`, and checks a result against an expected one with `--expect`.
- **HTTP server:** the `srl` field of `/query` runs a rule set before the query.
  `POST /srl/reason` takes `rules`, `data`, `strategy` and `proof`, and returns the
  inference graph and its strata.
- **Playground:** a SPARQL RL rule tab.
- **Python:** `KolibrieDB.materialize_srl(rule_set, strategy="spec")`.

### Keeping inferences up to date

`materialize_srl` and `materialize_n3` reason once: triples added or deleted afterwards
are not reasoned over again. `set_entailment` keeps what a rule set infers up to date
instead, as the data changes by any means: SPARQL Update, `add_triple` or a parser.
After a change, only what it touches is derived again, and the result is always what
reasoning from scratch would give.

```rust
use kolibrie::database::Entailment;
use n3::srl::{parse_ruleset, Stratification};

db.parse_turtle(r#"
@prefix ex: <http://example.org/> .
ex:alice ex:parent ex:bob . ex:bob ex:parent ex:carol .
ex:alice a ex:Person . ex:bob a ex:Person . ex:carol a ex:Person .
"#);

let rules = parse_ruleset(r#"
PREFIX ex: <http://example.org/>
RULE { ?x ex:ancestor ?y } WHERE { ?x ex:parent ?y }
RULE { ?x ex:ancestor ?z } WHERE { ?x ex:parent ?y . ?y ex:ancestor ?z }
RULE { ?x a ex:Root } WHERE { ?x a ex:Person NOT { ?x ex:parent ?p } }
RULE { ?x ex:ancestors ?n } WHERE { GROUP BY ?x { ?x ex:ancestor ?a } [ ?n := COUNT(*) ] }
"#, None)
.expect("the rule set should parse");
db.set_entailment(Entailment::SparqlRl(rules, Stratification::Spec))
    .expect("the rule set should run");

execute_sparql_update(
    "PREFIX ex: <http://example.org/> DELETE DATA { ex:bob ex:parent ex:carol }",
    &mut db,
)
.expect("the update should run");

// Optional: the next SELECT brings the store up to date itself. Here alice and bob
// lose carol as an ancestor, bob becomes a root, and the counts follow.
let change = db.maintain_entailment().expect("the rule set should run");
println!("{} added, {} removed", change.added.len(), change.removed.len());

let ancestors = execute(
    "PREFIX ex: <http://example.org/> SELECT ?x ?y WHERE { ?x ex:ancestor ?y }",
    &mut db,
)
.expect("the query should run")
.into_rows();
```

- `Entailment` takes Datalog rules (`Entailment::Datalog`), a SPARQL 1.2 RL rule set
  with its stratification (`Entailment::SparqlRl`), or an N3 document
  (`Entailment::N3`). Setting one replaces any set before.
- The store is brought up to date before the next `SELECT`, or when
  `maintain_entailment` is called. That call returns the inferred triples added and
  removed.
- Deleting a triple that is only inferred leaves it in place, as what it was inferred
  from still holds. `clear_entailment` removes the inferred triples and stops keeping
  them.

How each rule is kept up to date depends on what it uses. The rules are maintained
stratum by stratum:

- **Triple patterns and filters,** recursive ones included: a deleted triple's
  consequences are withdrawn only when a search finds no other derivation for them.
  This is the Forward/Backward/Forward algorithm of Motik et al., *Maintenance of
  datalog materialisations revisited* (AIJ 2019).
- **`NOT`** over what lower strata derive: the same way. A triple that starts or stops
  matching a negation changes only the rule instances it blocks or unblocks.
- **`GROUP BY` and `SET`:** only the groups, or the solutions, a change touches are
  computed again.
- **Recomputed as a whole** when what they read changes: rules with `WHERE GROUND`,
  heads that make blank nodes or lists, or `BNODE()`, `UUID()` and `STRUUID()`.
- **Derived from scratch on every change:** SPARQL 1.2 RL with chain stratification,
  and N3 documents with built-ins, lists, formulas, existentials, backward rules or
  rules derived at run time.

The reasoners can also be used without a store, each taking insertions and deletions
in `maintain`:

- `datalog::reasoning::materialisation::dred::DredReasoner` for Datalog rules;
- `n3::srl::SrlDredReasoner` for SPARQL 1.2 RL;
- `n3::N3DredReasoner` for N3.

`DredReasoner::with_counting` and `SrlDredReasoner::with_counting` also count how many
rule instances derive each fact in strata without recursion, so a deletion there needs
no search. This speeds up large batches of changes but makes loading slower, so it is
off unless asked for.

In Python, `KolibrieDB.set_entailment(rules, language="srl", strategy="spec")` takes
SPARQL 1.2 RL (`"srl"`) or N3 (`"n3"`) rules. `maintain_entailment` returns how many
triples were added and removed. `clear_entailment` and `has_entailment` round it off.

### RDF Stream Processing

Kolibrie offers two ways to evaluate the same rules over data that keeps changing.

#### A long-lived store for periodic snapshots

When each update replaces part of a state, such as the current delay of every train,
keep one store, apply each change as a SPARQL Update, and run one `SELECT` with a
`UNION` branch per rule. Indexes are maintained on every insert and delete, so only
the changed triples cost anything.

```rust
for change in [
    "PREFIX ex: <http://example.org/> DELETE WHERE { ex:ic512 ex:delay ?old }",
    "PREFIX ex: <http://example.org/> INSERT DATA { ex:ic512 ex:delay 12 . ex:j1 ex:connection ex:ic512 }",
] {
    execute_sparql_update(change, &mut db).expect("the update should run");
}

let alerts = execute(
    r#"
    PREFIX ex: <http://example.org/>
    SELECT ?journey ?train WHERE {
        { ?journey ex:connection ?train . ?train ex:delay ?d . FILTER(?d >= 10) }
        UNION
        { ?journey ex:uses ?train . ?train ex:status ex:Cancelled }
    }
    "#,
    &mut db,
)
.expect("the query should run");
assert_eq!(alerts.len(), 1);
```

#### Continuous queries over windows

The RSP engine registers an RSP-QL query once and evaluates it over time-based
windows as items arrive. A `WINDOW` block takes any group graph pattern, including
`FILTER` and `UNION`; patterns outside it are matched against static background data,
which can be added, removed or updated while the engine runs. A window reports when an
item arrives after it closes, or as soon as `advance_time` says its time has passed.

```rust
use kolibrie::rsp_engine::{OperationMode, QueryExecutionMode, RSPBuilder};
use kolibrie::rsp_engine::{RSPEngine, ResultConsumer, SimpleR2R};
use shared::triple::Triple;
use std::sync::Arc;

let query = r#"
    PREFIX ex: <http://example.org/>
    REGISTER ISTREAM <http://example.org/alerts> AS
    SELECT ?journey ?train
    FROM NAMED WINDOW :w ON :trains [RANGE 30 STEP 30]
    WHERE {
        WINDOW :w { ?train ex:delay ?d . FILTER(?d >= 10) }
        ?journey ex:connection ?train .
    }
"#;
let mut engine: RSPEngine<Triple, Vec<(String, String)>> = RSPBuilder::new()
    .add_rsp_ql_query(query)
    .add_consumer(ResultConsumer {
        function: Arc::new(|row: Vec<(String, String)>| println!("{row:?}")),
    })
    .add_r2r(Box::new(SimpleR2R::with_execution_mode(QueryExecutionMode::Volcano)))
    .set_operation_mode(OperationMode::SingleThread)
    .build()
    .expect("the query should register");

engine.add_static_ntriples(
    "<http://example.org/j1> <http://example.org/connection> <http://example.org/ic512> .",
);
for triple in engine.parse_data(r#"<http://example.org/ic512> <http://example.org/delay> "12" ."#) {
    engine.add_to_stream("trains", triple, 15);
}
engine.advance_time(30);

engine
    .update_static(r#"
        PREFIX ex: <http://example.org/>
        DELETE DATA { ex:j1 ex:connection ex:ic512 }
    "#)
    .expect("the update should run");
engine.stop();
```

`ISTREAM` reports only solutions that were not in the previous window, compared on
the projected variables; `RSTREAM` reports every solution and `DSTREAM` the ones that
disappeared. `remove_static_ntriples`, `add_static_triples` and
`remove_static_triples` change static data without SPARQL.

#### Reasoning over windows

`add_rules` takes N3 rules. Rules made of plain triples run on each window's content
on its own. Such rules can also be written in SPARQL and given to `add_sparql_rules`,
which takes one rule per string and allows `FILTER`:

```sparql
PREFIX ex: <http://example.org/>
RULE :Late :- CONSTRUCT { ?train ex:late ex:yes . }
WHERE { ?train ex:delay ?d . FILTER(?d >= 10) }
```

A rule that needs facts from several windows, or from a window and static data, puts
each window's triples in a quoted graph naming that window:

```rust
use kolibrie::rsp_engine::{OperationMode, QueryExecutionMode, RSPBuilder};
use kolibrie::rsp_engine::{RSPEngine, ResultConsumer, SimpleR2R};
use shared::triple::Triple;
use std::sync::Arc;

let query = r#"
    PREFIX ex: <http://example.org/>
    REGISTER RSTREAM <http://example.org/risks> AS
    SELECT ?journey ?train ?platform
    FROM NAMED WINDOW :delays ON :trains [RANGE 30 STEP 30]
    FROM NAMED WINDOW :platforms ON :stations [RANGE 60 STEP 30]
    WHERE {
        WINDOW :delays { ?journey ex:atRisk ?train . }
        WINDOW :platforms { ?train ex:platform ?platform . }
    }
"#;
let rules = r#"
    { { ?train ex:delay ?d } <urn:kolibrie:window> :delays .
      { ?train ex:platform ?p } <urn:kolibrie:window> :platforms .
      ?journey ex:connection ?train }
    => { { ?journey ex:atRisk ?train } <urn:kolibrie:window> :delays } .
"#;
let mut engine: RSPEngine<Triple, Vec<(String, String)>> = RSPBuilder::new()
    .add_rsp_ql_query(query)
    .add_rules(rules)
    .add_triples("<http://example.org/j1> <http://example.org/connection> <http://example.org/ic512> .")
    .add_consumer(ResultConsumer {
        function: Arc::new(|row: Vec<(String, String)>| println!("{row:?}")),
    })
    .add_r2r(Box::new(SimpleR2R::with_execution_mode(QueryExecutionMode::Volcano)))
    .set_operation_mode(OperationMode::SingleThread)
    .build()
    .expect("the rules should load");

for triple in engine.parse_data(r#"<http://example.org/ic512> <http://example.org/delay> "12" ."#) {
    engine.add_to_stream("trains", triple, 10);
}
for triple in engine.parse_data(r#"<http://example.org/ic512> <http://example.org/platform> "4" ."#) {
    engine.add_to_stream("stations", triple, 12);
}
engine.advance_time(30);
engine.stop();
```

- `{ … } <urn:kolibrie:window> :delays` puts the graph's triples in the query's window
  `:delays`. Window names and prefixed names resolve with the query's prefixes, so the
  rules above need no `@prefix` of their own.
- A premise triple outside any window graph, like `?journey ex:connection ?train`,
  matches static data. A conclusion outside one is a fact other rules can read, but no
  window query sees it.
- A derived fact lasts as long as the facts it was derived from: it is dropped when its
  premises leave their windows, or when the static data it used is removed.
- `set_cross_window_reasoning_mode` picks how derived facts are kept between reports:
  - `Incremental`, the default for plain rules: a derived fact expires with the facts
    it came from;
  - `Naive`: everything is derived again on every report;
  - `Dred`: each report's change is maintained as `set_entailment` maintains a store
    (see [Keeping inferences up to date](#keeping-inferences-up-to-date)), for any rules.

Expiration cannot handle negation or aggregation: a fact derived because something is
absent stops holding when it arrives. Rules using them, or any other N3 built-in, are
by default derived again from scratch on every report by the N3 reasoner, and
`CrossWindowReasoningMode::Dred` maintains them instead. The scope of
`log:notIncludes` or `log:collectAllIn` names the window it reads, and a window graph
inside the clause works too:

```n3
@prefix log: <http://www.w3.org/2000/10/swap/log#> .
@prefix math: <http://www.w3.org/2000/10/swap/math#> .

# a delayed train with no platform in :platforms
{ { ?train ex:delay ?d } <urn:kolibrie:window> :delays .
  :platforms log:notIncludes { ?train ex:platform ?p } }
=> { { ?train ex:noPlatform true } <urn:kolibrie:window> :delays } .

# the total delay of the trains in :delays
{ ( ?d { ?train ex:delay ?d } ?ds ) log:collectAllIn :delays .
  ?ds math:sum ?total }
=> { { ex:network ex:totalDelay ?total } <urn:kolibrie:window> :delays } .
```

A clause triple outside any window graph reads static data. The `math:` built-ins
take numeric literals, such as `"12"^^xsd:integer`, not plain ones like `"12"`. Asking
for `Incremental` reasoning with such rules is a build error.

The same rule can be written in SPARQL and given to `add_sparql_rules`. A `WINDOW`
block in `WHERE` reads that window, one in `CONSTRUCT` puts the conclusion there, and
triples outside any block are static data, as in the N3 form. Blocks take triples and
`FILTER`s:

```sparql
PREFIX ex: <http://example.org/>
RULE :AtRisk :- CONSTRUCT { WINDOW :delays { ?journey ex:atRisk ?train . } }
WHERE {
    WINDOW :delays { ?train ex:delay ?d . FILTER(?d >= 10) }
    WINDOW :platforms { ?train ex:platform ?p . }
    ?journey ex:connection ?train .
}
```

Cross-window rules cannot be combined with per-window rules in one engine.

Rules over each window's content, without window graphs, are derived again from the
window's content on every firing unless `set_window_reasoning_mode` says otherwise:

- `WindowReasoningMode::FromScratch`, the default;
- `WindowReasoningMode::Dred`: each window keeps what it derived and maintains it as
  items enter and leave, for any rules;
- `WindowReasoningMode::ExpirationTime`: each window keeps what it derived and drops
  what expires with its items, for Datalog rules without negation.

Asking for `Dred` or `ExpirationTime` per window together with cross-window rules is a
build error.

#### SPARQL 1.2 RL rules over windows

`add_srl_rules` gives the engine a SPARQL 1.2 RL rule set.

**Over each window.** A rule set without `WINDOW` blocks runs on each window's content
every time the window reports. The rules derive anew from that content, and the window
query sees what they derived.

**Across windows.** Rules that read several windows, or a window and static data, use
`WINDOW` blocks. This is the syntax the RSP-QL query and the SPARQL rules above use:

- a `WINDOW :w { … }` block in a body reads window `:w`;
- one in a head puts the conclusion in that window;
- triples outside any block read, or add, static data.

Blocks may appear inside `NOT` and `GROUP` too. Window names and prefixed names
resolve with the query's prefixes:

```rust
use kolibrie::rsp_engine::{OperationMode, QueryExecutionMode, RSPBuilder};
use kolibrie::rsp_engine::{RSPEngine, ResultConsumer, SimpleR2R};
use shared::triple::Triple;
use std::sync::Arc;

let query = r#"
    PREFIX ex: <http://example.org/>
    REGISTER RSTREAM <http://example.org/unplanned> AS
    SELECT ?train
    FROM NAMED WINDOW :delays ON :trains [RANGE 30 STEP 30]
    FROM NAMED WINDOW :platforms ON :stations [RANGE 60 STEP 30]
    WHERE { WINDOW :delays { ?train ex:noPlatform true . } }
"#;
// a train delayed by 10 or more with no platform in :platforms
let rules = r#"
    RULE { WINDOW :delays { ?train ex:noPlatform true } } WHERE {
        WINDOW :delays { ?train ex:delay ?d FILTER(?d >= 10) }
        NOT { WINDOW :platforms { ?train ex:platform ?p } }
    }
"#;
let mut engine: RSPEngine<Triple, Vec<(String, String)>> = RSPBuilder::new()
    .add_rsp_ql_query(query)
    .add_srl_rules(rules)
    .enable_srl_proofs()
    .add_consumer(ResultConsumer {
        function: Arc::new(|row: Vec<(String, String)>| println!("{row:?}")),
    })
    .add_r2r(Box::new(SimpleR2R::with_execution_mode(QueryExecutionMode::Volcano)))
    .set_operation_mode(OperationMode::SingleThread)
    .build()
    .expect("the rules should load");

let delay = r#"<http://example.org/ic512> <http://example.org/delay> "12"^^<http://www.w3.org/2001/XMLSchema#integer> ."#;
for triple in engine.parse_data(delay) {
    engine.add_to_stream("trains", triple, 10);
}
engine.advance_time(30);
for proof in engine.srl_proofs() {
    println!("report at {}:\n{}", proof.time, proof.proof);
}
engine.stop();
```

**Incremental or from scratch.** The engine picks how to maintain cross-window rules
by looking at what they use, as it does for N3 rules.

- **Incremental.** A rule set of plain triple patterns runs as incremental
  (expiration-time) reasoning. A derived fact lasts as long as the facts it came from.
- **From scratch.** A rule set that uses `FILTER`, `NOT`, `GROUP`, `SET`, `GROUND`,
  `DATA`, or new blank nodes or triple terms in a head can't be maintained that way.
  The SPARQL 1.2 RL engine derives it again from scratch on every report.
- **Delete and rederive.** `CrossWindowReasoningMode::Dred` maintains any rule set
  between reports instead, as described in
  [Keeping inferences up to date](#keeping-inferences-up-to-date). Over each window,
  `WindowReasoningMode::Dred` does the same.
- **Build errors.** Asking for `CrossWindowReasoningMode::Incremental` with such a rule
  set is a build error that names the construct, as is `Dred` with proofs enabled.
  A cross-window rule set that does not stratify is refused at build too.

**Options.**

- `set_srl_stratification(Stratification::Chains)` chooses chain stratification.
- `enable_srl_proofs` keeps a proof of every run, which `srl_proofs` hands out with
  its time and window. This is one proof per window firing, or per report for rules
  across windows. Proofs keep cross-window rules on the from-scratch path.

On the HTTP server, `/rsp/register` and `/rsp-query` take a rule set in the `srl`
field, with `srl_strategy` choosing the stratification. Both also take
`cross_window_reasoning` (`incremental`, `naive` or `dred`) and `window_reasoning`
(`from_scratch`, `dred` or `expiration_time`).

### Machine Learning Integration

**All machine learning examples can be found [here](https://github.com/StreamIntelligenceLab/Kolibrie/tree/main/kolibrie/examples/sparql_syntax/combination)**.

## API documentation

The API reference is generated from the source by
[`cargo doc`](https://doc.rust-lang.org/cargo/commands/cargo-doc.html):

```bash
cargo doc --workspace --open
```

## How to Contribute

### Submitting Issues
Use the Issue Tracker to submit bug reports and feature/enhancement requests. Before submitting a new issue, ensure that there is no similar open issue.

### Manual Testing
Anyone manually testing the code and reporting bugs or suggestions for enhancements in the Issue Tracker are very welcome!

### Submitting Pull Requests
Patches/fixes are accepted in form of pull requests (PRs). Make sure the issue the pull request addresses is open in the Issue Tracker.

Submitted pull request is deemed to have agreed to publish under Mozilla Public License Version 2.0.

## Community

Join our [Discord community](https://discord.gg/KcFXrUUyYm) to discuss Kolibrie, ask questions, and share your experiences.

## License

Kolibrie is licensed under the [MPL-2.0 License](LICENSE).
