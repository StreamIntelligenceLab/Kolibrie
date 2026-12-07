/*
 * Copyright © 2025 Volodymyr Kadzhaia
 * Copyright © 2025 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

use crate::database::KolibrieDB;
use crate::error_handler::format_parse_error;
use crate::parser::{parse_combined_query, parse_combined_query_with_options};
pub use crate::query_error::QueryError;
pub use crate::results::QueryResults;
use crate::streamertail_optimizer::algebra::translate::{projected_variables, Translator};
use crate::streamertail_optimizer::{
    DatasetView, ExecutionEngine,
    Streamertail,
};
use rayon::prelude::*;
use shared::dataset_index::{GraphId, GraphTerm};
use shared::id_hash::TermMap;
use shared::query::{
    CombinedQuery, FilterExpression, GroupGraphPattern, SelectQuery, SparqlOperation,
    UpdateOperation,
};
use shared::quoted_triple_store::is_quoted_triple_id;
use shared::terms::{Bindings, Term, UNBOUND};
use std::collections::HashMap;

/// Rows the decoder hands to projection: a schema once, and values per row
struct StringTable {
    variables: Vec<String>,
    terms: Vec<String>,
    rows: Vec<Vec<Option<u32>>>,
}

impl StringTable {
    /// The column index of an already-normalised variable name
    fn column(&self, name: &str) -> Option<usize> {
        self.variables.iter().position(|v| v == name)
    }
}

/// Interns computed values, for the aggregates that invent strings no term table has
struct TermInterner {
    terms: Vec<String>,
    indices: HashMap<String, u32>,
}

impl TermInterner {
    fn new() -> Self {
        Self {
            terms: Vec::new(),
            indices: HashMap::new(),
        }
    }

    fn intern(&mut self, value: String) -> u32 {
        if let Some(&index) = self.indices.get(&value) {
            return index;
        }
        let index = self.terms.len() as u32;
        self.indices.insert(value.clone(), index);
        self.terms.push(value);
        index
    }
}

/// Rows decoded per dictionary lock acquisition
const DECODE_LOCK_CHUNK: usize = 1024;

/// The rows a request answered with, and the variables they are rows of
#[derive(Clone, Default)]
pub struct Solutions {
    variables: Vec<String>,
    terms: Vec<String>,
    rows: Vec<Vec<Option<u32>>>,
}

impl Solutions {
    /// The value an interned cell refers to
    fn term(&self, cell: Option<u32>) -> Option<&str> {
        self.terms.get(cell? as usize).map(String::as_str)
    }
}

/// Compared by what the solutions say, not by how they are interned
impl PartialEq for Solutions {
    fn eq(&self, other: &Self) -> bool {
        self.variables == other.variables
            && self.rows.len() == other.rows.len()
            && self
                .iter()
                .zip(other.iter())
                .all(|(left, right)| left.values().eq(right.values()))
    }
}

impl Eq for Solutions {}

/// Prints the values, not the indices behind them
impl std::fmt::Debug for Solutions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Solutions")
            .field("variables", &self.variables)
            .field(
                "rows",
                &self
                    .iter()
                    .map(|solution| solution.values().collect::<Vec<_>>())
                    .collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl Solutions {
    /// The projected variables, in column order, without the leading `?` or `$`
    pub fn variables(&self) -> &[String] {
        &self.variables
    }

    /// Number of solutions
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    /// Whether there are no solutions
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Whether `variable` is one of the projected variables, with or without its sigil
    pub fn has_variable(&self, variable: &str) -> bool {
        let name = normalize_variable(variable);
        self.variables.iter().any(|v| v == name)
    }

    /// The rows as plain strings, dropping the variable names and rendering an unbound value as
    /// `""`
    pub fn into_rows(self) -> Vec<Vec<String>> {
        self.into()
    }

    /// The solutions, in result order
    pub fn iter(&self) -> impl Iterator<Item = Solution<'_>> {
        self.rows.iter().map(|values| Solution {
            variables: &self.variables,
            terms: &self.terms,
            values,
        })
    }
}

impl<'a> IntoIterator for &'a Solutions {
    type Item = Solution<'a>;
    type IntoIter = Box<dyn Iterator<Item = Solution<'a>> + 'a>;

    fn into_iter(self) -> Self::IntoIter {
        Box::new(self.iter())
    }
}

impl From<Solutions> for Vec<Vec<String>> {
    /// The shape the older entry points return
    fn from(solutions: Solutions) -> Self {
        solutions
            .rows
            .iter()
            .map(|row| {
                row.iter()
                    .map(|cell| solutions.term(*cell).unwrap_or_default().to_string())
                    .collect()
            })
            .collect()
    }
}

/// One solution: a value per projected variable
#[derive(Debug, Clone, Copy)]
pub struct Solution<'a> {
    variables: &'a [String],
    terms: &'a [String],
    values: &'a [Option<u32>],
}

impl<'a> Solution<'a> {
    /// The value bound to `variable`, with or without its leading `?` or `$`
    pub fn get(&self, variable: &str) -> Option<&'a str> {
        let name = normalize_variable(variable);
        let column = self.variables.iter().position(|v| v == name)?;
        self.term(*self.values.get(column)?)
    }

    /// The values in column order, matching [`Solutions::variables`]
    pub fn values(&self) -> impl Iterator<Item = Option<&'a str>> + 'a {
        let terms = self.terms;
        self.values
            .iter()
            .map(move |cell| cell.and_then(|cell| terms.get(cell as usize).map(String::as_str)))
    }

    /// The value an interned cell refers to
    fn term(&self, cell: Option<u32>) -> Option<&'a str> {
        self.terms.get(cell? as usize).map(String::as_str)
    }
}

/// Runs a SPARQL request and returns its solution rows
///
/// A `SELECT` answers with its solutions and an Update with none. `ASK`, `CONSTRUCT` and
/// `DESCRIBE` answer with a boolean or a graph, which this does not return: run them with
/// [`execute_query_results`].
pub fn execute(sparql: &str, database: &mut KolibrieDB) -> Result<Solutions, QueryError> {
    execute_request(sparql, database, RequestKind::Any).and_then(only_solutions)
}

/// Runs a SPARQL request and returns its answer in the form the query asks for: solutions for
/// `SELECT` (and none for an Update), a boolean for `ASK`, a graph for `CONSTRUCT` and
/// `DESCRIBE`
///
/// ```
/// use kolibrie::database::KolibrieDB;
/// use kolibrie::execute_query::execute_query_results;
///
/// let mut database = KolibrieDB::new();
/// database.add_triple_parts("urn:a", "urn:p", "urn:b");
/// let graph = execute_query_results(
///     "CONSTRUCT { ?o <urn:q> ?s } WHERE { ?s <urn:p> ?o }",
///     &mut database,
/// )
/// .unwrap();
/// assert_eq!(graph.graph().unwrap()[0].to_ntriples(), "<urn:b> <urn:q> <urn:a> .\n");
/// ```
pub fn execute_query_results(
    sparql: &str,
    database: &mut KolibrieDB,
) -> Result<QueryResults, QueryError> {
    execute_request(sparql, database, RequestKind::Any)
}

/// [`execute_query_results`] for a query only, refusing an Update
pub(crate) fn execute_query_request(
    sparql: &str,
    database: &mut KolibrieDB,
) -> Result<QueryResults, QueryError> {
    execute_request(sparql, database, RequestKind::QueryOnly)
}

/// [`execute_query_results`] with temporary host-selected ML authority
pub fn execute_query_results_with_ml_context(
    sparql: &str,
    database: &mut KolibrieDB,
    context: &crate::ml_policy::MlExecutionContext,
) -> Result<QueryResults, QueryError> {
    with_ml_context(database, context, |database| {
        execute_request(sparql, database, RequestKind::Any)
    })
}

/// The solutions of a `SELECT` or an Update; the other forms name the call that returns them
fn only_solutions(results: QueryResults) -> Result<Solutions, QueryError> {
    let form = match results {
        QueryResults::Solutions(solutions) => return Ok(solutions),
        QueryResults::Boolean(_) => "ASK answers with a boolean",
        QueryResults::Graph(_) => "CONSTRUCT and DESCRIBE answer with a graph",
    };
    Err(QueryError::Unsupported(format!(
        "{form}, which this call does not return: use execute_query_results"
    )))
}

/// Runs a training-data `SELECT` and returns its rows keyed by variable name
#[cfg(feature = "ml")]
pub(crate) fn query_training_rows(
    db: &mut KolibrieDB,
    select_query: &str,
) -> Result<Vec<HashMap<String, crate::ml_feature_loader::RdfTerm>>, Box<dyn std::error::Error>> {
    let solutions = execute(select_query, db)?;
    let variables: Vec<String> = solutions.variables().to_vec();
    if variables.is_empty() {
        return Err("training data query must SELECT at least one variable".into());
    }
    Ok(solutions
        .into_rows()
        .into_iter()
        .map(|row| variables.iter().cloned().zip(row).collect())
        .collect())
}

/// Parses the input of every `ML.PREDICT` clause in `query`, recursively
fn predict_inputs<'a>(query: &CombinedQuery<'a>) -> crate::ml_policy::PredictInputs<'a> {
    let entries = query
        .ml_predict
        .iter()
        .chain(
            query
                .rules
                .iter()
                .filter_map(|rule| rule.ml_predict.as_ref()),
        )
        .map(|predict| match parse_combined_query(predict.input_raw) {
            Ok((remaining, nested)) if remaining.trim().is_empty() && nested.sparql.is_some() => {
                let deeper = predict_inputs(&nested);
                Ok((nested, deeper))
            }
            _ => Err(crate::ml_policy::MlError::Forbidden),
        })
        .collect();
    crate::ml_policy::PredictInputs::new(entries)
}

/// Checks whether a request would be permitted, without running it or touching the database
pub fn validate_query_policy(sparql: &str, database: &KolibrieDB) -> Result<(), QueryError> {
    let combined = parse_request(sparql, true).map_err(QueryError::Parse)?;
    let predicts = predict_inputs(&combined);
    database
        .ml_context
        .validate_request(
            &combined,
            &predicts,
            !database.neural_relation_decls.is_empty(),
        )
        .map_err(QueryError::Ml)
}

/// Execute with temporary host-selected ML authority
pub fn execute_sparql_with_ml_context(
    sparql: &str,
    database: &mut KolibrieDB,
    context: &crate::ml_policy::MlExecutionContext,
) -> Result<Vec<Vec<String>>, QueryError> {
    with_ml_context(database, context, |database| {
        execute_request(sparql, database, RequestKind::Any)
            .and_then(only_solutions)
            .map(Vec::from)
    })
}

pub(crate) fn with_ml_context<R>(
    database: &mut KolibrieDB,
    context: &crate::ml_policy::MlExecutionContext,
    execute: impl FnOnce(&mut KolibrieDB) -> R,
) -> R {
    let previous = std::mem::replace(&mut database.ml_context, context.clone());
    struct ContextScope<'a> {
        database: &'a mut KolibrieDB,
        previous: crate::ml_policy::MlExecutionContext,
    }
    impl Drop for ContextScope<'_> {
        fn drop(&mut self) {
            self.database.ml_context = std::mem::take(&mut self.previous);
        }
    }
    let scope = ContextScope { database, previous };
    execute(scope.database)
}

/// Summary returned by the error-preserving update entry point
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UpdateSummary {
    /// Quads added
    pub inserted_quads: usize,
    /// Quads removed
    pub deleted_quads: usize,
}

/// Executes a query, reporting failure by returning no rows
#[deprecated(
    note = "use `execute`, which returns Result<Solutions, QueryError>: this reports \
            failure by returning no rows, which a caller cannot tell from a query \
            that matched nothing"
)]
pub fn execute_query_rayon_parallel2_volcano(
    sparql: &str,
    database: &mut KolibrieDB,
) -> Vec<Vec<String>> {
    match execute(sparql, database) {
        Ok(results) => results.into(),
        Err(error) => {
            match error {
                QueryError::Ml(code) => eprintln!("{code}"),
                _ => eprintln!("SPARQL_EXECUTION_FAILED"),
            }
            Vec::new()
        }
    }
}

/// Execute a query request without accepting Update syntax
pub fn execute_sparql_query(
    sparql: &str,
    database: &mut KolibrieDB,
) -> Result<Vec<Vec<String>>, QueryError> {
    execute_request(sparql, database, RequestKind::QueryOnly)
        .and_then(only_solutions)
        .map(Solutions::into_rows)
}

/// Executes a SPARQL 1.1 Update request: every operation is applied, or, when one fails,
/// none is
pub fn execute_sparql_update(
    sparql: &str,
    database: &mut KolibrieDB,
) -> Result<UpdateSummary, String> {
    execute_update_request(sparql, database, false)
}

/// Compatibility entry point that also accepts standalone INSERT/DELETE aliases
pub(crate) fn execute_sparql_update_compat(
    sparql: &str,
    database: &mut KolibrieDB,
) -> Result<UpdateSummary, String> {
    execute_update_request(sparql, database, true)
}

/// What forms a request may take, which is the whole of what the query entry points disagree about
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RequestKind {
    /// A query or an Update, with the standalone `INSERT`/`DELETE` aliases accepted
    Any,
    /// A query only
    QueryOnly,
}

fn execute_request(
    sparql: &str,
    database: &mut KolibrieDB,
    kind: RequestKind,
) -> Result<QueryResults, QueryError> {
    let combined = parse_request(sparql, kind == RequestKind::Any).map_err(QueryError::Parse)?;
    combined.single_rule().map_err(QueryError::Unsupported)?;
    let predicts = predict_inputs(&combined);
    database
        .ml_context
        .validate_request(
            &combined,
            &predicts,
            !database.neural_relation_decls.is_empty(),
        )
        .map_err(QueryError::Ml)?;
    if let Some(predict) = &combined.ml_predict {
        #[cfg(feature = "ml")]
        if database.ml_context.require_local().is_ok() {
            crate::ml_runtime_for_build().execute_program(database, sparql)?;
            return Ok(Solutions::default().into());
        }
        return execute_approved_prediction(predict, &combined.prefixes, database)
            .map(QueryResults::from)
            .map_err(QueryError::Execution);
    }
    if kind == RequestKind::QueryOnly
        && matches!(
            combined.sparql.as_ref(),
            Some(SparqlOperation::Update(_) | SparqlOperation::UpdateSequence(_))
        )
    {
        return Err(QueryError::Unsupported(
            "expected a SPARQL query, found an Update operation".to_string(),
        ));
    }
    if let Some(operation) = &combined.sparql {
        check_supported(operation, database).map_err(QueryError::Unsupported)?;
    }

    let prefixes = prepare_extensions(&combined, database).map_err(QueryError::Execution)?;

    let base = combined.base;
    let prologue = crate::update::Prologue {
        prefixes: &prefixes,
        base,
    };
    let query = match combined.sparql.as_ref() {
        Some(SparqlOperation::Update(update)) => {
            crate::update::execute(std::slice::from_ref(update), prologue, database)
                .map_err(QueryError::Execution)?;
            return Ok(Solutions::default().into());
        }
        Some(SparqlOperation::UpdateSequence(operations)) => {
            crate::update::execute(operations, prologue, database)
                .map_err(QueryError::Execution)?;
            return Ok(Solutions::default().into());
        }
        None => return Ok(Solutions::default().into()),
        Some(query) => query,
    };
    database
        .maintain_entailment()
        .map_err(|error| QueryError::Execution(error.to_string()))?;
    match query {
        SparqlOperation::Select(query) => {
            execute_select(query, &prefixes, base, database).map(QueryResults::Solutions)
        }
        SparqlOperation::Ask(query) => {
            execute_ask(query, &prefixes, base, database).map(QueryResults::Boolean)
        }
        SparqlOperation::Construct { template, query } => {
            execute_construct(template, query, &prefixes, base, database).map(QueryResults::Graph)
        }
        SparqlOperation::Describe { targets, query } => {
            execute_describe(targets, query, &prefixes, base, database).map(QueryResults::Graph)
        }
        SparqlOperation::Update(_) | SparqlOperation::UpdateSequence(_) => {
            unreachable!("updates answered above")
        }
    }
    .map_err(QueryError::Execution)
}

fn execute_update_request(
    sparql: &str,
    database: &mut KolibrieDB,
    allow_data_aliases: bool,
) -> Result<UpdateSummary, String> {
    let combined = parse_request(sparql, allow_data_aliases)?;
    combined.single_rule()?;
    if let Some(operation) = &combined.sparql {
        check_supported(operation, database)?;
    }
    let prefixes = prepare_extensions(&combined, database)?;
    let prologue = crate::update::Prologue {
        prefixes: &prefixes,
        base: combined.base,
    };
    match combined.sparql.as_ref() {
        Some(SparqlOperation::Update(update)) => {
            crate::update::execute(std::slice::from_ref(update), prologue, database)
        }
        Some(SparqlOperation::UpdateSequence(operations)) => {
            crate::update::execute(operations, prologue, database)
        }
        Some(SparqlOperation::Select(_)) => {
            Err("expected a SPARQL Update operation, found SELECT".to_string())
        }
        Some(
            SparqlOperation::Construct { .. }
            | SparqlOperation::Ask(_)
            | SparqlOperation::Describe { .. },
        ) => Err("expected a SPARQL Update operation, found a query".to_string()),
        None => Err("expected a SPARQL Update operation".to_string()),
    }
}

fn parse_request(input: &str, allow_data_aliases: bool) -> Result<CombinedQuery<'_>, String> {
    let parsed = if allow_data_aliases {
        parse_combined_query_with_options(input, true)
    } else {
        parse_combined_query(input)
    };
    match parsed {
        Ok((remaining, combined)) if remaining.trim().is_empty() => Ok(combined),
        Ok((remaining, _)) => {
            let offset = input.len().saturating_sub(remaining.len());
            Err(format!(
                "unexpected trailing SPARQL input at byte {offset}: {}",
                remaining.trim()
            ))
        }
        Err(error) => Err(format_parse_error(input, error)),
    }
}

fn execute_approved_prediction(
    predict: &shared::query::MLPredictClause<'_>,
    prefixes: &HashMap<String, String>,
    database: &mut KolibrieDB,
) -> Result<Solutions, String> {
    if predict.distribution {
        return Err(
            "ML.PREDICT ... OUTPUT ?v DISTRIBUTION runs only through kolibrie::program".to_string(),
        );
    }
    database
        .ml_context
        .approved_model(predict.model)
        .map_err(|e| e.to_string())?;
    let mut input = String::new();
    for (prefix, iri) in prefixes {
        input.push_str(&format!("PREFIX {prefix}: <{iri}>\n"));
    }
    input.push_str(predict.input_raw);
    let rows = execute_sparql_query(&input, database).map_err(|error| error.to_string())?;
    let features = rows
        .iter()
        .map(|r| {
            r.iter()
                .map(|v| {
                    crate::ml_feature_loader::rdf_term_to_f64(v)
                        .map_err(|_| "ML_INVALID_INPUT".to_string())
                })
                .collect::<Result<Vec<_>, _>>()
        })
        .collect::<Result<Vec<_>, _>>()?;
    let predictions = database
        .ml_context
        .predict(predict.model, &features)
        .map_err(|e| e.to_string())?;
    let mut variables = predict_input_columns(predict);
    variables.push(normalize_variable(predict.output).to_string());
    let mut interner = TermInterner::new();
    let rows = rows
        .into_iter()
        .zip(predictions)
        .map(|(row, prediction)| {
            let mut values: Vec<Option<u32>> = row
                .into_iter()
                .map(|value| Some(interner.intern(value)))
                .collect();
            values.push(Some(interner.intern(prediction)));
            values
        })
        .collect();
    Ok(Solutions {
        variables,
        terms: interner.terms,
        rows,
    })
}

fn prepare_extensions(
    combined: &CombinedQuery<'_>,
    database: &mut KolibrieDB,
) -> Result<HashMap<String, String>, String> {
    let predicts = predict_inputs(combined);
    database
        .ml_context
        .validate_request(
            combined,
            &predicts,
            !database.neural_relation_decls.is_empty(),
        )
        .map_err(|e| e.to_string())?;
    let mut prefixes = database.prefixes.clone();
    prefixes.extend(combined.prefixes.clone());
    database.prefixes.extend(combined.prefixes.clone());

    crate::neural_registry::register_neural_declarations_checked(
        database,
        &prefixes,
        &combined.model_decls,
        &combined.neural_relation_decls,
        &combined.train_neural_relation_decls,
    )?;

    let normalized_trains = combined
        .train_neural_relation_decls
        .iter()
        .filter_map(|declaration| {
            let predicate = database.resolve_query_term(&declaration.predicate, &prefixes);
            database
                .train_neural_relation_decls
                .get(&predicate)
                .cloned()
        })
        .collect::<Vec<_>>();
    for declaration in &normalized_trains {
        crate::ml_runtime_for_build()
            .execute_train_decl(database, declaration)
            .map_err(|error| format!("failed to execute TRAIN NEURAL RELATION: {error}"))?;
    }

    Ok(prefixes)
}

fn execute_select(
    query: &SelectQuery<'_>,
    prefixes: &HashMap<String, String>,
    base: Option<&str>,
    database: &mut KolibrieDB,
) -> Result<Solutions, String> {
    let (bindings, _) = evaluate(query, prefixes, base, database, |plan| plan)?;
    let table = decode_bindings(bindings, database);
    Ok(shape(table, projected_variables(query)))
}

/// `ASK`: whether the query has a solution, computing no more than the first
fn execute_ask(
    query: &SelectQuery<'_>,
    prefixes: &HashMap<String, String>,
    base: Option<&str>,
    database: &mut KolibrieDB,
) -> Result<bool, String> {
    let (bindings, _) = evaluate(query, prefixes, base, database, |plan| {
        crate::streamertail_optimizer::LogicalOperator::slice(plan, 0, Some(1))
    })?;
    Ok(!bindings.is_empty())
}

/// `CONSTRUCT`: the template instantiated with each solution, each triple once (§16.2)
fn execute_construct(
    template: &[shared::query::LexicalTriplePattern<'_>],
    query: &SelectQuery<'_>,
    prefixes: &HashMap<String, String>,
    base: Option<&str>,
    database: &mut KolibrieDB,
) -> Result<Vec<shared::rdf_term::TermTriple>, String> {
    let (solutions, _) = evaluate(&every_variable(query), prefixes, base, database, |p| p)?;
    let template = crate::template::Template::compile(
        template,
        &mut Translator::new(prefixes, base, database),
        solutions.schema(),
    )?;
    let triples = template.instantiate(&solutions);
    Ok(crate::template::spell_graph(triples, database))
}

/// `DESCRIBE`: the Concise Bounded Description of each resource named or bound to a target in
/// the query's default graph — every triple with the resource as subject, and, through each
/// blank node object, that blank node's description in turn (§16.4 leaves the description to
/// the service)
fn execute_describe(
    targets: &[&str],
    query: &SelectQuery<'_>,
    prefixes: &HashMap<String, String>,
    base: Option<&str>,
    database: &mut KolibrieDB,
) -> Result<Vec<shared::rdf_term::TermTriple>, String> {
    use crate::template::Node;

    let query = every_variable(query);
    let (solutions, dataset) = evaluate(&query, prefixes, base, database, |p| p)?;
    let mut resources: Vec<u32> = Vec::new();
    let mut columns: Vec<usize> = Vec::new();
    for &target in targets {
        if target == "*" {
            for variable in projected_variables(&query) {
                columns.extend(solutions.column(&variable));
            }
        } else if is_variable(target) {
            columns.extend(solutions.column(normalize_variable(target)));
        } else if let Term::Constant(id) = Translator::new(prefixes, base, database).term(target) {
            resources.push(id);
        }
    }
    for row in solutions.cells() {
        resources.extend(columns.iter().map(|&column| row[column]));
    }

    let dictionary = database.dictionary.read();
    let is_blank = |id: u32| {
        !is_quoted_triple_id(id) && dictionary.decode(id).is_some_and(|v| v.starts_with("_:"))
    };
    let mut described: std::collections::HashSet<u32> = std::collections::HashSet::new();
    let mut queue: std::collections::VecDeque<u32> =
        resources.into_iter().filter(|&id| id != UNBOUND).collect();
    let mut triples: Vec<[Node; 3]> = Vec::new();
    let mut seen: std::collections::HashSet<(u32, u32, u32)> = std::collections::HashSet::new();
    while let Some(resource) = queue.pop_front() {
        if !described.insert(resource) {
            continue;
        }
        for &graph in &dataset.default_graphs {
            database
                .dataset_index
                .for_each_match(graph, Some(resource), None, None, |triple| {
                    if !seen.insert((triple.subject, triple.predicate, triple.object)) {
                        return;
                    }
                    if is_blank(triple.object) {
                        queue.push_back(triple.object);
                    }
                    triples.push([
                        Node::Id(triple.subject),
                        Node::Id(triple.predicate),
                        Node::Id(triple.object),
                    ]);
                });
        }
    }
    drop(dictionary);
    Ok(crate::template::spell_graph(triples, database))
}

/// The query with `SELECT *`, so its solutions keep every variable a template or target reads
fn every_variable<'a>(query: &SelectQuery<'a>) -> SelectQuery<'a> {
    let mut query = query.clone();
    query.variables = vec![("*", "*", None)];
    query
}

/// The solutions of a query's pattern and modifiers, with the dataset they were computed over;
/// `wrap` adds operators above the query's own
fn evaluate(
    query: &SelectQuery<'_>,
    prefixes: &HashMap<String, String>,
    base: Option<&str>,
    database: &mut KolibrieDB,
    wrap: impl FnOnce(
        crate::streamertail_optimizer::LogicalOperator,
    ) -> crate::streamertail_optimizer::LogicalOperator,
) -> Result<(Bindings, DatasetView), String> {
    let mut lexical_patterns = Vec::new();
    collect_triple_patterns(&query.pattern, &mut lexical_patterns);
    crate::ml_runtime_for_build().materialize_for_patterns(
        database,
        &lexical_patterns,
        prefixes,
    )?;

    let dataset = build_dataset_view(query, prefixes, base, database)?;
    let logical_plan =
        Translator::new(prefixes, base, database).select(query, &GraphTerm::Default)?;
    let bindings = optimize_and_execute(wrap(logical_plan), &dataset, database);
    Ok((bindings, dataset))
}

pub(crate) fn optimize_and_execute(
    logical_plan: crate::streamertail_optimizer::LogicalOperator,
    dataset: &DatasetView,
    database: &mut KolibrieDB,
) -> Bindings {
    let stats = if logical_plan.requires_cost_based_join_ordering() {
        database.get_or_build_planning_stats()
    } else {
        std::sync::Arc::new(crate::stats::DatabaseStats::new())
    };
    let mut optimizer = Streamertail::with_cached_stats_and_dataset(stats, dataset.clone());
    let physical_plan = optimizer.plan_once(logical_plan);
    let cost = optimizer.estimated_cost(&physical_plan);
    ExecutionEngine::execute_planned(&physical_plan, database, dataset, cost)
}

fn build_dataset_view(
    query: &SelectQuery<'_>,
    prefixes: &HashMap<String, String>,
    base: Option<&str>,
    database: &mut KolibrieDB,
) -> Result<DatasetView, String> {
    if query.from.is_empty() && query.from_named.is_empty() {
        return Ok(DatasetView::from_database(database));
    }

    let mut default_graphs = Vec::new();
    for graph in &query.from {
        default_graphs.push(compile_dataset_graph(graph, prefixes, base, database)?);
    }

    let mut named_graphs = Vec::new();
    for graph in &query.from_named {
        named_graphs.push(compile_dataset_graph(graph, prefixes, base, database)?);
    }

    Ok(DatasetView::new(default_graphs, named_graphs))
}

fn compile_dataset_graph(
    graph: &str,
    prefixes: &HashMap<String, String>,
    base: Option<&str>,
    database: &mut KolibrieDB,
) -> Result<GraphId, String> {
    match Translator::new(prefixes, base, database).graph_term(graph)? {
        GraphTerm::Named(graph) => Ok(GraphId::Named(graph)),
        GraphTerm::Variable(_) => Err("dataset graph names cannot be variables".to_string()),
        GraphTerm::Default => Err("dataset graph names must be IRIs".to_string()),
    }
}

fn decode_bindings(bindings: Bindings, database: &KolibrieDB) -> StringTable {
    let (variables, cells) = bindings.into_parts();
    let mut rows: Vec<Vec<Option<u32>>> = cells
        .into_iter()
        .map(|row| {
            row.into_iter()
                .map(|id| if id == UNBOUND { None } else { Some(id) })
                .collect()
        })
        .collect();

    // Each chunk interns its cells locally and decodes its distinct ids under one lock
    let chunk_terms: Vec<(Vec<u32>, Vec<String>)> = rows
        .par_chunks_mut(DECODE_LOCK_CHUNK)
        .map(|chunk| {
            let dictionary = database.dictionary.read();
            let quoted = database.quoted_triple_store.read().unwrap();
            let mut local: TermMap<u32> = TermMap::default();
            let mut ids: Vec<u32> = Vec::new();
            let mut terms: Vec<String> = Vec::new();
            for row in chunk.iter_mut() {
                for cell in row.iter_mut() {
                    if let Some(id) = *cell {
                        let index = *local.entry(id).or_insert_with(|| {
                            ids.push(id);
                            terms.push(dictionary.decode_term(id, &quoted).unwrap_or_default());
                            (terms.len() - 1) as u32
                        });
                        *cell = Some(index);
                    }
                }
            }
            (ids, terms)
        })
        .collect();

    // One table for the whole result: a value that several chunks hold gets one index, so
    // DISTINCT, GROUP BY and equality, which compare indices, see one value
    let distinct: usize = chunk_terms.iter().map(|(ids, _)| ids.len()).sum();
    let mut global: TermMap<u32> = TermMap::with_capacity_and_hasher(distinct, Default::default());
    let mut terms: Vec<String> = Vec::with_capacity(distinct);
    let remaps: Vec<Vec<u32>> = chunk_terms
        .into_iter()
        .map(|(ids, chunk_terms)| {
            ids.into_iter()
                .zip(chunk_terms)
                .map(|(id, term)| {
                    *global.entry(id).or_insert_with(|| {
                        terms.push(term);
                        (terms.len() - 1) as u32
                    })
                })
                .collect()
        })
        .collect();

    rows.par_chunks_mut(DECODE_LOCK_CHUNK)
        .zip(remaps.par_iter())
        .for_each(|(chunk, remap)| {
            for row in chunk.iter_mut() {
                for cell in row.iter_mut() {
                    if let Some(index) = cell.as_mut() {
                        *index = remap[*index as usize];
                    }
                }
            }
        });

    StringTable {
        variables,
        terms,
        rows,
    }
}

/// The solutions as the query projects them: its columns in order, unbound where the plan never
/// bound one
fn shape(table: StringTable, columns: Vec<String>) -> Solutions {
    let positions: Vec<Option<usize>> = columns.iter().map(|c| table.column(c)).collect();
    let identity = positions.len() == table.variables.len()
        && positions
            .iter()
            .enumerate()
            .all(|(position, column)| *column == Some(position));
    let rows = if identity {
        table.rows
    } else {
        table
            .rows
            .iter()
            .map(|row| {
                positions
                    .iter()
                    .map(|column| column.and_then(|index| row[index]))
                    .collect()
            })
            .collect()
    };
    Solutions {
        variables: columns,
        terms: table.terms,
        rows,
    }
}

/// Column names for an `ML.PREDICT` input query, mirroring [`projection_columns`]
fn predict_input_columns(predict: &shared::query::MLPredictClause<'_>) -> Vec<String> {
    if predict.input_select == vec![("*", "*", None)] {
        let mut columns = Vec::new();
        for (subject, predicate, object) in &predict.input_where {
            for term in [subject, predicate, object] {
                if is_variable(term) {
                    let name = normalize_variable(term).to_string();
                    if !columns.contains(&name) {
                        columns.push(name);
                    }
                }
            }
        }
        return columns;
    }

    predict
        .input_select
        .iter()
        .map(|(kind, variable, alias)| {
            if *kind == "VAR" {
                (*variable).to_string()
            } else {
                alias.unwrap_or(variable).to_string()
            }
        })
        .collect()
}

pub(crate) fn collect_triple_patterns<'a>(
    pattern: &'a GroupGraphPattern<'a>,
    output: &mut Vec<(&'a str, &'a str, &'a str)>,
) {
    match pattern {
        GroupGraphPattern::Bgp(patterns) => output.extend(patterns.iter().copied()),
        GroupGraphPattern::Join(patterns) | GroupGraphPattern::Union(patterns) => {
            for pattern in patterns {
                collect_triple_patterns(pattern, output);
            }
        }
        GroupGraphPattern::Graph { pattern, .. }
        | GroupGraphPattern::Optional(pattern)
        | GroupGraphPattern::Minus(pattern)
        | GroupGraphPattern::Service { pattern, .. } => collect_triple_patterns(pattern, output),
        GroupGraphPattern::SubQuery(subquery) => {
            collect_triple_patterns(&subquery.query.pattern, output)
        }
        GroupGraphPattern::Unit
        | GroupGraphPattern::Filter(_)
        | GroupGraphPattern::Bind(_)
        | GroupGraphPattern::BindExpression { .. }
        | GroupGraphPattern::Path(_)
        | GroupGraphPattern::Values(_) => {}
    }
}

/// Why a construct is refused: the parser accepts it, the engine cannot run it yet
fn not_yet_executed(feature: &str) -> String {
    format!("{feature} is parsed but not yet executed")
}

/// Refuses, before planning, every construct the parser accepts but the engine does not run, so
/// such a request reports `QUERY_UNSUPPORTED` instead of returning wrong answers
fn check_supported(operation: &SparqlOperation<'_>, database: &KolibrieDB) -> Result<(), String> {
    match operation {
        SparqlOperation::Select(query) => check_select_supported(query, database),
        SparqlOperation::Ask(query)
        | SparqlOperation::Construct { query, .. }
        | SparqlOperation::Describe { query, .. } => check_select_supported(query, database),
        SparqlOperation::Update(operation) => check_update_supported(operation, database),
        SparqlOperation::UpdateSequence(operations) => operations
            .iter()
            .try_for_each(|operation| check_update_supported(operation, database)),
    }
}

fn check_select_supported(query: &SelectQuery<'_>, database: &KolibrieDB) -> Result<(), String> {
    for &(kind, text, _) in &query.variables {
        if kind == "EXPR" {
            check_expression_text(text, "The SELECT expression")?;
        }
    }
    for (index, key) in query.group_vars.iter().enumerate() {
        if !is_variable(key) {
            let alias = query.group_aliases.get(index).copied().flatten();
            check_expression_text(
                crate::streamertail_optimizer::algebra::translate::group_key_expression(key, alias),
                "The GROUP BY expression",
            )?;
        }
    }
    for condition in &query.order_conditions {
        check_expression_text(condition.variable, "The ORDER BY expression")?;
    }
    for filter in &query.having {
        check_filter_supported(filter)?;
    }
    check_pattern_supported(&query.pattern, database)
}

/// Refuses an expression, given by its source text, that does not execute yet
fn check_expression_text(text: &str, what: &str) -> Result<(), String> {
    let tree = crate::parser::parse_expression(text)
        .map_err(|error| not_yet_executed(&format!("{what} ({error})")))?;
    check_expression_supported(&tree)
}

fn check_pattern_supported(
    pattern: &GroupGraphPattern<'_>,
    database: &KolibrieDB,
) -> Result<(), String> {
    match pattern {
        GroupGraphPattern::Unit | GroupGraphPattern::Values(_) => Ok(()),
        // A blank node or collection in a pattern is translated into variables and triples
        GroupGraphPattern::Bgp(_) => Ok(()),
        GroupGraphPattern::Path((_, path, _)) => crate::parser::parse_property_path(path)
            .map(drop)
            .map_err(|error| not_yet_executed(&error)),
        GroupGraphPattern::Join(patterns) | GroupGraphPattern::Union(patterns) => patterns
            .iter()
            .try_for_each(|pattern| check_pattern_supported(pattern, database)),
        GroupGraphPattern::Graph { pattern, .. } | GroupGraphPattern::Minus(pattern) => {
            check_pattern_supported(pattern, database)
        }
        GroupGraphPattern::Optional(pattern) => {
            // The OPTIONAL's own filters are its left join's condition, where EXISTS is not run
            if let GroupGraphPattern::Join(parts) = pattern.as_ref() {
                for part in parts {
                    if let GroupGraphPattern::Filter(filter) = part {
                        check_filter_supported(filter)?;
                    }
                }
            }
            check_pattern_supported(pattern, database)
        }
        GroupGraphPattern::Filter(filter) => {
            let tree = crate::streamertail_optimizer::algebra::expression::filter_tree(filter)
                .map_err(|error| not_yet_executed(&format!("The FILTER expression ({error})")))?;
            check_marked_expression(&tree, database)
        }
        GroupGraphPattern::Bind((function, _, _)) => {
            let built_in = matches!(
                *function,
                "CONCAT" | "SUBJECT" | "PREDICATE" | "OBJECT" | "TRIPLE" | "isTRIPLE"
            );
            if built_in || database.udf(function).is_some() {
                Ok(())
            } else {
                Err(not_yet_executed(&format!(
                    "BIND of {function}, which is neither CONCAT, an RDF-star function nor a registered user-defined function,"
                )))
            }
        }
        GroupGraphPattern::BindExpression { expression, .. } => {
            let tree = crate::parser::parse_expression(expression)
                .map_err(|error| not_yet_executed(&format!("The BIND expression ({error})")))?;
            check_marked_expression(&tree, database)
        }
        GroupGraphPattern::SubQuery(subquery) => check_select_supported(&subquery.query, database),
        GroupGraphPattern::Service { silent: true, .. } => Ok(()),
        GroupGraphPattern::Service { .. } => Err(
            crate::streamertail_optimizer::algebra::translate::SERVICE_REFUSED.to_string(),
        ),
    }
}

fn check_filter_supported(filter: &FilterExpression<'_>) -> Result<(), String> {
    let tree = crate::streamertail_optimizer::algebra::expression::filter_tree(filter)
        .map_err(|error| not_yet_executed(&format!("The FILTER expression ({error})")))?;
    check_expression_supported(&tree)
}

/// Checks an expression of a group's `FILTER` or `BIND`, where `EXISTS` runs: each pattern it
/// tests must run too
fn check_marked_expression(
    tree: &shared::query::Expression<'_>,
    database: &KolibrieDB,
) -> Result<(), String> {
    let mut patterns = Vec::new();
    tree.visit(&mut |expression| {
        if let shared::query::Expression::Exists { pattern, .. } = expression {
            patterns.push(pattern.as_ref().clone());
        }
    });
    patterns
        .iter()
        .try_for_each(|pattern| check_pattern_supported(pattern, database))
}

/// Refuses `EXISTS` and `NOT EXISTS` where they do not run yet: an `OPTIONAL`'s own filter,
/// `HAVING`, and expressions in `SELECT`, `GROUP BY` and `ORDER BY`
fn check_expression_supported(tree: &shared::query::Expression<'_>) -> Result<(), String> {
    let mut refused = None;
    tree.visit(&mut |expression| {
        if let shared::query::Expression::Exists { negated, .. } = expression {
            refused.get_or_insert(if *negated { "NOT EXISTS" } else { "EXISTS" });
        }
    });
    match refused {
        Some(feature) => Err(not_yet_executed(feature)),
        None => Ok(()),
    }
}

fn check_update_supported(
    operation: &UpdateOperation<'_>,
    database: &KolibrieDB,
) -> Result<(), String> {
    match operation {
        UpdateOperation::InsertWhere { where_pattern, .. }
        | UpdateOperation::DeleteWhere { where_pattern, .. }
        | UpdateOperation::DeleteWhereShorthand { where_pattern, .. }
        | UpdateOperation::DeleteInsertWhere { where_pattern, .. }
        | UpdateOperation::Modify { where_pattern, .. } => {
            check_pattern_supported(where_pattern, database)
        }
        UpdateOperation::InsertData(_)
        | UpdateOperation::DeleteData(_)
        | UpdateOperation::Load { .. }
        | UpdateOperation::Clear { .. }
        | UpdateOperation::Drop { .. }
        | UpdateOperation::Create { .. }
        | UpdateOperation::Add { .. }
        | UpdateOperation::Move { .. }
        | UpdateOperation::Copy { .. } => Ok(()),
    }
}

fn normalize_variable(variable: &str) -> &str {
    variable
        .strip_prefix('?')
        .or_else(|| variable.strip_prefix('$'))
        .unwrap_or(variable)
}

fn is_variable(term: &str) -> bool {
    term.starts_with('?') || term.starts_with('$')
}
