/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Training a model declared by a `TRAIN` clause

use std::collections::{HashMap, HashSet};
use std::error::Error;

use datalog::reasoning::materialisation::hybrid_materialisation::materialize_lineage;
use datalog::reasoning::Reasoner;
use ml::{MlpNeuralPredicate, OutputType};
use rand::seq::SliceRandom;
use rand::SeedableRng;
use shared::diff_sdd::wmc_gradient;
use shared::hybrid::{HybridConfig, SeedSnapshot};
use shared::query::LossFn;
use shared::rule::Rule;
use shared::seed_spec::{ExclusiveChoice, SeedSpec};
use shared::terms::Term;
use shared::triple::Triple;
use std::time::{Duration, Instant};

use crate::database::KolibrieDB;
use crate::execute_query::query_training_rows;
use crate::ml_feature_loader::{build_feature_vec, rdf_term_to_f64, RdfTerm};

type TrainResult<T> = Result<T, Box<dyn Error>>;

#[derive(Debug, Clone)]
/// One alternative a model can predict, as an owned fact template
pub struct OwnedNeuralChoice {
    /// Fact asserted when this alternative is chosen; variables are filled from the prediction's
    /// row
    pub triple_template: (String, String, String),
    /// Variable carrying this alternative's probability
    pub prob_var: String,
}

#[derive(Debug, Clone)]
/// Whether a model's outputs compete or stand alone
pub enum OwnedNeuralGroupType {
    /// At most one alternative holds
    Exclusive {
        /// The competing alternatives
        choices: Vec<OwnedNeuralChoice>,
    },
    /// A single fact with its own probability, independent of everything else
    Independent {
        /// Fact asserted, with variables filled from the row
        fact_template: (String, String, String),
        /// Variable carrying its probability
        prob_var: String,
    },
}

#[derive(Debug, Clone)]
/// One invocation of a model within a training clause
pub struct OwnedNeuralCallSpec {
    /// Variables forming the feature vector, in model input order
    pub feature_vars: Vec<String>,
    /// How to interpret the outputs
    pub group_type: OwnedNeuralGroupType,
}

#[derive(Debug, Clone)]
/// A resolved `TRAIN` declaration, owning everything training needs
pub struct OwnedNeuralTrainingClause {
    /// Model to fit
    pub model_name: String,
    /// Invocations whose outputs the loss is computed against
    pub neural_calls: Vec<OwnedNeuralCallSpec>,
    /// Query selecting the training examples, as text
    pub training_data_raw: String,
    /// Variable holding each example's ground-truth label
    pub label_var: String,
    /// Pattern identifying what is predicted about each example
    pub target_triple: (String, String, String),
    /// Objective to minimise
    pub loss: LossFn,
    /// Optimiser to use
    pub optimizer: shared::query::OptimizerKind,
    /// Step size
    pub learning_rate: f64,
    /// Passes over the training data
    pub epochs: usize,
    /// Examples per gradient step
    pub batch_size: usize,
    /// Where the weights should be written
    pub save_path: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
/// Where a training run spent its time
pub struct NeuralTrainingTimings {
    /// Running the query that selects the examples
    pub data_fetch: Duration,
    /// Fitting the model
    pub learning: Duration,
}

/// Trains a model from a resolved clause
pub fn execute_ml_training_owned(
    clause: &OwnedNeuralTrainingClause,
    base_reasoner: &Reasoner,
    db: &mut KolibrieDB,
) -> TrainResult<MlpNeuralPredicate> {
    execute_ml_training_impl(clause, base_reasoner, db, None, None).map(|(model, _)| model)
}

/// As [`execute_ml_training_owned`], with training randomness seeded so the run is reproducible
pub fn execute_ml_training_owned_seeded(
    clause: &OwnedNeuralTrainingClause,
    base_reasoner: &Reasoner,
    db: &mut KolibrieDB,
    seed: u64,
) -> TrainResult<MlpNeuralPredicate> {
    execute_ml_training_impl(clause, base_reasoner, db, Some(seed), None).map(|(model, _)| model)
}

/// As [`execute_ml_training_owned_seeded`], also returning where the time went
pub fn execute_ml_training_owned_seeded_timed(
    clause: &OwnedNeuralTrainingClause,
    base_reasoner: &Reasoner,
    db: &mut KolibrieDB,
    seed: u64,
) -> TrainResult<(MlpNeuralPredicate, NeuralTrainingTimings)> {
    execute_ml_training_impl(clause, base_reasoner, db, Some(seed), None)
}

/// Trains with an explicit hidden-layer shape rather than the model declaration's
pub fn execute_supervised_training(
    clause: &OwnedNeuralTrainingClause,
    hidden: &[usize],
    db: &mut KolibrieDB,
    seed: Option<u64>,
) -> TrainResult<(MlpNeuralPredicate, NeuralTrainingTimings)> {
    if clause.neural_calls.len() != 1 {
        return Err("supervised program training requires exactly one neural call".into());
    }
    if clause.save_path.is_some() {
        return Err(
            "supervised program training stages its artifact; save_path must be empty".into(),
        );
    }
    execute_ml_training_impl(clause, &Reasoner::new(), db, seed, Some(hidden))
}

#[derive(Debug, Clone)]
/// A `TRAIN` whose target the program's rules derive from the relation's predictions, such as the
/// sum of two digits, so the model learns from the target alone. One resource is one choice
/// however often an example mentions it, so an image paired with itself has one digit
pub struct RuleTargetTraining {
    /// The neural relation's predicate
    pub relation: String,
    /// The relation's outputs in model order; for a binary model, its one positive term
    pub outputs: Vec<String>,
    /// How the model's outputs are read
    pub output_type: OutputType,
    /// Variable of [`Self::anchor_query`] naming the resource a prediction is about
    pub anchor_var: String,
    /// Variables of [`Self::anchor_query`] forming the feature vector, in model input order
    pub feature_vars: Vec<String>,
    /// Query returning every resource with the relation's features, and those features
    pub anchor_query: String,
    /// Query selecting the training examples
    pub training_query: String,
    /// The statement whose probability is raised, with variables bound by the training query
    pub target_triple: (String, String, String),
    /// Objective; only the negative log-probability of the target applies
    pub loss: LossFn,
    /// Optimiser to use
    pub optimizer: shared::query::OptimizerKind,
    /// Step size
    pub learning_rate: f64,
    /// Passes over the training data
    pub epochs: usize,
    /// Examples per gradient step
    pub batch_size: usize,
}

/// Trains a model from targets that `rules` derive from its predictions.
///
/// Each training row is one example. Its context is the input facts connected to the row: those
/// whose predicate some rule body reads and which share a resource with the row, with a model
/// output, or with a constant a rule body names as subject, followed through further shared
/// resources but never through a constant of a rule body, so a class such as `mnist:Pair` does
/// not pull in every pair. Every resource of that context with the relation's features gets one
/// choice; the rules derive the target's lineage from those choices and facts, and the gradient of
/// `-log P(target)` reaches the model through the compiled SDD
pub fn execute_rule_target_training(
    spec: &RuleTargetTraining,
    rules: &[Rule],
    hidden: &[usize],
    db: &mut KolibrieDB,
    seed: Option<u64>,
) -> TrainResult<(MlpNeuralPredicate, NeuralTrainingTimings)> {
    db.ml_context.require_local()?;
    if !matches!(spec.loss, LossFn::CrossEntropy | LossFn::Nll) {
        return Err(
            "a rule-derived target is trained with cross_entropy: the negative log-probability of the target".into(),
        );
    }
    if rules.is_empty() {
        return Err("a rule-derived target needs rules that derive it".into());
    }
    let output_dim = match spec.output_type {
        OutputType::Binary => 1,
        OutputType::Categorical(size) => size,
    };
    if spec.outputs.len() != output_dim {
        return Err(format!(
            "{} outputs declared for a model with {output_dim}",
            spec.outputs.len()
        )
        .into());
    }
    if spec.feature_vars.is_empty() {
        return Err("neural relation calls must declare at least one feature variable".into());
    }

    let mut timings = NeuralTrainingTimings::default();
    let data_fetch_start = Instant::now();
    let mut rows = query_training_rows(db, &spec.training_query)?;
    if rows.is_empty() {
        return Err("training data query returned no rows".into());
    }
    if seed.is_some() {
        rows.sort_by_cached_key(|row| {
            let mut entries: Vec<_> = row.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            entries.sort();
            entries
        });
    }

    // Features of every resource the relation can predict about
    let anchor_rows = query_training_rows(db, &spec.anchor_query)?;
    let feature_refs: Vec<&str> = spec.feature_vars.iter().map(String::as_str).collect();
    let anchor_key = spec.anchor_var.trim_start_matches('?');
    let mut features: HashMap<u32, Vec<f64>> = HashMap::new();
    for row in &anchor_rows {
        let anchor = row
            .get(anchor_key)
            .ok_or_else(|| format!("Missing row binding for variable {}", spec.anchor_var))?;
        let values = build_feature_vec(row, &feature_refs)?;
        let id = db.encode_term_star(anchor);
        match features.get(&id) {
            Some(existing) if existing != &values => {
                return Err(format!("{anchor} has conflicting feature values").into())
            }
            Some(_) => {}
            None => {
                features.insert(id, values);
            }
        }
    }

    let relation = db.encode_term_star(&spec.relation);
    let outputs: Vec<u32> = spec
        .outputs
        .iter()
        .map(|term| db.encode_term_star(term))
        .collect();

    // What the rule bodies read: their predicates, and the constants they name
    let mut read_predicates: HashSet<u32> = HashSet::new();
    let mut reads_any_predicate = false;
    let mut rule_constants: HashSet<u32> = HashSet::new();
    let mut subject_constants: Vec<u32> = Vec::new();
    for rule in rules {
        for (subject, predicate, object) in rule.premise.iter().chain(&rule.negative_premise) {
            match predicate {
                Term::Constant(id) => {
                    read_predicates.insert(*id);
                }
                _ => reads_any_predicate = true,
            }
            if let Term::Constant(id) = subject {
                rule_constants.insert(*id);
                if !subject_constants.contains(id) {
                    subject_constants.push(*id);
                }
            }
            if let Term::Constant(id) = object {
                rule_constants.insert(*id);
            }
        }
    }
    let facts: Vec<Triple> = if reads_any_predicate {
        db.query_default_triples(None, None, None)
    } else {
        let mut predicates: Vec<u32> = read_predicates.into_iter().collect();
        predicates.sort_unstable();
        predicates
            .into_iter()
            .flat_map(|predicate| db.query_default_triples(None, Some(predicate), None))
            .collect()
    };
    let mut touching: HashMap<u32, Vec<usize>> = HashMap::new();
    for (index, fact) in facts.iter().enumerate() {
        touching.entry(fact.subject).or_default().push(index);
        if fact.object != fact.subject {
            touching.entry(fact.object).or_default().push(index);
        }
    }

    // Per example: the facts of its context, the anchors in it, and its target
    let mut examples: Vec<(Vec<Triple>, Vec<u32>, Triple)> = Vec::with_capacity(rows.len());
    let mut checked_anchors: HashSet<u32> = HashSet::new();
    for row in &rows {
        let mut names: Vec<&String> = row.keys().collect();
        names.sort();
        let mut reached: Vec<u32> = Vec::new();
        let mut seen: HashSet<u32> = HashSet::new();
        let starts = names
            .into_iter()
            .map(|name| db.encode_term_star(&row[name]))
            .collect::<Vec<_>>();
        for id in starts
            .into_iter()
            .chain(outputs.iter().copied())
            .chain(subject_constants.iter().copied())
        {
            if seen.insert(id) {
                reached.push(id);
            }
        }
        let mut included: HashSet<usize> = HashSet::new();
        let mut context: Vec<Triple> = Vec::new();
        let mut cursor = 0;
        while cursor < reached.len() {
            let term = reached[cursor];
            cursor += 1;
            for &index in touching.get(&term).map(Vec::as_slice).unwrap_or_default() {
                if !included.insert(index) {
                    continue;
                }
                let fact = &facts[index];
                context.push(fact.clone());
                // A rule constant is matched by name: facts about it count, but are not followed
                for next in [fact.subject, fact.object] {
                    if !rule_constants.contains(&next) && seen.insert(next) {
                        reached.push(next);
                    }
                }
            }
        }
        let anchors: Vec<u32> = reached
            .iter()
            .copied()
            .filter(|id| features.contains_key(id))
            .collect();
        if anchors.is_empty() {
            return Err(format!(
                "a training row reaches no resource with the features of {}",
                spec.relation
            )
            .into());
        }
        for &anchor in &anchors {
            if checked_anchors.insert(anchor)
                && !db
                    .query_default_triples(Some(anchor), Some(relation), None)
                    .is_empty()
            {
                return Err(format!(
                    "{} {} is asserted in the input, so it cannot also be predicted",
                    db.decode_any(anchor).unwrap_or_default(),
                    spec.relation
                )
                .into());
            }
        }
        let target = instantiate_triple(
            (
                spec.target_triple.0.as_str(),
                spec.target_triple.1.as_str(),
                spec.target_triple.2.as_str(),
            ),
            row,
            db,
        )?;
        if !db
            .query_default_triples(
                Some(target.subject),
                Some(target.predicate),
                Some(target.object),
            )
            .is_empty()
        {
            return Err(
                "a training TARGET is asserted in the input; read the observed value from another predicate so the target is scored, never assumed".into(),
            );
        }
        examples.push((context, anchors, target));
    }
    timings.data_fetch = data_fetch_start.elapsed();

    let model = match seed {
        Some(seed) => {
            MlpNeuralPredicate::new_seeded(spec.feature_vars.len(), hidden, spec.output_type, seed)?
        }
        None => MlpNeuralPredicate::new(spec.feature_vars.len(), hidden, spec.output_type)?,
    };
    let columns: HashMap<u32, usize> = (0..output_dim).map(|col| (col as u32, col)).collect();
    let mut template = Reasoner::new();
    template.adopt_terms(db.terms());
    for rule in rules {
        template.add_rule(rule.clone());
    }
    let mut shuffle_rng = seed.map(rand::rngs::StdRng::seed_from_u64);
    let mut order: Vec<usize> = (0..examples.len()).collect();
    let mut exact_config = HybridConfig::default();
    exact_config.sdd_budget = Duration::from_secs(30);
    exact_config.sdd_node_budget = 1_000_000;

    let learning_start = Instant::now();
    for _epoch in 0..spec.epochs {
        if let Some(rng) = shuffle_rng.as_mut() {
            order.shuffle(rng);
        } else {
            order.shuffle(&mut rand::rng());
        }
        for batch in order.chunks(spec.batch_size.max(1)) {
            model.zero_grads();
            // One forward row per distinct anchor of the batch, shared by every example naming it
            let mut position: HashMap<u32, usize> = HashMap::new();
            let mut inputs: Vec<Vec<f64>> = Vec::new();
            for &index in batch {
                for &anchor in &examples[index].1 {
                    if let std::collections::hash_map::Entry::Vacant(slot) = position.entry(anchor)
                    {
                        slot.insert(inputs.len());
                        inputs.push(features[&anchor].clone());
                    }
                }
            }
            let (tracked, probs) = model.forward_with_grads(&inputs)?;
            let mut grads: Vec<HashMap<u32, f64>> = vec![HashMap::new(); inputs.len()];

            for &index in batch {
                let (context, anchors, target) = &examples[index];
                let seeds = anchors
                    .iter()
                    .enumerate()
                    .map(|(slot, &anchor)| {
                        let row = &probs[position[&anchor]];
                        let triple = |object: u32| Triple {
                            subject: anchor,
                            predicate: relation,
                            object,
                        };
                        match spec.output_type {
                            OutputType::Categorical(_) => SeedSpec::ExclusiveGroup {
                                group_id: slot as u32,
                                choices: outputs
                                    .iter()
                                    .enumerate()
                                    .map(|(col, &object)| ExclusiveChoice {
                                        triple: triple(object),
                                        prob: row[col],
                                        choice_id: (slot * output_dim + col) as u32,
                                    })
                                    .collect(),
                            },
                            OutputType::Binary => SeedSpec::Independent {
                                triple: triple(outputs[0]),
                                prob: row[0],
                                seed_id: slot as u32,
                            },
                        }
                    })
                    .collect::<Vec<_>>();
                let mut local_reasoner = template.clone();
                for fact in context {
                    local_reasoner.dataset_index.insert(fact);
                }
                let snapshot = SeedSnapshot::from_seed_specs(&seeds)?;
                let lineage = materialize_lineage(&mut local_reasoner, None, snapshot)?;
                let derived = !local_reasoner
                    .dataset_index
                    .query(
                        Some(target.subject),
                        Some(target.predicate),
                        Some(target.object),
                    )
                    .is_empty();
                if !derived {
                    // The rules cannot reach the target from these anchors: its probability is
                    // zero whatever the model says, so there is nothing to learn from it
                    continue;
                }
                let mut compiled = lineage
                    .compile_exact(target, &exact_config)
                    .map_err(|reason| {
                        format!(
                            "exact training lineage compilation failed: {}",
                            reason.as_str()
                        )
                    })?;
                let p_q = compiled.manager.wmc(compiled.root).clamp(0.0, 1.0);
                let d_loss_d_pq = loss_gradient(spec.loss, p_q, &HashMap::new(), "")?;
                for (var, grad) in wmc_gradient(&mut compiled.manager, compiled.root) {
                    let slot = var as usize / output_dim;
                    let col = var as usize % output_dim;
                    let row = position[&anchors[slot]];
                    *grads[row].entry(col as u32).or_insert(0.0) += grad * d_loss_d_pq;
                }
            }

            model.surrogate_backward(&tracked, &grads, &columns)?;
            model.optimizer_step(spec.optimizer, spec.learning_rate, batch.len());
        }
    }
    timings.learning = learning_start.elapsed();
    Ok((model, timings))
}

fn execute_ml_training_impl(
    clause: &OwnedNeuralTrainingClause,
    base_reasoner: &Reasoner,
    db: &mut KolibrieDB,
    seed: Option<u64>,
    hidden_override: Option<&[usize]>,
) -> TrainResult<(MlpNeuralPredicate, NeuralTrainingTimings)> {
    db.ml_context.require_local()?;
    if let Some(path) = &clause.save_path {
        db.ml_context.local_artifact(path)?;
    }
    let mut timings = NeuralTrainingTimings::default();
    let data_fetch_start = Instant::now();
    let mut rows = query_training_rows(db, &clause.training_data_raw)?;
    timings.data_fetch = data_fetch_start.elapsed();
    if seed.is_some() {
        rows.sort_by_cached_key(|row| {
            let mut entries: Vec<_> = row.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            entries.sort();
            entries
        });
    }
    let mut shuffle_rng = seed.map(rand::rngs::StdRng::seed_from_u64);
    if rows.is_empty() {
        return Err("training data query returned no rows".into());
    }
    if clause.neural_calls.is_empty() {
        return Err("neural training requires at least one neural call".into());
    }

    let expected_dim = clause.neural_calls[0].feature_vars.len();
    if expected_dim == 0 {
        return Err("neural relation calls must declare at least one feature variable".into());
    }

    let first_group = &clause.neural_calls[0].group_type;
    let output_type = match first_group {
        OwnedNeuralGroupType::Exclusive { choices } => OutputType::Categorical(choices.len()),
        OwnedNeuralGroupType::Independent { .. } => OutputType::Binary,
    };
    let output_dim = match output_type {
        OutputType::Binary => 1,
        OutputType::Categorical(size) => size,
    };

    for call in &clause.neural_calls {
        if call.feature_vars.len() != expected_dim {
            return Err("all neural relation calls in one training clause must have equal feature dimensions".into());
        }
        match (&call.group_type, output_type) {
            (OwnedNeuralGroupType::Exclusive { choices }, OutputType::Categorical(size)) if choices.len() == size => {}
            (OwnedNeuralGroupType::Independent { .. }, OutputType::Binary) => {}
            _ => return Err("mixing Exclusive and Independent neural calls is not supported in neural training v2".into()),
        }
    }

    let hidden = match hidden_override {
        Some(hidden) => hidden,
        None => db
            .model_decls
            .get(&clause.model_name)
            .map(crate::neural_registry::model_hidden_layers)
            .unwrap_or(&[64, 32]),
    };
    let model = match seed {
        Some(seed) => MlpNeuralPredicate::new_seeded(expected_dim, hidden, output_type, seed)?,
        None => MlpNeuralPredicate::new(expected_dim, hidden, output_type)?,
    };
    let var_to_col = build_var_to_col_maps(clause, output_dim);

    let learning_start = Instant::now();
    for _epoch in 0..clause.epochs {
        let mut epoch_rows = rows.clone();
        if let Some(rng) = shuffle_rng.as_mut() {
            epoch_rows.shuffle(rng);
        } else {
            epoch_rows.shuffle(&mut rand::rng());
        }

        for batch in epoch_rows.chunks(clause.batch_size.max(1)) {
            model.zero_grads();

            let mut tracked_tensors = Vec::with_capacity(clause.neural_calls.len());
            let mut detached_probs = Vec::with_capacity(clause.neural_calls.len());
            for call in &clause.neural_calls {
                let feature_refs: Vec<&str> =
                    call.feature_vars.iter().map(String::as_str).collect();
                let features: Vec<Vec<f64>> = batch
                    .iter()
                    .map(|row| build_feature_vec(row, &feature_refs))
                    .collect::<Result<_, _>>()?;
                let (tracked, probs) = model.forward_with_grads(&features)?;
                tracked_tensors.push(tracked);
                detached_probs.push(probs);
            }

            let mut per_call_grad_batches: Vec<Vec<HashMap<u32, f64>>> =
                (0..clause.neural_calls.len())
                    .map(|_| vec![HashMap::new(); batch.len()])
                    .collect();

            for (sample_idx, row) in batch.iter().enumerate() {
                let mut local_reasoner = base_reasoner.clone();
                let seeds = build_seed_specs_for_row(
                    clause,
                    &detached_probs,
                    sample_idx,
                    row,
                    db,
                    output_dim,
                )?;
                let snapshot = SeedSnapshot::from_seed_specs(&seeds)?;
                let lineage = materialize_lineage(&mut local_reasoner, None, snapshot)?;

                let target = instantiate_triple(
                    (
                        clause.target_triple.0.as_str(),
                        clause.target_triple.1.as_str(),
                        clause.target_triple.2.as_str(),
                    ),
                    row,
                    db,
                )?;
                let has_target = !local_reasoner
                    .dataset_index
                    .query(
                        Some(target.subject),
                        Some(target.predicate),
                        Some(target.object),
                    )
                    .is_empty();

                let mut exact_config = HybridConfig::default();
                exact_config.sdd_budget = Duration::from_secs(30);
                exact_config.sdd_node_budget = 1_000_000;
                let mut compiled = if has_target {
                    Some(
                        lineage
                            .compile_exact(&target, &exact_config)
                            .map_err(|reason| {
                                format!(
                                    "exact training lineage compilation failed: {}",
                                    reason.as_str()
                                )
                            })?,
                    )
                } else {
                    None
                };
                let p_q = compiled
                    .as_ref()
                    .map(|compiled| compiled.manager.wmc(compiled.root).clamp(0.0, 1.0))
                    .unwrap_or(0.0);

                let d_loss_d_pq = loss_gradient(clause.loss, p_q, row, &clause.label_var)?;
                if let Some(compiled) = compiled.as_mut() {
                    let grads = wmc_gradient(&mut compiled.manager, compiled.root);
                    let scaled: HashMap<u32, f64> = grads
                        .into_iter()
                        .map(|(var, grad)| (var, grad * d_loss_d_pq))
                        .collect();
                    for call_grads in &mut per_call_grad_batches {
                        call_grads[sample_idx] = scaled.clone();
                    }
                }
            }

            for (call_idx, tracked) in tracked_tensors.iter().enumerate() {
                model.surrogate_backward(
                    tracked,
                    &per_call_grad_batches[call_idx],
                    &var_to_col[call_idx],
                )?;
            }
            model.optimizer_step(clause.optimizer, clause.learning_rate, batch.len());
        }
    }
    timings.learning = learning_start.elapsed();

    if let Some(path) = &clause.save_path {
        db.ml_context
            .save_local_artifact(path, &model.to_bytes()?)?;
    }

    Ok((model, timings))
}

fn build_var_to_col_maps(
    clause: &OwnedNeuralTrainingClause,
    output_dim: usize,
) -> Vec<HashMap<u32, usize>> {
    clause
        .neural_calls
        .iter()
        .enumerate()
        .map(|(call_idx, call)| {
            let base_var = (call_idx * output_dim) as u32;
            match &call.group_type {
                OwnedNeuralGroupType::Exclusive { choices } => choices
                    .iter()
                    .enumerate()
                    .map(|(choice_idx, _)| (base_var + choice_idx as u32, choice_idx))
                    .collect(),
                OwnedNeuralGroupType::Independent { .. } => HashMap::from([(base_var, 0usize)]),
            }
        })
        .collect()
}

fn build_seed_specs_for_row(
    clause: &OwnedNeuralTrainingClause,
    detached_probs: &[Vec<Vec<f64>>],
    sample_idx: usize,
    row: &HashMap<String, RdfTerm>,
    db: &KolibrieDB,
    output_dim: usize,
) -> TrainResult<Vec<SeedSpec>> {
    clause
        .neural_calls
        .iter()
        .enumerate()
        .map(|(call_idx, call)| {
            let base_var = (call_idx * output_dim) as u32;
            match &call.group_type {
                OwnedNeuralGroupType::Exclusive { choices } => {
                    let choice_specs = choices
                        .iter()
                        .enumerate()
                        .map(|(choice_idx, choice)| {
                            Ok(ExclusiveChoice {
                                triple: instantiate_triple(
                                    (
                                        choice.triple_template.0.as_str(),
                                        choice.triple_template.1.as_str(),
                                        choice.triple_template.2.as_str(),
                                    ),
                                    row,
                                    db,
                                )?,
                                prob: detached_probs[call_idx][sample_idx][choice_idx],
                                choice_id: base_var + choice_idx as u32,
                            })
                        })
                        .collect::<Result<Vec<_>, Box<dyn Error>>>()?;
                    Ok(SeedSpec::ExclusiveGroup {
                        group_id: call_idx as u32,
                        choices: choice_specs,
                    })
                }
                OwnedNeuralGroupType::Independent { fact_template, .. } => {
                    Ok(SeedSpec::Independent {
                        triple: instantiate_triple(
                            (
                                fact_template.0.as_str(),
                                fact_template.1.as_str(),
                                fact_template.2.as_str(),
                            ),
                            row,
                            db,
                        )?,
                        prob: detached_probs[call_idx][sample_idx][0],
                        seed_id: base_var,
                    })
                }
            }
        })
        .collect()
}

fn instantiate_triple(
    template: (&str, &str, &str),
    row: &HashMap<String, RdfTerm>,
    db: &KolibrieDB,
) -> TrainResult<Triple> {
    let subject = instantiate_term(template.0, row, db)?;
    let predicate = instantiate_term(template.1, row, db)?;
    let object = instantiate_term(template.2, row, db)?;
    Ok(Triple {
        subject: db.encode_term_star(&subject),
        predicate: db.encode_term_star(&predicate),
        object: db.encode_term_star(&object),
    })
}

fn instantiate_term(
    term: &str,
    row: &HashMap<String, RdfTerm>,
    db: &KolibrieDB,
) -> TrainResult<String> {
    if term.starts_with('?') {
        let key = term.trim_start_matches('?');
        row.get(key)
            .cloned()
            .or_else(|| row.get(term).cloned())
            .ok_or_else(|| format!("Missing row binding for variable {}", term).into())
    } else if term.starts_with('<') && term.ends_with('>') {
        Ok(term
            .trim_start_matches('<')
            .trim_end_matches('>')
            .to_string())
    } else if term.contains(':') && !term.starts_with("http://") && !term.starts_with("https://") {
        let mut parts = term.splitn(2, ':');
        let prefix = parts.next().unwrap_or_default();
        let local = parts.next().unwrap_or_default();
        if let Some(base) = db.prefixes.get(prefix) {
            Ok(format!("{}{}", base, local))
        } else {
            Ok(term.to_string())
        }
    } else {
        Ok(term.to_string())
    }
}

fn loss_gradient(
    loss: LossFn,
    p_q: f64,
    row: &HashMap<String, RdfTerm>,
    label_var: &str,
) -> TrainResult<f64> {
    match loss {
        LossFn::CrossEntropy | LossFn::Nll => Ok(-1.0 / p_q.max(f64::MIN_POSITIVE)),
        LossFn::Mse => {
            let label = row
                .get(label_var.trim_start_matches('?'))
                .or_else(|| row.get(label_var))
                .ok_or_else(|| format!("Missing label variable {}", label_var))?;
            let label_f64 = rdf_term_to_f64(label)?;
            Ok(2.0 * (p_q - label_f64))
        }
        LossFn::BinaryCrossEntropy => {
            let label = row
                .get(label_var.trim_start_matches('?'))
                .or_else(|| row.get(label_var))
                .ok_or_else(|| format!("Missing label variable {}", label_var))?;
            let label_f64 = rdf_term_to_f64(label)?;
            let p = p_q.max(f64::MIN_POSITIVE);
            let q = (1.0 - p_q).max(f64::MIN_POSITIVE);
            Ok(-(label_f64 / p) + ((1.0 - label_f64) / q))
        }
    }
}

/// A reasoner seeded with the store's current facts, for deriving the context a training example
/// sits in
pub fn build_ground_reasoner_from_db(db: &KolibrieDB, extra_rule: Option<Rule>) -> Reasoner {
    let mut reasoner = Reasoner::new();
    reasoner.adopt_terms(db.terms());
    for triple in db.query_default_triples(None, None, None) {
        reasoner.dataset_index.insert(&triple);
    }
    if let Some(rule) = extra_rule {
        reasoner.add_rule(rule);
    }
    reasoner
}

#[cfg(test)]
mod tests {
    mod ml_local {
        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/common/ml_local.rs"
        ));
    }
    use super::*;
    use shared::query::{LossFn, OptimizerKind};
    use shared::rule::Condition;
    use shared::terms::Term;

    fn make_clause(
        training_data_raw: &str,
        neural_calls: Vec<OwnedNeuralCallSpec>,
        target_triple: (&str, &str, &str),
        label_var: &str,
    ) -> OwnedNeuralTrainingClause {
        OwnedNeuralTrainingClause {
            model_name: "test".to_string(),
            neural_calls,
            training_data_raw: training_data_raw.to_string(),
            label_var: label_var.to_string(),
            target_triple: (
                target_triple.0.to_string(),
                target_triple.1.to_string(),
                target_triple.2.to_string(),
            ),
            loss: LossFn::CrossEntropy,
            optimizer: OptimizerKind::Adam,
            learning_rate: 0.1,
            epochs: 80,
            batch_size: 4,
            save_path: None,
        }
    }

    #[test]
    fn neural_train_exclusive_3class() {
        let mut db = ml_local::database();
        for (idx, label, features) in [
            ("s0", "A", [1.0, 0.0, 0.0]),
            ("s1", "A", [1.0, 0.0, 0.0]),
            ("s2", "B", [0.0, 1.0, 0.0]),
            ("s3", "B", [0.0, 1.0, 0.0]),
            ("s4", "C", [0.0, 0.0, 1.0]),
            ("s5", "C", [0.0, 0.0, 1.0]),
        ] {
            db.add_triple_parts(idx, "http://example.org/x0", &features[0].to_string());
            db.add_triple_parts(idx, "http://example.org/x1", &features[1].to_string());
            db.add_triple_parts(idx, "http://example.org/x2", &features[2].to_string());
            db.add_triple_parts(idx, "http://example.org/gold", label);
        }

        let query = "SELECT ?sensor ?x0 ?x1 ?x2 ?label WHERE { ?sensor <http://example.org/x0> ?x0 . ?sensor <http://example.org/x1> ?x1 . ?sensor <http://example.org/x2> ?x2 . ?sensor <http://example.org/gold> ?label . }";
        let clause = make_clause(
            query,
            vec![OwnedNeuralCallSpec {
                feature_vars: vec!["?x0".to_string(), "?x1".to_string(), "?x2".to_string()],
                group_type: OwnedNeuralGroupType::Exclusive {
                    choices: vec![
                        OwnedNeuralChoice {
                            triple_template: (
                                "?sensor".to_string(),
                                "http://example.org/pred".to_string(),
                                "A".to_string(),
                            ),
                            prob_var: "?p0".to_string(),
                        },
                        OwnedNeuralChoice {
                            triple_template: (
                                "?sensor".to_string(),
                                "http://example.org/pred".to_string(),
                                "B".to_string(),
                            ),
                            prob_var: "?p1".to_string(),
                        },
                        OwnedNeuralChoice {
                            triple_template: (
                                "?sensor".to_string(),
                                "http://example.org/pred".to_string(),
                                "C".to_string(),
                            ),
                            prob_var: "?p2".to_string(),
                        },
                    ],
                },
            }],
            ("?sensor", "http://example.org/pred", "?label"),
            "?label",
        );

        let base_reasoner = build_ground_reasoner_from_db(&db, None);
        let model = execute_ml_training_owned(&clause, &base_reasoner, &mut db).unwrap();

        let seeded_a =
            execute_ml_training_owned_seeded(&clause, &base_reasoner, &mut db, 17).unwrap();
        let seeded_b =
            execute_ml_training_owned_seeded(&clause, &base_reasoner, &mut db, 17).unwrap();
        assert_eq!(
            seeded_a.to_bytes().unwrap(),
            seeded_b.to_bytes().unwrap(),
            "seeded training must survive nondeterministic query row order"
        );

        let eval_rows = query_training_rows(&mut db, query).unwrap();
        let mut correct_probs = Vec::new();
        for row in &eval_rows {
            let features = build_feature_vec(row, &["?x0", "?x1", "?x2"]).unwrap();
            let (_tracked, probs) = model.forward_with_grads(&[features]).unwrap();
            let label = row.get("label").unwrap();
            let idx = match label.as_str() {
                "A" => 0,
                "B" => 1,
                "C" => 2,
                _ => panic!("unexpected label"),
            };
            correct_probs.push(probs[0][idx]);
        }
        let avg: f64 = correct_probs.iter().sum::<f64>() / correct_probs.len() as f64;
        assert!(avg > 0.9, "expected avg correct prob > 0.9, got {}", avg);
    }

    #[test]
    fn malformed_training_query_is_an_error_not_a_panic() {
        let mut db = ml_local::database();
        for query in ["this is not a query at all", "SELECT ?x WHERE { ?s ?p", ""] {
            let result = query_training_rows(&mut db, query);
            assert!(result.is_err(), "expected Err for {query:?}");
        }
    }

    #[test]
    fn neural_train_two_group_grad_flow() {
        let mut db = ml_local::database();
        for sample in ["g0", "g1", "g2", "g3"] {
            db.add_triple_parts(sample, "http://example.org/lx0", "0");
            db.add_triple_parts(sample, "http://example.org/lx1", "1");
            db.add_triple_parts(sample, "http://example.org/rx0", "0");
            db.add_triple_parts(sample, "http://example.org/rx1", "1");
            db.add_triple_parts(sample, "http://example.org/label", "yes");
        }

        let mut base_reasoner = build_ground_reasoner_from_db(&db, None);
        let sample = Term::Variable("sample".to_string());
        let left_pred = Term::Constant(base_reasoner.encode_term("http://example.org/left"));
        let right_pred = Term::Constant(base_reasoner.encode_term("http://example.org/right"));
        let ok_pred = Term::Constant(base_reasoner.encode_term("http://example.org/ok"));
        let left_value = Term::Constant(base_reasoner.encode_term("L1"));
        let right_value = Term::Constant(base_reasoner.encode_term("R1"));
        let yes_value = Term::Constant(base_reasoner.encode_term("yes"));
        base_reasoner.add_rule(Rule {
            premise: vec![
                (sample.clone(), left_pred, left_value),
                (sample.clone(), right_pred, right_value),
            ],
            negative_premise: vec![],
            builtins: Vec::new(),
            filters: Vec::<Condition>::new(),
            conclusion: vec![(sample, ok_pred, yes_value)],
        });

        let query = "SELECT ?sample ?lx0 ?lx1 ?rx0 ?rx1 ?label WHERE { ?sample <http://example.org/lx0> ?lx0 . ?sample <http://example.org/lx1> ?lx1 . ?sample <http://example.org/rx0> ?rx0 . ?sample <http://example.org/rx1> ?rx1 . ?sample <http://example.org/label> ?label . }";
        let clause = make_clause(
            query,
            vec![
                OwnedNeuralCallSpec {
                    feature_vars: vec!["?lx0".to_string(), "?lx1".to_string()],
                    group_type: OwnedNeuralGroupType::Exclusive {
                        choices: vec![
                            OwnedNeuralChoice {
                                triple_template: (
                                    "?sample".to_string(),
                                    "http://example.org/left".to_string(),
                                    "L0".to_string(),
                                ),
                                prob_var: "?p0".to_string(),
                            },
                            OwnedNeuralChoice {
                                triple_template: (
                                    "?sample".to_string(),
                                    "http://example.org/left".to_string(),
                                    "L1".to_string(),
                                ),
                                prob_var: "?p1".to_string(),
                            },
                        ],
                    },
                },
                OwnedNeuralCallSpec {
                    feature_vars: vec!["?rx0".to_string(), "?rx1".to_string()],
                    group_type: OwnedNeuralGroupType::Exclusive {
                        choices: vec![
                            OwnedNeuralChoice {
                                triple_template: (
                                    "?sample".to_string(),
                                    "http://example.org/right".to_string(),
                                    "R0".to_string(),
                                ),
                                prob_var: "?p0".to_string(),
                            },
                            OwnedNeuralChoice {
                                triple_template: (
                                    "?sample".to_string(),
                                    "http://example.org/right".to_string(),
                                    "R1".to_string(),
                                ),
                                prob_var: "?p1".to_string(),
                            },
                        ],
                    },
                },
            ],
            ("?sample", "http://example.org/ok", "?label"),
            "?label",
        );

        let model = execute_ml_training_owned(&clause, &base_reasoner, &mut db).unwrap();
        let rows = query_training_rows(&mut db, query).unwrap();
        let row = &rows[0];
        let (_tracked_left, left_probs) = model
            .forward_with_grads(&[build_feature_vec(row, &["?lx0", "?lx1"]).unwrap()])
            .unwrap();
        let (_tracked_right, right_probs) = model
            .forward_with_grads(&[build_feature_vec(row, &["?rx0", "?rx1"]).unwrap()])
            .unwrap();
        assert!(
            left_probs[0][1] > 0.8,
            "left call did not receive useful gradient"
        );
        assert!(
            right_probs[0][1] > 0.8,
            "right call did not receive useful gradient"
        );
    }

    #[test]
    fn loss_gradients_match_their_declared_objectives() {
        let row = |label: &str| HashMap::from([("label".to_string(), label.to_string())]);
        let cross_entropy = |p: f64| -p.ln();
        let binary = |y: f64, p: f64| -(y * p.ln() + (1.0 - y) * (-p).ln_1p());
        for p in [1e-300, 1e-20, 1e-15, 0.3, 0.5, 0.999, 1.0 - 1e-12] {
            let h = p * 1e-6;
            let numeric = (cross_entropy(p + h) - cross_entropy(p - h)) / (2.0 * h);
            for loss in [LossFn::CrossEntropy, LossFn::Nll] {
                let analytic = loss_gradient(loss, p, &row("A"), "?label").unwrap();
                assert!(
                    ((analytic - numeric) / numeric).abs() <= 1e-6,
                    "{p}: {analytic} vs {numeric}"
                );
            }
            if p > 0.9999 {
                continue;
            }
            for y in [0.0, 1.0] {
                let h = p.min(1.0 - p) * 1e-6;
                let numeric = (binary(y, p + h) - binary(y, p - h)) / (2.0 * h);
                let analytic = loss_gradient(
                    LossFn::BinaryCrossEntropy,
                    p,
                    &row(&y.to_string()),
                    "?label",
                )
                .unwrap();
                assert!(
                    ((analytic - numeric) / numeric).abs() <= 1e-6,
                    "{y} {p}: {analytic} vs {numeric}"
                );
            }
        }
        assert!(
            loss_gradient(LossFn::CrossEntropy, 0.0, &row("A"), "?label")
                .unwrap()
                .is_finite()
        );
        assert!(
            loss_gradient(LossFn::BinaryCrossEntropy, 1.0, &row("0"), "?label")
                .unwrap()
                .is_finite()
        );
    }

    #[test]
    fn mean_loss_counts_zero_gradient_examples_in_the_batch() {
        let choice = |label: &str| OwnedNeuralChoice {
            triple_template: (
                "?sample".to_string(),
                "http://example.org/pred".to_string(),
                label.to_string(),
            ),
            prob_var: format!("?p{}", label),
        };
        let train = |samples: &[(&str, &str)]| {
            let mut db = ml_local::database();
            for (sample, label) in samples {
                db.add_triple_parts(sample, "http://example.org/x", "1");
                db.add_triple_parts(sample, "http://example.org/gold", label);
            }
            let query = "SELECT ?sample ?x ?label WHERE { ?sample <http://example.org/x> ?x . ?sample <http://example.org/gold> ?label . }";
            let mut clause = make_clause(
                query,
                vec![OwnedNeuralCallSpec {
                    feature_vars: vec!["?x".to_string()],
                    group_type: OwnedNeuralGroupType::Exclusive {
                        choices: vec![choice("A"), choice("B")],
                    },
                }],
                ("?sample", "http://example.org/pred", "?label"),
                "?label",
            );
            clause.optimizer = OptimizerKind::Sgd;
            clause.epochs = 1;
            clause.batch_size = 2;
            let initial =
                MlpNeuralPredicate::new_seeded(1, &[], OutputType::Categorical(2), 11).unwrap();
            let (trained, _) =
                execute_supervised_training(&clause, &[], &mut db, Some(11)).unwrap();
            let weights = |model: &MlpNeuralPredicate| -> Vec<f64> {
                let saved: serde_json::Value =
                    serde_json::from_slice(&model.to_bytes().unwrap()).unwrap();
                saved["layers"][0]["weights"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .flat_map(|row| row.as_array().unwrap().iter().map(|v| v.as_f64().unwrap()))
                    .chain(
                        saved["layers"][0]["bias"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|v| v.as_f64().unwrap()),
                    )
                    .collect()
            };
            weights(&trained)
                .iter()
                .zip(weights(&initial))
                .map(|(after, before)| after - before)
                .collect::<Vec<f64>>()
        };
        let alone = train(&[("s0", "A")]);
        let with_unreachable_target = train(&[("s0", "A"), ("s1", "Z")]);
        for (full, half) in alone.iter().zip(&with_unreachable_target) {
            assert!(full.abs() > 0.0);
            assert!((full - 2.0 * half).abs() <= 1e-12, "{full} vs {half}");
        }
    }

    #[test]
    fn timed_seeded_training_matches_seeded_training_and_accounts_phases() {
        let mut db = ml_local::database();
        for (sample, x, label) in [("t0", "0", "A"), ("t1", "1", "B"), ("t2", "0", "A")] {
            db.add_triple_parts(sample, "http://example.org/x", x);
            db.add_triple_parts(sample, "http://example.org/gold", label);
        }
        let query = "SELECT ?sample ?x ?label WHERE { ?sample <http://example.org/x> ?x . ?sample <http://example.org/gold> ?label . }";
        let choice = |label: &str| OwnedNeuralChoice {
            triple_template: (
                "?sample".to_string(),
                "http://example.org/pred".to_string(),
                label.to_string(),
            ),
            prob_var: format!("?p{}", label),
        };
        let mut clause = make_clause(
            query,
            vec![OwnedNeuralCallSpec {
                feature_vars: vec!["?x".to_string()],
                group_type: OwnedNeuralGroupType::Exclusive {
                    choices: vec![choice("A"), choice("B")],
                },
            }],
            ("?sample", "http://example.org/pred", "?label"),
            "?label",
        );
        clause.epochs = 2;
        let base_reasoner = build_ground_reasoner_from_db(&db, None);

        let seeded = execute_ml_training_owned_seeded(&clause, &base_reasoner, &mut db, 5).unwrap();
        let start = Instant::now();
        let (timed, timings) =
            execute_ml_training_owned_seeded_timed(&clause, &base_reasoner, &mut db, 5).unwrap();
        let total = start.elapsed();

        assert_eq!(seeded.to_bytes().unwrap(), timed.to_bytes().unwrap());
        assert!(timings.data_fetch + timings.learning <= total);
    }
}
