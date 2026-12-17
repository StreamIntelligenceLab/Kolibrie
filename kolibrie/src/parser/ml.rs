/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! ML declarations: `MODEL`, `NEURAL RELATION`, `TRAIN` and `ML.PREDICT`

use super::bodies::{kolibrie_triples_statement, kolibrie_where_clause};
use super::lexer::sparql_variable;
use super::terms::kolibrie_predicate;
use nom::bytes::complete::{tag, take_until};
use nom::character::complete::char;
use nom::character::complete::{multispace0, multispace1};
use nom::combinator::opt;
use nom::sequence::preceded;
use nom::{IResult, Parser};
use shared::query::*;

pub(super) fn parse_balanced(input: &str) -> IResult<&str, &str> {
    let mut depth = 1;
    for (i, c) in input.char_indices() {
        match c {
            '{' => depth += 1,
            '}' => {
                depth -= 1;
                if depth == 0 {
                    return Ok((&input[i + 1..], &input[..i]));
                }
            }
            _ => {}
        }
    }
    Err(nom::Err::Error(nom::error::Error::new(
        input,
        nom::error::ErrorKind::Tag,
    )))
}

pub(super) fn split_top_level(input: &str, delimiter: char) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut start = 0usize;
    let mut brace_depth = 0i32;
    let mut paren_depth = 0i32;
    let mut in_string = false;
    let mut escaped = false;

    for (idx, ch) in input.char_indices() {
        if in_string {
            if escaped {
                escaped = false;
                continue;
            }
            match ch {
                '\\' => escaped = true,
                '"' => in_string = false,
                _ => {}
            }
            continue;
        }

        match ch {
            '"' => in_string = true,
            '{' => brace_depth += 1,
            '}' => brace_depth -= 1,
            '(' => paren_depth += 1,
            ')' => paren_depth -= 1,
            _ if ch == delimiter && brace_depth == 0 && paren_depth == 0 => {
                parts.push(input[start..idx].trim());
                start = idx + ch.len_utf8();
            }
            _ => {}
        }
    }

    let tail = input[start..].trim();
    if !tail.is_empty() {
        parts.push(tail);
    }
    parts
}

pub(super) fn extract_wrapped_block<'a>(
    input: &'a str,
    open: char,
    close: char,
) -> Option<(&'a str, &'a str)> {
    let trimmed = input.trim();
    if !trimmed.starts_with(open) {
        return None;
    }

    let mut depth = 0i32;
    let mut in_string = false;
    let mut escaped = false;
    for (idx, ch) in trimmed.char_indices() {
        if in_string {
            if escaped {
                escaped = false;
                continue;
            }
            match ch {
                '\\' => escaped = true,
                '"' => in_string = false,
                _ => {}
            }
            continue;
        }

        match ch {
            '"' => in_string = true,
            _ if ch == open => depth += 1,
            _ if ch == close => {
                depth -= 1;
                if depth == 0 {
                    return Some((&trimmed[idx + 1..], &trimmed[1..idx]));
                }
            }
            _ => {}
        }
    }
    None
}

pub(super) fn parse_quoted_value(input: &str) -> Option<&str> {
    let trimmed = input.trim();
    let rest = trimmed.strip_prefix('"')?;
    let end = rest.find('"')?;
    Some(&rest[..end])
}

pub(super) fn parse_loss_fn(value: &str) -> Option<LossFn> {
    match value.trim().to_ascii_lowercase().as_str() {
        "cross_entropy" => Some(LossFn::CrossEntropy),
        "nll" => Some(LossFn::Nll),
        "mse" => Some(LossFn::Mse),
        "binary_cross_entropy" | "bce" => Some(LossFn::BinaryCrossEntropy),
        _ => None,
    }
}

pub(super) fn parse_optimizer_kind(value: &str) -> Option<OptimizerKind> {
    match value.trim().to_ascii_lowercase().as_str() {
        "adam" => Some(OptimizerKind::Adam),
        "sgd" => Some(OptimizerKind::Sgd),
        _ => None,
    }
}

pub(super) fn into_owned_triple(triple: (&str, &str, &str)) -> (String, String, String) {
    (
        triple.0.to_string(),
        triple.1.to_string(),
        triple.2.to_string(),
    )
}

pub(super) fn parse_graph_pattern_block_owned(
    input: &str,
) -> Result<Vec<(String, String, String)>, String> {
    let wrapped = format!("WHERE {{ {} }}", input.trim());
    let (_, WhereClause { patterns, .. }) = kolibrie_where_clause(&wrapped)
        .map_err(|err| format!("invalid graph-pattern block: {err:?}"))?;
    Ok(patterns.into_iter().map(into_owned_triple).collect())
}

pub(super) fn parse_usize_list(input: &str) -> Result<Vec<usize>, String> {
    split_top_level(input, ',')
        .into_iter()
        .filter(|part| !part.trim().is_empty())
        .map(|part| {
            part.trim()
                .parse::<usize>()
                .map_err(|_| format!("invalid usize value `{}`", part.trim()))
        })
        .collect()
}

pub(super) fn parse_output_values(input: &str) -> Vec<String> {
    split_top_level(input, ',')
        .into_iter()
        .filter_map(|part| {
            let trimmed = part.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(
                    parse_quoted_value(trimmed)
                        .unwrap_or(trimmed)
                        .trim()
                        .to_string(),
                )
            }
        })
        .collect()
}

pub(super) fn infer_anchor_var(patterns: &[(String, String, String)]) -> Result<String, String> {
    if let Some(subject_var) = patterns.iter().find_map(|(s, _, _)| {
        if s.starts_with(['?', '$']) {
            Some(s.clone())
        } else {
            None
        }
    }) {
        return Ok(subject_var);
    }

    for (s, p, o) in patterns {
        for term in [s, p, o] {
            if term.starts_with(['?', '$']) {
                return Ok(term.clone());
            }
        }
    }

    Err("NEURAL RELATION INPUT must contain at least one anchor variable".to_string())
}

/// A `MODEL` declaration: name, architecture and output interpretation
pub(crate) fn parse_model_decl(input: &str) -> IResult<&str, ModelDecl> {
    let (input, _) = multispace0.parse(input)?;
    let (input, _) = tag("MODEL").parse(input)?;
    let (input, _) = multispace1.parse(input)?;
    let (input, _) = char('"').parse(input)?;
    let (input, model_name) = take_until("\"").parse(input)?;
    let (input, _) = char('"').parse(input)?;
    let (input, _) = multispace0.parse(input)?;
    let (input, body) = preceded(char('{'), parse_balanced).parse(input)?;

    let body = body.trim();
    let arch_tail = body
        .strip_prefix("ARCH")
        .map(str::trim)
        .ok_or_else(|| nom::Err::Error(nom::error::Error::new(body, nom::error::ErrorKind::Tag)))?;
    let arch_tail = arch_tail
        .strip_prefix("MLP")
        .map(str::trim)
        .ok_or_else(|| nom::Err::Error(nom::error::Error::new(body, nom::error::ErrorKind::Tag)))?;
    let (after_arch, arch_body) = extract_wrapped_block(arch_tail, '{', '}')
        .ok_or_else(|| nom::Err::Error(nom::error::Error::new(body, nom::error::ErrorKind::Tag)))?;
    let hidden_body = arch_body
        .trim()
        .strip_prefix("HIDDEN")
        .map(str::trim)
        .and_then(|rest| extract_wrapped_block(rest, '[', ']').map(|(_, hidden)| hidden))
        .ok_or_else(|| nom::Err::Error(nom::error::Error::new(body, nom::error::ErrorKind::Tag)))?;
    let hidden_layers = parse_usize_list(hidden_body).map_err(|_| {
        nom::Err::Error(nom::error::Error::new(
            hidden_body,
            nom::error::ErrorKind::Tag,
        ))
    })?;

    let output_tail = after_arch
        .trim()
        .strip_prefix("OUTPUT")
        .map(str::trim)
        .ok_or_else(|| nom::Err::Error(nom::error::Error::new(body, nom::error::ErrorKind::Tag)))?;
    let output_kind = if let Some(rest) = output_tail.strip_prefix("EXCLUSIVE") {
        let (_, labels_body) = extract_wrapped_block(rest.trim(), '{', '}').ok_or_else(|| {
            nom::Err::Error(nom::error::Error::new(body, nom::error::ErrorKind::Tag))
        })?;
        NeuralOutputKind::Exclusive {
            labels: parse_output_values(labels_body),
        }
    } else if let Some(rest) = output_tail.strip_prefix("BINARY") {
        let (_, labels_body) = extract_wrapped_block(rest.trim(), '{', '}').ok_or_else(|| {
            nom::Err::Error(nom::error::Error::new(body, nom::error::ErrorKind::Tag))
        })?;
        let mut values = parse_output_values(labels_body);
        let positive_literal = values.drain(..).next().ok_or_else(|| {
            nom::Err::Error(nom::error::Error::new(body, nom::error::ErrorKind::Tag))
        })?;
        NeuralOutputKind::Binary { positive_literal }
    } else {
        return Err(nom::Err::Error(nom::error::Error::new(
            body,
            nom::error::ErrorKind::Tag,
        )));
    };

    Ok((
        input,
        ModelDecl {
            name: model_name.to_string(),
            arch: ModelArch::Mlp { hidden_layers },
            output_kind,
        },
    ))
}

/// A declaration that a predicate's facts come from a model
pub(crate) fn parse_neural_relation_decl(input: &str) -> IResult<&str, NeuralRelationDecl> {
    let (input, _) = multispace0.parse(input)?;
    let (input, _) = tag("NEURAL").parse(input)?;
    let (input, _) = multispace1.parse(input)?;
    let (input, _) = tag("RELATION").parse(input)?;
    let (input, _) = multispace1.parse(input)?;
    let (input, predicate_name) = kolibrie_predicate(input)?;
    let (input, _) = multispace1.parse(input)?;
    let (input, _) = tag("USING").parse(input)?;
    let (input, _) = multispace1.parse(input)?;
    let (input, _) = tag("MODEL").parse(input)?;
    let (input, _) = multispace1.parse(input)?;
    let (input, _) = char('"').parse(input)?;
    let (input, model_name) = take_until("\"").parse(input)?;
    let (input, _) = char('"').parse(input)?;
    let (input, _) = multispace0.parse(input)?;
    let (input, body) = preceded(char('{'), parse_balanced).parse(input)?;

    let trimmed = body.trim();
    let input_tail = trimmed
        .strip_prefix("INPUT")
        .map(str::trim)
        .ok_or_else(|| nom::Err::Error(nom::error::Error::new(body, nom::error::ErrorKind::Tag)))?;
    let (after_input, input_block) = extract_wrapped_block(input_tail, '{', '}')
        .ok_or_else(|| nom::Err::Error(nom::error::Error::new(body, nom::error::ErrorKind::Tag)))?;
    let input_patterns = parse_graph_pattern_block_owned(input_block)
        .map_err(|_| nom::Err::Error(nom::error::Error::new(body, nom::error::ErrorKind::Tag)))?;
    let features_tail = after_input
        .trim()
        .strip_prefix("FEATURES")
        .map(str::trim)
        .ok_or_else(|| nom::Err::Error(nom::error::Error::new(body, nom::error::ErrorKind::Tag)))?;
    let (_, features_block) = extract_wrapped_block(features_tail, '{', '}')
        .ok_or_else(|| nom::Err::Error(nom::error::Error::new(body, nom::error::ErrorKind::Tag)))?;
    let feature_vars = split_top_level(features_block, ',')
        .into_iter()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToString::to_string)
        .collect::<Vec<_>>();

    let anchor_var = infer_anchor_var(&input_patterns)
        .map_err(|_| nom::Err::Error(nom::error::Error::new(body, nom::error::ErrorKind::Tag)))?;

    Ok((
        input,
        NeuralRelationDecl {
            predicate: predicate_name.to_string(),
            model_name: model_name.to_string(),
            input_patterns,
            feature_vars,
            anchor_var,
        },
    ))
}

pub(super) fn parse_top_level_neural_decls(
    mut input: &str,
) -> IResult<
    &str,
    (
        Vec<ModelDecl>,
        Vec<NeuralRelationDecl>,
        Vec<TrainNeuralRelationDecl>,
    ),
> {
    let mut model_decls = Vec::new();
    let mut neural_relation_decls = Vec::new();
    let mut train_neural_relation_decls = Vec::new();

    loop {
        let (after_ws, _) = multispace0.parse(input)?;
        input = after_ws;
        if input.starts_with("MODEL") {
            let (new_input, decl) = parse_model_decl(input)?;
            model_decls.push(decl);
            input = new_input;
        } else if input.starts_with("NEURAL RELATION") {
            let (new_input, decl) = parse_neural_relation_decl(input)?;
            neural_relation_decls.push(decl);
            input = new_input;
        } else if input.starts_with("TRAIN NEURAL RELATION") {
            let (new_input, decl) = parse_train_neural_relation_decl(input)?;
            train_neural_relation_decls.push(decl);
            input = new_input;
        } else {
            break;
        }
    }

    Ok((
        input,
        (
            model_decls,
            neural_relation_decls,
            train_neural_relation_decls,
        ),
    ))
}

/// A `TRAIN` declaration: data source, loss, optimiser and hyperparameters
pub(crate) fn parse_train_neural_relation_decl(
    input: &str,
) -> IResult<&str, TrainNeuralRelationDecl> {
    let (input, _) = multispace0.parse(input)?;
    let (input, _) = tag("TRAIN").parse(input)?;
    let (input, _) = multispace1.parse(input)?;
    let (input, _) = tag("NEURAL").parse(input)?;
    let (input, _) = multispace1.parse(input)?;
    let (input, _) = tag("RELATION").parse(input)?;
    let (input, _) = multispace1.parse(input)?;
    let (input, predicate_name) = kolibrie_predicate(input)?;
    let (input, _) = multispace0.parse(input)?;
    let (input, body) = preceded(char('{'), parse_balanced).parse(input)?;

    let trimmed = body.trim();
    let (rest, data_source) = if let Some(data_tail) = trimmed.strip_prefix("DATA") {
        let (after_data, data_body) = extract_wrapped_block(data_tail.trim(), '{', '}')
            .ok_or_else(|| {
                nom::Err::Error(nom::error::Error::new(body, nom::error::ErrorKind::Tag))
            })?;
        let parsed = parse_graph_pattern_block_owned(data_body).map_err(|_| {
            nom::Err::Error(nom::error::Error::new(body, nom::error::ErrorKind::Tag))
        })?;
        (after_data.trim(), TrainingDataSource::GraphPattern(parsed))
    } else if let Some(query_tail) = trimmed.strip_prefix("QUERY") {
        let (after_query, query_body) = extract_wrapped_block(query_tail.trim(), '{', '}')
            .ok_or_else(|| {
                nom::Err::Error(nom::error::Error::new(body, nom::error::ErrorKind::Tag))
            })?;
        (
            after_query.trim(),
            TrainingDataSource::Query(query_body.trim().to_string()),
        )
    } else {
        return Err(nom::Err::Error(nom::error::Error::new(
            body,
            nom::error::ErrorKind::Tag,
        )));
    };

    let mut label_var = None;
    let mut target_triple = None;
    let mut loss = None;
    let mut optimizer = None;
    let mut learning_rate = None;
    let mut epochs = None;
    let mut batch_size = None;
    let mut save_path = None;

    for line in rest.lines().map(str::trim).filter(|line| !line.is_empty()) {
        if let Some(value) = line.strip_prefix("LABEL") {
            label_var = Some(value.trim().to_string());
        } else if let Some(value) = line.strip_prefix("TARGET") {
            let (_, block) = extract_wrapped_block(value.trim(), '{', '}').ok_or_else(|| {
                nom::Err::Error(nom::error::Error::new(body, nom::error::ErrorKind::Tag))
            })?;
            let triple = parse_single_triple_template(block.trim()).map_err(|_| {
                nom::Err::Error(nom::error::Error::new(body, nom::error::ErrorKind::Tag))
            })?;
            target_triple = Some(into_owned_triple(triple));
        } else if let Some(value) = line.strip_prefix("LOSS") {
            loss = parse_loss_fn(value.trim());
        } else if let Some(value) = line.strip_prefix("OPTIMIZER") {
            optimizer = parse_optimizer_kind(value.trim());
        } else if let Some(value) = line.strip_prefix("LEARNING_RATE") {
            learning_rate = value.trim().parse::<f64>().ok();
        } else if let Some(value) = line.strip_prefix("EPOCHS") {
            epochs = value.trim().parse::<usize>().ok();
        } else if let Some(value) = line.strip_prefix("BATCH_SIZE") {
            batch_size = value.trim().parse::<usize>().ok();
        } else if let Some(value) = line.strip_prefix("SAVE_TO") {
            save_path = parse_quoted_value(value.trim()).map(str::to_string);
        }
    }

    // Without LABEL, the observed value is the TARGET's object, which must then be a variable
    let label_var = match (label_var, &target_triple) {
        (Some(label), _) => Some(label),
        (None, Some((_, _, object))) if object.starts_with('?') => Some(object.clone()),
        (None, _) => None,
    };

    Ok((
        input,
        TrainNeuralRelationDecl {
            predicate: predicate_name.to_string(),
            data_source,
            label_var: label_var.ok_or_else(|| {
                nom::Err::Error(nom::error::Error::new(body, nom::error::ErrorKind::Tag))
            })?,
            target_triple: target_triple.ok_or_else(|| {
                nom::Err::Error(nom::error::Error::new(body, nom::error::ErrorKind::Tag))
            })?,
            loss: loss.ok_or_else(|| {
                nom::Err::Error(nom::error::Error::new(body, nom::error::ErrorKind::Tag))
            })?,
            optimizer: optimizer.ok_or_else(|| {
                nom::Err::Error(nom::error::Error::new(body, nom::error::ErrorKind::Tag))
            })?,
            learning_rate: learning_rate.ok_or_else(|| {
                nom::Err::Error(nom::error::Error::new(body, nom::error::ErrorKind::Tag))
            })?,
            epochs: epochs.ok_or_else(|| {
                nom::Err::Error(nom::error::Error::new(body, nom::error::ErrorKind::Tag))
            })?,
            batch_size: batch_size.ok_or_else(|| {
                nom::Err::Error(nom::error::Error::new(body, nom::error::ErrorKind::Tag))
            })?,
            save_path,
        },
    ))
}

pub(super) fn parse_single_triple_template(input: &str) -> Result<(&str, &str, &str), String> {
    let (_, triples) = kolibrie_triples_statement(input)
        .map_err(|err| format!("invalid triple template: {err:?}"))?;
    if triples.len() != 1 {
        return Err("triple templates must contain exactly one triple".to_string());
    }
    Ok(triples[0])
}

/// An `ML.PREDICT` clause, keeping the input query both as text and parsed
pub(crate) fn parse_ml_predict(input: &str) -> IResult<&str, MLPredictClause<'_>> {
    let (input, _) = multispace0.parse(input)?;
    let (input, _) = tag("ML.PREDICT").parse(input)?;
    let (input, _) = multispace0.parse(input)?;
    let (input, _) = char('(').parse(input)?;
    let (input, _) = multispace0.parse(input)?;
    let (input, _) = tag("MODEL").parse(input)?;
    let (input, _) = multispace1.parse(input)?;
    let (input, _) = char('"').parse(input)?;
    let (input, model) = take_until("\"").parse(input)?;
    let (input, _) = char('"').parse(input)?;
    let (input, _) = multispace0.parse(input)?;
    let (input, _) = char(',').parse(input)?;
    let (input, _) = multispace0.parse(input)?;
    let (input, _) = tag("INPUT").parse(input)?;
    let (input, _) = multispace0.parse(input)?;
    let (input, input_query) = preceded(char('{'), parse_balanced).parse(input)?;

    let mut select_vars = Vec::new();
    let mut where_patterns = Vec::new();
    let mut filter_conditions = Vec::new();

    if let Some(select_idx) = input_query.find("SELECT") {
        if let Some(where_idx) = input_query.find("WHERE") {
            let select_clause = &input_query[select_idx + 6..where_idx].trim();
            let vars: Vec<&str> = select_clause.split_whitespace().collect();
            for var in vars {
                if var.starts_with(['?', '$']) {
                    select_vars.push((var, "", None));
                }
            }

            let where_clause = &input_query[where_idx + 5..].trim();
            let (
                _rest,
                WhereClause {
                    patterns, filters, ..
                },
            ) = kolibrie_where_clause(where_clause)
                .unwrap_or_else(|_| (where_clause, WhereClause::default()));

            where_patterns = patterns;
            filter_conditions = filters;
        }
    }

    let (input, _) = multispace0.parse(input)?;
    let (input, _) = char(',').parse(input)?;
    let (input, _) = multispace0.parse(input)?;
    let (input, _) = tag("OUTPUT").parse(input)?;
    let (input, _) = multispace1.parse(input)?;
    let (input, output_var) = sparql_variable(input)?;
    let (input, distribution) = opt(preceded(multispace1, tag("DISTRIBUTION"))).parse(input)?;
    let (input, _) = multispace0.parse(input)?;
    let (input, _) = char(')').parse(input)?;

    Ok((
        input,
        MLPredictClause {
            model,
            input_raw: input_query,
            input_select: select_vars,
            input_where: where_patterns,
            input_filters: filter_conditions,
            output: output_var,
            distribution: distribution.is_some(),
        },
    ))
}
