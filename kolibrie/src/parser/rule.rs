/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! `RULE` blocks and their `PROB(...)` annotations

use super::bodies::{kolibrie_construct_template, kolibrie_where_clause};
use super::lexer::identifier;
use super::ml::parse_ml_predict;
use super::rsp::{parse_from_named_window_nom, parse_stream_type_nom};
use super::terms::kolibrie_predicate;
use nom::branch::alt;
use nom::bytes::complete::{tag, take_while1};
use nom::character::complete::char;
use nom::character::complete::{multispace0, space0, space1};
use nom::combinator::opt;
use nom::multi::many0;
use nom::sequence::{delimited, preceded, terminated};
use nom::{IResult, Parser};
use shared::hybrid::{HybridConfig, ThresholdPolicyKind};
use shared::query::*;
use std::collections::HashMap;
use std::time::Duration;

/// One `RULE` block together with the prefix map its prologue declared
pub(crate) fn parse_standalone_rule_nom<'a>(
    input: &'a str,
) -> IResult<&'a str, (CombinedRule<'a>, HashMap<String, String>)> {
    let (input, prefix_list) = many0(|i| {
        let (i, _) = multispace0.parse(i)?;
        let (i, _) = tag("PREFIX").parse(i)?;
        let (i, _) = space1.parse(i)?;
        let (i, p) = identifier(i)?;
        let (i, _) = char(':').parse(i)?;
        let (i, _) = space0.parse(i)?;
        let (i, uri) = delimited(char('<'), take_while1(|c| c != '>'), char('>')).parse(i)?;
        Ok((i, (p, uri)))
    })
    .parse(input)?;

    let mut prefixes = HashMap::new();
    for (p, uri) in prefix_list {
        prefixes.insert(p.to_string(), uri.to_string());
    }

    let (input, _) = multispace0.parse(input)?;

    let (input, rule) = parse_rule(input)?;

    Ok((input, (rule, prefixes)))
}

/// A rule's name, as written after `RULE`
pub(crate) fn parse_rule_head(input: &str) -> IResult<&str, RuleHead<'_>> {
    let (input, pred) = kolibrie_predicate(input)?;
    Ok((input, RuleHead { predicate: pred }))
}

/// Parse a PROB(...) annotation for provenance rules
pub(super) fn take_prob_body(input: &str) -> IResult<&str, &str> {
    let mut depth = 0usize;
    for (index, character) in input.char_indices() {
        match character {
            '(' => depth = depth.saturating_add(1),
            ')' if depth == 0 => return Ok((&input[index + 1..], &input[..index])),
            ')' => depth -= 1,
            _ => {}
        }
    }
    Err(nom::Err::Failure(nom::error::Error::new(
        input,
        nom::error::ErrorKind::TakeUntil,
    )))
}

pub(super) fn split_top_level_commas(input: &str) -> Result<Vec<&str>, ()> {
    let mut depth = 0usize;
    let mut start = 0usize;
    let mut values = Vec::new();
    for (index, character) in input.char_indices() {
        match character {
            '(' => depth = depth.saturating_add(1),
            ')' if depth == 0 => return Err(()),
            ')' => depth -= 1,
            ',' if depth == 0 => {
                let value = input[start..index].trim();
                if value.is_empty() {
                    return Err(());
                }
                values.push(value);
                start = index + 1;
            }
            _ => {}
        }
    }
    if depth != 0 {
        return Err(());
    }
    let tail = input[start..].trim();
    if !tail.is_empty() {
        values.push(tail);
    } else if !input.trim().is_empty() {
        return Err(());
    }
    Ok(values)
}

pub(super) fn parse_hybrid_threshold(value: &str) -> Result<(f64, ThresholdPolicyKind), ()> {
    if let Ok(threshold) = value.parse::<f64>() {
        if threshold.is_finite() && (0.0..=1.0).contains(&threshold) {
            return Ok((threshold, ThresholdPolicyKind::Explicit));
        }
        return Err(());
    }
    let Some(costs) = value
        .strip_prefix("auto:cost(")
        .and_then(|value| value.strip_suffix(')'))
    else {
        return Err(());
    };
    let mut fp = None;
    let mut fn_cost = None;
    for pair in split_top_level_commas(costs)? {
        let (key, raw) = pair.split_once('=').ok_or(())?;
        let parsed = raw.trim().parse::<f64>().map_err(|_| ())?;
        if !parsed.is_finite() || parsed < 0.0 {
            return Err(());
        }
        match key.trim() {
            "fp" if fp.replace(parsed).is_none() => {}
            "fn" if fn_cost.replace(parsed).is_none() => {}
            _ => return Err(()),
        }
    }
    let (fp, fn_cost) = (fp.ok_or(())?, fn_cost.ok_or(())?);
    let total = fp + fn_cost;
    if !total.is_finite() || total <= 0.0 {
        return Err(());
    }
    Ok((fp / total, ThresholdPolicyKind::CostRatio))
}

pub(super) fn parse_prob_annotation(input: &str) -> IResult<&str, ProbAnnotation<'_>> {
    let (input, _) = tag("PROB").parse(input)?;
    let (input, _) = multispace0.parse(input)?;
    let (input, _) = char('(').parse(input)?;
    let (input, _) = multispace0.parse(input)?;

    let mut combination: &str = "independent";
    let mut threshold: Option<f64> = None;
    let mut threshold_policy = ThresholdPolicyKind::Explicit;
    let mut confidence: Option<f64> = None;
    let mut raw_values: HashMap<&str, &str> = HashMap::new();
    let mut unknown_keys = Vec::new();
    let mut duplicate_key = false;

    let (input, kv_str) = take_prob_body(input)?;

    let pairs = split_top_level_commas(kv_str).map_err(|_| {
        nom::Err::Failure(nom::error::Error::new(
            kv_str,
            nom::error::ErrorKind::Verify,
        ))
    })?;
    for pair in pairs {
        let Some((key, value)) = pair.split_once('=') else {
            return Err(nom::Err::Failure(nom::error::Error::new(
                pair,
                nom::error::ErrorKind::Verify,
            )));
        };
        let key = key.trim();
        let value = value.trim();
        if key.is_empty() || value.is_empty() || raw_values.insert(key, value).is_some() {
            duplicate_key = true;
        }
        match key {
            "combination" | "provenance" => combination = value,
            "threshold" => {}
            "confidence" => confidence = value.parse::<f64>().ok(),
            "band_epsilon" | "marginal_floor" | "k_initial" | "k_max" | "k_growth"
            | "topk_budget_ms" | "sdd_budget_ms" | "node_budget" => {}
            _ => unknown_keys.push(key),
        }
    }

    if let Some(value) = raw_values.get("threshold") {
        if combination == "hybrid" {
            let parsed = parse_hybrid_threshold(value).map_err(|_| {
                nom::Err::Failure(nom::error::Error::new(
                    *value,
                    nom::error::ErrorKind::Verify,
                ))
            })?;
            threshold = Some(parsed.0);
            threshold_policy = parsed.1;
        } else {
            let parsed = value.parse::<f64>().map_err(|_| {
                nom::Err::Failure(nom::error::Error::new(
                    *value,
                    nom::error::ErrorKind::Verify,
                ))
            })?;
            if !parsed.is_finite() {
                return Err(nom::Err::Failure(nom::error::Error::new(
                    *value,
                    nom::error::ErrorKind::Verify,
                )));
            }
            threshold = Some(parsed);
        }
    }

    let hybrid_config = if combination == "hybrid" {
        let allowed = [
            "combination",
            "provenance",
            "threshold",
            "band_epsilon",
            "marginal_floor",
            "k_initial",
            "k_max",
            "k_growth",
            "topk_budget_ms",
            "sdd_budget_ms",
            "node_budget",
        ];
        let has_disallowed =
            !unknown_keys.is_empty() || raw_values.keys().any(|key| !allowed.contains(key));
        if duplicate_key || has_disallowed || confidence.is_some() {
            return Err(nom::Err::Failure(nom::error::Error::new(
                kv_str,
                nom::error::ErrorKind::Verify,
            )));
        }
        let Some(threshold) = threshold else {
            return Err(nom::Err::Failure(nom::error::Error::new(
                kv_str,
                nom::error::ErrorKind::Verify,
            )));
        };
        let mut config = HybridConfig {
            threshold,
            threshold_policy,
            ..HybridConfig::default()
        };
        macro_rules! parse_override {
            ($key:literal, $target:expr, $ty:ty) => {
                if let Some(value) = raw_values.get($key) {
                    match value.parse::<$ty>() {
                        Ok(parsed) => $target = parsed,
                        Err(_) => {
                            return Err(nom::Err::Failure(nom::error::Error::new(
                                kv_str,
                                nom::error::ErrorKind::Verify,
                            )))
                        }
                    }
                }
            };
        }
        parse_override!("band_epsilon", config.band_epsilon, f64);
        parse_override!("marginal_floor", config.marginal_gain_floor, f64);
        parse_override!("k_initial", config.k_initial, usize);
        parse_override!("k_max", config.k_max, usize);
        parse_override!("k_growth", config.k_growth, usize);
        parse_override!("node_budget", config.sdd_node_budget, usize);
        if let Some(value) = raw_values.get("topk_budget_ms") {
            let Ok(ms) = value.parse::<u64>() else {
                return Err(nom::Err::Failure(nom::error::Error::new(
                    kv_str,
                    nom::error::ErrorKind::Verify,
                )));
            };
            config.topk_budget = Duration::from_millis(ms);
        }
        if let Some(value) = raw_values.get("sdd_budget_ms") {
            let Ok(ms) = value.parse::<u64>() else {
                return Err(nom::Err::Failure(nom::error::Error::new(
                    kv_str,
                    nom::error::ErrorKind::Verify,
                )));
            };
            config.sdd_budget = Duration::from_millis(ms);
        }
        if config.validate().is_err() {
            return Err(nom::Err::Failure(nom::error::Error::new(
                kv_str,
                nom::error::ErrorKind::Verify,
            )));
        }
        Some(config)
    } else {
        None
    };

    Ok((
        input,
        ProbAnnotation {
            combination,
            threshold,
            confidence,
            hybrid_config,
        },
    ))
}

/// Parse a complete rule: RULE :Name :- CONSTRUCT { ...
pub(crate) fn parse_rule(input: &str) -> IResult<&str, CombinedRule<'_>> {
    let (input, _) = tag("RULE").parse(input)?;
    let (input, _) = space1.parse(input)?;
    let (input, head) = parse_rule_head(input)?;
    let (input, _) = multispace0.parse(input)?;

    let (input, prob_annotation) =
        opt(terminated(parse_prob_annotation, multispace0)).parse(input)?;

    let (input, _) = tag(":-").parse(input)?;
    let (input, _) = multispace0.parse(input)?;

    let lookahead_input = input;
    let (lookahead_input, _) = multispace0.parse(lookahead_input)?;

    let has_rsp_elements = matches!(
        alt((
            tag::<_, _, nom::error::Error<&str>>("RSTREAM"),
            tag::<_, _, nom::error::Error<&str>>("ISTREAM"),
            tag::<_, _, nom::error::Error<&str>>("DSTREAM"),
            tag::<_, _, nom::error::Error<&str>>("FROM")
        ))
        .parse(lookahead_input),
        Ok(_)
    );

    let (input, stream_type, window_clause) = if has_rsp_elements {
        let (input, stream_type) = opt(parse_stream_type_nom).parse(input)?;
        let (input, _) = multispace0.parse(input)?;
        let (input, window_clause) =
            many0(preceded(multispace0, parse_from_named_window_nom)).parse(input)?;
        let (input, _) = multispace0.parse(input)?;
        (input, stream_type, window_clause)
    } else {
        (input, None, vec![])
    };

    let (input, (conclusions, conclusion_window_blocks)) = kolibrie_construct_template(input)?;

    let (input, _) = multispace0.parse(input)?;

    let (
        input,
        WhereClause {
            patterns,
            filters,
            values: values_clause,
            binds,
            subqueries,
            window_blocks,
            negated_patterns: neg_patterns,
        },
    ) = kolibrie_where_clause(input)?;
    let body = (patterns, filters, values_clause, binds, subqueries);

    let (input, _) = opt(preceded(multispace0, char('.'))).parse(input)?;
    let (input, _) = multispace0.parse(input)?;

    let (input, ml_predict) = opt(parse_ml_predict).parse(input)?;

    Ok((
        input,
        CombinedRule {
            head,
            stream_type,
            window_clause,
            model_decls: Vec::new(),
            neural_relation_decls: Vec::new(),
            train_neural_relation_decls: Vec::new(),
            body,
            negated_body: neg_patterns,
            window_blocks,
            conclusion: conclusions,
            conclusion_window_blocks,
            ml_predict,
            prob_annotation,
        },
    ))
}
