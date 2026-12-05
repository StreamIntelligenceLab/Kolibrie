/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! SPARQL 1.2 RL: parsing, analysing and evaluating rule sets over Kolibrie's N3 engine

pub mod analyze;
mod chains;
mod engine;
mod expr;
pub mod iso;
pub mod output;
mod proof;
mod vars;
pub mod wellformed;
pub mod windows;

use shared::expr::value;

pub use crate::parser::srl::{parse_ruleset, parse_ruleset_with_windows, parse_turtle};
pub use crate::syntax::srl::RuleSet;
pub use analyze::Stratification;
pub use engine::dred::SrlDredReasoner;
pub use engine::SrlReasoner;
