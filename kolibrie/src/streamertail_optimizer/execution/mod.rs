/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! Running a chosen physical plan

pub mod engine;
pub mod exec_stats;
mod expressions;
mod join_table;
mod modifiers;
pub(crate) mod parallel;
mod paths;

pub use engine::{DatasetView, ExecutionContext, ExecutionEngine};
