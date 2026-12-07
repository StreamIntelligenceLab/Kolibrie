/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! A result graph as N-Triples, which is also Turtle

use super::term::ResultTerm;
use super::TermTriple;

pub(super) fn ntriples(triples: &[TermTriple]) -> String {
    let mut out = String::new();
    for triple in triples {
        for spelling in triple.terms() {
            out.push_str(&ResultTerm::parse(spelling).to_ntriples());
            out.push(' ');
        }
        out.push_str(".\n");
    }
    out
}
