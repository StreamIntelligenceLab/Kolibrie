/*
 * Copyright © 2026 Volodymyr Kadzhaia
 * Copyright © 2026 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! The build side of a hash join, `MINUS` or `EXISTS`: row positions by a hash of the values of
//! the shared variables
//!
//! A key is never allocated: it is a 64-bit hash of a row's shared values, and the rows of one
//! hash keep their input order. Two keys may share a hash, so a probe returns candidates, which
//! the caller checks by comparing the rows themselves, as it does anyway to merge them. A large
//! side is split by the top bits of the hash and each part built on its own thread.

use rayon::prelude::*;
use shared::terms::UNBOUND;
use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};

/// Rows below this are hashed and built on one thread
const PARALLEL_BUILD: usize = 32 * 1024;
/// Bits of the hash choosing the part of a table built in parallel
const PART_BITS: u32 = 6;

/// A hasher for keys that are hashes already
#[derive(Default, Clone, Copy)]
struct Prehashed(u64);

impl Hasher for Prehashed {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = (self.0 << 8) | u64::from(byte);
        }
    }

    fn write_u64(&mut self, value: u64) {
        self.0 = value;
    }
}

type Buckets = HashMap<u64, Vec<u32>, BuildHasherDefault<Prehashed>>;

/// The hash of a row's values in `columns`, or `None` if one is unbound
#[inline]
pub(super) fn key_hash(row: &[u32], columns: &[usize]) -> Option<u64> {
    let mut hash: u64 = 0x2545_f491_4f6c_dd1d;
    for &column in columns {
        let value = row[column];
        if value == UNBOUND {
            return None;
        }
        // splitmix64 over the running hash and the value
        let mut z = hash
            .wrapping_add(u64::from(value))
            .wrapping_add(0x9e37_79b9_7f4a_7c15);
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        hash = z ^ (z >> 31);
    }
    Some(hash)
}

/// Row positions of one side by the hash of their shared values
pub(super) struct JoinTable {
    parts: Vec<Buckets>,
    /// Positions of rows leaving a shared variable unbound, in order
    pub(super) unkeyed: Vec<u32>,
}

impl JoinTable {
    /// Indexes `rows` by their values in `columns`
    pub(super) fn build(rows: &[Vec<u32>], columns: &[usize]) -> Self {
        let hashes: Vec<Option<u64>> = if rows.len() >= PARALLEL_BUILD {
            rows.par_iter().map(|row| key_hash(row, columns)).collect()
        } else {
            rows.iter().map(|row| key_hash(row, columns)).collect()
        };
        let mut unkeyed = Vec::new();
        if rows.len() < PARALLEL_BUILD {
            let mut buckets = Buckets::with_capacity_and_hasher(rows.len(), Default::default());
            for (position, hash) in hashes.into_iter().enumerate() {
                match hash {
                    Some(hash) => buckets.entry(hash).or_default().push(position as u32),
                    None => unkeyed.push(position as u32),
                }
            }
            return Self {
                parts: vec![buckets],
                unkeyed,
            };
        }
        let mut scattered: Vec<Vec<(u64, u32)>> = vec![Vec::new(); 1 << PART_BITS];
        for (position, hash) in hashes.into_iter().enumerate() {
            match hash {
                Some(hash) => scattered[Self::part(hash)].push((hash, position as u32)),
                None => unkeyed.push(position as u32),
            }
        }
        let parts = scattered
            .into_par_iter()
            .map(|entries| {
                let mut buckets =
                    Buckets::with_capacity_and_hasher(entries.len(), Default::default());
                for (hash, position) in entries {
                    buckets.entry(hash).or_default().push(position);
                }
                buckets
            })
            .collect();
        Self { parts, unkeyed }
    }

    #[inline]
    fn part(hash: u64) -> usize {
        (hash >> (64 - PART_BITS)) as usize
    }

    /// Positions of the rows whose shared values hash to `hash`, in order
    #[inline]
    pub(super) fn probe(&self, hash: u64) -> &[u32] {
        let part = if self.parts.len() == 1 {
            &self.parts[0]
        } else {
            &self.parts[Self::part(hash)]
        };
        part.get(&hash).map(Vec::as_slice).unwrap_or(&[])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn probing_finds_each_row_by_its_shared_values_in_order() {
        for size in [10usize, PARALLEL_BUILD + 7] {
            let rows: Vec<Vec<u32>> = (0..size as u32)
                .map(|i| vec![i % 97, if i % 13 == 0 { UNBOUND } else { i % 5 }])
                .collect();
            let table = JoinTable::build(&rows, &[0, 1]);
            let wanted = key_hash(&[3, 4], &[0, 1]).unwrap();
            let found: Vec<u32> = table
                .probe(wanted)
                .iter()
                .copied()
                .filter(|&p| rows[p as usize] == vec![3, 4])
                .collect();
            let expected: Vec<u32> = (0..size as u32)
                .filter(|&p| rows[p as usize] == vec![3, 4])
                .collect();
            assert_eq!(found, expected);
            assert_eq!(table.unkeyed.len(), size.div_ceil(13));
        }
    }
}
