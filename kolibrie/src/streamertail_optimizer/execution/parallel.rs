/*
 * Copyright © 2024 Volodymyr Kadzhaia
 * Copyright © 2024 Pieter Bonte
 * KU Leuven — Stream Intelligence Lab, Belgium
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this file,
 * you can obtain one at https://mozilla.org/MPL/2.0/.
 */

//! When work is worth handing to rayon's thread pool
//!
//! Handing work to the pool from a thread outside it wakes the pool's threads and waits for
//! them: tens of microseconds on some systems, more than a small query takes in all. So a small
//! query runs on the thread that asked for it and never touches the pool; a large one runs inside
//! the pool, where forking is cheap. Per-row passes split only into tasks of
//! [`MIN_ROWS_PER_TASK`] rows or more, so a pass over fewer runs where it is called.

/// The fewest rows one task of a cheap per-row pass takes: a pass over fewer than twice this
/// many runs on the calling thread, since the pool's round trip would cost more than the pass
pub(crate) const MIN_ROWS_PER_TASK: usize = 1024;

/// Estimated plan cost from which a query runs inside the pool, so its independent parts, such
/// as the two sides of a hash join, run at the same time
pub(crate) const PARALLEL_PLAN_COST: u64 = 50_000;

/// Whether the calling thread is one of rayon's, where forking costs little
pub(crate) fn in_pool() -> bool {
    rayon::current_thread_index().is_some()
}

/// `a` and `b`, at the same time on a thread of the pool, one after the other elsewhere
pub(crate) fn fork<A, B, RA, RB>(a: A, b: B) -> (RA, RB)
where
    A: FnOnce() -> RA + Send,
    B: FnOnce() -> RB + Send,
    RA: Send,
    RB: Send,
{
    if in_pool() {
        rayon::join(a, b)
    } else {
        (a(), b())
    }
}

/// Runs `work` on a thread of the pool when `large`, so the forks inside it run in parallel,
/// and on the calling thread otherwise
pub(crate) fn run<R: Send>(large: bool, work: impl FnOnce() -> R + Send) -> R {
    if large && !in_pool() {
        rayon::scope(|_| work())
    } else {
        work()
    }
}
