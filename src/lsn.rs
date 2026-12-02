//! Thread-safe LSN tracking for CDC replication feedback
//!
//! This module provides thread-safe tracking of LSN positions for replication feedback
//! to PostgreSQL (write_lsn, flush_lsn, replay_lsn).
//!
//! The PostgreSQL replication protocol expects three different LSN values:
//! - `write_lsn`: Data received from the stream
//! - `flush_lsn`: Data written to destination (before commit)  
//! - `replay_lsn`: Data committed to destination
//!
//! Since the producer reads from PostgreSQL and the consumer writes to the destination,
//! we need a thread-safe way to share the committed LSN from consumer back to producer
//! for accurate feedback to PostgreSQL.

use crate::types::{CachePadded, Lsn, XLogRecPtr};
use crate::{format_lsn, prelude::*};
#[cfg(not(loom))]
use core::sync::atomic::{AtomicU64, Ordering};
#[cfg(loom)]
use loom::sync::atomic::{AtomicU64, Ordering};
use tracing::{debug, info};

/// Thread-safe tracker for LSN positions used in replication feedback
///
/// This tracker is designed to be shared between the producer (which sends feedback
/// to PostgreSQL) and the consumer (which commits transactions to the destination).
///
/// # Example
///
/// ```
/// use pg_walstream::lsn::SharedLsnFeedback;
/// use std::sync::Arc;
///
/// let feedback = SharedLsnFeedback::new_shared();
///
/// // Consumer updates LSN after flushing data
/// feedback.update_flushed_lsn(1000);
///
/// // Consumer updates LSN after committing transaction  
/// feedback.update_applied_lsn(1000);
///
/// // Producer reads LSN values for feedback to PostgreSQL
/// let (flushed, applied) = feedback.get_feedback_lsn();
/// ```
#[derive(Debug)]
pub struct SharedLsnFeedback {
    /// Last flushed LSN - data written to destination before commit
    flushed_lsn: CachePadded<AtomicU64>,
    /// Last applied/replayed LSN - data committed to destination
    applied_lsn: CachePadded<AtomicU64>,
}

impl SharedLsnFeedback {
    /// Create a new shared LSN feedback tracker
    ///
    /// Initializes both flushed_lsn and applied_lsn to 0.
    /// Use `new_shared()` if you need an Arc-wrapped instance for sharing between threads.
    ///
    /// # Example
    ///
    /// ```
    /// use pg_walstream::lsn::SharedLsnFeedback;
    ///
    /// let feedback = SharedLsnFeedback::new();
    /// assert_eq!(feedback.get_flushed_lsn(), 0);
    /// assert_eq!(feedback.get_applied_lsn(), 0);
    /// ```
    pub fn new() -> Self {
        Self {
            flushed_lsn: CachePadded::new(AtomicU64::new(0)),
            applied_lsn: CachePadded::new(AtomicU64::new(0)),
        }
    }

    /// Create a new shared LSN feedback tracker wrapped in Arc for sharing
    ///
    /// This is the preferred way to create a feedback tracker that will be shared
    /// between the producer (reading from PostgreSQL) and consumer (writing to destination).
    ///
    /// # Returns
    ///
    /// An `Arc<SharedLsnFeedback>` that can be cloned and shared across threads safely.
    ///
    /// # Example
    ///
    /// ```
    /// use pg_walstream::lsn::SharedLsnFeedback;
    /// use std::sync::Arc;
    ///
    /// let feedback = SharedLsnFeedback::new_shared();
    /// let consumer_feedback = Arc::clone(&feedback);
    ///
    /// // Consumer thread updates LSN after commit
    /// consumer_feedback.update_applied_lsn(1000);
    ///
    /// // Producer thread reads LSN for PostgreSQL feedback
    /// let (flushed, applied) = feedback.get_feedback_lsn();
    /// ```
    pub fn new_shared() -> Arc<Self> {
        Arc::new(Self::new())
    }

    /// Update the flushed LSN if the new value is greater
    ///
    /// This should be called when data has been written/flushed to the destination
    /// database, but not yet committed (e.g., during batch writes).
    ///
    /// Accepts anything convertible to [`Lsn`], so `event.lsn` and a raw `u64`
    /// both work without an explicit `.value()`.
    #[inline]
    pub fn update_flushed_lsn(&self, lsn: impl Into<Lsn>) {
        let lsn = lsn.into().value();
        if lsn == 0 {
            return;
        }

        let mut current = self.flushed_lsn.load(Ordering::Relaxed);
        loop {
            if lsn <= current {
                return;
            }
            match self.flushed_lsn.compare_exchange_weak(
                current,
                lsn,
                Ordering::Release,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    debug!(
                        "SharedLsnFeedback: Updated flushed LSN from {} to {}",
                        current, lsn
                    );
                    return;
                }
                Err(actual) => current = actual,
            }
        }
    }

    /// Update the applied/replayed LSN if the new value is greater
    ///
    /// This should be called when a transaction has been successfully committed
    /// to the destination database. This is the most important LSN as PostgreSQL
    /// uses it to determine which WAL can be recycled.
    ///
    /// Accepts anything convertible to [`Lsn`], so `event.lsn` and a raw `u64`
    /// both work without an explicit `.value()`.
    #[inline]
    pub fn update_applied_lsn(&self, lsn: impl Into<Lsn>) {
        let lsn = lsn.into().value();
        if lsn == 0 {
            return;
        }

        let mut current = self.applied_lsn.load(Ordering::Relaxed);
        let mut advanced = false;
        loop {
            if lsn <= current {
                break;
            }
            match self.applied_lsn.compare_exchange_weak(
                current,
                lsn,
                Ordering::Release,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    debug!(
                        "SharedLsnFeedback: Updated applied LSN from {} to {}",
                        current, lsn
                    );
                    advanced = true;
                    break;
                }
                Err(actual) => current = actual,
            }
        }

        // Applied data is implicitly flushed. Only chase flushed when we actually moved applied forward; otherwise flushed cannot be behind.
        // A single `fetch_max` RMW replaces a second load+CAS loop: `lsn` is guaranteed non-zero (early return above) and, since we just advanced applied past `current`, `lsn` also exceeds any legitimate flushed value, so the max is monotonic and correct. `Release` publishes it for the `Acquire` reader in `get_feedback_lsn`.
        if advanced {
            self.flushed_lsn.fetch_max(lsn, Ordering::Release);
        }
    }

    /// Get the current flushed LSN
    ///
    /// Returns the last LSN value that was flushed to the destination database.
    /// This represents data that has been written but may not yet be committed.
    ///
    /// # Returns
    ///
    /// The current flushed LSN as a u64 value (XLogRecPtr).
    #[inline(always)]
    pub fn get_flushed_lsn(&self) -> XLogRecPtr {
        self.flushed_lsn.load(Ordering::Acquire)
    }

    /// Get the current applied LSN
    ///
    /// Returns the last LSN value that was successfully committed to the destination database.
    /// This is the most important LSN as PostgreSQL uses it to determine which WAL segments
    /// can be safely recycled.
    ///
    /// # Returns
    ///
    /// The current applied LSN as a u64 value (XLogRecPtr).
    #[inline(always)]
    pub fn get_applied_lsn(&self) -> XLogRecPtr {
        self.applied_lsn.load(Ordering::Acquire)
    }

    /// Get both LSN values for feedback, preserving `applied <= flushed`.
    ///
    /// The two loads are separate atomics, so they can straddle a concurrent
    /// `update_applied_lsn`, which publishes `applied` before bumping `flushed`.
    /// A reader landing in that window would otherwise observe `flushed < applied`
    /// and ship a Standby Status Update whose `flush_lsn` trails its `replay_lsn`
    /// — which PostgreSQL uses to advance `confirmed_flush_lsn` and to release
    /// `SYNC_REP_WAIT_FLUSH` waiters, so the inversion is not cosmetic.
    ///
    /// Reordering the two loads does **not** fix this (the reader can still land
    /// between the `applied` CAS and the `flushed` `fetch_max`); clamping does.
    /// `applied` is the conservative side: it is the position the consumer claims
    /// to have durably applied, and `update_applied_lsn` folds the implicit flush
    /// bump in, so `applied <= flushed` is the steady-state invariant being
    /// restored here, not a value being invented.
    ///
    /// # Returns
    ///
    /// A tuple of (flushed_lsn, applied_lsn) as u64 values.
    ///
    /// # Example
    ///
    /// ```
    /// use pg_walstream::lsn::SharedLsnFeedback;
    ///
    /// let feedback = SharedLsnFeedback::new();
    /// feedback.update_applied_lsn(1000);
    ///
    /// let (flushed, applied) = feedback.get_feedback_lsn();
    /// assert_eq!(flushed, 1000);
    /// assert_eq!(applied, 1000);
    /// assert!(applied <= flushed, "feedback must never report replay ahead of flush");
    /// ```
    #[inline(always)]
    pub fn get_feedback_lsn(&self) -> (XLogRecPtr, XLogRecPtr) {
        let flushed = self.flushed_lsn.load(Ordering::Acquire);
        let applied = self.applied_lsn.load(Ordering::Acquire);
        (flushed.max(applied), applied)
    }

    /// Log current LSN state
    pub fn log_state(&self, prefix: &str) {
        let flushed = self.get_flushed_lsn();
        let applied = self.get_applied_lsn();
        info!(
            "{}: flushed_lsn={}, applied_lsn={}",
            prefix,
            format_lsn(flushed),
            format_lsn(applied)
        );
    }
}

impl Default for SharedLsnFeedback {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_shared_lsn_feedback_new() {
        let feedback = SharedLsnFeedback::new();
        assert_eq!(feedback.get_flushed_lsn(), 0);
        assert_eq!(feedback.get_applied_lsn(), 0);
    }

    #[test]
    fn test_update_flushed_lsn() {
        let feedback = SharedLsnFeedback::new();

        feedback.update_flushed_lsn(100);
        assert_eq!(feedback.get_flushed_lsn(), 100);

        // Smaller value should not update
        feedback.update_flushed_lsn(50);
        assert_eq!(feedback.get_flushed_lsn(), 100);

        // Larger value should update
        feedback.update_flushed_lsn(200);
        assert_eq!(feedback.get_flushed_lsn(), 200);

        // Zero should not update
        feedback.update_flushed_lsn(0);
        assert_eq!(feedback.get_flushed_lsn(), 200);
    }

    #[test]
    fn test_update_applied_lsn() {
        let feedback = SharedLsnFeedback::new();

        feedback.update_applied_lsn(100);
        assert_eq!(feedback.get_applied_lsn(), 100);
        // Applied should also update flushed
        assert_eq!(feedback.get_flushed_lsn(), 100);

        // Smaller value should not update
        feedback.update_applied_lsn(50);
        assert_eq!(feedback.get_applied_lsn(), 100);

        // Larger value should update both
        feedback.update_applied_lsn(200);
        assert_eq!(feedback.get_applied_lsn(), 200);
        assert_eq!(feedback.get_flushed_lsn(), 200);
    }

    #[test]
    fn test_get_feedback_lsn() {
        let feedback = SharedLsnFeedback::new();

        feedback.update_flushed_lsn(100);
        feedback.update_applied_lsn(50);

        let (flushed, applied) = feedback.get_feedback_lsn();
        assert_eq!(flushed, 100);
        assert_eq!(applied, 50);
    }

    #[test]
    fn test_new_shared() {
        let feedback = SharedLsnFeedback::new_shared();
        assert_eq!(feedback.get_flushed_lsn(), 0);
        assert_eq!(feedback.get_applied_lsn(), 0);

        // Test that Arc works correctly
        let feedback_clone = Arc::clone(&feedback);
        feedback.update_applied_lsn(100);
        assert_eq!(feedback_clone.get_applied_lsn(), 100);
    }

    #[test]
    fn test_concurrent_updates() {
        use std::sync::Arc;
        use std::thread;

        let feedback = SharedLsnFeedback::new_shared();
        let mut handles = vec![];

        // Spawn multiple threads updating LSNs concurrently
        for i in 0..10 {
            let feedback_clone = Arc::clone(&feedback);
            let handle = thread::spawn(move || {
                for j in 0..100 {
                    let lsn = (i * 100 + j) as u64;
                    feedback_clone.update_flushed_lsn(lsn);
                    feedback_clone.update_applied_lsn(lsn);
                }
            });
            handles.push(handle);
        }

        // Wait for all threads to complete
        for handle in handles {
            handle.join().unwrap();
        }

        // The final values should be the maximum from all updates
        let (flushed, applied) = feedback.get_feedback_lsn();
        assert!(flushed <= 999);
        assert!(applied <= 999);
        assert!(flushed >= 900); // Should be close to max
        assert!(applied >= 900);
    }

    #[test]
    fn test_monotonic_increase() {
        let feedback = SharedLsnFeedback::new();

        // Update with increasing values
        for i in 1..=100 {
            feedback.update_flushed_lsn(i);
            assert_eq!(feedback.get_flushed_lsn(), i);
        }

        // Try to update with smaller values - should not change
        for i in (1..=50).rev() {
            feedback.update_flushed_lsn(i);
            assert_eq!(feedback.get_flushed_lsn(), 100);
        }
    }

    #[test]
    fn test_applied_updates_flushed() {
        let feedback = SharedLsnFeedback::new();

        feedback.update_flushed_lsn(50);
        feedback.update_applied_lsn(100);

        // Applied LSN update should also update flushed if it's higher
        assert_eq!(feedback.get_applied_lsn(), 100);
        assert_eq!(feedback.get_flushed_lsn(), 100);
    }

    #[test]
    fn test_zero_lsn_ignored() {
        let feedback = SharedLsnFeedback::new();

        feedback.update_flushed_lsn(100);
        feedback.update_flushed_lsn(0); // Should be ignored
        assert_eq!(feedback.get_flushed_lsn(), 100);

        feedback.update_applied_lsn(0); // Should be ignored
        assert_eq!(feedback.get_applied_lsn(), 0);
    }

    #[test]
    fn test_default_trait() {
        let feedback = SharedLsnFeedback::default();
        assert_eq!(feedback.get_flushed_lsn(), 0);
        assert_eq!(feedback.get_applied_lsn(), 0);
        let (f, a) = feedback.get_feedback_lsn();
        assert_eq!(f, 0);
        assert_eq!(a, 0);
    }

    #[test]
    fn test_equal_lsn_no_update() {
        let feedback = SharedLsnFeedback::new();
        feedback.update_flushed_lsn(100);
        assert_eq!(feedback.get_flushed_lsn(), 100);

        // Updating with the same value should not change anything
        feedback.update_flushed_lsn(100);
        assert_eq!(feedback.get_flushed_lsn(), 100);

        feedback.update_applied_lsn(50);
        feedback.update_applied_lsn(50);
        assert_eq!(feedback.get_applied_lsn(), 50);
    }

    /// Deterministic stress test that forces the `Err(actual) => current = actual`
    /// branch in `update_flushed_lsn` and `update_applied_lsn` to fire.
    ///
    /// `compare_exchange_weak` may also fail spuriously on weak memory models
    /// (e.g. ARM) even without contention, so on those targets the loop body
    /// is exercised even by a single-threaded run. On x86 we additionally
    /// fan out across many threads so the lost-update path is always touched
    /// regardless of the CAS strength.
    #[test]
    fn test_concurrent_cas_retry_path() {
        use std::sync::Arc;
        use std::sync::Barrier;
        use std::thread;

        const THREADS: usize = 16;
        const ITERS: u64 = 5_000;

        let feedback = SharedLsnFeedback::new_shared();
        let barrier = Arc::new(Barrier::new(THREADS));

        let mut handles = Vec::with_capacity(THREADS);
        for tid in 0..THREADS as u64 {
            let fb = Arc::clone(&feedback);
            let bar = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                bar.wait();
                // Each thread proposes a strictly increasing sequence of LSNs;
                // collisions between threads guarantee CAS contention and force
                // the `Err(actual)` branch to update `current` and retry.
                for i in 1..=ITERS {
                    let lsn = i * THREADS as u64 + tid;
                    fb.update_flushed_lsn(lsn);
                    fb.update_applied_lsn(lsn);
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        // Final value must be at least the highest proposed LSN (monotonic).
        let max_lsn = ITERS * THREADS as u64 + (THREADS as u64 - 1);
        assert!(
            feedback.get_applied_lsn() >= max_lsn - (THREADS as u64 - 1),
            "applied LSN regressed under contention: got {}, want >= {}",
            feedback.get_applied_lsn(),
            max_lsn - (THREADS as u64 - 1)
        );
        // Applied advancing must drag flushed along.
        assert!(feedback.get_flushed_lsn() >= feedback.get_applied_lsn());
    }

    /// `update_applied_lsn` must NOT touch `flushed_lsn` when the proposed
    /// applied LSN does not advance the current value. This is the
    /// optimization that saves a CAS-loop per consumer event when LSN is
    /// unchanged.
    #[test]
    fn test_applied_no_advance_does_not_modify_flushed() {
        let feedback = SharedLsnFeedback::new();
        feedback.update_flushed_lsn(1000);
        feedback.update_applied_lsn(500);
        assert_eq!(feedback.get_flushed_lsn(), 1000);
        assert_eq!(feedback.get_applied_lsn(), 500);

        // Stale applied LSN must not regress flushed.
        feedback.update_applied_lsn(400);
        assert_eq!(feedback.get_flushed_lsn(), 1000);
        assert_eq!(feedback.get_applied_lsn(), 500);

        // Equal applied LSN must not touch flushed either.
        feedback.update_applied_lsn(500);
        assert_eq!(feedback.get_flushed_lsn(), 1000);
        assert_eq!(feedback.get_applied_lsn(), 500);
    }

    /// `update_applied_lsn` advancing past the current `flushed_lsn` must
    /// also pull `flushed_lsn` forward (applied data is implicitly flushed).
    #[test]
    fn test_applied_advance_drags_flushed_forward() {
        let feedback = SharedLsnFeedback::new();
        feedback.update_flushed_lsn(100);
        feedback.update_applied_lsn(500);
        assert_eq!(feedback.get_applied_lsn(), 500);
        assert_eq!(feedback.get_flushed_lsn(), 500);
    }
}

/// Exhaustive interleaving checks: `RUSTFLAGS='--cfg loom' cargo test --lib --release
/// --no-default-features --features std lsn::loom_tests`. Both are required: the feature set,
/// because tokio drops `net` under `--cfg loom`; the filter, because other tests are not meant
/// to run on loom's atomics.
#[cfg(all(test, loom))]
mod loom_tests {
    use super::*;
    use loom::sync::atomic::AtomicUsize;
    use loom::sync::Arc;
    use loom::thread;

    #[test]
    fn concurrent_appliers_end_at_the_max_with_flushed_dragged_along() {
        loom::model(|| {
            let fb = Arc::new(SharedLsnFeedback::new());
            let (a, b) = (Arc::clone(&fb), Arc::clone(&fb));
            let t1 = thread::spawn(move || a.update_applied_lsn(10));
            let t2 = thread::spawn(move || b.update_applied_lsn(20));
            t1.join().unwrap();
            t2.join().unwrap();
            assert_eq!(fb.get_applied_lsn(), 20);
            assert_eq!(fb.get_flushed_lsn(), 20);
        });
    }

    /// A reader landing between `update_applied_lsn`'s two RMWs must still get
    /// `flushed >= applied`, and neither value may go backwards between reads.
    #[test]
    fn feedback_never_reports_replay_ahead_of_flush() {
        loom::model(|| {
            let fb = Arc::new(SharedLsnFeedback::new());
            let writer = Arc::clone(&fb);
            let t = thread::spawn(move || {
                writer.update_applied_lsn(10);
                writer.update_applied_lsn(20);
            });
            let (f1, a1) = fb.get_feedback_lsn();
            let (f2, a2) = fb.get_feedback_lsn();
            assert!(
                f1 >= a1 && f2 >= a2,
                "flush behind replay: {f1}/{a1} {f2}/{a2}"
            );
            assert!(
                f2 >= f1 && a2 >= a1,
                "went backwards: {f1}/{a1} -> {f2}/{a2}"
            );
            t.join().unwrap();
        });
    }

    #[test]
    fn flushed_ends_at_the_max_of_everything_submitted() {
        loom::model(|| {
            let fb = Arc::new(SharedLsnFeedback::new());
            let (a, b) = (Arc::clone(&fb), Arc::clone(&fb));
            let t1 = thread::spawn(move || a.update_flushed_lsn(30));
            let t2 = thread::spawn(move || b.update_applied_lsn(20));
            fb.update_flushed_lsn(10);
            t1.join().unwrap();
            t2.join().unwrap();
            assert_eq!(fb.get_flushed_lsn(), 30);
            assert_eq!(fb.get_applied_lsn(), 20);
        });
    }

    /// Whatever the consumer wrote before reporting an LSN is visible to a
    /// reader that observes it: the `Release` stores and `Acquire` loads.
    ///
    /// The reader is a spawned thread, not the model's main thread. With the reader on the main
    /// thread, loom passed after `Release` -> `Relaxed` on either CAS and after `Acquire` ->
    /// `Relaxed` on `get_applied_lsn`; these two tests fail on each of those.
    #[test]
    fn an_observed_applied_lsn_publishes_what_was_written_before_it() {
        loom::model(|| {
            let fb = Arc::new(SharedLsnFeedback::new());
            let data = Arc::new(AtomicUsize::new(0));
            let (writer, written) = (Arc::clone(&fb), Arc::clone(&data));
            let w = thread::spawn(move || {
                written.store(1, core::sync::atomic::Ordering::Relaxed);
                writer.update_applied_lsn(10);
            });
            let (reader, seen) = (Arc::clone(&fb), Arc::clone(&data));
            let r = thread::spawn(move || {
                if reader.get_applied_lsn() == 10 {
                    assert_eq!(seen.load(core::sync::atomic::Ordering::Relaxed), 1);
                }
                if reader.get_flushed_lsn() == 10 {
                    assert_eq!(seen.load(core::sync::atomic::Ordering::Relaxed), 1);
                }
            });
            w.join().unwrap();
            r.join().unwrap();
        });
    }

    /// The same for `update_flushed_lsn`, whose own `Release` CAS the applied path does not use.
    #[test]
    fn an_observed_flushed_lsn_publishes_what_was_written_before_it() {
        loom::model(|| {
            let fb = Arc::new(SharedLsnFeedback::new());
            let data = Arc::new(AtomicUsize::new(0));
            let (writer, written) = (Arc::clone(&fb), Arc::clone(&data));
            let w = thread::spawn(move || {
                written.store(1, core::sync::atomic::Ordering::Relaxed);
                writer.update_flushed_lsn(10);
            });
            let (reader, seen) = (Arc::clone(&fb), Arc::clone(&data));
            let r = thread::spawn(move || {
                if reader.get_flushed_lsn() == 10 {
                    assert_eq!(seen.load(core::sync::atomic::Ordering::Relaxed), 1);
                }
            });
            w.join().unwrap();
            r.join().unwrap();
        });
    }
}
