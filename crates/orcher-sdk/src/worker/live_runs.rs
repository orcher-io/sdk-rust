//! Live runs: a workflow's code kept suspended between activations.
//!
//! Without live runs, a step that has to wait never resolves, and the run's
//! next activation runs the code again from the start, reading back every
//! outcome it already had: the cost of an activation grows with the run's
//! history.
//!
//! With live runs, the worker holds the code of up to
//! [`WorkerConfig::max_live_runs`](crate::worker::WorkerConfig::max_live_runs)
//! runs where it waits. The run's next activation is a continuation carrying
//! only the new outcomes: they are loaded into the run's context, every
//! parked step looks again
//! ([`WorkflowContext::continue_activation`](crate::workflow::WorkflowContext)),
//! and the code goes on from where it stopped. The engine and sdk-core see
//! what they would of a full replay: sdk-core puts the calls of earlier
//! activations ahead of each answer (sdk-core's `docs/workflow-cache.md`). A
//! run that is not held is sent whole, and runs from the start as before.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use crate::error::Error;
use crate::payload::Payload;
use crate::worker::registration::BoxFuture;
use crate::workflow::WorkflowContext;

/// The environment variable that sets the number of live runs when the
/// worker is given none.
pub const MAX_LIVE_RUNS_ENV: &str = "ORCHER_MAX_LIVE_RUNS";

/// The number of live runs [`MAX_LIVE_RUNS_ENV`] sets, or 0 (none) when it
/// is unset or not a number.
pub(crate) fn max_live_runs_from_env() -> usize {
    std::env::var(MAX_LIVE_RUNS_ENV)
        .ok()
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(0)
}

/// A workflow's code, started and left where it waits.
pub(crate) type RunningCode = BoxFuture<'static, Result<Payload, Error>>;

/// Tells sdk-core a run is no longer held, so it is next sent whole.
pub(crate) type Release = Arc<dyn Fn(&str) + Send + Sync>;

/// A run whose code the worker holds, suspended where it last waited.
pub(crate) struct HeldRun {
    pub(crate) ctx: WorkflowContext,
    /// The code, started by the run's first activation here.
    pub(crate) running: RunningCode,
    /// The `sequence` of the last outcome the code has been given.
    pub(crate) last_sequence: u64,
}

/// The runs this worker holds, at most `max_runs`, the least recently
/// activated dropped first. A dropped run's code is dropped where it waits.
pub(crate) struct LiveRuns {
    max_runs: usize,
    held: Mutex<Held>,
    release: Mutex<Option<Release>>,
}

#[derive(Default)]
struct Held {
    /// Each run held, with when it was last kept: the lowest is dropped
    /// first.
    runs: HashMap<String, (u64, HeldRun)>,
    kept: u64,
}

impl LiveRuns {
    pub(crate) fn new(max_runs: usize) -> Self {
        Self {
            max_runs,
            held: Mutex::default(),
            release: Mutex::new(None),
        }
    }

    /// Whether runs are held at all.
    pub(crate) fn enabled(&self) -> bool {
        self.max_runs > 0
    }

    /// Has `release` told of each run dropped over the limit.
    pub(crate) fn on_release(&self, release: Release) {
        *self.release.lock().unwrap() = Some(release);
    }

    /// The held run, no longer held: it is held again with [`keep`](Self::keep).
    pub(crate) fn take(&self, run_id: &str) -> Option<HeldRun> {
        self.held
            .lock()
            .unwrap()
            .runs
            .remove(run_id)
            .map(|(_, run)| run)
    }

    /// Holds `run`, dropping the least recently activated run over the limit.
    pub(crate) fn keep(&self, run_id: String, run: HeldRun) {
        if !self.enabled() {
            return;
        }
        let dropped = {
            let mut held = self.held.lock().unwrap();
            held.kept += 1;
            let kept = held.kept;
            held.runs.insert(run_id, (kept, run));
            let mut dropped = Vec::new();
            while held.runs.len() > self.max_runs {
                let oldest = held
                    .runs
                    .iter()
                    .min_by_key(|(_, (kept, _))| *kept)
                    .map(|(run_id, _)| run_id.clone())
                    .expect("more runs than the limit");
                if let Some((_, run)) = held.runs.remove(&oldest) {
                    dropped.push((oldest, run));
                }
            }
            dropped
        };
        // Dropped outside the lock: dropping a run's code runs its drops.
        let release = self.release.lock().unwrap().clone();
        for (run_id, run) in dropped {
            drop(run);
            if let Some(release) = &release {
                release(&run_id);
            }
        }
    }

    /// How many runs are held.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.held.lock().unwrap().runs.len()
    }

    /// Drops every run, as the worker stops.
    pub(crate) fn clear(&self) {
        let runs = std::mem::take(&mut self.held.lock().unwrap().runs);
        drop(runs);
    }
}
