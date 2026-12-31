//! Live runs: a workflow's code kept suspended between activations.
//!
//! Without live runs, a step that has to wait never resolves, and the run's
//! next activation runs the code again from the start, reading back every
//! outcome it already had: the cost of an activation grows with the run's
//! history.
//!
//! With live runs, the worker holds the code of up to
//! [`WorkerConfig::max_live_runs`](crate::worker::WorkerConfig::max_live_runs)
//! runs where it waits, the runs sdk-core tells it to hold. The run's next
//! activation is a continuation carrying only the new outcomes: they are
//! loaded into the run's context, every parked step looks again
//! ([`WorkflowContext::continue_activation`](crate::workflow::WorkflowContext)),
//! and the code goes on from where it stopped. The engine and sdk-core see
//! what they would of a full replay: sdk-core puts the calls of earlier
//! activations ahead of each answer (sdk-core's `docs/workflow-cache.md`). A
//! run that is not held is sent whole, and runs from the start as before.

use std::collections::HashMap;
use std::sync::Mutex;

use crate::error::Error;
use crate::payload::Payload;
use crate::worker::registration::BoxFuture;
use crate::workflow::WorkflowContext;

/// The environment variable that sets the number of live runs when the
/// worker is given none.
pub const MAX_LIVE_RUNS_ENV: &str = "ORCHER_MAX_LIVE_RUNS";

/// The number of live runs [`MAX_LIVE_RUNS_ENV`] sets, or 0 (none) when it
/// is unset or not a number. The worker builder checks it with
/// [`max_live_runs_checked`] unless the code sets the number.
pub(crate) fn max_live_runs_from_env() -> usize {
    max_live_runs_checked().unwrap_or(0)
}

/// The number of live runs [`MAX_LIVE_RUNS_ENV`] sets, 0 when it is unset or
/// blank, or why it is not a whole number of at least 0.
pub(crate) fn max_live_runs_checked() -> Result<usize, String> {
    parse_max_live_runs(crate::environment::variable(MAX_LIVE_RUNS_ENV))
}

fn parse_max_live_runs(value: Option<String>) -> Result<usize, String> {
    match value {
        None => Ok(0),
        Some(value) => value.parse().map_err(|_| {
            format!("{MAX_LIVE_RUNS_ENV} must be a whole number of at least 0, not {value:?}")
        }),
    }
}

/// A workflow's code, started and left where it waits.
pub(crate) type RunningCode = BoxFuture<'static, Result<Payload, Error>>;

/// A run whose code the worker holds, suspended where it last waited.
pub(crate) struct HeldRun {
    pub(crate) ctx: WorkflowContext,
    /// The code, started by the run's first activation here.
    pub(crate) running: RunningCode,
    /// The `sequence` of the last outcome the code has been given.
    pub(crate) last_sequence: u64,
}

/// The runs this worker holds between activations.
///
/// sdk-core decides which runs are held (`kernel_holds_live_runs`): an
/// activation says whether to hold its run once it waits (`hold`), and names
/// the runs to release (`release_runs`), whose places sdk-core gave to other
/// runs. The worker drops no run on its own, so a cap below the number of
/// active runs keeps the runs it holds rather than trading them away. A
/// dropped run's code is dropped where it waits.
pub(crate) struct LiveRuns {
    max_runs: usize,
    runs: Mutex<HashMap<String, HeldRun>>,
}

impl LiveRuns {
    pub(crate) fn new(max_runs: usize) -> Self {
        Self {
            max_runs,
            runs: Mutex::default(),
        }
    }

    /// Whether runs are held at all.
    pub(crate) fn enabled(&self) -> bool {
        self.max_runs > 0
    }

    /// The held run, no longer held: it is held again with [`keep`](Self::keep).
    pub(crate) fn take(&self, run_id: &str) -> Option<HeldRun> {
        self.runs.lock().unwrap().remove(run_id)
    }

    /// Holds `run`.
    pub(crate) fn keep(&self, run_id: String, run: HeldRun) {
        if self.enabled() {
            self.runs.lock().unwrap().insert(run_id, run);
        }
    }

    /// Drops the runs sdk-core released: their next activations come whole.
    pub(crate) fn release(&self, run_ids: &[String]) {
        if run_ids.is_empty() {
            return;
        }
        let released: Vec<HeldRun> = {
            let mut runs = self.runs.lock().unwrap();
            run_ids.iter().filter_map(|id| runs.remove(id)).collect()
        };
        // Dropped outside the lock: dropping a run's code runs its drops.
        drop(released);
    }

    /// How many runs are held.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.runs.lock().unwrap().len()
    }

    /// Drops every run, as the worker stops.
    pub(crate) fn clear(&self) {
        let runs = std::mem::take(&mut *self.runs.lock().unwrap());
        drop(runs);
    }
}

#[cfg(test)]
mod environment_tests {
    use super::parse_max_live_runs;

    #[test]
    fn max_live_runs_from_the_environment_is_a_whole_number_or_an_error() {
        assert_eq!(parse_max_live_runs(None), Ok(0));
        assert_eq!(parse_max_live_runs(Some("500".into())), Ok(500));
        for bad in ["-1", "1.5", "lots"] {
            let reason = parse_max_live_runs(Some(bad.into())).unwrap_err();
            assert!(reason.contains("ORCHER_MAX_LIVE_RUNS"), "{reason}");
        }
    }
}
