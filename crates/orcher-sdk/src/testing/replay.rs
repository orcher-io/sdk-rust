//! Replaying real runs against the workflow code you are about to ship.
//!
//! A run that is still open when new code is deployed is replayed against
//! that code: the code runs again from the start, and every durable call it
//! makes must match the one the run's history recorded. If it does not, the
//! worker holds the run until code that replays it is deployed.
//!
//! [`replay_histories`] makes that check a test. Export the open runs with
//! `orcher workflow export --out histories`, or record them with
//! `ORCHER_RECORD_ACTIVATIONS=histories`, then replay them against the code
//! in your branch:
//!
//! ```rust,no_run
//! # async fn example() -> orcher_sdk::Result<()> {
//! // Every workflow registered with #[workflow] is replayed.
//! let report = orcher_sdk::testing::replay_histories("histories").await?;
//! report.assert_replays();
//! # Ok(())
//! # }
//! ```
//!
//! The check is the worker's own: the kernel compares each call with history
//! exactly as it does before it sends anything to the engine. No task runs,
//! nothing is sent anywhere, and no engine is needed.

use std::fmt;
use std::path::Path;
use std::sync::Arc;

use orcher_proto::kernel::v1::RunActivation;
use orcher_proto::orcher::v1::PollWorkflowExecutionResponse;
use orcher_proto::prost::Message;
use orcher_sdk_core::kernel::encoded;
use orcher_sdk_core::worker::record::{read_runs, Recorded};
use orcher_sdk_core::DeterminismViolation;

use crate::error::{Error, Result};
use crate::worker::registration::WorkflowHandlerFn;
use crate::worker::runtime::{ExecutionRuntime, RuntimeConfig};

/// The namespace replayed activations are resolved in. A run's namespace
/// changes only the namespace a child is started in, which is never compared.
const NAMESPACE: &str = "default";

/// Replays every run under `dir` against the workflows registered with
/// `#[workflow]`, and reports what each run's replay found.
///
/// `dir` is laid out as `orcher workflow export` and
/// `ORCHER_RECORD_ACTIVATIONS` write it: `<dir>/<workflow>/<run>/*.pb`.
///
/// # Errors
///
/// An I/O error if `dir` cannot be read, or holds a file that is not a
/// recorded message. A run that does not replay is not an error: it is in
/// the report.
#[cfg(feature = "auto-register")]
pub async fn replay_histories(dir: impl AsRef<Path>) -> Result<ReplayReport> {
    Replayer::from_registered().await.replay_dir(dir).await
}

/// Replays recorded runs against workflow code.
///
/// [`replay_histories`] is this with every `#[workflow]` registered. Build
/// one yourself to replay against handlers you register by hand.
pub struct Replayer {
    runtime: Arc<ExecutionRuntime>,
}

impl Default for Replayer {
    fn default() -> Self {
        Self::new()
    }
}

impl Replayer {
    /// A replayer with no workflows registered.
    pub fn new() -> Self {
        let config = RuntimeConfig {
            namespace: NAMESPACE.to_string(),
            ..RuntimeConfig::default()
        };
        Self {
            runtime: Arc::new(ExecutionRuntime::new(config)),
        }
    }

    /// A replayer with every workflow registered with `#[workflow]`.
    #[cfg(feature = "auto-register")]
    pub async fn from_registered() -> Self {
        let replayer = Self::new();
        let mut registry = crate::worker::Registry::new();
        registry.collect_from_global_registry();
        for name in registry.workflow_names() {
            if let Some(handler) = registry.get_workflow(name).and_then(|w| w.handler.clone()) {
                replayer
                    .runtime
                    .register_workflow_handler(name.to_string(), handler)
                    .await;
            }
        }
        replayer
    }

    /// Registers the handler for workflows of `workflow_type`.
    pub async fn register_workflow(
        self,
        workflow_type: impl Into<String>,
        handler: WorkflowHandlerFn,
    ) -> Self {
        self.runtime
            .register_workflow_handler(workflow_type, handler)
            .await;
        self
    }

    /// Replays every run under `dir`; see [`replay_histories`].
    ///
    /// # Errors
    ///
    /// As [`replay_histories`].
    pub async fn replay_dir(&self, dir: impl AsRef<Path>) -> Result<ReplayReport> {
        let dir = dir.as_ref();
        let runs = read_runs(dir).map_err(|error| {
            Error::Io(std::io::Error::new(
                error.kind(),
                format!("cannot read recorded runs under {}: {error}", dir.display()),
            ))
        })?;
        let mut report = ReplayReport::default();
        for run in runs {
            let activations: Vec<&Vec<u8>> = run
                .messages
                .iter()
                .filter_map(|message| match message {
                    Recorded::Activation(bytes) if carries_whole_journal(bytes.as_slice()) => {
                        Some(bytes)
                    }
                    _ => None,
                })
                .collect();
            if activations.is_empty() {
                continue;
            }
            let mut replayed = ReplayedRun {
                workflow_id: run.workflow_id.clone(),
                run_id: run.run_id.clone(),
                workflow_type: String::new(),
                outcome: ReplayOutcome::Replays,
            };
            for recorded in activations {
                let (workflow_type, outcome) = self.replay_activation(recorded).await;
                replayed.workflow_type = workflow_type;
                if !matches!(outcome, ReplayOutcome::Replays) {
                    replayed.outcome = outcome;
                    break;
                }
            }
            report.runs.push(replayed);
        }
        Ok(report)
    }

    /// Replays one recorded activation (an encoded
    /// `orcher.v1.PollWorkflowExecutionResponse`): the run's workflow type,
    /// and what its replay found.
    pub async fn replay_activation(&self, recorded: &[u8]) -> (String, ReplayOutcome) {
        let resolved = match encoded::resolve_recorded(recorded, NAMESPACE) {
            Ok(resolved) => resolved,
            Err(error) => return (String::new(), ReplayOutcome::Unreadable(error.to_string())),
        };
        let workflow_type = RunActivation::decode(resolved.as_slice())
            .ok()
            .and_then(|activation| activation.run)
            .map(|run| run.workflow_type)
            .unwrap_or_default();
        if !self.runtime.workflow_types().await.contains(&workflow_type) {
            return (workflow_type, ReplayOutcome::NotRegistered);
        }
        let answer = self.runtime.run_encoded_activation(&resolved).await;
        let outcome = match encoded::check_recorded(recorded, &answer) {
            Ok(violations) if violations.is_empty() => ReplayOutcome::Replays,
            Ok(violations) => ReplayOutcome::Diverged(violations),
            Err(error) => ReplayOutcome::Unreadable(error.to_string()),
        };
        (workflow_type, outcome)
    }
}

/// Whether a recorded activation carries its run's whole journal. One that
/// carries only the entries after those its worker held is not a history a
/// replay can start from, and is passed over.
fn carries_whole_journal(recorded: &[u8]) -> bool {
    PollWorkflowExecutionResponse::decode(recorded)
        .map(|activation| activation.history_after_entry_id == 0)
        .unwrap_or(true)
}

/// What replaying the runs under a directory found.
#[derive(Debug, Default)]
#[non_exhaustive]
pub struct ReplayReport {
    /// Every run replayed, in the order the directory sorts them.
    pub runs: Vec<ReplayedRun>,
}

impl ReplayReport {
    /// Whether every run replayed.
    pub fn is_ok(&self) -> bool {
        self.failures().next().is_none()
    }

    /// The runs that did not replay.
    pub fn failures(&self) -> impl Iterator<Item = &ReplayedRun> {
        self.runs
            .iter()
            .filter(|run| !matches!(run.outcome, ReplayOutcome::Replays))
    }

    /// Panics, listing every run that did not replay, unless all of them did.
    /// Also panics when there was no run to replay, since a check that
    /// checked nothing would pass silently.
    #[track_caller]
    pub fn assert_replays(&self) {
        assert!(
            !self.runs.is_empty(),
            "no recorded runs to replay: export some with `orcher workflow export`"
        );
        assert!(self.is_ok(), "{self}");
    }
}

impl fmt::Display for ReplayReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let failed = self.failures().count();
        writeln!(
            f,
            "{} runs replayed, {} did not replay",
            self.runs.len(),
            failed
        )?;
        for run in self.failures() {
            writeln!(f, "{run}")?;
        }
        Ok(())
    }
}

/// One run's replay.
#[derive(Debug)]
#[non_exhaustive]
pub struct ReplayedRun {
    /// The run's workflow id, as its directory names it.
    pub workflow_id: String,
    /// The run's id, as its directory names it.
    pub run_id: String,
    /// The run's workflow type.
    pub workflow_type: String,
    /// What the replay found.
    pub outcome: ReplayOutcome,
}

impl fmt::Display for ReplayedRun {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = format!(
            "{}/{} ({})",
            self.workflow_id, self.run_id, self.workflow_type
        );
        match &self.outcome {
            ReplayOutcome::Replays => write!(f, "ok    {name}"),
            ReplayOutcome::Diverged(violations) => {
                write!(f, "FAIL  {name}: the code no longer replays this run's history")?;
                for violation in violations {
                    write!(f, "\n        {violation}")?;
                }
                Ok(())
            }
            ReplayOutcome::NotRegistered => write!(
                f,
                "FAIL  {name}: no workflow of this type is registered, so this run could not continue"
            ),
            ReplayOutcome::Unreadable(why) => write!(f, "FAIL  {name}: {why}"),
        }
    }
}

/// What replaying a run found.
#[derive(Debug)]
#[non_exhaustive]
pub enum ReplayOutcome {
    /// The code made the calls the history recorded.
    Replays,
    /// The code no longer makes the calls the history recorded. A worker
    /// running it would hold the run.
    Diverged(Vec<DeterminismViolation>),
    /// No workflow of the run's type is registered.
    NotRegistered,
    /// The recording could not be read, or the kernel refused the code's
    /// answer.
    Unreadable(String),
}
