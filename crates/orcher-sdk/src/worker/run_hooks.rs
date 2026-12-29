//! When the interceptors hear of a workflow run: once when it begins and
//! once when it ends, however many activations it takes, as in every Orcher
//! SDK.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, SystemTime};

use orcher_proto::kernel::v1::{
    command, resolution, run_activation_result, RunActivation, RunActivationResult,
};

/// How a run ended, as the interceptors are told it in the context's
/// `outcome` metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RunEnd {
    Completed,
    Failed(String),
    Cancelled,
    RestartedFresh,
}

impl RunEnd {
    pub(crate) fn outcome(&self) -> &'static str {
        match self {
            RunEnd::Completed => "completed",
            RunEnd::Failed(_) => "failed",
            RunEnd::Cancelled => "cancelled",
            RunEnd::RestartedFresh => "restarted_fresh",
        }
    }
}

/// Whether this activation begins its run: it carries the run's start, not
/// as history the run already went through.
pub(crate) fn begins_run(activation: &RunActivation) -> bool {
    activation
        .resolutions
        .iter()
        .any(|r| matches!(r.what, Some(resolution::What::Started(_))) && !r.replaying)
}

/// When the run started, by the engine's clock, if the activation says.
fn started_at(activation: &RunActivation) -> Option<SystemTime> {
    activation.resolutions.iter().find_map(|r| match &r.what {
        Some(resolution::What::Started(started)) => started.started_at.as_ref().and_then(|at| {
            let secs = u64::try_from(at.seconds).ok()?;
            let nanos = u32::try_from(at.nanos).ok()?;
            Some(SystemTime::UNIX_EPOCH + Duration::new(secs, nanos))
        }),
        _ => None,
    })
}

/// How the run ended with this answer, if it did. A run that waits, or an
/// activation refused as a protocol error, which the engine hands out
/// again, has not ended.
pub(crate) fn run_end(answer: &RunActivationResult) -> Option<RunEnd> {
    match &answer.outcome {
        Some(run_activation_result::Outcome::Commands(commands)) => {
            commands.commands.iter().find_map(|c| match &c.what {
                Some(command::What::CompleteRun(_)) => Some(RunEnd::Completed),
                Some(command::What::FailRun(fail)) => Some(RunEnd::Failed(
                    fail.failure
                        .as_ref()
                        .map(|f| f.message.clone())
                        .unwrap_or_default(),
                )),
                Some(command::What::EndCancelled(_)) => Some(RunEnd::Cancelled),
                Some(command::What::RestartFresh(_)) => Some(RunEnd::RestartedFresh),
                _ => None,
            })
        }
        Some(run_activation_result::Outcome::WorkflowFailed(failure)) => {
            Some(RunEnd::Failed(failure.message.clone()))
        }
        _ => None,
    }
}

/// When each run this worker is running started, so a run's duration counts
/// from its start whichever activation ends it. An activation that runs the
/// run again from its history carries the start too; one of a run the worker
/// holds may not.
#[derive(Default)]
pub(crate) struct RunClocks {
    started: Mutex<HashMap<String, SystemTime>>,
}

impl RunClocks {
    /// Note what `activation` says of its run's start, and forget the runs it
    /// releases.
    pub(crate) fn note(&self, run_id: &str, activation: &RunActivation) {
        let mut started = self.started.lock().expect("run clocks lock");
        for released in &activation.release_runs {
            started.remove(released);
        }
        if let Some(at) = started_at(activation) {
            started.insert(run_id.to_string(), at);
        }
    }

    /// How long the run has taken, and forget it: it ended. `None` when its
    /// start is not known.
    pub(crate) fn ended(&self, run_id: &str) -> Option<Duration> {
        let at = self
            .started
            .lock()
            .expect("run clocks lock")
            .remove(run_id)?;
        Some(SystemTime::now().duration_since(at).unwrap_or_default())
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.started.lock().unwrap().len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orcher_proto::kernel::v1::{self as kernel, Command, Commands, Resolution, RunStarted};

    fn started(replaying: bool, at_secs: i64) -> Resolution {
        Resolution {
            replaying,
            what: Some(resolution::What::Started(RunStarted {
                started_at: Some(orcher_proto::prost_types::Timestamp {
                    seconds: at_secs,
                    nanos: 0,
                }),
                ..Default::default()
            })),
            ..Default::default()
        }
    }

    fn answer(what: command::What) -> RunActivationResult {
        RunActivationResult {
            outcome: Some(run_activation_result::Outcome::Commands(Commands {
                commands: vec![Command {
                    what: Some(what),
                    ..Default::default()
                }],
            })),
            ..Default::default()
        }
    }

    #[test]
    fn only_the_first_activation_begins_the_run() {
        let first = RunActivation {
            resolutions: vec![started(false, 1)],
            ..Default::default()
        };
        let again = RunActivation {
            resolutions: vec![started(true, 1)],
            ..Default::default()
        };
        let later = RunActivation::default();
        assert!(begins_run(&first));
        assert!(!begins_run(&again));
        assert!(!begins_run(&later));
    }

    #[test]
    fn a_run_ends_with_its_last_command_and_not_while_it_waits() {
        assert_eq!(
            run_end(&answer(command::What::CompleteRun(Default::default()))),
            Some(RunEnd::Completed)
        );
        assert_eq!(
            run_end(&answer(command::What::EndCancelled(Default::default()))),
            Some(RunEnd::Cancelled)
        );
        assert_eq!(
            run_end(&answer(command::What::RestartFresh(Default::default()))),
            Some(RunEnd::RestartedFresh)
        );
        assert_eq!(
            run_end(&answer(command::What::FailRun(kernel::FailRun {
                failure: Some(kernel::Failure {
                    message: "boom".into(),
                    ..Default::default()
                }),
            }))),
            Some(RunEnd::Failed("boom".into()))
        );
        assert_eq!(
            run_end(&answer(command::What::StartTimer(Default::default()))),
            None
        );
    }

    #[test]
    fn a_run_is_timed_from_its_start_and_forgotten_when_it_ends_or_is_released() {
        let clocks = RunClocks::default();
        let an_hour_ago = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64
            - 3600;
        clocks.note(
            "run-1",
            &RunActivation {
                resolutions: vec![started(false, an_hour_ago)],
                ..Default::default()
            },
        );
        clocks.note(
            "run-2",
            &RunActivation {
                resolutions: vec![started(false, an_hour_ago)],
                ..Default::default()
            },
        );
        // A later activation of run 1, held here, carries no start.
        clocks.note("run-1", &RunActivation::default());
        let took = clocks.ended("run-1").unwrap();
        assert!(took >= Duration::from_secs(3600) && took < Duration::from_secs(3700));
        assert_eq!(clocks.ended("run-1"), None);

        clocks.note(
            "run-3",
            &RunActivation {
                release_runs: vec!["run-2".into()],
                ..Default::default()
            },
        );
        assert_eq!(clocks.len(), 0);
    }
}
