//! Workflow activations as the kernel protocol carries them.
//!
//! The worker host hands a workflow activation over as an encoded
//! [`RunActivation`]: the run's history already resolved into the outcomes
//! its code observes. This SDK decodes it with its own generated code
//! (`orcher-proto`), loads those outcomes into a fresh [`WorkflowContext`],
//! runs the workflow's code, and answers with a [`RunActivationResult`]:
//! every durable call the code made, in issue order, those answered from
//! history marked satisfied, with the queries and updates answered. Code
//! that fails answers its failure with the same calls, made before it
//! failed.

use crate::log_text::LogText;
use std::collections::HashMap;
use std::time::Duration;

use orcher_proto::kernel::v1::{
    self as kernel, command, outcome, resolution, run_activation_result, Command, Commands, End,
    Failure, FailureCode, Outcome, ProtocolError, ProtocolErrorKind, QueryAnswer, Resolution,
    RunActivation, RunActivationResult, UpdateAnswer,
};
use orcher_proto::prost::Message;
use orcher_proto::prost_types;

use crate::worker::runtime::{inject_child_failure, Asked, ExecutionRuntime};
use crate::workflow::{
    Called, CommandOrphanPolicy, ReachedStep, StepKind, WorkflowCommand, WorkflowContext,
    WorkflowExecution,
};

/// Why an activation was not run: answered with a protocol error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Refusal {
    pub(crate) message: String,
    pub(crate) kind: ProtocolErrorKind,
}

impl Refusal {
    /// A continuation of a run this worker does not hold where the
    /// continuation says: the kernel sends the run whole at once.
    pub(crate) fn run_not_held(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            kind: ProtocolErrorKind::RunNotHeld,
        }
    }
}

impl From<String> for Refusal {
    fn from(message: String) -> Self {
        Self {
            message,
            kind: ProtocolErrorKind::Unspecified,
        }
    }
}

/// What a [`RunActivation`] holds for the workflow's code, loaded.
pub(crate) struct Loaded {
    pub(crate) ctx: WorkflowContext,
    /// The run's input, as the JSON the client started it with.
    pub(crate) input: Option<serde_json::Value>,
    pub(crate) asked: Vec<Asked>,
}

/// What the workflow's code produced in one activation, in the kernel
/// protocol's terms: the commands it issued, the queries and updates it
/// answered, and its failure, if it failed.
#[derive(Debug, Default)]
pub(crate) struct Produced {
    /// Every new command, in issue order: the closures that ran first, then
    /// the calls the code made, then any terminal command.
    pub(crate) issued: Vec<Command>,
    pub(crate) queries: Vec<QueryAnswer>,
    pub(crate) updates: Vec<UpdateAnswer>,
    /// The workflow's failure, when its code failed.
    pub(crate) failure: Option<Failure>,
    /// Whether a failure says which calls the code made before it: core
    /// holds those to history as it holds a completing activation's. A
    /// failure that does not say is not checked.
    pub(crate) calls_known: bool,
}

impl Produced {
    /// A failure that says nothing of the calls made before it.
    pub(crate) fn failed(failure: Failure) -> Self {
        Self {
            failure: Some(failure),
            ..Default::default()
        }
    }
}

impl ExecutionRuntime {
    /// Runs one workflow activation and answers it, both encoded as the
    /// worker host exchanges them: an `orcher.kernel.v1.RunActivation` in,
    /// an `orcher.kernel.v1.RunActivationResult` out. This is what the
    /// worker does with every activation; with
    /// `orcher_sdk_core::kernel::encoded` it replays recorded runs without
    /// an engine.
    ///
    /// Bytes that are not a `RunActivation` are answered with a protocol
    /// error, which names no activation since none could be read.
    pub async fn run_encoded_activation(&self, activation: &[u8]) -> Vec<u8> {
        match decode_activation(activation) {
            Ok(activation) => self.run_activation(activation).await,
            Err(message) => unreadable(message),
        }
        .encode_to_vec()
    }

    /// Runs one workflow activation, as the kernel protocol carries it, and
    /// answers it.
    pub(crate) async fn run_activation(&self, activation: RunActivation) -> RunActivationResult {
        self.run_activation_with(activation, None).await
    }

    /// Runs one workflow activation, handing the calls made so far to `host`
    /// whenever an inline step finishes, so the engine records the step's
    /// result before the activation ends; and answers it.
    pub(crate) async fn run_activation_reporting(
        &self,
        activation: RunActivation,
        host: orcher_sdk_core::EncodedHost,
    ) -> RunActivationResult {
        let activation_id = activation.activation_id.clone();
        let task_queue = activation
            .run
            .as_ref()
            .map(|run| run.task_queue.clone())
            .unwrap_or_default();
        let hook: crate::workflow::StepFinished = std::sync::Arc::new(move |ctx| {
            let so_far = answer(
                activation_id.clone(),
                Produced {
                    issued: crate::worker::runtime::calls_so_far(ctx, &task_queue),
                    ..Default::default()
                },
                ctx.reached_so_far(),
            );
            if let Err(e) = host.checkpoint_activation(&so_far.encode_to_vec()) {
                tracing::debug!(error = %LogText(&e), "The calls made so far were not handed over");
            }
        });
        self.run_activation_with(activation, Some(hook)).await
    }

    async fn run_activation_with(
        &self,
        activation: RunActivation,
        step_finished: Option<crate::workflow::StepFinished>,
    ) -> RunActivationResult {
        let activation_id = activation.activation_id.clone();
        match self.execute_activation(activation, step_finished).await {
            Ok((produced, reached)) => answer(activation_id, produced, reached),
            Err(Refusal { message, kind }) => RunActivationResult {
                activation_id,
                outcome: Some(run_activation_result::Outcome::ProtocolError(
                    ProtocolError {
                        message,
                        kind: kind as i32,
                    },
                )),
                ..Default::default()
            },
        }
    }
}

/// The answer to bytes that are not an activation: a protocol error, which
/// names no activation since none could be read.
pub(crate) fn unreadable(message: String) -> RunActivationResult {
    RunActivationResult {
        outcome: Some(run_activation_result::Outcome::ProtocolError(
            ProtocolError {
                message,
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

/// An encoded `RunActivation`, decoded. Core encodes what it hands over from
/// the same protocol, so bytes that do not decode are a bug on one side or
/// the other: logged as an error, never passed over.
pub(crate) fn decode_activation(bytes: &[u8]) -> Result<RunActivation, String> {
    RunActivation::decode(bytes).map_err(|e| {
        let message =
            format!("the worker host handed over bytes that are not a RunActivation: {e}");
        tracing::error!(error = %LogText(&e), "{}", LogText(&message));
        message
    })
}

/// Loads an activation's resolutions into a context for its run, as the
/// history holds them.
pub(crate) fn load(activation: RunActivation, namespace: &str) -> Result<Loaded, String> {
    let run = activation
        .run
        .ok_or_else(|| "the activation names no run".to_string())?;
    let started = activation
        .resolutions
        .iter()
        .find_map(|resolution| match &resolution.what {
            Some(resolution::What::Started(started)) => Some((resolution, started)),
            _ => None,
        });
    let started_at_ms = started
        .and_then(|(resolution, started)| started.started_at.as_ref().or(resolution.at.as_ref()))
        .map(millis)
        .unwrap_or_else(|| {
            tracing::warn!(
                workflow_id = %LogText(&run.workflow_id),
                "The activation records no start time; workflow time starts now"
            );
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64
        });
    let input = started
        .and_then(|(_, started)| started.input.first())
        .map(|payload| serde_json::from_slice(&payload.data).unwrap_or(serde_json::Value::Null));
    let execution = WorkflowExecution {
        workflow_id: run.workflow_id.clone(),
        run_id: run.run_id.clone(),
        workflow_type: run.workflow_type.clone(),
        // The engine counts a run's attempt from 1 (2 for the run of its
        // first workflow-level retry) and the kernel hands it over as is.
        // Engines before 0.6.0 numbered the first run 0; it reads as 1,
        // so a first run is still the first attempt there. On a current engine
        // the floor never applies.
        attempt: started.map_or(1, |(_, started)| {
            i32::try_from(started.attempt).unwrap_or(i32::MAX).max(1)
        }),
        namespace: if run.namespace.is_empty() {
            namespace.to_string()
        } else {
            run.namespace.clone()
        },
        task_queue: run.task_queue.clone(),
    };
    // History holds an outcome the code waits on: the code runs again over
    // what it already did. The run's start alone is a first activation.
    let replaying = activation.resolutions.iter().any(|resolution| {
        matches!(
            resolution.what,
            Some(
                resolution::What::Step(_)
                    | resolution::What::Child(_)
                    | resolution::What::Timer(_)
                    | resolution::What::Event(_)
            )
        )
    });
    let ctx = WorkflowContext::starting_at(execution, replaying, started_at_ms);
    // A run the engine bound to the kernel's step-id scheme: its steps are
    // named the kernel's way and its random values come from the kernel's
    // generator, seeded from its history lineage.
    let ctx = match started.map(|(_, started)| started) {
        Some(started) if started.step_ids == kernel::StepIdScheme::Kernel as i32 => {
            if started.history_lineage.is_empty() {
                return Err(
                    "the run is under the kernel's step-id scheme but has no history lineage"
                        .to_string(),
                );
            }
            let seed: [u8; 32] = started.random_seed.as_slice().try_into().map_err(|_| {
                format!(
                    "the run is under the kernel's step-id scheme but its random seed is {} \
                     bytes, not 32",
                    started.random_seed.len()
                )
            })?;
            ctx.under_kernel_scheme(started.history_lineage.clone(), seed)
        }
        _ => ctx,
    };
    // What places a `patched` call: the markers the history holds and every
    // step it records, sent whole on every activation.
    let verify = activation.mode == kernel::ActivationMode::Verify as i32;
    let ctx = ctx
        .with_history_marks(activation.recorded_patches, activation.recorded_steps)
        // A release check's: the code replays its history and runs nothing
        // more.
        .verifying(verify);

    let mut asked = Vec::new();
    for (position, resolution) in activation.resolutions.iter().enumerate() {
        load_one(&ctx, order(position, resolution), resolution, &mut asked);
    }
    asked.extend(activation.queries.into_iter().map(asked_query));
    Ok(Loaded { ctx, input, asked })
}

/// Loads a continuation's resolutions into the context of the run it
/// continues, which the worker held: the outcomes that came after the last
/// one its code was given. Returns the queries asked of the run.
///
/// The history's marks are read again, since a `patched` call places itself
/// against every step the history records.
///
/// A continuation that carries what a held run does not take (the run's
/// start, a cancellation request, an update) is refused as not held: where
/// the code learns of these is decided by running it from the start, so the
/// kernel sends the run whole.
pub(crate) fn continue_load(
    activation: RunActivation,
    ctx: &WorkflowContext,
) -> Result<Vec<Asked>, Refusal> {
    for resolution in &activation.resolutions {
        let carries = match resolution.what {
            Some(resolution::What::Started(_)) => "the run's start",
            Some(resolution::What::Cancel(_)) => "a cancellation request",
            Some(resolution::What::Update(_)) => "an update",
            _ => continue,
        };
        return Err(Refusal::run_not_held(format!(
            "a continuation that carries {carries} is run from the start"
        )));
    }
    ctx.set_history_marks(activation.recorded_patches, activation.recorded_steps);
    let mut asked = Vec::new();
    for (position, resolution) in activation.resolutions.iter().enumerate() {
        load_one(ctx, order(position, resolution), resolution, &mut asked);
    }
    asked.extend(activation.queries.into_iter().map(asked_query));
    Ok(asked)
}

/// The last outcome `activation` carries, as the kernel numbers it: what a
/// continuation of the run resumes after. 0 for one that carries none.
pub(crate) fn last_sequence(activation: &RunActivation) -> u64 {
    activation
        .resolutions
        .iter()
        .enumerate()
        .map(|(position, resolution)| order(position, resolution))
        .max()
        .unwrap_or(0)
}

/// A query asked of the run, as the code answers it.
fn asked_query(query: kernel::QueryAsked) -> Asked {
    Asked::Query {
        id: query.query_id,
        name: query.name,
        args: query
            .args
            .into_iter()
            .next()
            .map(|payload| payload.data)
            .unwrap_or_default(),
    }
}

/// Where a resolution comes in the order the run observes its outcomes: the
/// sequence the kernel numbered it with. Which of two outcomes came first, a
/// wait's result or a cancellation request, is decided by it, never by their
/// times, which tie within a millisecond. A resolution the kernel did not
/// number (one built by hand) keeps its place in the list, which is the same
/// order.
fn order(position: usize, resolution: &Resolution) -> u64 {
    if resolution.sequence > 0 {
        resolution.sequence
    } else {
        position as u64 + 1
    }
}

fn load_one(ctx: &WorkflowContext, order: u64, resolution: &Resolution, asked: &mut Vec<Asked>) {
    if matches!(
        resolution.what,
        Some(
            resolution::What::Step(_)
                | resolution::What::Child(_)
                | resolution::What::Timer(_)
                | resolution::What::Event(_)
        )
    ) {
        ctx.note_outcome(order, resolution.replaying);
    }
    let at_ms = resolution.at.as_ref().map(millis);
    let step_id = &resolution.step_id;
    match &resolution.what {
        Some(resolution::What::Started(_)) | None => {}
        Some(resolution::What::Step(settled)) => {
            ctx.record_resolved_order(step_id.clone(), order);
            if let Some(at_ms) = at_ms {
                ctx.record_resolved_at(step_id.clone(), at_ms);
            }
            let Some(outcome) = &settled.outcome else {
                return;
            };
            match &outcome.result {
                Some(outcome::Result::Value(value)) => {
                    ctx.inject_step_result(step_id.clone(), value.data.clone());
                }
                Some(outcome::Result::Failure(failure)) => {
                    let error = crate::workflow::executable::encode_task_failure(
                        &failure.message,
                        &failure.error_type,
                        task_failure_code(failure.code, outcome.end),
                        outcome.attempts.max(1) as i32,
                    );
                    ctx.inject_step_result(step_id.clone(), error);
                }
                None => {}
            }
        }
        Some(resolution::What::Child(child)) => {
            let workflow_id = &child.child_workflow_id;
            ctx.record_journaled_child(workflow_id.clone());
            ctx.record_resolved_order(format!("child:{workflow_id}"), order);
            if let Some(at_ms) = at_ms {
                ctx.record_resolved_at(format!("child:{workflow_id}"), at_ms);
            }
            let outcome = child.outcome.clone().unwrap_or_default();
            let message = match &outcome.result {
                Some(outcome::Result::Failure(failure)) => failure.message.clone(),
                _ => String::new(),
            };
            match End::try_from(outcome.end).unwrap_or(End::Unspecified) {
                End::Completed | End::Unspecified => {
                    if let Some(outcome::Result::Value(value)) = outcome.result {
                        ctx.inject_step_result(format!("child:{workflow_id}"), value.data);
                    }
                }
                End::Failed => inject_child_failure(ctx, workflow_id, &message),
                End::Cancelled => {
                    inject_child_failure(ctx, workflow_id, "child workflow was canceled")
                }
                End::Terminated => {
                    let message = if message.is_empty() {
                        "child workflow was terminated".to_string()
                    } else {
                        format!("child workflow was terminated: {message}")
                    };
                    inject_child_failure(ctx, workflow_id, &message);
                }
                End::TimedOut => inject_child_failure(ctx, workflow_id, "child workflow timed out"),
            }
        }
        // A child history records as started: one the code started without
        // naming keeps the id it was started under, while it still runs.
        Some(resolution::What::ChildStarted(child)) => {
            ctx.record_journaled_child(child.child_workflow_id.clone());
        }
        Some(resolution::What::Timer(_)) => {
            ctx.record_resolved_order(format!("timer:{step_id}"), order);
            if let Some(at_ms) = at_ms {
                ctx.record_resolved_at(format!("timer:{step_id}"), at_ms);
            }
            ctx.mark_timer_fired_at(step_id.clone(), Some(order as usize));
        }
        Some(resolution::What::Event(event)) => {
            ctx.buffer_journaled_event(
                event.name.clone(),
                event
                    .payload
                    .as_ref()
                    .map(|payload| payload.data.clone())
                    .unwrap_or_default(),
                Some(order as usize),
                at_ms,
            );
        }
        Some(resolution::What::Update(update)) if at_ms.is_some() => {
            // Recorded in history: the engine answered it already. It runs
            // again where it came, so the state it set is there.
            ctx.note_recorded_update(
                order,
                update.name.clone(),
                update
                    .args
                    .first()
                    .map(|payload| payload.data.clone())
                    .unwrap_or_default(),
            );
        }
        // Not yet in history: it waits for this activation's answer.
        Some(resolution::What::Update(update)) => asked.push(Asked::Update {
            id: update.update_id.clone(),
            name: update.name.clone(),
            args: update
                .args
                .first()
                .map(|payload| payload.data.clone())
                .unwrap_or_default(),
        }),
        Some(resolution::What::Cancel(_)) => ctx.note_cancel_requested(Some(order)),
    }
}

/// The category of a task step's failure, from the kernel protocol's code. A
/// failure with no code (or one this SDK does not know) takes it from how its
/// step ended, when that was a cancellation or a timeout, and is otherwise
/// uncategorized.
fn task_failure_code(code: i32, end: i32) -> crate::error::TaskFailureCode {
    use crate::error::TaskFailureCode;
    match FailureCode::try_from(code).map(failure_category) {
        Ok(code) if code != TaskFailureCode::Unspecified => code,
        _ => match End::try_from(end) {
            Ok(End::Cancelled) => TaskFailureCode::Cancelled,
            Ok(End::TimedOut) => TaskFailureCode::TimedOut,
            _ => TaskFailureCode::Unspecified,
        },
    }
}

/// The category the kernel protocol's failure code names.
fn failure_category(code: FailureCode) -> crate::error::TaskFailureCode {
    use crate::error::TaskFailureCode;
    match code {
        FailureCode::Unspecified => TaskFailureCode::Unspecified,
        FailureCode::Application => TaskFailureCode::Application,
        FailureCode::TimedOut => TaskFailureCode::TimedOut,
        FailureCode::Cancelled => TaskFailureCode::Cancelled,
        FailureCode::Terminated => TaskFailureCode::Terminated,
        FailureCode::NonDeterminism => TaskFailureCode::NonDeterminism,
        FailureCode::PayloadTooLarge => TaskFailureCode::PayloadTooLarge,
        FailureCode::InvalidCommand => TaskFailureCode::InvalidCommand,
    }
}

/// The answer to an activation: what the workflow's code produced, as the
/// kernel protocol's commands, or its failure with the calls it made before
/// failing.
pub(crate) fn answer(
    activation_id: Vec<u8>,
    produced: Produced,
    reached: Vec<ReachedStep>,
) -> RunActivationResult {
    let Produced {
        issued,
        queries,
        updates,
        failure,
        calls_known,
    } = produced;
    let mut calls_before_failure = None;
    let outcome = match failure {
        Some(failure) => {
            if calls_known {
                calls_before_failure = Some(Commands {
                    commands: commands(issued, reached),
                    ..Default::default()
                });
            }
            run_activation_result::Outcome::WorkflowFailed(failure)
        }
        None => run_activation_result::Outcome::Commands(Commands {
            commands: commands(issued, reached),
            ..Default::default()
        }),
    };
    RunActivationResult {
        activation_id,
        outcome: Some(outcome),
        queries,
        updates,
        calls_before_failure,
        ..Default::default()
    }
}

/// Every durable call, in issue order: the new commands as issued, with the
/// steps answered from history (reached, but not issued) marked satisfied
/// in their place among them, and each `patched` answer in its place. What
/// was reached before a command that ends the run goes ahead of it.
fn commands(issued: Vec<Command>, reached: Vec<ReachedStep>) -> Vec<Command> {
    let issued_steps: HashMap<(StepKind, String), usize> = issued
        .iter()
        .enumerate()
        .filter_map(|(index, command)| {
            step_of(command).map(|(kind, id)| ((kind, id.to_string()), index))
        })
        .collect();
    let was_issued = |step: &ReachedStep| issued_steps.contains_key(&(step.kind, step.id.clone()));
    let mut reached = reached.into_iter().peekable();
    let mut out = Vec::with_capacity(issued.len());
    for command in issued {
        if let Some((kind, id)) = step_of(&command) {
            // The steps reached before this one that were not issued were
            // answered from history.
            while let Some(step) =
                reached.next_if(|step| (step.kind, step.id.as_str()) != (kind, id))
            {
                if !was_issued(&step) {
                    out.push(satisfied(step));
                }
            }
            reached.next();
        } else if is_terminal(&command) {
            for step in reached.by_ref() {
                if !was_issued(&step) {
                    out.push(satisfied(step));
                }
            }
        }
        out.push(command);
    }
    for step in reached {
        if !was_issued(&step) {
            out.push(satisfied(step));
        }
    }
    out
}

/// The step a command issues, if it issues one: a task's or a timer's step
/// id, or a child's workflow id.
fn step_of(command: &Command) -> Option<(StepKind, &str)> {
    match command.what.as_ref()? {
        command::What::RunTask(_) => Some((StepKind::Task, command.step_id.as_str())),
        command::What::StartTimer(_) => Some((StepKind::Timer, command.step_id.as_str())),
        command::What::StartChild(child) => Some((StepKind::Child, child.workflow_id.as_str())),
        _ => None,
    }
}

/// The call sequence a step id under the kernel's scheme was made from
/// (`task-3` is call 3), so the call reaches the kernel numbered as it was
/// named; `None` for an id of this SDK's own, which the kernel does not
/// derive from the number.
fn kernel_sequence<N: std::str::FromStr>(kind: &str, step_id: &str) -> Option<N> {
    step_id.strip_prefix(kind)?.strip_prefix('-')?.parse().ok()
}

/// A call answered from history: its kind and id and what it called for
/// (the task type, the timer's length, the child's workflow type), which
/// sdk-core compares with what the journal recorded. No payloads.
fn satisfied(step: ReachedStep) -> Command {
    let seq = match step.kind {
        StepKind::Task => kernel_sequence("task", &step.id),
        StepKind::Timer => kernel_sequence("timer", &step.id),
        StepKind::Value => kernel_sequence("value", &step.id),
        StepKind::Child => step.sequence,
        StepKind::Patch => None,
    }
    .unwrap_or_default();
    let (work_type, length) = match step.called {
        Called::Work(work_type) => (work_type, None),
        Called::Timer(length) => (String::new(), Some(length)),
        Called::Value => (String::new(), None),
        // Not a step: the answer goes as it was given, for sdk-core to hold
        // to the patch rule, and records a marker when it is the first to
        // take the new path.
        Called::Patch { taken, sequence } => {
            return Command {
                seq: sequence,
                what: Some(command::What::Patch(kernel::Patch {
                    patch_id: step.id,
                    taken,
                    ..Default::default()
                })),
                ..Default::default()
            };
        }
    };
    let (step_id, what) = match step.kind {
        StepKind::Task => (
            step.id,
            command::What::RunTask(kernel::RunTask {
                task_type: work_type,
                ..Default::default()
            }),
        ),
        StepKind::Timer => (
            step.id,
            command::What::StartTimer(kernel::StartTimer {
                duration: length.map(duration),
                ..Default::default()
            }),
        ),
        StepKind::Child => (
            String::new(),
            command::What::StartChild(kernel::StartChild {
                workflow_id: step.id,
                workflow_type: work_type,
                ..Default::default()
            }),
        ),
        // A value read back: its id, no outcome.
        StepKind::Value => (
            step.id,
            command::What::RecordValue(kernel::RecordValue::default()),
        ),
        StepKind::Patch => unreachable!("a patch answer is not a satisfied step"),
    };
    Command {
        seq,
        satisfied: true,
        step_id,
        what: Some(what),
        ..Default::default()
    }
}

/// A command the workflow's code issued, as the kernel protocol carries it.
/// A task or child that names no queue goes to `default_task_queue`;
/// `kernel_ids` says the run is under the kernel's step-id scheme.
///
/// A call's number reaches the kernel as a `u32` and back, as it always has:
/// a run makes nowhere near that many calls.
pub(crate) fn kernel_command(
    issued: WorkflowCommand,
    default_task_queue: &str,
    kernel_ids: bool,
) -> Command {
    let queue_or_default = |queue: String| {
        if queue.is_empty() {
            default_task_queue.to_string()
        } else {
            queue
        }
    };
    let (seq, step_id, what): (u32, String, command::What) = match issued {
        WorkflowCommand::RecordStepResult(record) => (
            kernel_sequence("value", &record.step_name).unwrap_or_default(),
            record.step_name,
            command::What::RecordValue(kernel::RecordValue {
                outcome: Some(Outcome {
                    result: Some(match record.failure {
                        Some(failure) => outcome::Result::Failure(Failure {
                            message: failure.message,
                            error_type: failure.failure_type,
                            ..Default::default()
                        }),
                        None => outcome::Result::Value(data(record.result)),
                    }),
                    attempts: record.execution_attempt.max(0) as u32,
                    ..Default::default()
                }),
                ..Default::default()
            }),
        ),
        WorkflowCommand::ScheduleTask(task) => (
            task.sequence as u32,
            task.task_id,
            command::What::RunTask(kernel::RunTask {
                task_type: task.task_type,
                task_queue: queue_or_default(task.task_queue),
                input: vec![data(task.input)],
                queue_timeout: task.queue_timeout.map(duration),
                attempt_timeout: Some(duration(task.timeout)),
                heartbeat_timeout: task.heartbeat_timeout.map(duration),
                retry_policy: task.retry_policy.map(|policy| kernel::RetryPolicy {
                    first_delay: Some(duration(policy.initial_interval)),
                    delay_multiplier: policy.backoff_coefficient,
                    max_delay: Some(duration(policy.max_interval)),
                    max_attempts: policy.max_attempts,
                    never_retry_types: policy.non_retryable_errors,
                    ..Default::default()
                }),
                headers: task
                    .headers
                    .into_iter()
                    .map(|(name, value)| {
                        let mut payload = data(value);
                        payload
                            .metadata
                            .insert("encoding".to_string(), b"json".to_vec());
                        (name, payload)
                    })
                    .collect(),
                priority: task.priority,
                rate_limit: task.rate_limit.map(|limit| kernel::RateLimit {
                    key: limit.key().to_string(),
                    cost: limit.cost(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        ),
        WorkflowCommand::StartTimer(timer) => (
            timer.sequence as u32,
            timer.timer_id,
            command::What::StartTimer(kernel::StartTimer {
                duration: Some(duration(timer.duration)),
                ..Default::default()
            }),
        ),
        WorkflowCommand::CancelTimer(cancel) => (
            cancel.sequence as u32,
            String::new(),
            command::What::CancelTimer(kernel::CancelTimer {
                step_id: cancel.timer_id,
                ..Default::default()
            }),
        ),
        WorkflowCommand::CompleteWorkflow(complete) => (
            0,
            String::new(),
            command::What::CompleteRun(kernel::CompleteRun {
                result: Some(data(complete.result)),
                ..Default::default()
            }),
        ),
        WorkflowCommand::FailWorkflow(fail) => (
            0,
            String::new(),
            command::What::FailRun(kernel::FailRun {
                failure: Some(Failure {
                    message: fail.message,
                    details: fail.details.unwrap_or_default(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        ),
        WorkflowCommand::StartChildWorkflow(child) => (
            child.sequence as u32,
            String::new(),
            command::What::StartChild(kernel::StartChild {
                workflow_id: child.workflow_id,
                workflow_type: child.workflow_type,
                task_queue: queue_or_default(child.task_queue),
                input: vec![data(child.input)],
                execution_timeout: child.timeout.map(duration),
                orphan_policy: match child.orphan_policy {
                    CommandOrphanPolicy::Terminate => kernel::OrphanPolicy::Terminate,
                    CommandOrphanPolicy::Cancel => kernel::OrphanPolicy::Cancel,
                    CommandOrphanPolicy::Abandon => kernel::OrphanPolicy::Abandon,
                } as i32,
                retry_policy: child.retry_policy.as_ref().map(workflow_retry_policy),
                ..Default::default()
            }),
        ),
        // Numbered as the call it is: the kernel names the send's step by
        // its number, and the engine sends each step once, so two sends
        // given one number were one send.
        WorkflowCommand::SendEvent(event) => (
            event.sequence as u32,
            String::new(),
            command::What::SendEvent(kernel::SendEvent {
                workflow_id: event.workflow_id,
                name: event.event_name,
                payload: Some(data(event.data)),
                ..Default::default()
            }),
        ),
        // The engine identifies the child by the id its parent gave it; no
        // run is named, because the child's run changes when it is retried.
        WorkflowCommand::CancelChildWorkflow(cancel) => (
            0,
            String::new(),
            command::What::CancelChild(kernel::CancelChild {
                step_id: cancel.workflow_id,
                ..Default::default()
            }),
        ),
        WorkflowCommand::WaitForEvent(wait) => {
            let step_id = if kernel_ids {
                orcher_sdk_core::kernel::step_ids::id_for(
                    orcher_sdk_core::kernel::step_ids::StepKind::AwaitEvent,
                    wait.sequence,
                )
            } else {
                format!("event_{}_{}", wait.event_name, wait.sequence)
            };
            (
                kernel_sequence("await", &step_id).unwrap_or_default(),
                step_id,
                command::What::AwaitEvent(kernel::AwaitEvent {
                    name: wait.event_name,
                    // Whole milliseconds, as the wait has always been sent.
                    timeout: wait.timeout.map(|timeout| {
                        let ms = timeout.as_millis() as i64;
                        duration(Duration::from_millis(ms.max(0) as u64))
                    }),
                    ..Default::default()
                }),
            )
        }
        WorkflowCommand::RestartFresh(restart) => (
            0,
            String::new(),
            command::What::RestartFresh(kernel::RestartFresh {
                workflow_type: restart.workflow_type.unwrap_or_default(),
                task_queue: restart.task_queue.unwrap_or_default(),
                input: vec![data(restart.input)],
                execution_timeout: restart.timeout.map(duration),
                retry_policy: restart.retry_policy.as_ref().map(workflow_retry_policy),
                ..Default::default()
            }),
        ),
    };
    Command {
        seq: u64::from(seq),
        satisfied: false,
        step_id,
        what: Some(what),
        ..Default::default()
    }
}

/// Whether a command ends the run.
pub(crate) fn is_terminal(command: &Command) -> bool {
    matches!(
        command.what,
        Some(
            command::What::CompleteRun(_)
                | command::What::FailRun(_)
                | command::What::RestartFresh(_)
                | command::What::EndCancelled(_)
        )
    )
}

/// Bytes as a payload with no metadata.
pub(crate) fn data(data: Vec<u8>) -> kernel::Payload {
    kernel::Payload {
        data,
        ..Default::default()
    }
}

/// A child's or a fresh run's retry policy, sent as a workflow start sends
/// one: `max_attempts` as given (the first run included, 0 unlimited), so a
/// policy left at its default count sends 3.
fn workflow_retry_policy(policy: &crate::task::RetryPolicy) -> kernel::RetryPolicy {
    kernel::RetryPolicy {
        first_delay: Some(duration(policy.initial_interval)),
        delay_multiplier: policy.backoff_coefficient,
        max_delay: Some(duration(policy.max_interval)),
        max_attempts: policy.max_attempts,
        never_retry_types: policy.non_retryable_errors.clone(),
        ..Default::default()
    }
}

pub(crate) fn duration(d: Duration) -> prost_types::Duration {
    prost_types::Duration {
        seconds: d.as_secs() as i64,
        nanos: d.subsec_nanos() as i32,
    }
}

fn millis(t: &prost_types::Timestamp) -> i64 {
    t.seconds
        .saturating_mul(1000)
        .saturating_add(i64::from(t.nanos) / 1_000_000)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn task(sequence: u64, task_id: &str) -> Command {
        Command {
            seq: sequence,
            step_id: task_id.into(),
            what: Some(command::What::RunTask(kernel::RunTask {
                task_type: "charge".into(),
                task_queue: "orders".into(),
                attempt_timeout: Some(duration(Duration::from_secs(30))),
                ..Default::default()
            })),
            ..Default::default()
        }
    }

    /// A failure with the calls `issued` before it, which says what calls
    /// were made when `calls_known`.
    fn failed_with(issued: Vec<Command>, calls_known: bool) -> Produced {
        Produced {
            issued,
            calls_known,
            ..Produced::failed(Failure {
                message: "out of stock".into(),
                non_retryable: true,
                code: FailureCode::Application as i32,
                ..Default::default()
            })
        }
    }

    /// A failure carries the calls made before it, answered from history or
    /// not, as a completing activation carries its calls.
    #[test]
    fn a_failure_carries_the_calls_made_before_it() {
        let answer = answer(
            vec![7],
            failed_with(vec![task(1, "ship_1")], true),
            vec![
                reached(StepKind::Task, "charge_0"),
                reached(StepKind::Task, "ship_1"),
            ],
        );
        assert!(matches!(
            answer.outcome,
            Some(run_activation_result::Outcome::WorkflowFailed(ref f)) if f.message == "out of stock"
        ));
        let calls: Vec<(bool, String)> = answer
            .calls_before_failure
            .expect("the calls before the failure")
            .commands
            .into_iter()
            .map(|c| (c.satisfied, c.step_id))
            .collect();
        assert_eq!(
            calls,
            [
                (true, "charge_0".to_string()),
                (false, "ship_1".to_string())
            ]
        );
    }

    /// Code that failed before any call says it made none; a failure that
    /// cannot say what calls were made (no steps reported) carries none.
    #[test]
    fn a_failure_says_when_it_made_no_call_and_carries_none_it_cannot_tell() {
        let none_made = answer(vec![7], failed_with(vec![], true), vec![]);
        assert_eq!(none_made.calls_before_failure, Some(Commands::default()));
        let unsaid = answer(vec![7], failed_with(vec![], false), vec![]);
        assert_eq!(unsaid.calls_before_failure, None);
    }

    fn reached(kind: StepKind, id: &str) -> ReachedStep {
        ReachedStep {
            kind,
            id: id.into(),
            called: match kind {
                StepKind::Timer => Called::Timer(Duration::from_secs(90)),
                StepKind::Task | StepKind::Child => Called::Work("charge".into()),
                StepKind::Value => Called::Value,
                StepKind::Patch => Called::Patch {
                    taken: true,
                    sequence: 0,
                },
            },
            sequence: None,
        }
    }

    /// A call answered from history says what it called for: no command
    /// does, and sdk-core holds it to the step the journal recorded
    /// (sdk-core#182).
    #[test]
    fn a_call_answered_from_history_says_what_it_called() {
        let out = commands(
            vec![],
            vec![
                reached(StepKind::Task, "task-0"),
                reached(StepKind::Timer, "timer-1"),
                reached(StepKind::Child, "order-7-receipt"),
            ],
        );
        assert!(out.iter().all(|command| command.satisfied));
        let Some(command::What::RunTask(task)) = &out[0].what else {
            panic!("{:?}", out[0]);
        };
        assert_eq!(task.task_type, "charge");
        let Some(command::What::StartTimer(timer)) = &out[1].what else {
            panic!("{:?}", out[1]);
        };
        assert_eq!(timer.duration.map(|d| d.seconds), Some(90));
        let Some(command::What::StartChild(child)) = &out[2].what else {
            panic!("{:?}", out[2]);
        };
        assert_eq!(
            (child.workflow_id.as_str(), child.workflow_type.as_str()),
            ("order-7-receipt", "charge")
        );
    }

    fn started_as(attempt: u32) -> RunActivation {
        RunActivation {
            run: Some(kernel::RunRef {
                workflow_id: "order-7".into(),
                run_id: "run-1".into(),
                workflow_type: "checkout".into(),
                task_queue: "orders".into(),
                namespace: "contract".into(),
                ..Default::default()
            }),
            resolutions: vec![kernel::Resolution {
                what: Some(resolution::What::Started(kernel::RunStarted {
                    attempt,
                    ..Default::default()
                })),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    /// Bytes that are not an activation are answered with a protocol error,
    /// not dropped; a readable one is answered as the worker answers it.
    #[tokio::test]
    async fn an_unreadable_activation_is_answered_with_a_protocol_error() {
        use crate::worker::runtime::RuntimeConfig;
        let runtime = ExecutionRuntime::new(RuntimeConfig::default());
        let answer = RunActivationResult::decode(
            runtime
                .run_encoded_activation(b"\xff\xff\xff")
                .await
                .as_slice(),
        )
        .expect("an encoded RunActivationResult");
        assert!(
            matches!(
                answer.outcome,
                Some(run_activation_result::Outcome::ProtocolError(ref e))
                    if e.message.contains("not a RunActivation")
            ),
            "{answer:?}"
        );

        let readable = started_as(1);
        let answer = RunActivationResult::decode(
            runtime
                .run_encoded_activation(&readable.encode_to_vec())
                .await
                .as_slice(),
        )
        .expect("an encoded RunActivationResult");
        assert_eq!(answer, runtime.run_activation(started_as(1)).await);
    }

    /// A run's attempt reads as the engine numbered it, from 1: the first
    /// run is attempt 1 and the run of its first retry attempt 2. An older
    /// engine's 0 for a first run reads as 1.
    #[test]
    fn a_runs_attempt_is_the_one_the_engine_numbered() {
        let first = load(started_as(1), "contract").unwrap().ctx;
        assert_eq!(first.attempt(), 1);
        assert!(first.execution().is_first_attempt());

        let retry = load(started_as(2), "contract").unwrap().ctx;
        assert_eq!(retry.attempt(), 2);
        assert!(!retry.execution().is_first_attempt());
        assert!(retry.execution().is_retry());

        // An engine before 0.6.0 numbers the first run 0.
        let older_engine = load(started_as(0), "contract").unwrap().ctx;
        assert_eq!(older_engine.attempt(), 1);
        assert!(older_engine.execution().is_first_attempt());
    }

    /// A run whose task `work_0` failed and that was asked to cancel, both
    /// recorded at the same instant and listed in that order, numbered as
    /// given: the numbers, not the list, say which came first.
    fn failed_and_asked_to_cancel(failure: u64, cancel: u64) -> RunActivation {
        let at = Some(prost_types::Timestamp {
            seconds: 2,
            nanos: 0,
        });
        let mut activation = started_as(1);
        activation.resolutions[0].sequence = 1;
        activation.resolutions.extend([
            Resolution {
                step_id: "work_0".into(),
                at,
                sequence: failure,
                what: Some(resolution::What::Step(kernel::StepSettled {
                    outcome: Some(Outcome {
                        result: Some(outcome::Result::Failure(Failure {
                            message: "Task cancelled".into(),
                            error_type: "Cancelled".into(),
                            non_retryable: true,
                            code: FailureCode::Cancelled as i32,
                            details: vec![],
                            ..Default::default()
                        })),
                        end: End::Cancelled as i32,
                        attempts: 1,
                        ..Default::default()
                    }),
                    ..Default::default()
                })),
                ..Default::default()
            },
            Resolution {
                at,
                sequence: cancel,
                what: Some(resolution::What::Cancel(kernel::CancelAsked {
                    reason: "user".into(),
                    requested_at: at,
                    ..Default::default()
                })),
                ..Default::default()
            },
        ]);
        activation
    }

    fn is_canceled<T>(result: &crate::Result<T>) -> bool {
        matches!(
            result,
            Err(crate::Error::Workflow(
                crate::error::WorkflowError::Canceled
            ))
        )
    }

    /// A task failure recorded in the cancel request's millisecond: the
    /// kernel's sequence says which came first. A failure before the request
    /// is the wait's result, and the request is delivered at the next wait; a
    /// failure after it is where the request is delivered, so cleanup runs.
    #[tokio::test]
    async fn a_failure_in_the_requests_millisecond_is_ordered_by_sequence() {
        let ctx = load(failed_and_asked_to_cancel(2, 3), "contract")
            .unwrap()
            .ctx;
        let failed: crate::Result<u32> =
            crate::workflow::drive(&ctx, ctx.execute_task_by_name("work", 0)).await;
        assert!(failed.is_err() && !is_canceled(&failed), "{failed:?}");
        let next: crate::Result<u32> =
            crate::workflow::drive(&ctx, ctx.execute_task_by_name("work", 1)).await;
        assert!(is_canceled(&next), "{next:?}");

        let ctx = load(failed_and_asked_to_cancel(3, 2), "contract")
            .unwrap()
            .ctx;
        let interrupted: crate::Result<u32> =
            crate::workflow::drive(&ctx, ctx.execute_task_by_name("work", 0)).await;
        assert!(is_canceled(&interrupted), "{interrupted:?}");
        let cleanup: crate::Result<u32> =
            crate::workflow::drive(&ctx, ctx.execute_task_by_name("refund", 1)).await;
        assert!(!is_canceled(&cleanup), "{cleanup:?}");
    }

    /// Resolutions with no sequence (built by hand) keep their order in the
    /// list: here the failure, then the request.
    #[tokio::test]
    async fn unnumbered_resolutions_keep_their_place_in_the_list() {
        let mut activation = failed_and_asked_to_cancel(3, 2);
        for resolution in &mut activation.resolutions {
            resolution.sequence = 0;
        }
        let ctx = load(activation, "contract").unwrap().ctx;
        let failed: crate::Result<u32> = ctx.execute_task_by_name("work", 0).await;
        assert!(failed.is_err() && !is_canceled(&failed), "{failed:?}");
        let next: crate::Result<u32> = ctx.execute_task_by_name("work", 1).await;
        assert!(is_canceled(&next), "{next:?}");
    }

    /// Calls answered from history sit where the code made them among the
    /// new ones, so every step is in issue order.
    #[test]
    fn satisfied_calls_keep_their_place_among_new_ones() {
        let issued = vec![
            task(1, "ship_1"),
            kernel_command(
                WorkflowCommand::StartTimer(crate::workflow::StartTimerCommand {
                    sequence: 3,
                    timer_id: "timer_3".into(),
                    duration: Duration::from_secs(5),
                }),
                "orders",
                false,
            ),
        ];
        let steps = vec![
            reached(StepKind::Task, "charge_0"),
            reached(StepKind::Task, "ship_1"),
            reached(StepKind::Child, "order-7-child-2"),
            reached(StepKind::Timer, "timer_3"),
            reached(StepKind::Timer, "timer_4"),
        ];
        let calls = commands(issued, steps);
        let order: Vec<(bool, String)> = calls
            .iter()
            .map(|call| {
                let id = match call.what.as_ref().unwrap() {
                    command::What::StartChild(child) => child.workflow_id.clone(),
                    _ => call.step_id.clone(),
                };
                (call.satisfied, id)
            })
            .collect();
        assert_eq!(
            order,
            [
                (true, "charge_0".to_string()),
                (false, "ship_1".into()),
                (true, "order-7-child-2".into()),
                (false, "timer_3".into()),
                (true, "timer_4".into()),
            ]
        );
        assert_eq!(calls[1].seq, 1);
    }

    /// A child history records as started under an older SDK's default id
    /// keeps that id while it still runs: the code that started it without
    /// naming it gets the same id again, not a second child.
    #[test]
    fn a_running_child_keeps_the_id_history_holds() {
        let activation = RunActivation {
            run: Some(kernel::RunRef {
                workflow_id: "order-7".into(),
                run_id: "run-1".into(),
                workflow_type: "checkout".into(),
                ..Default::default()
            }),
            resolutions: vec![
                Resolution {
                    what: Some(resolution::What::Started(Default::default())),
                    ..Default::default()
                },
                Resolution {
                    step_id: "child_1".into(),
                    what: Some(resolution::What::ChildStarted(kernel::ChildStarted {
                        child_workflow_id: "child_1".into(),
                        child_run_id: "run-9".into(),
                        ..Default::default()
                    })),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let loaded = load(activation, "default").unwrap();
        assert_eq!(loaded.ctx.default_child_workflow_id(1), "child_1");
        assert_eq!(loaded.ctx.default_child_workflow_id(2), "order-7-child-2");
    }

    /// An activation whose history holds one settled `charge` task step,
    /// failed with `failure` after `attempts` attempts and ending as `end`.
    fn failed_step(failure: Failure, end: End, attempts: u32) -> RunActivation {
        let mut activation = started_as(1);
        activation.resolutions.push(Resolution {
            step_id: "charge_0".into(),
            what: Some(resolution::What::Step(kernel::StepSettled {
                outcome: Some(Outcome {
                    result: Some(outcome::Result::Failure(failure)),
                    end: end as i32,
                    attempts,
                }),
            })),
            ..Default::default()
        });
        activation
    }

    /// What the workflow's code sees when it runs the failed `charge` step.
    async fn task_failure_seen(activation: RunActivation) -> crate::error::WorkflowError {
        let ctx = load(activation, "contract").unwrap().ctx;
        match ctx.execute_task::<_, _, String>("charge", 5u32).await {
            Err(crate::Error::Workflow(error)) => error,
            other => panic!("expected a workflow error, got {other:?}"),
        }
    }

    /// A cancelled task step reaches the workflow's code as `TaskFailed`
    /// carrying its type and the cancelled category, so the code can tell a
    /// cancellation from a failure of the task's own.
    #[tokio::test]
    async fn a_cancelled_task_step_carries_its_type_and_category() {
        let error = task_failure_seen(failed_step(
            Failure {
                message: "task was cancelled".into(),
                error_type: "Cancelled".into(),
                code: FailureCode::Cancelled as i32,
                ..Default::default()
            },
            End::Cancelled,
            1,
        ))
        .await;

        assert!(error.is_task_cancelled(), "{error:?}");
        assert_eq!(
            error.task_failure_code(),
            Some(crate::error::TaskFailureCode::Cancelled)
        );
        assert_eq!(error.task_failure_type(), Some("Cancelled"));
        match error {
            crate::error::WorkflowError::TaskFailed {
                task_type, reason, ..
            } => {
                assert_eq!(task_type, "charge");
                assert_eq!(reason, "task was cancelled");
            }
            other => panic!("expected TaskFailed, got {other:?}"),
        }
    }

    /// A cancellation recorded only by its type, as sdk-core 0.15.0 records
    /// it (code `Application`), still reads as cancelled.
    #[tokio::test]
    async fn a_failure_of_type_cancelled_reads_as_cancelled() {
        let error = task_failure_seen(failed_step(
            Failure {
                message: "task was cancelled".into(),
                error_type: "Cancelled".into(),
                code: FailureCode::Application as i32,
                ..Default::default()
            },
            End::Failed,
            1,
        ))
        .await;

        assert!(error.is_task_cancelled(), "{error:?}");
        assert_eq!(
            error.task_failure_code(),
            Some(crate::error::TaskFailureCode::Application)
        );
        assert_eq!(error.task_failure_type(), Some("Cancelled"));
    }

    /// A task's own failure reaches the workflow's code with the type the
    /// task raised it under and the application category.
    #[tokio::test]
    async fn an_application_failure_carries_the_type_the_task_raised() {
        let error = task_failure_seen(failed_step(
            Failure {
                message: "card declined".into(),
                error_type: "CardDeclined".into(),
                code: FailureCode::Application as i32,
                ..Default::default()
            },
            End::Failed,
            3,
        ))
        .await;

        assert!(!error.is_task_cancelled(), "{error:?}");
        match error {
            crate::error::WorkflowError::TaskFailed {
                attempts,
                reason,
                error_type,
                code,
                ..
            } => {
                assert_eq!(attempts, 3);
                assert_eq!(reason, "card declined");
                assert_eq!(error_type, "CardDeclined");
                assert_eq!(code, crate::error::TaskFailureCode::Application);
            }
            other => panic!("expected TaskFailed, got {other:?}"),
        }
    }

    /// Every kernel failure code maps to its own category, and a code this
    /// SDK does not know is uncategorized rather than refused.
    #[test]
    fn every_failure_code_maps_to_its_category() {
        use crate::error::TaskFailureCode as Code;
        let cases = [
            (FailureCode::Unspecified, Code::Unspecified),
            (FailureCode::Application, Code::Application),
            (FailureCode::TimedOut, Code::TimedOut),
            (FailureCode::Cancelled, Code::Cancelled),
            (FailureCode::Terminated, Code::Terminated),
            (FailureCode::NonDeterminism, Code::NonDeterminism),
            (FailureCode::PayloadTooLarge, Code::PayloadTooLarge),
            (FailureCode::InvalidCommand, Code::InvalidCommand),
        ];
        for (wire, code) in cases {
            assert_eq!(
                task_failure_code(wire as i32, End::Failed as i32),
                code,
                "{wire:?}"
            );
            // The category survives the journaled sentinel's round trip.
            assert_eq!(Code::from_name(code.as_str()), code, "{code}");
        }
        assert_eq!(
            task_failure_code(9_999, End::Failed as i32),
            Code::Unspecified
        );
    }

    /// A failure with no code takes a cancellation or a timeout from how its
    /// step ended; a code, when there is one, wins.
    #[test]
    fn a_failure_with_no_code_takes_it_from_how_the_step_ended() {
        use crate::error::TaskFailureCode as Code;
        let unspecified = FailureCode::Unspecified as i32;
        assert_eq!(
            task_failure_code(unspecified, End::Cancelled as i32),
            Code::Cancelled
        );
        assert_eq!(
            task_failure_code(unspecified, End::TimedOut as i32),
            Code::TimedOut
        );
        assert_eq!(
            task_failure_code(unspecified, End::Failed as i32),
            Code::Unspecified
        );
        assert_eq!(
            task_failure_code(9_999, End::Cancelled as i32),
            Code::Cancelled
        );
        assert_eq!(
            task_failure_code(FailureCode::Application as i32, End::Cancelled as i32),
            Code::Application
        );
    }

    /// A restart keeps the execution timeout the workflow asked for.
    #[test]
    fn a_restart_carries_its_execution_timeout() {
        let issued = vec![kernel_command(
            WorkflowCommand::RestartFresh(crate::workflow::RestartFreshCommand {
                workflow_type: Some("checkout".into()),
                input: vec![],
                task_queue: None,
                timeout: Some(Duration::from_secs(3600)),
                retry_policy: None,
            }),
            "orders",
            false,
        )];
        let calls = commands(issued, vec![]);
        let Some(command::What::RestartFresh(restart)) = &calls[0].what else {
            panic!("{calls:?}");
        };
        assert_eq!(
            restart.execution_timeout,
            Some(duration(Duration::from_secs(3600)))
        );
    }

    /// The kernel command a workflow's child start or restart-fresh becomes,
    /// issued through the user-facing options.
    async fn issued_through_options(
        child: crate::workflow::ChildWorkflowOptions,
        restart: crate::workflow::RestartFreshOptions,
    ) -> (Option<kernel::RetryPolicy>, Option<kernel::RetryPolicy>) {
        let ctx = WorkflowContext::new(
            WorkflowExecution {
                workflow_id: "order-7".into(),
                run_id: "run-1".into(),
                workflow_type: "checkout".into(),
                attempt: 1,
                namespace: "contract".into(),
                task_queue: "orders".into(),
            },
            false,
        );
        ctx.start_child_workflow("ship", 7)
            .options(child)
            .await
            .unwrap();
        ctx.restart_fresh_with(8, Some(restart)).unwrap();
        let mut policies = ctx.take_commands().into_iter().map(|issued| {
            match kernel_command(issued, "orders", false).what {
                Some(command::What::StartChild(child)) => child.retry_policy,
                Some(command::What::RestartFresh(restart)) => restart.retry_policy,
                other => panic!("{other:?}"),
            }
        });
        let child = policies.next().unwrap();
        let restart = policies.next().unwrap();
        assert!(policies.next().is_none());
        (child, restart)
    }

    /// A child's and a restart-fresh's retry policy set on their options
    /// reaches the kernel commands as a workflow start sends one: delays and
    /// errors as given, and the count as given.
    #[tokio::test]
    async fn a_child_and_restart_fresh_retry_policy_reach_the_kernel() {
        use crate::task::RetryPolicy;
        let policy = RetryPolicy::default()
            .with_max_attempts(2)
            .with_initial_interval(Duration::from_millis(500))
            .with_max_interval(Duration::from_secs(9))
            .with_backoff_coefficient(1.5)
            .with_non_retryable_errors(["Declined"]);
        let expected = kernel::RetryPolicy {
            max_attempts: 2,
            first_delay: Some(duration(Duration::from_millis(500))),
            max_delay: Some(duration(Duration::from_secs(9))),
            delay_multiplier: 1.5,
            never_retry_types: vec!["Declined".into()],
            ..Default::default()
        };
        let (child, restart) = issued_through_options(
            crate::workflow::ChildWorkflowOptions::new().retry_policy(policy.clone()),
            crate::workflow::RestartFreshOptions::new().retry_policy(policy),
        )
        .await;
        assert_eq!(child, Some(expected.clone()));
        assert_eq!(restart, Some(expected));
    }

    /// A policy that leaves the count alone sends the default of 3; a count
    /// of 0 sends 0, retry without limit.
    #[tokio::test]
    async fn a_child_and_restart_fresh_retry_count_is_sent_as_a_workflow_start_sends_it() {
        use crate::task::RetryPolicy;
        let default_count = RetryPolicy::default().with_initial_interval(Duration::from_secs(2));
        let (child, restart) = issued_through_options(
            crate::workflow::ChildWorkflowOptions::new().retry_policy(default_count.clone()),
            crate::workflow::RestartFreshOptions::new().retry_policy(default_count),
        )
        .await;
        assert_eq!(child.unwrap().max_attempts, 3);
        assert_eq!(restart.unwrap().max_attempts, 3);

        let unlimited = RetryPolicy::default().with_max_attempts(0);
        let (child, restart) = issued_through_options(
            crate::workflow::ChildWorkflowOptions::new().retry_policy(unlimited.clone()),
            crate::workflow::RestartFreshOptions::new().retry_policy(unlimited),
        )
        .await;
        assert_eq!(child.unwrap().max_attempts, 0);
        assert_eq!(restart.unwrap().max_attempts, 0);
    }

    /// Without a retry policy on the options, none is sent: the child is not
    /// retried and the restarted-fresh run keeps its current policy.
    #[tokio::test]
    async fn a_child_and_restart_fresh_without_a_retry_policy_send_none() {
        let (child, restart) = issued_through_options(
            crate::workflow::ChildWorkflowOptions::new(),
            crate::workflow::RestartFreshOptions::new(),
        )
        .await;
        assert_eq!(child, None);
        assert_eq!(restart, None);
    }

    /// A child's and a restart's retry policies reach the kernel commands;
    /// without one, none is sent.
    #[test]
    fn child_and_restart_retry_policies_reach_the_kernel() {
        let policy = crate::task::RetryPolicy::default()
            .with_max_attempts(3)
            .with_initial_interval(Duration::from_secs(5))
            .with_max_interval(Duration::from_secs(60))
            .with_backoff_coefficient(1.5)
            .with_non_retryable_errors(["Declined"]);
        let expected = kernel::RetryPolicy {
            max_attempts: 3,
            first_delay: Some(duration(Duration::from_secs(5))),
            max_delay: Some(duration(Duration::from_secs(60))),
            delay_multiplier: 1.5,
            never_retry_types: vec!["Declined".into()],
            ..Default::default()
        };
        let child = |retry_policy| {
            WorkflowCommand::StartChildWorkflow(crate::workflow::StartChildWorkflowCommand {
                sequence: 1,
                workflow_id: "order-7-child-1".into(),
                workflow_type: "ship".into(),
                task_queue: String::new(),
                input: vec![],
                timeout: None,
                orphan_policy: CommandOrphanPolicy::Terminate,
                retry_policy,
            })
        };
        let restart = |retry_policy| {
            WorkflowCommand::RestartFresh(crate::workflow::RestartFreshCommand {
                workflow_type: None,
                input: vec![],
                task_queue: None,
                timeout: None,
                retry_policy,
            })
        };
        let policy_of = |issued: WorkflowCommand| match kernel_command(issued, "orders", false).what
        {
            Some(command::What::StartChild(child)) => child.retry_policy,
            Some(command::What::RestartFresh(restart)) => restart.retry_policy,
            other => panic!("{other:?}"),
        };
        assert_eq!(
            policy_of(child(Some(policy.clone()))),
            Some(expected.clone())
        );
        assert_eq!(policy_of(child(None)), None);
        assert_eq!(policy_of(restart(Some(policy))), Some(expected));
        assert_eq!(policy_of(restart(None)), None);
    }

    /// A task call's rate limit reaches the kernel's `RunTask`, and a call
    /// without one goes out with none; a call's own priority overrides the
    /// one its task declared.
    #[tokio::test]
    async fn a_task_calls_rate_limit_reaches_the_kernel() {
        use crate::worker::registration::{register_task_limits, DeclaredTaskLimits};
        register_task_limits(
            "ask_model",
            DeclaredTaskLimits {
                priority: Some(3),
                ..Default::default()
            },
        );
        let ctx = WorkflowContext::new(
            WorkflowExecution {
                workflow_id: "chat-1".into(),
                run_id: "run-1".into(),
                workflow_type: "support".into(),
                attempt: 1,
                namespace: "contract".into(),
                task_queue: "agents".into(),
            },
            false,
        );
        let _: crate::Result<String> = crate::workflow::drive(
            &ctx,
            ctx.execute_task("ask_model", "hi")
                .rate_limit("openai", 1_200)
                .priority(9),
        )
        .await;
        let _: crate::Result<String> =
            crate::workflow::drive(&ctx, ctx.execute_task("ask_model", "again")).await;

        let sent: Vec<(Option<(String, u64)>, u32)> = ctx
            .take_commands()
            .into_iter()
            .map(
                |issued| match kernel_command(issued, "agents", false).what {
                    Some(command::What::RunTask(task)) => (
                        task.rate_limit.map(|limit| (limit.key, limit.cost)),
                        task.priority,
                    ),
                    other => panic!("{other:?}"),
                },
            )
            .collect();
        assert_eq!(sent, [(Some(("openai".into(), 1_200)), 9), (None, 3)]);
    }

    /// A task call's headers reach the kernel's `RunTask` as JSON, a later one
    /// of the same name replacing an earlier one; a value that is not JSON
    /// fails the call and schedules nothing.
    #[tokio::test]
    async fn a_task_calls_headers_reach_the_kernel_as_json() {
        struct NotJson;
        impl serde::Serialize for NotJson {
            fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
                Err(serde::ser::Error::custom("not JSON"))
            }
        }
        let ctx = WorkflowContext::new(
            WorkflowExecution {
                workflow_id: "chat-3".into(),
                run_id: "run-1".into(),
                workflow_type: "support".into(),
                attempt: 1,
                namespace: "contract".into(),
                task_queue: "agents".into(),
            },
            false,
        );
        let llm = serde_json::json!({"kind": "llm", "provider": "openai", "model": "gpt-4o"});
        let _: crate::Result<String> = crate::workflow::drive(
            &ctx,
            ctx.execute_task("ask_model", "hi")
                .header("orcher.llm", serde_json::json!({"kind": "draft"}))
                .header("orcher.llm", &llm),
        )
        .await;
        let refused: crate::Result<String> = crate::workflow::drive(
            &ctx,
            ctx.execute_task("ask_model", "again").header("x", NotJson),
        )
        .await;
        assert!(
            matches!(refused, Err(crate::Error::Serialization(_))),
            "{refused:?}"
        );

        let sent: Vec<_> = ctx
            .take_commands()
            .into_iter()
            .map(
                |issued| match kernel_command(issued, "agents", false).what {
                    Some(command::What::RunTask(task)) => task.headers,
                    other => panic!("{other:?}"),
                },
            )
            .collect();
        assert_eq!(sent.len(), 1, "the refused call schedules nothing");
        let header = &sent[0]["orcher.llm"];
        assert_eq!(sent[0].len(), 1);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&header.data).unwrap(),
            llm
        );
        assert_eq!(header.metadata["encoding"], b"json");
    }

    /// Task calls with their own options join like any futures: each is
    /// scheduled with its own options, in the order they were made.
    #[tokio::test]
    async fn task_calls_with_options_join_like_any_futures() {
        let ctx = WorkflowContext::new(
            WorkflowExecution {
                workflow_id: "chat-2".into(),
                run_id: "run-1".into(),
                workflow_type: "support".into(),
                attempt: 1,
                namespace: "contract".into(),
                task_queue: "agents".into(),
            },
            false,
        );
        let calls = ["a", "b"].map(|question| {
            ctx.execute_task::<_, _, String>("ask_model", question)
                .rate_limit(format!("key-{question}"), 10)
        });
        let _ = crate::workflow::drive(&ctx, futures::future::try_join_all(calls)).await;

        let keys: Vec<String> = ctx
            .take_commands()
            .into_iter()
            .map(
                |issued| match kernel_command(issued, "agents", false).what {
                    Some(command::What::RunTask(task)) => task.rate_limit.expect("a limit").key,
                    other => panic!("{other:?}"),
                },
            )
            .collect();
        assert_eq!(keys, ["key-a", "key-b"]);
    }

    /// A task's priority, declared on `#[task(priority = ..)]` or set on the
    /// call's options, reaches the kernel's `RunTask`; a task with neither
    /// goes out at 0.
    #[tokio::test]
    async fn a_tasks_priority_reaches_the_kernel() {
        use crate::worker::registration::{register_task_limits, DeclaredTaskLimits};
        register_task_limits(
            "urgent_refund",
            DeclaredTaskLimits {
                priority: Some(7),
                ..Default::default()
            },
        );
        let ctx = WorkflowContext::new(
            WorkflowExecution {
                workflow_id: "order-7".into(),
                run_id: "run-1".into(),
                workflow_type: "checkout".into(),
                attempt: 1,
                namespace: "contract".into(),
                task_queue: "orders".into(),
            },
            false,
        );
        let _: crate::Result<u32> =
            crate::workflow::drive(&ctx, ctx.execute_task("urgent_refund", 1)).await;
        let _: crate::Result<u32> =
            crate::workflow::drive(&ctx, ctx.execute_task("plain_refund", 2)).await;
        #[allow(deprecated)]
        let _: crate::Result<u32> = crate::workflow::drive(
            &ctx,
            ctx.execute_task_with_options(
                "urgent_refund",
                3,
                crate::workflow::TaskOptions::default().with_priority(9),
            ),
        )
        .await;

        let priorities: Vec<u32> = ctx
            .take_commands()
            .into_iter()
            .map(
                |issued| match kernel_command(issued, "orders", false).what {
                    Some(command::What::RunTask(task)) => task.priority,
                    other => panic!("{other:?}"),
                },
            )
            .collect();
        assert_eq!(priorities, [7, 0, 9]);
    }

    /// A run the engine bound to the kernel's step-id scheme, with history
    /// lineage `lineage-1`.
    fn under_the_kernel(lineage: &str) -> RunActivation {
        let mut activation = started_as(1);
        if let Some(resolution::What::Started(started)) = &mut activation.resolutions[0].what {
            started.step_ids = kernel::StepIdScheme::Kernel as i32;
            started.history_lineage = lineage.into();
            started.random_seed =
                orcher_sdk_core::kernel::random::seed_for_lineage(lineage).to_vec();
        }
        activation
    }

    /// Every call of a run under the kernel's scheme reaches the kernel named
    /// as the kernel names it, numbered as it was named: a task, a timer, a
    /// child started without an id, an event wait and its deadline timer, each
    /// taking the next number, whether or not the code chose an id.
    #[tokio::test]
    async fn a_run_under_the_kernel_scheme_names_every_call_the_kernels_way() {
        let ctx = load(under_the_kernel("lineage-1"), "contract").unwrap().ctx;
        assert!(ctx.kernel_assigns_ids());

        // The one call that takes a chosen task id, which the kernel's scheme ignores.
        #[allow(deprecated)]
        let _: crate::Result<u32> = crate::workflow::drive(
            &ctx,
            ctx.execute_task_with_options(
                "charge",
                1,
                crate::workflow::TaskOptions::default().with_task_id("chosen"),
            ),
        )
        .await;
        let _ = crate::workflow::drive(&ctx, ctx.sleep(Duration::from_secs(1))).await;
        ctx.start_child_workflow("ship", 7).await.unwrap();
        let _: crate::Result<Option<u32>> = crate::workflow::drive(
            &ctx,
            ctx.wait_for_event_with_timeout("paid", Duration::from_secs(5)),
        )
        .await;

        let issued: Vec<Command> = ctx
            .take_commands()
            .into_iter()
            .map(|issued| kernel_command(issued, "orders", true))
            .collect();
        let calls = commands(issued, ctx.take_reached_steps());

        let named: Vec<(u64, String)> = calls
            .iter()
            .map(|call| {
                let id = match call.what.as_ref().unwrap() {
                    command::What::StartChild(child) => child.workflow_id.clone(),
                    _ => call.step_id.clone(),
                };
                (call.seq, id)
            })
            .collect();
        assert_eq!(
            named,
            [
                (0, "task-0".to_string()),
                (1, "timer-1".into()),
                (2, "lineage-1-child-2".into()),
                (3, "await-3".into()),
                (4, "timer-4".into()),
            ]
        );
        // As the kernel checks them: each id is the one its scheme assigns
        // a call of that kind with that number.
        use orcher_sdk_core::kernel::step_ids::{id_for, StepKind as Kernel};
        for call in &calls {
            let kind = match call.what.as_ref().unwrap() {
                command::What::RunTask(_) => Kernel::Task,
                command::What::StartTimer(_) => Kernel::Timer,
                command::What::StartChild(_) => Kernel::Child,
                command::What::AwaitEvent(_) => Kernel::AwaitEvent,
                other => panic!("an unexpected call {other:?}"),
            };
            if !call.step_id.is_empty() {
                assert_eq!(call.step_id, id_for(kind, call.seq), "{call:?}");
            }
        }
    }

    /// A step answered from history goes back numbered as the kernel named it.
    #[test]
    fn a_satisfied_step_under_the_kernel_scheme_keeps_its_number() {
        assert_eq!(satisfied(reached(StepKind::Timer, "timer-4")).seq, 4);
        assert_eq!(satisfied(reached(StepKind::Task, "task-12")).seq, 12);
        // An id of this SDK's own carries no number the kernel reads.
        assert_eq!(satisfied(reached(StepKind::Task, "charge_3")).seq, 0);
    }

    /// A child answered from history goes back numbered as it was started,
    /// whether the code named it or the kernel did.
    #[tokio::test]
    async fn a_satisfied_child_keeps_its_number() {
        let mut activation = with_history(&[("task-0", "1")], &[]);
        for child in ["order-7-receipt", "lineage-1-child-2"] {
            activation.resolutions.push(Resolution {
                step_id: child.into(),
                replaying: true,
                what: Some(resolution::What::Child(kernel::ChildSettled {
                    child_workflow_id: child.into(),
                    outcome: Some(Outcome {
                        result: Some(outcome::Result::Value(data(b"null".to_vec()))),
                        end: End::Completed as i32,
                        attempts: 1,
                    }),
                    ..Default::default()
                })),
                ..Default::default()
            });
        }
        let ctx = load(activation, "contract").unwrap().ctx;
        let _: crate::Result<u32> =
            crate::workflow::drive(&ctx, ctx.execute_task_by_name("charge", 1)).await;
        ctx.start_child_workflow("receipt", 7)
            .workflow_id("order-7-receipt")
            .await
            .unwrap();
        ctx.start_child_workflow("ship", 7).await.unwrap();
        let calls = calls_of(&ctx);
        let children: Vec<(u64, String, bool)> = calls
            .iter()
            .filter_map(|call| match call.what.as_ref()? {
                command::What::StartChild(child) => {
                    Some((call.seq, child.workflow_id.clone(), call.satisfied))
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            children,
            [
                (1, "order-7-receipt".to_string(), true),
                (2, "lineage-1-child-2".to_string(), true),
            ]
        );
    }

    /// The run's random values are the kernel's for its lineage, the values
    /// any SDK draws for it.
    #[tokio::test]
    async fn a_run_under_the_kernel_scheme_draws_the_kernels_values() {
        let ctx = load(under_the_kernel("lineage-1"), "contract").unwrap().ctx;
        let mut kernel = orcher_sdk_core::kernel::random::RunRandom::for_lineage("lineage-1");
        assert_eq!(ctx.random().uuid().to_string(), kernel.uuid());
        assert_eq!(ctx.random().random(), kernel.next_f64());
        assert_eq!(ctx.random().bool(), kernel.next_bool());
    }

    /// A run under this SDK's own scheme keeps this SDK's ids.
    #[tokio::test]
    async fn a_run_under_the_sdks_own_scheme_keeps_its_ids() {
        let ctx = load(started_as(1), "contract").unwrap().ctx;
        assert!(!ctx.kernel_assigns_ids());
        let _: crate::Result<u32> =
            crate::workflow::drive(&ctx, ctx.execute_task_by_name("charge", 1)).await;
        let _ = crate::workflow::drive(&ctx, ctx.sleep(Duration::from_secs(1))).await;
        let ids: Vec<String> = ctx
            .take_reached_steps()
            .into_iter()
            .map(|step| step.id)
            .collect();
        assert_eq!(ids, ["charge_0", "timer_1"]);
    }

    /// The kernel's scheme without a lineage to name children from, or a seed
    /// of the wrong size, is not a run this SDK can run.
    #[test]
    fn a_kernel_run_without_its_lineage_or_seed_is_refused() {
        let mut no_lineage = under_the_kernel("lineage-1");
        if let Some(resolution::What::Started(started)) = &mut no_lineage.resolutions[0].what {
            started.history_lineage.clear();
        }
        assert!(load(no_lineage, "contract").is_err());

        let mut short_seed = under_the_kernel("lineage-1");
        if let Some(resolution::What::Started(started)) = &mut short_seed.resolutions[0].what {
            started.random_seed.truncate(8);
        }
        assert!(load(short_seed, "contract").is_err());
    }

    /// A run under the kernel's scheme whose history settled each of
    /// `settled` (step id, JSON value) and holds the `patches` markers.
    fn with_history(settled: &[(&str, &str)], patches: &[&str]) -> RunActivation {
        let mut activation = under_the_kernel("lineage-1");
        for (step_id, value) in settled {
            activation.resolutions.push(Resolution {
                step_id: step_id.to_string(),
                replaying: true,
                what: Some(resolution::What::Step(kernel::StepSettled {
                    outcome: Some(Outcome {
                        result: Some(outcome::Result::Value(data(value.as_bytes().to_vec()))),
                        end: End::Completed as i32,
                        attempts: 1,
                    }),
                })),
                ..Default::default()
            });
        }
        activation.recorded_steps = settled.iter().map(|(id, _)| id.to_string()).collect();
        activation.recorded_patches = patches.iter().map(|p| p.to_string()).collect();
        activation
    }

    /// The calls the code made so far, as the activation's answer sends them.
    fn calls_of(ctx: &WorkflowContext) -> Vec<Command> {
        let issued = ctx
            .take_commands()
            .into_iter()
            .map(|issued| kernel_command(issued, "orders", true))
            .collect();
        commands(issued, ctx.take_reached_steps())
    }

    /// Each call as (seq, kind and id, satisfied), a patch as its answer.
    fn shown(calls: &[Command]) -> Vec<(u64, String, bool)> {
        calls
            .iter()
            .map(|call| {
                let what = match call.what.as_ref().unwrap() {
                    command::What::Patch(patch) => {
                        format!("patch {}={}", patch.patch_id, patch.taken)
                    }
                    command::What::RecordValue(_) => format!("value {}", call.step_id),
                    command::What::CompleteRun(_) => "complete".to_string(),
                    _ => call.step_id.clone(),
                };
                (call.seq, what, call.satisfied)
            })
            .collect()
    }

    /// A new run takes the new path; the answer goes before the step it
    /// guards, numbered as that step, and an id asked again repeats its
    /// answer without sending it again.
    #[tokio::test]
    async fn a_new_run_takes_the_patch() {
        let ctx = load(with_history(&[], &[]), "contract").unwrap().ctx;
        assert!(ctx.patched("fraud-check"));
        let _: crate::Result<bool> =
            crate::workflow::drive(&ctx, ctx.execute_task_by_name("check_fraud", 1)).await;
        assert!(ctx.patched("fraud-check"));
        assert_eq!(
            shown(&calls_of(&ctx)),
            [
                (0, "patch fraud-check=true".to_string(), false),
                (0, "task-0".to_string(), false),
            ]
        );
    }

    /// A run whose history records a step past the patch's place passed it on
    /// old code: it keeps the old path, the answer in its place among the
    /// steps read back.
    #[tokio::test]
    async fn a_run_past_the_patch_keeps_the_old_path() {
        let activation = with_history(&[("task-0", "1"), ("task-1", "2")], &[]);
        let ctx = load(activation, "contract").unwrap().ctx;
        let _: u32 = ctx.execute_task_by_name("charge", 1).await.unwrap();
        assert!(!ctx.patched("fraud-check"));
        let _: u32 = ctx.execute_task_by_name("ship", 1).await.unwrap();
        assert_eq!(
            shown(&calls_of(&ctx)),
            [
                (0, "task-0".to_string(), true),
                (1, "patch fraud-check=false".to_string(), false),
                (1, "task-1".to_string(), true),
            ]
        );
    }

    /// A run that has replayed all its history, a closure's value included,
    /// takes the new path; the value read back goes in its place, satisfied.
    #[tokio::test]
    async fn a_run_at_the_end_of_its_history_takes_the_patch() {
        let activation = with_history(&[("task-0", "1"), ("value-1", "7")], &[]);
        let ctx = load(activation, "contract").unwrap().ctx;
        let _: u32 = ctx.execute_task_by_name("charge", 1).await.unwrap();
        let read: u32 = ctx.execute("pick", || async { Ok(99u32) }).await.unwrap();
        assert_eq!(read, 7, "the value is read back, not run again");
        assert!(ctx.patched("fraud-check"));
        assert_eq!(
            shown(&calls_of(&ctx)),
            [
                (0, "task-0".to_string(), true),
                (1, "value value-1".to_string(), true),
                (2, "patch fraud-check=true".to_string(), false),
            ]
        );
    }

    /// In a verify activation (a release check's) a closure whose value the
    /// history records is read back, and one past the history is not run:
    /// the code waits there and nothing is issued for it.
    #[tokio::test]
    async fn a_verify_activation_runs_no_closure_past_the_history() {
        use std::sync::atomic::{AtomicU32, Ordering};
        use std::sync::Arc;
        let mut activation = with_history(&[("task-0", "1"), ("value-1", "7")], &[]);
        activation.mode = kernel::ActivationMode::Verify as i32;
        let ctx = load(activation, "contract").unwrap().ctx;
        let ran = Arc::new(AtomicU32::new(0));
        let _: u32 = ctx.execute_task_by_name("charge", 1).await.unwrap();
        let counted = Arc::clone(&ran);
        let read: u32 = ctx
            .execute("pick", move || async move {
                counted.fetch_add(1, Ordering::SeqCst);
                Ok(99u32)
            })
            .await
            .unwrap();
        assert_eq!(read, 7);
        let counted = Arc::clone(&ran);
        let past: crate::Result<u32> = crate::workflow::drive(
            &ctx,
            ctx.execute("charge", move || async move {
                counted.fetch_add(1, Ordering::SeqCst);
                Ok(1u32)
            }),
        )
        .await;
        assert!(past.is_err() || ctx.waiting().is_some(), "{past:?}");
        assert_eq!(ran.load(Ordering::SeqCst), 0, "no closure ran");
        assert!(ctx.take_commands().is_empty());
    }

    /// On an ordinary activation the same closure runs.
    #[tokio::test]
    async fn an_ordinary_activation_runs_a_closure_past_the_history() {
        let activation = with_history(&[("task-0", "1")], &[]);
        let ctx = load(activation, "contract").unwrap().ctx;
        let _: u32 = ctx.execute_task_by_name("charge", 1).await.unwrap();
        let value: u32 = ctx.execute("charge", || async { Ok(5u32) }).await.unwrap();
        assert_eq!(value, 5);
    }

    /// A run whose history holds the patch's marker takes the new path,
    /// wherever the code asks.
    #[tokio::test]
    async fn a_recorded_marker_answers_true() {
        let activation = with_history(&[("task-0", "1"), ("task-1", "2")], &["fraud-check"]);
        let ctx = load(activation, "contract").unwrap().ctx;
        assert!(ctx.patched("fraud-check"));
        assert!(!ctx.patched("other"));
    }

    /// An answer given before the run ends goes ahead of the command that
    /// ends it.
    #[test]
    fn a_patch_goes_ahead_of_the_end_of_the_run() {
        let end = Command {
            what: Some(command::What::CompleteRun(kernel::CompleteRun::default())),
            ..Default::default()
        };
        let patch = ReachedStep {
            kind: StepKind::Patch,
            id: "fraud-check".into(),
            called: Called::Patch {
                taken: true,
                sequence: 3,
            },
            sequence: None,
        };
        assert_eq!(
            shown(&commands(vec![end], vec![patch])),
            [
                (3, "patch fraud-check=true".to_string(), false),
                (0, "complete".to_string(), false),
            ]
        );
    }

    /// Each event a run sends is its own step: sent twice with one number,
    /// the engine took the second for the first again and dropped it.
    #[test]
    fn each_sent_event_carries_its_own_number() {
        use crate::workflow::SendEventCommand;
        let send = |sequence: u64| {
            kernel_command(
                WorkflowCommand::SendEvent(SendEventCommand {
                    sequence,
                    workflow_id: "child".to_string(),
                    event_name: "step".to_string(),
                    data: b"1".to_vec(),
                }),
                "orders",
                true,
            )
        };
        let numbers: Vec<u64> = [3, 5, 7].into_iter().map(|seq| send(seq).seq).collect();
        assert_eq!(numbers, vec![3, 5, 7]);
    }

    /// A run of many parallel branches replays in time that grows with the
    /// branches, not their square: handing a branch its outcome wakes that
    /// branch alone. Before, 2,000 branches took seconds.
    #[tokio::test]
    async fn many_parallel_branches_replay_quickly() {
        let branches = 2_000;
        let ids: Vec<String> = (0..branches).map(|i| format!("task-{i}")).collect();
        let settled: Vec<(&str, &str)> = ids.iter().map(|id| (id.as_str(), "1")).collect();
        let ctx = load(with_history(&settled, &[]), "contract").unwrap().ctx;
        let started = std::time::Instant::now();
        let calls: Vec<_> = (0..branches)
            .map(|_| ctx.execute_task_by_name::<u32, u32>("charge", 1))
            .collect();
        let results: crate::Result<Vec<u32>> =
            crate::workflow::drive(&ctx, futures::future::try_join_all(calls)).await;
        assert_eq!(results.unwrap(), vec![1; branches]);
        let took = started.elapsed();
        assert!(
            took < Duration::from_secs(3),
            "{branches} branches took {took:?}"
        );
    }

    /// Two waits on one child, in a run the worker holds, are both handed
    /// the child's outcome when it comes.
    #[tokio::test]
    async fn two_waits_on_one_child_both_go_on() {
        let ctx = load(under_the_kernel("lineage-1"), "contract").unwrap().ctx;
        let child = ctx.start_child_workflow("ship", 7).await.unwrap();
        let again = child.clone();
        let key = "child:lineage-1-child-0".to_string();
        let mut running = Box::pin(async move {
            futures::future::try_join(child.result::<u32>(), again.result::<u32>()).await
        });
        let first = crate::workflow::drive(&ctx, &mut running).await;
        assert!(first.is_err(), "{first:?}");

        ctx.record_resolved_order(key.clone(), 2);
        ctx.inject_step_result(key, b"7".to_vec());
        ctx.continue_activation();
        let second = crate::workflow::drive(&ctx, &mut running).await;
        assert_eq!(second.unwrap(), (7, 7));
    }
}
