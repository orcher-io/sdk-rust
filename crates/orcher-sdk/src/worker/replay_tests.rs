//! Replay determinism, driven through the runtime as the worker host drives
//! it: each activation resolved into the kernel protocol and answered.
//!
//! A small in-memory engine journals what each activation asks for, resolves
//! it, and hands the grown journal to the next activation, the way the engine
//! does. Every activation re-runs the workflow from the start against that
//! journal, so a step id or a clock reading that depends on how far the run
//! had got shows up as a difference between activations.
//!
//! With `ORCHER_TEST_LIVE_RUNS` set to a number of runs, the runtime holds
//! runs' code between activations, and the engine sends a run the runtime
//! holds as sdk-core does: a continuation carrying only the new outcomes,
//! with the calls of earlier activations put ahead of the answer. CI runs
//! these tests both ways.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use orcher_proto::kernel::v1::{
    self as kernel, command, run_activation_result, ProtocolErrorKind, Resolution, RunActivation,
    RunActivationResult,
};
use orcher_proto::orcher::v1::journal_entry::Attributes;
use orcher_proto::orcher::v1::{
    ChildWorkflowExecutionCompletedEventAttributes, ChildWorkflowExecutionStartedEventAttributes,
    EntryType, EventReceivedEventAttributes, JournalEntry, PatchRecordedEventAttributes,
    PollWorkflowExecutionResponse, StepCompletedEventAttributes, TaskScheduledEventAttributes,
    TimerFiredEventAttributes, TimerStartedEventAttributes, UpdateAcceptedEventAttributes,
    WorkflowExecutionCancelRequestedEventAttributes, WorkflowExecutionStartedEventAttributes,
};
use orcher_proto::prost::Message;
use orcher_sdk_core::kernel::encoded;
// What core turns the SDK's answer into for the engine: the replay check's
// view of an answer, read here as core's own result, never built.
use orcher_sdk_core::{Command, DeterminismViolation, ExecutionResult};

use crate::payload::Payload;
use crate::worker::registration::WorkflowHandlerFn;
use crate::worker::runtime::{ExecutionRuntime, RuntimeConfig};
use crate::workflow::WorkflowContext;

/// Where the fake engine's clock starts: 2020-09-13, nowhere near the wall
/// clock, so a reading taken from the wall clock cannot pass for it.
const ENGINE_EPOCH_MS: i64 = 1_600_000_000_000;
/// How far the fake engine's clock moves between two journal entries.
const ENTRY_GAP_MS: i64 = 7_000;

/// The live runs the tests' runtimes hold: `ORCHER_TEST_LIVE_RUNS`, else
/// none.
fn test_live_runs() -> usize {
    std::env::var("ORCHER_TEST_LIVE_RUNS")
        .ok()
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(0)
}

/// What sdk-core keeps of a run the worker holds: the calls of its earlier
/// activations, satisfied, and the last outcome its code was given.
struct HeldByCore {
    calls: Vec<kernel::Command>,
    last: Resolution,
}

/// An engine that journals and resolves whatever an activation asks for.
struct FakeEngine {
    journal: Vec<JournalEntry>,
    clock_ms: i64,
    /// As sdk-core keeps it for a run the worker holds; unset while it holds
    /// none.
    held: Mutex<Option<HeldByCore>>,
    /// Whether each activation went out as a continuation the worker took.
    continued: Mutex<Vec<bool>>,
}

impl FakeEngine {
    fn new() -> Self {
        let mut engine = Self {
            journal: Vec::new(),
            clock_ms: ENGINE_EPOCH_MS,
            held: Mutex::new(None),
            continued: Mutex::new(Vec::new()),
        };
        engine.append(
            EntryType::WorkflowExecutionStarted,
            Attributes::WorkflowExecutionStarted(WorkflowExecutionStartedEventAttributes {
                workflow_type: "under_test".into(),
                ..Default::default()
            }),
        );
        engine
    }

    fn append(&mut self, entry_type: EntryType, attributes: Attributes) {
        let at = self.clock_ms;
        self.clock_ms += ENTRY_GAP_MS;
        self.journal.push(JournalEntry {
            entry_id: self.journal.len() as i64 + 1,
            timestamp: Some(orcher_proto::prost_types::Timestamp {
                seconds: at / 1000,
                nanos: ((at % 1000) * 1_000_000) as i32,
            }),
            entry_type: entry_type as i32,
            attributes: Some(attributes),
            ..Default::default()
        });
    }

    /// Delivers an event, as a client's SendEvent would.
    fn deliver_event(&mut self, name: &str, payload: impl serde::Serialize) {
        self.append(
            EntryType::EventReceived,
            Attributes::EventReceived(EventReceivedEventAttributes {
                event_name: name.into(),
                payload: serde_json::to_vec(&payload).unwrap(),
                ..Default::default()
            }),
        );
    }

    /// Journals an update the worker answered, where the engine took the
    /// answer.
    fn record_update(&mut self, id: &str, name: &str, args: impl serde::Serialize) {
        self.append(
            EntryType::UpdateAccepted,
            Attributes::UpdateAccepted(UpdateAcceptedEventAttributes {
                update_id: id.into(),
                update_type: name.into(),
                args: serde_json::to_vec(&args).unwrap(),
                ..Default::default()
            }),
        );
    }

    /// Records a request to cancel the run.
    fn request_cancel(&mut self) {
        self.append(
            EntryType::WorkflowExecutionCancelRequested,
            Attributes::WorkflowExecutionCancelRequested(
                WorkflowExecutionCancelRequestedEventAttributes::default(),
            ),
        );
    }

    /// When the entry at `index` was recorded, in whole seconds.
    fn entry_secs(&self, index: usize) -> i64 {
        self.journal[index].timestamp.as_ref().unwrap().seconds
    }

    /// The next activation, encoded as the engine sends it: what a recorded
    /// run holds, and what core's replay tools take.
    fn activation(&self) -> Vec<u8> {
        PollWorkflowExecutionResponse {
            workflow_id: "wf-replay".into(),
            execution_id: "run-replay".into(),
            workflow_type: "under_test".into(),
            task_queue: "replay".into(),
            input: b"null".to_vec(),
            journal: self.journal.clone(),
            attempt: 1,
            ..Default::default()
        }
        .encode_to_vec()
    }

    /// Journal and resolve what an activation asked for. A task's result is
    /// its own step id and a child's is its workflow id, so a workflow handed
    /// another step's result says so in its output.
    fn apply(&mut self, commands: &[Command]) {
        for command in commands {
            match command {
                Command::ScheduleTask(cmd) => {
                    self.append(
                        EntryType::TaskScheduled,
                        Attributes::TaskScheduled(TaskScheduledEventAttributes {
                            task_id: cmd.task_id.clone(),
                            task_type: cmd.task_type.clone(),
                            ..Default::default()
                        }),
                    );
                    self.append(
                        EntryType::StepCompleted,
                        Attributes::StepCompleted(StepCompletedEventAttributes {
                            step_name: cmd.task_id.clone(),
                            result: serde_json::to_vec(&cmd.task_id).unwrap(),
                            ..Default::default()
                        }),
                    );
                }
                Command::StartTimer(cmd) => {
                    self.append(
                        EntryType::TimerStarted,
                        Attributes::TimerStarted(TimerStartedEventAttributes {
                            timer_id: cmd.timer_id.clone(),
                            ..Default::default()
                        }),
                    );
                    self.append(
                        EntryType::TimerFired,
                        Attributes::TimerFired(TimerFiredEventAttributes {
                            timer_id: cmd.timer_id.clone(),
                            ..Default::default()
                        }),
                    );
                }
                Command::StartChildWorkflow(cmd) => {
                    self.append(
                        EntryType::ChildWorkflowExecutionStarted,
                        Attributes::ChildWorkflowExecutionStarted(
                            ChildWorkflowExecutionStartedEventAttributes {
                                workflow_id: cmd.workflow_id.clone(),
                                workflow_type: cmd.workflow_type.clone(),
                                ..Default::default()
                            },
                        ),
                    );
                    self.append(
                        EntryType::ChildWorkflowExecutionCompleted,
                        Attributes::ChildWorkflowExecutionCompleted(
                            ChildWorkflowExecutionCompletedEventAttributes {
                                workflow_id: cmd.workflow_id.clone(),
                                result: serde_json::to_vec(&cmd.workflow_id).unwrap(),
                                ..Default::default()
                            },
                        ),
                    );
                }
                Command::RecordPatch(cmd) => {
                    self.append(
                        EntryType::PatchRecorded,
                        Attributes::PatchRecorded(PatchRecordedEventAttributes {
                            patch_id: cmd.patch_id.clone(),
                            ..Default::default()
                        }),
                    );
                }
                Command::RecordStepResult(cmd) => {
                    self.append(
                        EntryType::StepCompleted,
                        Attributes::StepCompleted(StepCompletedEventAttributes {
                            step_name: cmd.step_name.clone(),
                            step_type: cmd.step_type,
                            result: cmd.result.clone(),
                            ..Default::default()
                        }),
                    );
                }
                _ => {}
            }
        }
    }
}

/// A step an activation issued: its kind, its id, and the work it names.
type Issued = (&'static str, String, String);

fn issued_steps(commands: &[Command]) -> Vec<Issued> {
    commands
        .iter()
        .filter_map(|command| match command {
            Command::ScheduleTask(c) => Some(("task", c.task_id.clone(), c.task_type.clone())),
            Command::StartTimer(c) => Some(("timer", c.timer_id.clone(), String::new())),
            Command::StartChildWorkflow(c) => {
                Some(("child", c.workflow_id.clone(), c.workflow_type.clone()))
            }
            Command::RecordStepResult(c) => Some(("closure", c.step_name.clone(), String::new())),
            _ => None,
        })
        .collect()
}

fn completion(result: &ExecutionResult) -> Option<serde_json::Value> {
    result.commands.iter().find_map(|command| match command {
        Command::CompleteWorkflow(c) => Some(serde_json::from_slice(&c.result.data).unwrap()),
        _ => None,
    })
}

/// The runtime's answer to a recorded activation, with what it goes to the
/// engine as.
struct Answered {
    result: ExecutionResult,
    recorded: Vec<u8>,
    answer: Vec<u8>,
}

impl std::ops::Deref for Answered {
    type Target = ExecutionResult;

    fn deref(&self) -> &ExecutionResult {
        &self.result
    }
}

impl Answered {
    /// What core's determinism check, the one the worker runs before it
    /// sends an answer, finds in this one against the history it answers.
    fn violations(&self) -> Vec<DeterminismViolation> {
        encoded::check_recorded(&self.recorded, &self.answer).expect("core checks the answer")
    }
}

/// An activation resolved into the kernel protocol, as the worker host hands
/// it to the language.
fn resolved(recorded: &[u8]) -> RunActivation {
    let bytes = encoded::resolve_recorded(recorded, "default").expect("the activation resolves");
    let mut activation = RunActivation::decode(bytes.as_slice()).expect("a RunActivation");
    // sdk-core tells a worker with live runs to hold each run while it has a
    // place for it, as it does here; a worker without them reads nothing.
    activation.hold = true;
    activation
}

/// Two resolutions of one outcome, as two activations carry it: whether the
/// run had seen it before aside.
fn same_resolution(a: &Resolution, b: &Resolution) -> bool {
    let (mut a, mut b) = (a.clone(), b.clone());
    a.replaying = false;
    b.replaying = false;
    a == b
}

/// Whether an answer goes on with the run: commands, none of which ends it.
fn goes_on(answer: &RunActivationResult) -> bool {
    match &answer.outcome {
        Some(run_activation_result::Outcome::Commands(commands)) => {
            !commands.commands.iter().any(|call| {
                matches!(
                    call.what,
                    Some(
                        command::What::CompleteRun(_)
                            | command::What::FailRun(_)
                            | command::What::EndCancelled(_)
                            | command::What::RestartFresh(_)
                    )
                )
            })
        }
        _ => false,
    }
}

impl FakeEngine {
    /// The runtime's answer to the journal's activation, sent as sdk-core
    /// sends it: as a continuation of the run the runtime holds, if sdk-core
    /// holds it there, with the calls of earlier activations put ahead of the
    /// answer.
    async fn run(&self, runtime: &ExecutionRuntime, full: RunActivation) -> RunActivationResult {
        let held = self.held.lock().unwrap().take();
        // sdk-core resumes only after an outcome still where it was.
        let held = held.filter(|held| {
            full.resolutions
                .iter()
                .find(|r| r.sequence == held.last.sequence)
                .is_some_and(|r| same_resolution(r, &held.last))
        });
        let last = full.resolutions.iter().max_by_key(|r| r.sequence).cloned();
        let (mut answer, earlier) = match held {
            Some(held) => {
                let continuation = RunActivation {
                    resolutions: full
                        .resolutions
                        .iter()
                        .filter(|r| r.sequence > held.last.sequence)
                        .cloned()
                        .collect(),
                    continues: true,
                    resumes_after: held.last.sequence,
                    ..full.clone()
                };
                let answer = runtime.run_activation(continuation).await;
                let not_held = matches!(
                    &answer.outcome,
                    Some(run_activation_result::Outcome::ProtocolError(e))
                        if e.kind == ProtocolErrorKind::RunNotHeld as i32
                );
                self.continued.lock().unwrap().push(!not_held);
                if not_held {
                    (runtime.run_activation(full).await, None)
                } else {
                    (answer, Some(held.calls))
                }
            }
            None => {
                self.continued.lock().unwrap().push(false);
                (runtime.run_activation(full).await, None)
            }
        };
        if let Some(earlier) = earlier {
            let calls = match &mut answer.outcome {
                Some(run_activation_result::Outcome::Commands(commands)) => {
                    Some(&mut commands.commands)
                }
                _ => answer
                    .calls_before_failure
                    .as_mut()
                    .map(|commands| &mut commands.commands),
            };
            if let Some(calls) = calls {
                let new = std::mem::take(calls);
                *calls = earlier.into_iter().chain(new).collect();
            }
        }
        // What sdk-core keeps of the run, from the answer it was sent.
        if runtime.holds_runs() && goes_on(&answer) {
            if let (Some(run_activation_result::Outcome::Commands(commands)), Some(last)) =
                (&answer.outcome, last)
            {
                *self.held.lock().unwrap() = Some(HeldByCore {
                    calls: commands
                        .commands
                        .iter()
                        .cloned()
                        .map(|mut call| {
                            call.satisfied = true;
                            call
                        })
                        .collect(),
                    last,
                });
            }
        }
        answer
    }

    /// Whether each activation so far went out as a continuation the
    /// runtime took.
    fn continued(&self) -> Vec<bool> {
        self.continued.lock().unwrap().clone()
    }
}

/// The runtime's answer to an activation, as the worker host hands it over:
/// the activation resolved into the kernel protocol, the answer turned into
/// what goes to the engine.
async fn answer(runtime: &ExecutionRuntime, recorded: Vec<u8>) -> Answered {
    let answer = runtime
        .run_activation(resolved(&recorded))
        .await
        .encode_to_vec();
    answered(recorded, answer)
}

/// An answer to a recorded activation, with what it goes to the engine as.
fn answered(recorded: Vec<u8>, answer: Vec<u8>) -> Answered {
    let result =
        encoded::execution_result("run-replay", &answer).expect("the kernel takes the answer");
    Answered {
        result,
        recorded,
        answer,
    }
}

/// Run one activation and hold it to what the worker's driver checks: no
/// failure, no step id the journal recorded reissued for other work, and no
/// recorded step left unreached by an activation that issues new work or ends
/// the workflow.
async fn activate(runtime: &ExecutionRuntime, engine: &FakeEngine) -> ExecutionResult {
    let recorded = engine.activation();
    let answer = engine.run(runtime, resolved(&recorded)).await;
    let answered = answered(recorded, answer.encode_to_vec());
    let result = &answered.result;
    if let Some(error) = &result.error {
        panic!(
            "the activation failed ({:?}): {}",
            error.error_type, error.message
        );
    }
    assert!(result.successful);
    assert!(
        result.reached_steps.is_some(),
        "the activation does not report the steps it reached"
    );
    let violations = answered.violations();
    assert!(
        violations.is_empty(),
        "the activation does not replay its journal: {violations:?}"
    );
    answered.result
}

/// Drive a workflow to completion, one activation per journal state. Returns
/// every step each activation issued, and the output.
async fn run_to_completion(
    runtime: &ExecutionRuntime,
    engine: &mut FakeEngine,
) -> (Vec<Issued>, serde_json::Value) {
    let mut issued = Vec::new();
    for _ in 0..16 {
        let result = activate(runtime, engine).await;
        issued.extend(issued_steps(&result.commands));
        // Journaled whether or not the workflow finished: a completion
        // carries the results of the closures it ran.
        engine.apply(&result.commands);
        if let Some(output) = completion(&result) {
            return (issued, output);
        }
    }
    panic!("the workflow did not complete; it issued {issued:?}");
}

async fn runtime_with(handler: WorkflowHandlerFn) -> ExecutionRuntime {
    runtime_holding(handler, test_live_runs()).await
}

/// A runtime running `handler` that holds up to `live_runs` runs' code.
async fn runtime_holding(handler: WorkflowHandlerFn, live_runs: usize) -> ExecutionRuntime {
    let runtime = ExecutionRuntime::new(RuntimeConfig {
        max_live_runs: live_runs,
        ..RuntimeConfig::default()
    });
    runtime
        .register_workflow_handler("under_test", handler)
        .await;
    runtime
}

fn output_of<T: serde::Serialize>(value: T) -> crate::Result<Payload> {
    Ok(Payload::new_data(serde_json::to_vec(&value).unwrap()))
}

#[tokio::test]
async fn a_replayed_workflow_issues_every_step_under_the_id_it_first_had() {
    let handler: WorkflowHandlerFn = Arc::new(|ctx: WorkflowContext, _input| {
        Box::pin(async move {
            // A task and a timer in flight together, then a child, a closure
            // and another task, each after the one before it has finished.
            let (a, slept) = futures::join!(
                ctx.execute_task_by_name::<u32, String>("step_a", 1),
                ctx.sleep(Duration::from_secs(5)),
            );
            let a = a?;
            slept?;
            let child: String = ctx.execute_child_workflow("child_wf", ()).await?;
            let closure: String = ctx
                .execute("closure_c", || async { Ok("closure ran".to_string()) })
                .await?;
            let b: String = ctx.execute_task_by_name("step_b", 2).await?;
            output_of(vec![a, child, closure, b])
        })
    });
    let runtime = runtime_with(handler).await;
    let mut engine = FakeEngine::new();

    let (issued, output) = run_to_completion(&runtime, &mut engine).await;

    // One counter for every kind of step, each id drawn once, whatever the
    // activation: the first run and every replay agree on all of them.
    assert_eq!(
        issued,
        vec![
            ("task", "step_a_0".to_string(), "step_a".to_string()),
            ("timer", "timer_1".to_string(), String::new()),
            (
                "child",
                "wf-replay-child-2".to_string(),
                "child_wf".to_string()
            ),
            ("closure", "closure_c_3".to_string(), String::new()),
            ("task", "step_b_4".to_string(), "step_b".to_string()),
        ],
        "each step is issued once, under one id"
    );
    // Each step got its own result back.
    assert_eq!(
        output,
        serde_json::json!(["step_a_0", "wf-replay-child-2", "closure ran", "step_b_4"])
    );

    // Replayed from the finished journal, as a worker that never saw the run
    // does: nothing is issued again, and the result is the same.
    let replay = activate(&runtime, &engine).await;
    assert_eq!(issued_steps(&replay.commands), Vec::<Issued>::new());
    assert_eq!(completion(&replay), Some(output));
}

/// A saga whose steps all succeed never compensates. Each step suspends the
/// workflow the first time it runs (its task is scheduled and the activation
/// ends); a suspension is control flow, not a failure, and must not trigger
/// the compensations of the steps before it.
#[tokio::test]
async fn a_healthy_saga_completes_without_compensating() {
    let handler: WorkflowHandlerFn = Arc::new(|ctx: WorkflowContext, _input| {
        Box::pin(async move {
            let mut saga = crate::workflow::Saga::new();
            let charged: String = saga
                .add_step(&ctx, "charge_payment", 10u32)
                .with_compensation("refund_payment")
                .execute()
                .await?;
            let reserved: String = saga
                .add_step(&ctx, "reserve_stock", 1u32)
                .with_compensation("release_stock")
                .execute()
                .await?;
            saga.commit();
            output_of(vec![charged, reserved])
        })
    });
    let runtime = runtime_with(handler).await;
    let mut engine = FakeEngine::new();

    let (issued, _output) = run_to_completion(&runtime, &mut engine).await;

    let task_types: Vec<&str> = issued
        .iter()
        .filter(|(kind, _, _)| *kind == "task")
        .map(|(_, _, task_type)| task_type.as_str())
        .collect();
    assert_eq!(
        task_types,
        ["charge_payment", "reserve_stock"],
        "a healthy saga ran a compensation"
    );
}

/// A step's compensation given its own input runs with that input, not the
/// action's.
#[tokio::test]
async fn a_saga_step_compensates_with_its_own_input() {
    let handler: WorkflowHandlerFn = Arc::new(|ctx: WorkflowContext, _input| {
        Box::pin(async move {
            let mut saga = crate::workflow::Saga::new();
            let held: String = saga
                .add_step(&ctx, "hold_room", "trip-1".to_string())
                .with_compensation_input("release_room", "hold-code-7".to_string())
                .execute()
                .await?;
            let charged: String = saga
                .add_step(&ctx, "charge_card", "trip-1".to_string())
                .with_compensation("refund_card")
                .execute()
                .await?;
            // As when a later step fails.
            saga.compensate(&ctx).await?;
            output_of(vec![held, charged])
        })
    });
    let runtime = runtime_with(handler).await;
    let mut engine = FakeEngine::new();

    let mut inputs = Vec::new();
    for _ in 0..16 {
        let result = activate(&runtime, &engine).await;
        for command in &result.commands {
            if let Command::ScheduleTask(c) = command {
                inputs.push((
                    c.task_type.clone(),
                    serde_json::from_slice::<String>(&c.input[0].data).unwrap(),
                ));
            }
        }
        engine.apply(&result.commands);
        if completion(&result).is_some() {
            break;
        }
    }

    assert_eq!(
        inputs,
        [
            ("hold_room".to_string(), "trip-1".to_string()),
            ("charge_card".to_string(), "trip-1".to_string()),
            ("refund_card".to_string(), "trip-1".to_string()),
            ("release_room".to_string(), "hold-code-7".to_string()),
        ]
    );
}

/// A compensation input that cannot be encoded stops the step before its
/// action runs, since the step could not be undone.
#[tokio::test]
async fn a_saga_step_whose_compensation_input_cannot_be_encoded_does_not_run() {
    struct Unencodable;
    impl serde::Serialize for Unencodable {
        fn serialize<S: serde::Serializer>(&self, _: S) -> std::result::Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("deliberately unencodable"))
        }
    }
    let handler: WorkflowHandlerFn = Arc::new(|ctx: WorkflowContext, _input| {
        Box::pin(async move {
            let mut saga = crate::workflow::Saga::new();
            let refused = saga
                .add_step(&ctx, "hold_room", "trip-1".to_string())
                .with_compensation_input("release_room", Unencodable)
                .execute::<String>()
                .await;
            match refused {
                Err(crate::Error::Serialization(message)) => output_of(message),
                other => panic!("expected a serialization error, got {other:?}"),
            }
        })
    });
    let runtime = runtime_with(handler).await;
    let mut engine = FakeEngine::new();

    let (issued, output) = run_to_completion(&runtime, &mut engine).await;

    assert_eq!(issued, Vec::<Issued>::new(), "the action ran anyway");
    let message = output.as_str().unwrap();
    assert!(message.contains("release_room"), "{message}");
    assert!(message.contains("deliberately unencodable"), "{message}");
}

#[tokio::test]
async fn workflow_time_comes_from_the_journal_and_is_the_same_on_every_replay() {
    let readings: Arc<Mutex<Vec<(&'static str, i64)>>> = Arc::default();
    let seen = Arc::clone(&readings);
    let handler: WorkflowHandlerFn = Arc::new(move |ctx: WorkflowContext, _input| {
        let seen = Arc::clone(&seen);
        Box::pin(async move {
            let read = |label: &'static str, value: i64| {
                seen.lock().unwrap().push((label, value));
                value
            };
            let started = read("started", ctx.time().now());
            ctx.execute_task_by_name::<u32, String>("step_a", 1).await?;
            let after_task = read("after task", ctx.time().now());
            ctx.sleep(Duration::from_secs(60)).await?;
            let after_timer = read("after timer", ctx.time().now());
            ctx.execute("closure_c", || async { Ok(1u32) }).await?;
            let after_closure = read("after closure", ctx.time().now());
            let elapsed = read("elapsed", ctx.time().elapsed_secs() as i64);
            output_of(vec![
                started,
                after_task,
                after_timer,
                after_closure,
                elapsed,
            ])
        })
    });
    // Replays every activation, which is what it checks: see
    // `a_held_run_reads_each_time_once_where_a_replay_reads_it` for a run held.
    let runtime = runtime_holding(handler, 0).await;
    let mut engine = FakeEngine::new();

    let (_, output) = run_to_completion(&runtime, &mut engine).await;

    // Journal entries: 0 started, 1 task scheduled, 2 task completed,
    // 3 timer started, 4 timer fired, 5 closure recorded.
    let started = engine.entry_secs(0);
    let task_completed = engine.entry_secs(2);
    let timer_fired = engine.entry_secs(4);
    // A closure runs inline, so it moves nothing: the activation that ran it
    // and the replays that read its journaled result must agree.
    let expected = serde_json::json!([
        started,
        task_completed,
        timer_fired,
        timer_fired,
        timer_fired - started
    ]);
    assert_eq!(output, expected, "time is read from the journal");

    // Every activation that got as far as a reading took the same one.
    let readings = readings.lock().unwrap().clone();
    assert!(readings.len() > 5, "the workflow ran more than once");
    for (label, value) in &readings {
        let first = readings.iter().find(|(l, _)| l == label).map(|(_, v)| v);
        assert_eq!(Some(value), first, "{label} differs between activations");
    }

    // Replayed later against the same journal, it reads the same times: the
    // wall clock has moved on and the workflow's clock has not.
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    let replay = activate(&runtime, &engine).await;
    assert_eq!(completion(&replay), Some(expected));
}

#[tokio::test]
async fn a_closure_before_a_suspension_runs_once_and_is_journaled_before_it() {
    let runs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&runs);
    let handler: WorkflowHandlerFn = Arc::new(move |ctx: WorkflowContext, _input| {
        let counted = Arc::clone(&counted);
        Box::pin(async move {
            let value: u32 = ctx
                .execute("closure_c", move || async move {
                    Ok(counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst) as u32 + 7)
                })
                .await?;
            ctx.sleep(Duration::from_secs(5)).await?;
            output_of(value)
        })
    });
    let runtime = runtime_with(handler).await;
    let mut engine = FakeEngine::new();

    let (issued, output) = run_to_completion(&runtime, &mut engine).await;

    assert_eq!(
        runs.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "the closure ran once"
    );
    assert_eq!(
        output,
        serde_json::json!(7),
        "its first result is the one kept"
    );
    // Reported with the activation that ran it, ahead of the timer it suspended on.
    assert_eq!(
        issued,
        vec![
            ("closure", "closure_c_0".to_string(), String::new()),
            ("timer", "timer_1".to_string(), String::new()),
        ]
    );

    // A worker replaying the finished journal reads the result back.
    let replay = activate(&runtime, &engine).await;
    assert_eq!(issued_steps(&replay.commands), Vec::<Issued>::new());
    assert_eq!(completion(&replay), Some(output));
    assert_eq!(
        runs.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "not run on replay"
    );
}

/// A status watch: wait for a `status` event with a deadline, apply what came
/// (or nothing) with a task, and escalate after `quiet_cap` rounds in a row
/// with no event. The fake engine fires every timer at once.
fn status_watch(quiet_cap: u32) -> WorkflowHandlerFn {
    Arc::new(move |ctx: WorkflowContext, _input| {
        Box::pin(async move {
            let mut quiet = 0;
            for round in 1u32.. {
                let ev: Option<String> = ctx
                    .wait_for_event_with_timeout("status", Duration::from_secs(4))
                    .await?;
                let _: String = ctx.execute_task_by_name("applyStatus", round).await?;
                quiet = if ev.is_some() { 0 } else { quiet + 1 };
                if quiet >= quiet_cap {
                    let _: String = ctx.execute_task_by_name("escalate", round).await?;
                    return output_of(format!("escalated at round {round}"));
                }
            }
            unreachable!()
        })
    })
}

/// The code changed to give up after one quiet round, replaying a run the old
/// code recorded three rounds of: it takes round one from the journal and
/// schedules the escalation where the journal holds round two. The activation
/// reports what it reached, and sdk-core refuses it; the old code goes on.
#[tokio::test]
async fn a_loop_cut_short_is_refused_where_the_journal_goes_on() {
    let old = runtime_with(status_watch(5)).await;
    let mut engine = FakeEngine::new();
    for _ in 0..6 {
        let result = activate(&old, &engine).await;
        engine.apply(&result.commands);
    }

    let new = runtime_with(status_watch(1)).await;
    let result = answer(&new, engine.activation()).await;
    assert_eq!(
        result.reached_steps.as_deref(),
        Some(
            &[
                "event_timeout_status_1".to_string(),
                "applyStatus_0".to_string(),
                "escalate_1".to_string(),
            ][..]
        )
    );
    let violations = result.violations();
    let [violation] = violations.as_slice() else {
        panic!("expected one violation, got {violations:?}");
    };
    assert_eq!(violation.step_id.as_deref(), Some("event_timeout_status_2"));
    assert_eq!(
        violation.actual.as_deref(),
        Some(r#"task "escalate_1" of type "escalate""#)
    );

    let result = activate(&old, &engine).await;
    assert_eq!(
        issued_steps(&result.commands),
        vec![("timer", "event_timeout_status_4".to_string(), String::new())]
    );
}

/// Two children started without an id, then a task.
fn two_children_then_a_task() -> WorkflowHandlerFn {
    Arc::new(|ctx: WorkflowContext, _input| {
        Box::pin(async move {
            let first: String = ctx.execute_child_workflow("child_wf", ()).await?;
            let second: String = ctx.execute_child_workflow("child_wf", ()).await?;
            let task: String = ctx.execute_task_by_name("step_b", 2).await?;
            output_of(vec![first, second, task])
        })
    })
}

/// A run started by an SDK whose default child id was `child_{sequence}`,
/// shared by every parent, and continued by this one: its first child is
/// still running under that id. The replay finds the child under the id the
/// journal holds rather than starting another under the new default, so no
/// recorded step is left behind; a child the run had not started yet gets the
/// new default.
#[tokio::test]
async fn a_run_started_under_the_old_default_child_id_replays_to_its_child() {
    let runtime = runtime_with(two_children_then_a_task()).await;
    let mut engine = FakeEngine::new();
    engine.append(
        EntryType::ChildWorkflowExecutionStarted,
        Attributes::ChildWorkflowExecutionStarted(ChildWorkflowExecutionStartedEventAttributes {
            workflow_id: "child_0".into(),
            workflow_type: "child_wf".into(),
            ..Default::default()
        }),
    );

    // The child is still running: at most its start is issued again, under
    // the id it has, which the engine answers with the running child.
    let result = activate(&runtime, &engine).await;
    assert_eq!(
        result.reached_steps.as_deref(),
        Some(&["child_0".to_string()][..])
    );
    for step in issued_steps(&result.commands) {
        assert_eq!(
            step,
            ("child", "child_0".to_string(), "child_wf".to_string())
        );
    }

    // It completes, and the run goes on to the end.
    engine.append(
        EntryType::ChildWorkflowExecutionCompleted,
        Attributes::ChildWorkflowExecutionCompleted(
            ChildWorkflowExecutionCompletedEventAttributes {
                workflow_id: "child_0".into(),
                result: serde_json::to_vec("child_0").unwrap(),
                ..Default::default()
            },
        ),
    );
    let (issued, output) = run_to_completion(&runtime, &mut engine).await;
    assert_eq!(
        issued,
        vec![
            (
                "child",
                "wf-replay-child-1".to_string(),
                "child_wf".to_string()
            ),
            ("task", "step_b_2".to_string(), "step_b".to_string()),
        ]
    );
    assert_eq!(
        output,
        serde_json::json!(["child_0", "wf-replay-child-1", "step_b_2"])
    );

    // Replayed from the finished journal: nothing is issued again.
    let replay = activate(&runtime, &engine).await;
    assert_eq!(issued_steps(&replay.commands), Vec::<Issued>::new());
    assert_eq!(completion(&replay), Some(output));
}

/// Charges, then fails, or (`skip_charge`) fails before any call.
fn charge_then_fail(skip_charge: bool) -> WorkflowHandlerFn {
    Arc::new(move |ctx: WorkflowContext, _input| {
        Box::pin(async move {
            if !skip_charge {
                let _: String = ctx.execute_task_by_name("charge", 1).await?;
            }
            let _: u32 = ctx.execute("count", || async { Ok(3) }).await?;
            Err(crate::Error::Other("out of stock".into()))
        })
    })
}

/// Code that fails after leaving a step its journal recorded behind no
/// longer replays the run, and is held like code that completes having left
/// one behind; code that fails having reached every recorded step fails the
/// run. The failure carries the calls made before it, so sdk-core can tell
/// the two apart, and none of them is sent.
#[tokio::test]
async fn a_failure_that_left_a_recorded_step_behind_is_held() {
    let mut engine = FakeEngine::new();
    let first = activate(&runtime_with(charge_then_fail(false)).await, &engine).await;
    engine.apply(&first.commands);

    let genuine = answer(
        &runtime_with(charge_then_fail(false)).await,
        engine.activation(),
    )
    .await;
    assert!(!genuine.successful);
    assert!(genuine.commands.is_empty(), "{:?}", genuine.commands);
    assert_eq!(
        genuine.reached_steps.as_deref(),
        Some(&["charge_0".to_string()][..])
    );
    let violations = genuine.violations();
    assert!(violations.is_empty(), "{violations:?}");
    // The calls themselves: the task answered from history, the closure's
    // value a new call.
    let activation = resolved(&engine.activation());
    let calls = runtime_with(charge_then_fail(false))
        .await
        .run_activation(activation)
        .await
        .calls_before_failure
        .expect("the calls before the failure")
        .commands;
    let kinds: Vec<(bool, &str)> = calls
        .iter()
        .map(|c| match &c.what {
            Some(command::What::RunTask(_)) => (c.satisfied, "task"),
            Some(command::What::RecordValue(_)) => (c.satisfied, "value"),
            _ => (c.satisfied, "other"),
        })
        .collect();
    assert_eq!(kinds, [(false, "value"), (true, "task")]);

    let changed = answer(
        &runtime_with(charge_then_fail(true)).await,
        engine.activation(),
    )
    .await;
    assert!(!changed.successful);
    assert_eq!(changed.reached_steps, Some(vec![]));
    let violations = changed.violations();
    let [violation] = violations.as_slice() else {
        panic!("expected one violation, got {violations:?}");
    };
    assert_eq!(violation.step_id.as_deref(), Some("charge_0"));
}

#[tokio::test]
async fn is_replaying_reports_each_point_as_new_exactly_once() {
    // Each point the code reaches records whether it reads as a replay there.
    let readings: Arc<Mutex<Vec<(&'static str, bool)>>> = Arc::default();
    let seen = Arc::clone(&readings);
    let handler: WorkflowHandlerFn = Arc::new(move |ctx: WorkflowContext, _input| {
        let seen = Arc::clone(&seen);
        Box::pin(async move {
            let read = |label: &'static str| seen.lock().unwrap().push((label, ctx.is_replaying()));
            read("start");
            ctx.execute_task_by_name::<u32, String>("step_a", 1).await?;
            read("after task");
            ctx.sleep(Duration::from_secs(60)).await?;
            read("after timer");
            ctx.execute("closure_c", || async { Ok(1u32) }).await?;
            read("after closure");
            output_of(true)
        })
    });
    // Replays every activation, which is what it checks: see
    // `a_held_run_never_reads_as_replaying` for a run held.
    let runtime = runtime_holding(handler, 0).await;
    let mut engine = FakeEngine::new();

    run_to_completion(&runtime, &mut engine).await;

    // Activation 1 starts the run; 2 delivers the task's result; 3 the timer's.
    let readings = readings.lock().unwrap().clone();
    assert_eq!(
        readings,
        vec![
            ("start", false),
            ("start", true),
            ("after task", false),
            ("start", true),
            ("after task", true),
            ("after timer", false),
            ("after closure", false),
        ],
        "a point reads as new on the activation that first reaches it, and as a replay after"
    );
}

/// Each closure's result is handed over as soon as the closure finishes, with
/// the calls made before it, as the answer will carry them: the worker hands
/// them to the host, which sends the new results to the engine at once, so a
/// crash later in the activation does not run the closure again
/// (sdk-core#190). The answer still carries every call.
#[tokio::test]
async fn each_finished_closure_is_handed_over_with_the_calls_before_it() {
    let handler: WorkflowHandlerFn = Arc::new(|ctx: WorkflowContext, _input| {
        Box::pin(async move {
            let first: u32 = ctx.execute("first", || async { Ok(1u32) }).await?;
            let second: u32 = ctx.execute("second", || async { Ok(2u32) }).await?;
            output_of(first + second)
        })
    });
    let runtime = runtime_with(handler).await;
    let engine = FakeEngine::new();
    let activation = resolved(&engine.activation());

    let handed: Arc<Mutex<Vec<Vec<String>>>> = Arc::default();
    let seen = Arc::clone(&handed);
    let hook: crate::workflow::StepFinished = Arc::new(move |ctx| {
        let calls = crate::worker::runtime::calls_so_far(ctx, "orders");
        seen.lock().unwrap().push(
            calls
                .iter()
                .filter(|c| matches!(c.what, Some(command::What::RecordValue(_))))
                .map(|c| c.step_id.clone())
                .collect(),
        );
    });
    let (produced, _) = runtime
        .execute_activation(activation, Some(hook))
        .await
        .expect("the activation runs");

    let handed = handed.lock().unwrap().clone();
    assert_eq!(handed.len(), 2, "{handed:?}");
    assert_eq!(handed[0].len(), 1);
    assert_eq!(handed[1].len(), 2);
    assert_eq!(handed[1][0], handed[0][0], "in issue order");
    let answered: Vec<String> = produced
        .issued
        .iter()
        .filter(|c| matches!(c.what, Some(command::What::RecordValue(_))))
        .map(|c| c.step_id.clone())
        .collect();
    assert_eq!(answered, handed[1]);
}

/// A workflow that charges, then ships: the code a run was recorded under.
fn charge_then_ship() -> WorkflowHandlerFn {
    Arc::new(|ctx: WorkflowContext, _input| {
        Box::pin(async move {
            let charged: String = ctx.execute_task_by_name("charge", 1).await?;
            let shipped: String = ctx.execute_task_by_name("ship", 2).await?;
            output_of(vec![charged, shipped])
        })
    })
}

/// The same workflow with a new first step: a change that breaks every run
/// already past it.
fn validate_then_charge_then_ship() -> WorkflowHandlerFn {
    Arc::new(|ctx: WorkflowContext, _input| {
        Box::pin(async move {
            let _: String = ctx.execute_task_by_name("validate", 0).await?;
            let charged: String = ctx.execute_task_by_name("charge", 1).await?;
            let shipped: String = ctx.execute_task_by_name("ship", 2).await?;
            output_of(vec![charged, shipped])
        })
    })
}

/// A directory holding one run, recorded as `charge_then_ship` ran it to
/// completion, in the layout `orcher workflow export` writes.
async fn recorded_run() -> tempfile::TempDir {
    let runtime = runtime_with(charge_then_ship()).await;
    let mut engine = FakeEngine::new();
    run_to_completion(&runtime, &mut engine).await;

    let dir = tempfile::tempdir().unwrap();
    let run = dir.path().join("wf-replay").join("run-replay");
    std::fs::create_dir_all(&run).unwrap();
    std::fs::write(run.join("0-activation.pb"), engine.activation()).unwrap();
    dir
}

#[tokio::test]
async fn a_recorded_run_replays_against_the_code_that_recorded_it() {
    let dir = recorded_run().await;

    let report = crate::testing::Replayer::new()
        .register_workflow("under_test", charge_then_ship())
        .await
        .replay_dir(dir.path())
        .await
        .unwrap();

    report.assert_replays();
    assert_eq!(report.runs.len(), 1);
    assert_eq!(report.runs[0].workflow_id, "wf-replay");
    assert_eq!(report.runs[0].workflow_type, "under_test");
}

#[tokio::test]
async fn a_step_added_before_recorded_ones_is_reported_with_the_call_it_displaced() {
    let dir = recorded_run().await;

    let report = crate::testing::Replayer::new()
        .register_workflow("under_test", validate_then_charge_then_ship())
        .await
        .replay_dir(dir.path())
        .await
        .unwrap();

    assert!(!report.is_ok());
    let failed: Vec<_> = report.failures().collect();
    assert_eq!(failed.len(), 1);
    let crate::testing::ReplayOutcome::Diverged(violations) = &failed[0].outcome else {
        panic!("expected a divergence, got {:?}", failed[0].outcome);
    };
    assert!(!violations.is_empty());
    let shown = report.to_string();
    assert!(
        shown.contains("1 runs replayed, 1 did not replay"),
        "{shown}"
    );
    assert!(
        shown.contains("FAIL  wf-replay/run-replay (under_test)"),
        "{shown}"
    );
}

#[tokio::test]
async fn a_run_whose_workflow_is_gone_does_not_pass() {
    let dir = recorded_run().await;

    let report = crate::testing::Replayer::new()
        .replay_dir(dir.path())
        .await
        .unwrap();

    assert!(matches!(
        report.runs[0].outcome,
        crate::testing::ReplayOutcome::NotRegistered
    ));
    assert!(!report.is_ok());
}

#[tokio::test]
async fn an_activation_carrying_only_new_entries_is_not_replayed_from() {
    let dir = recorded_run().await;
    let run = dir.path().join("wf-replay").join("run-replay");
    let mut partial = PollWorkflowExecutionResponse::decode(
        std::fs::read(run.join("0-activation.pb"))
            .unwrap()
            .as_slice(),
    )
    .unwrap();
    partial.history_after_entry_id = 3;
    partial.journal.drain(..3);
    std::fs::write(run.join("1-activation.pb"), partial.encode_to_vec()).unwrap();

    // Only the whole one is replayed, so the run still replays.
    let report = crate::testing::Replayer::new()
        .register_workflow("under_test", charge_then_ship())
        .await
        .replay_dir(dir.path())
        .await
        .unwrap();
    report.assert_replays();
}

#[tokio::test]
#[should_panic(expected = "no recorded runs to replay")]
async fn an_empty_directory_does_not_pass_silently() {
    let dir = tempfile::tempdir().unwrap();
    crate::testing::Replayer::new()
        .replay_dir(dir.path())
        .await
        .unwrap()
        .assert_replays();
}

// ============================================================================
// Live runs: a run's code held between activations
// ============================================================================

/// The workflow of the first test above: a task and a timer together, then a
/// child, a closure and a task. `starts` counts how often its code starts.
fn every_kind_of_step(starts: Arc<Mutex<u32>>) -> WorkflowHandlerFn {
    Arc::new(move |ctx: WorkflowContext, _input| {
        *starts.lock().unwrap() += 1;
        Box::pin(async move {
            let (a, slept) = futures::join!(
                ctx.execute_task_by_name::<u32, String>("step_a", 1),
                ctx.sleep(Duration::from_secs(5)),
            );
            let a = a?;
            slept?;
            let child: String = ctx.execute_child_workflow("child_wf", ()).await?;
            let closure: String = ctx
                .execute("closure_c", || async { Ok("closure ran".to_string()) })
                .await?;
            let b: String = ctx.execute_task_by_name("step_b", 2).await?;
            output_of(vec![a, child, closure, b])
        })
    })
}

/// A run held between activations issues what it issues replayed, each
/// activation after the first a continuation, and its code starts once.
#[tokio::test]
async fn a_held_run_issues_what_a_replayed_run_issues() {
    let replayed_starts = Arc::default();
    let replaying = runtime_holding(every_kind_of_step(Arc::clone(&replayed_starts)), 0).await;
    let mut replayed = FakeEngine::new();
    let (replayed_issued, replayed_output) = run_to_completion(&replaying, &mut replayed).await;

    let held_starts = Arc::default();
    let holding = runtime_holding(every_kind_of_step(Arc::clone(&held_starts)), 16).await;
    let mut held = FakeEngine::new();
    let (held_issued, held_output) = run_to_completion(&holding, &mut held).await;

    assert_eq!(held_issued, replayed_issued);
    assert_eq!(held_output, replayed_output);
    let continued = held.continued();
    assert!(continued.len() > 2, "{continued:?}");
    assert!(!continued[0], "the first activation is a full one");
    assert!(
        continued[1..].iter().all(|c| *c),
        "every later one is a continuation the runtime takes: {continued:?}"
    );
    assert_eq!(
        *held_starts.lock().unwrap(),
        1,
        "the held code started once"
    );
    assert!(*replayed_starts.lock().unwrap() > 1);
    assert_eq!(holding.held_runs(), 0, "a run that ended is not held");

    // Replayed whole against the finished journal, it still replays.
    let replay = activate(&holding, &held).await;
    assert_eq!(completion(&replay), Some(held_output));
}

/// A held run's code runs each point once, and none of them reads as a
/// replay.
#[tokio::test]
async fn a_held_run_never_reads_as_replaying() {
    let readings: Arc<Mutex<Vec<(&'static str, bool)>>> = Arc::default();
    let seen = Arc::clone(&readings);
    let handler: WorkflowHandlerFn = Arc::new(move |ctx: WorkflowContext, _input| {
        let seen = Arc::clone(&seen);
        Box::pin(async move {
            let read = |label: &'static str| seen.lock().unwrap().push((label, ctx.is_replaying()));
            read("start");
            ctx.execute_task_by_name::<u32, String>("step_a", 1).await?;
            read("after task");
            ctx.sleep(Duration::from_secs(60)).await?;
            read("after timer");
            ctx.execute("closure_c", || async { Ok(1u32) }).await?;
            read("after closure");
            output_of(true)
        })
    });
    let runtime = runtime_holding(handler, 16).await;
    let mut engine = FakeEngine::new();

    run_to_completion(&runtime, &mut engine).await;

    assert_eq!(
        readings.lock().unwrap().clone(),
        vec![
            ("start", false),
            ("after task", false),
            ("after timer", false),
            ("after closure", false),
        ]
    );
}

/// A held run's clock moves to each outcome as it comes, as a replay's does:
/// the same readings, each taken once.
#[tokio::test]
async fn a_held_run_reads_each_time_once_where_a_replay_reads_it() {
    let readings: Arc<Mutex<Vec<i64>>> = Arc::default();
    let seen = Arc::clone(&readings);
    let handler: WorkflowHandlerFn = Arc::new(move |ctx: WorkflowContext, _input| {
        let seen = Arc::clone(&seen);
        Box::pin(async move {
            let read = |value: i64| {
                seen.lock().unwrap().push(value);
                value
            };
            let started = read(ctx.time().now());
            ctx.execute_task_by_name::<u32, String>("step_a", 1).await?;
            let after_task = read(ctx.time().now());
            ctx.sleep(Duration::from_secs(60)).await?;
            let after_timer = read(ctx.time().now());
            ctx.execute("closure_c", || async { Ok(1u32) }).await?;
            let after_closure = read(ctx.time().now());
            output_of(vec![started, after_task, after_timer, after_closure])
        })
    });
    let runtime = runtime_holding(handler, 16).await;
    let mut engine = FakeEngine::new();

    let (_, output) = run_to_completion(&runtime, &mut engine).await;

    let (started, task_completed, timer_fired) = (
        engine.entry_secs(0),
        engine.entry_secs(2),
        engine.entry_secs(4),
    );
    assert_eq!(
        output,
        serde_json::json!([started, task_completed, timer_fired, timer_fired])
    );
    assert_eq!(readings.lock().unwrap().len(), 4, "each read once");
}

/// An event that comes while a held run waits on it is handed over in a
/// continuation; so is a timed wait's deadline.
#[tokio::test]
async fn an_event_comes_to_a_held_run_in_a_continuation() {
    let handler: WorkflowHandlerFn = Arc::new(|ctx: WorkflowContext, _input| {
        Box::pin(async move {
            let go: String = ctx.wait_for_event("go").await?;
            // The fake engine fires a timer as soon as it starts: the deadline
            // comes first.
            let late: Option<String> = ctx
                .wait_for_event_with_timeout("late", Duration::from_secs(60))
                .await?;
            let done: String = ctx.execute_task_by_name("after_go", 1).await?;
            output_of((go, late, done))
        })
    });
    let runtime = runtime_holding(handler, 16).await;
    let mut engine = FakeEngine::new();

    let first = activate(&runtime, &engine).await;
    engine.apply(&first.commands);
    assert_eq!(
        runtime.held_runs(),
        1,
        "waiting on the event, the run is held"
    );
    engine.deliver_event("go", "now");
    let (_, output) = run_to_completion(&runtime, &mut engine).await;

    let task_id = engine
        .journal
        .iter()
        .find_map(|entry| match &entry.attributes {
            Some(Attributes::TaskScheduled(task)) => Some(task.task_id.clone()),
            _ => None,
        })
        .unwrap();
    assert_eq!(output, serde_json::json!(["now", null, task_id]));
    let continued = engine.continued();
    assert!(continued[1..].iter().all(|c| *c), "{continued:?}");
}

/// A continuation the runtime cannot take where it says is refused as not
/// held, for the kernel to send the run whole: one that resumes elsewhere,
/// one for a run it does not hold, and one that carries a cancellation
/// request.
#[tokio::test]
async fn a_continuation_the_runtime_cannot_take_is_refused_as_not_held() {
    let handler: WorkflowHandlerFn = Arc::new(|ctx: WorkflowContext, _input| {
        Box::pin(async move {
            let a: String = ctx.execute_task_by_name("step_a", 1).await?;
            let b: String = ctx.execute_task_by_name("step_b", 2).await?;
            output_of(vec![a, b])
        })
    });
    let not_held = |answer: &RunActivationResult| {
        matches!(
            &answer.outcome,
            Some(run_activation_result::Outcome::ProtocolError(e))
                if e.kind == ProtocolErrorKind::RunNotHeld as i32
        )
    };
    let runtime = runtime_holding(handler, 16).await;
    let mut engine = FakeEngine::new();
    let first_activation = resolved(&engine.activation());
    let held_through = last_of(&first_activation);
    let first = activate(&runtime, &engine).await;
    engine.apply(&first.commands);
    assert_eq!(runtime.held_runs(), 1);

    let continuation = |full: RunActivation, after: u64| RunActivation {
        resolutions: full
            .resolutions
            .iter()
            .filter(|r| r.sequence > after)
            .cloned()
            .collect(),
        continues: true,
        resumes_after: after,
        ..full
    };
    // Resuming after an outcome other than the last one its code was given.
    let full = resolved(&engine.activation());
    let answer = runtime
        .run_activation(continuation(full.clone(), held_through + 1))
        .await;
    assert!(not_held(&answer), "{answer:?}");
    assert_eq!(runtime.held_runs(), 0, "what was held is dropped");

    // Not held at all.
    let answer = runtime
        .run_activation(continuation(full.clone(), held_through))
        .await;
    assert!(not_held(&answer), "{answer:?}");

    // Held again by a full activation, then sent a cancellation request.
    let answer = runtime.run_activation(full).await;
    assert!(matches!(
        answer.outcome,
        Some(run_activation_result::Outcome::Commands(_))
    ));
    assert_eq!(runtime.held_runs(), 1);
    let held_through = last_of(&resolved(&engine.activation()));
    engine.request_cancel();
    let answer = runtime
        .run_activation(continuation(resolved(&engine.activation()), held_through))
        .await;
    assert!(not_held(&answer), "{answer:?}");
}

/// A release check's activation of a held run replays it under the code
/// being checked: the run's held code is neither dropped nor replaced, so the
/// run goes on as it was, running the closures its history does not record.
#[tokio::test]
async fn a_verify_activation_leaves_a_held_run_as_it_was() {
    use std::sync::atomic::{AtomicU32, Ordering};
    let ran = Arc::new(AtomicU32::new(0));
    let counted = Arc::clone(&ran);
    let handler: WorkflowHandlerFn = Arc::new(move |ctx: WorkflowContext, _input| {
        let counted = Arc::clone(&counted);
        Box::pin(async move {
            let charged: String = ctx.execute_task_by_name("charge", 1).await?;
            let picked: u32 = ctx
                .execute("pick", move || async move {
                    counted.fetch_add(1, Ordering::SeqCst);
                    Ok(7u32)
                })
                .await?;
            output_of((charged, picked))
        })
    });
    let runtime = runtime_holding(handler, 16).await;
    let mut engine = FakeEngine::new();
    let first = activate(&runtime, &engine).await;
    engine.apply(&first.commands);
    assert_eq!(runtime.held_runs(), 1);

    let verify = RunActivation {
        mode: orcher_proto::kernel::v1::ActivationMode::Verify as i32,
        ..resolved(&engine.activation())
    };
    runtime.run_activation(verify).await;
    assert_eq!(runtime.held_runs(), 1, "the held run is kept");

    let (_, output) = run_to_completion(&runtime, &mut engine).await;
    assert_eq!(
        ran.load(Ordering::SeqCst),
        1,
        "the held run ran its closure"
    );
    assert_eq!(output[1], 7);
}

/// The sequence of the last outcome an activation carries.
fn last_of(activation: &RunActivation) -> u64 {
    activation
        .resolutions
        .iter()
        .map(|r| r.sequence)
        .max()
        .unwrap_or(0)
}

/// sdk-core decides which runs are held: told to hold more runs than its
/// limit, the runtime holds them all, dropping none on its own.
#[tokio::test]
async fn the_runtime_drops_no_run_on_its_own() {
    let runtime = runtime_holding(charge_then_ship(), 1).await;
    let engine = FakeEngine::new();
    let for_run = |run_id: &str| {
        let mut activation = resolved(&engine.activation());
        activation.run.as_mut().unwrap().run_id = run_id.into();
        activation
    };

    runtime.run_activation(for_run("run-a")).await;
    runtime.run_activation(for_run("run-b")).await;
    assert_eq!(runtime.held_runs(), 2);
}

/// The runs an activation names to release are dropped before it runs, and
/// a run it does not say to hold is not held.
#[tokio::test]
async fn the_runtime_drops_the_runs_sdk_core_releases() {
    let runtime = runtime_holding(charge_then_ship(), 1).await;
    let engine = FakeEngine::new();
    let for_run = |run_id: &str| {
        let mut activation = resolved(&engine.activation());
        activation.run.as_mut().unwrap().run_id = run_id.into();
        activation
    };

    runtime.run_activation(for_run("run-a")).await;
    assert_eq!(runtime.held_runs(), 1);
    let mut next = for_run("run-b");
    next.release_runs = vec!["run-a".into()];
    runtime.run_activation(next).await;
    assert_eq!(runtime.held_runs(), 1, "run-a released, run-b held");

    let mut not_held = for_run("run-c");
    not_held.hold = false;
    runtime.run_activation(not_held).await;
    assert_eq!(runtime.held_runs(), 1, "run-c is not held");
}

/// `patched` asked in a continuation counts the steps the run's code reached
/// in its earlier activations as issued, as a replay that reaches them again
/// does: a new run takes the new path held or replayed.
#[tokio::test]
async fn patched_in_a_held_run_takes_the_path_a_replay_takes() {
    let handler = || -> WorkflowHandlerFn {
        Arc::new(|ctx: WorkflowContext, _input| {
            Box::pin(async move {
                let a: String = ctx.execute_task_by_name("step_a", 1).await?;
                let checked = if ctx.patched("fraud-check") {
                    let checked: String = ctx.execute_task_by_name("check", 2).await?;
                    Some(checked)
                } else {
                    None
                };
                let b: String = ctx.execute_task_by_name("step_b", 3).await?;
                output_of((a, checked.is_some(), b))
            })
        })
    };
    let replaying = runtime_holding(handler(), 0).await;
    let mut replayed = FakeEngine::new();
    let (replayed_issued, replayed_output) = run_to_completion(&replaying, &mut replayed).await;
    let holding = runtime_holding(handler(), 16).await;
    let mut held = FakeEngine::new();
    let (held_issued, held_output) = run_to_completion(&holding, &mut held).await;

    assert_eq!(
        replayed_output[1],
        serde_json::json!(true),
        "a new run takes the new path"
    );
    assert_eq!(held_issued, replayed_issued);
    assert_eq!(held_output, replayed_output);
    assert!(held.continued()[1..].iter().all(|c| *c));
}

/// `n` branches at once, each a task and then a second task given the first
/// one's result. Past 30, `join_all` runs them in a `FuturesUnordered`, which
/// gives way after waking itself, and past 128 waits tokio's cooperative
/// budget runs out.
fn branches_of_two_tasks(n: u32) -> WorkflowHandlerFn {
    Arc::new(move |ctx: WorkflowContext, _input| {
        Box::pin(async move {
            let branches = (0..n).map(|i| {
                let ctx = ctx.clone();
                async move {
                    let invoice: String = ctx.execute_task_by_name("create_invoice", i).await?;
                    let paid: String = ctx
                        .execute_task_by_name("pay_invoice", invoice.clone())
                        .await?;
                    crate::Result::Ok((invoice, paid))
                }
            });
            let done = futures::future::try_join_all(branches).await?;
            output_of(done)
        })
    })
}

/// Journals the tasks an activation scheduled, in the order it scheduled
/// them, finishing in the opposite order.
fn apply_reversed(engine: &mut FakeEngine, commands: &[Command]) {
    let tasks: Vec<_> = commands
        .iter()
        .filter_map(|command| match command {
            Command::ScheduleTask(c) => Some(c),
            _ => None,
        })
        .collect();
    for task in &tasks {
        engine.append(
            EntryType::TaskScheduled,
            Attributes::TaskScheduled(TaskScheduledEventAttributes {
                task_id: task.task_id.clone(),
                task_type: task.task_type.clone(),
                ..Default::default()
            }),
        );
    }
    for task in tasks.iter().rev() {
        engine.append(
            EntryType::StepCompleted,
            Attributes::StepCompleted(StepCompletedEventAttributes {
                step_name: task.task_id.clone(),
                result: serde_json::to_vec(&task.task_id).unwrap(),
                ..Default::default()
            }),
        );
    }
}

/// Each branch's second task gets its own first task's result, and a replay
/// of the whole journal reaches every step under the id it was first given,
/// however the tasks finished: steps are numbered in the order the code
/// reaches them, and the code is handed the journal's outcomes one at a time.
#[tokio::test]
async fn parallel_branches_keep_their_step_ids_when_results_come_back_in_any_order() {
    for (n, live_runs) in [
        (5, 0),
        (5, test_live_runs()),
        (200, 0),
        (200, test_live_runs()),
    ] {
        let runtime = runtime_holding(branches_of_two_tasks(n), live_runs).await;
        let mut engine = FakeEngine::new();
        let mut output = None;
        let mut paid_invoices = Vec::new();
        for _ in 0..8 {
            let result = activate(&runtime, &engine).await;
            for command in &result.commands {
                if let Command::ScheduleTask(c) = command {
                    if c.task_type == "pay_invoice" {
                        paid_invoices
                            .push(serde_json::from_slice::<String>(&c.input[0].data).unwrap());
                    }
                }
            }
            apply_reversed(&mut engine, &result.commands);
            if let Some(done) = completion(&result) {
                output = Some(done);
                break;
            }
        }
        let output = output.expect("the workflow completes");
        let pairs: Vec<(String, String)> = serde_json::from_value(output.clone()).unwrap();
        assert_eq!(pairs.len(), n as usize);
        // A task's result is its own step id: every invoice was paid once.
        let mut invoices: Vec<_> = pairs.iter().map(|(invoice, _)| invoice.clone()).collect();
        invoices.sort();
        invoices.dedup();
        assert_eq!(invoices.len(), n as usize, "{pairs:?}");
        paid_invoices.sort();
        assert_eq!(paid_invoices, invoices);

        // A worker that never ran it replays the finished journal to the same end.
        let fresh = runtime_holding(branches_of_two_tasks(n), 0).await;
        let replay = activate(&fresh, &engine).await;
        assert_eq!(issued_steps(&replay.commands), Vec::<Issued>::new());
        assert_eq!(completion(&replay), Some(output));
    }
}

/// As above, with the results coming back a few at a time, newest first, over
/// many activations, and enough branches that `join_all` runs them in a
/// `FuturesUnordered` and the code waits more often than tokio's cooperative
/// budget allows in one poll.
#[tokio::test]
async fn many_parallel_branches_keep_their_step_ids_when_results_trickle_back() {
    const BRANCHES: u32 = 200;
    for live_runs in [0, 16] {
        let runtime = runtime_holding(branches_of_two_tasks(BRANCHES), live_runs).await;
        let mut engine = FakeEngine::new();
        let mut pending: Vec<String> = Vec::new();
        let mut scheduled = HashSet::new();
        let mut paid_invoices = Vec::new();
        let mut output = None;
        for _ in 0..200 {
            let result = activate(&runtime, &engine).await;
            if let Some(done) = completion(&result) {
                output = Some(done);
                break;
            }
            for command in &result.commands {
                let Command::ScheduleTask(c) = command else {
                    continue;
                };
                if !scheduled.insert(c.task_id.clone()) {
                    continue;
                }
                if c.task_type == "pay_invoice" {
                    paid_invoices.push(serde_json::from_slice::<String>(&c.input[0].data).unwrap());
                }
                engine.append(
                    EntryType::TaskScheduled,
                    Attributes::TaskScheduled(TaskScheduledEventAttributes {
                        task_id: c.task_id.clone(),
                        task_type: c.task_type.clone(),
                        ..Default::default()
                    }),
                );
                pending.push(c.task_id.clone());
            }
            // The newest few finish, newest first.
            for _ in 0..3 {
                let Some(task_id) = pending.pop() else { break };
                engine.append(
                    EntryType::StepCompleted,
                    Attributes::StepCompleted(StepCompletedEventAttributes {
                        step_name: task_id.clone(),
                        result: serde_json::to_vec(&task_id).unwrap(),
                        ..Default::default()
                    }),
                );
            }
        }
        let output = output.expect("the workflow completes");
        let pairs: Vec<(String, String)> = serde_json::from_value(output).unwrap();
        let mut invoices: Vec<_> = pairs.iter().map(|(invoice, _)| invoice.clone()).collect();
        invoices.sort();
        invoices.dedup();
        assert_eq!(invoices.len(), BRANCHES as usize);
        paid_invoices.sort();
        assert_eq!(paid_invoices, invoices);
    }
}

/// A cart that takes amounts by update until it is checked out twice.
fn cart() -> WorkflowHandlerFn {
    Arc::new(|ctx: WorkflowContext, _input| {
        Box::pin(async move {
            let total = Arc::new(Mutex::new(0i64));
            let added = total.clone();
            ctx.register_update_handler("add", move |amount: i64| {
                let added = added.clone();
                async move {
                    if amount < 0 {
                        return Err(crate::error::TaskError::application(
                            "NegativeAmount",
                            format!("cannot add {amount}"),
                        )
                        .into());
                    }
                    let mut total = added.lock().unwrap();
                    *total += amount;
                    Ok(*total)
                }
            });
            let read = total.clone();
            ctx.register_query_handler("total", move || *read.lock().unwrap());
            let _: serde_json::Value = ctx.wait_for_event("checkout").await?;
            let first = *total.lock().unwrap();
            let _: serde_json::Value = ctx.wait_for_event("checkout").await?;
            let last = *total.lock().unwrap();
            output_of(serde_json::json!({ "first": first, "last": last }))
        })
    })
}

/// The next activation, with an update to answer or a query to ask, as
/// sdk-core sends them: an update not yet journaled comes last, with no time.
async fn ask(
    runtime: &ExecutionRuntime,
    engine: &FakeEngine,
    update: Option<(&str, &str, i64)>,
    query: Option<&str>,
) -> (RunActivationResult, Option<serde_json::Value>) {
    let recorded = engine.activation();
    let mut activation = resolved(&recorded);
    if let Some((id, name, amount)) = update {
        let sequence = activation
            .resolutions
            .iter()
            .map(|r| r.sequence)
            .max()
            .unwrap()
            + 1;
        activation.resolutions.push(Resolution {
            sequence,
            what: Some(kernel::resolution::What::Update(kernel::UpdateArrived {
                update_id: id.into(),
                name: name.into(),
                args: vec![kernel::Payload {
                    data: serde_json::to_vec(&amount).unwrap(),
                    ..Default::default()
                }],
                ..Default::default()
            })),
            ..Default::default()
        });
    }
    if let Some(name) = query {
        activation.queries.push(kernel::QueryAsked {
            query_id: "q".into(),
            name: name.into(),
            ..Default::default()
        });
    }
    let answer = engine.run(runtime, activation).await;
    let output = completion(&answered(recorded, answer.encode_to_vec()).result);
    (answer, output)
}

fn value_of(answer: Option<&kernel::Payload>) -> serde_json::Value {
    serde_json::from_slice(&answer.expect("an answer").data).unwrap()
}

fn update_answer(answer: &RunActivationResult) -> serde_json::Value {
    assert_eq!(answer.updates.len(), 1, "{:?}", answer.updates);
    match &answer.updates[0].answer {
        Some(kernel::update_answer::Answer::Value(value)) => value_of(Some(value)),
        other => panic!("the update was not applied: {other:?}"),
    }
}

fn query_answer(answer: &RunActivationResult) -> serde_json::Value {
    match &answer.queries[0].answer {
        Some(kernel::query_answer::Answer::Value(value)) => value_of(Some(value)),
        other => panic!("the query was not answered: {other:?}"),
    }
}

/// A handler that fails tells its caller its own message and error type,
/// as a failed update; an update with no handler is refused.
#[tokio::test]
async fn a_failed_update_keeps_its_message_and_type_and_one_with_no_handler_is_refused() {
    let runtime = runtime_holding(cart(), 0).await;
    let engine = FakeEngine::new();
    ask(&runtime, &engine, None, None).await;

    let (failed, _) = ask(&runtime, &engine, Some(("u-1", "add", -3)), None).await;
    match &failed.updates[0].answer {
        Some(kernel::update_answer::Answer::Failed(failure)) => {
            assert_eq!(failure.message, "cannot add -3");
            assert_eq!(failure.error_type, "NegativeAmount");
        }
        other => panic!("not a failed update: {other:?}"),
    }

    let (refused, _) = ask(&runtime, &engine, Some(("u-2", "remove", 1)), None).await;
    assert!(
        matches!(
            &refused.updates[0].answer,
            Some(kernel::update_answer::Answer::Rejected(_))
        ),
        "{:?}",
        refused.updates
    );
}

/// What an update changed stays: an update the engine already answered runs
/// again where it came on every replay, as in every other SDK, so a query
/// after it and the workflow's result see what it set; and it is not
/// answered again.
#[tokio::test]
async fn an_update_keeps_what_it_changed_on_every_replay() {
    for live_runs in [0, 16] {
        let runtime = runtime_holding(cart(), live_runs).await;
        let mut engine = FakeEngine::new();

        let (first, _) = ask(&runtime, &engine, None, None).await;
        assert!(first.updates.is_empty());

        let (added, _) = ask(&runtime, &engine, Some(("u-1", "add", 5)), None).await;
        assert_eq!(update_answer(&added), serde_json::json!(5));
        engine.record_update("u-1", "add", 5);

        let (asked, _) = ask(&runtime, &engine, None, Some("total")).await;
        assert_eq!(
            query_answer(&asked),
            serde_json::json!(5),
            "live runs {live_runs}"
        );
        assert!(
            asked.updates.is_empty(),
            "answered again: {:?}",
            asked.updates
        );

        // An update after an outcome runs after it, not before.
        engine.deliver_event("checkout", serde_json::Value::Null);
        let (added, _) = ask(&runtime, &engine, Some(("u-2", "add", 2)), None).await;
        assert_eq!(update_answer(&added), serde_json::json!(7));
        engine.record_update("u-2", "add", 2);

        engine.deliver_event("checkout", serde_json::Value::Null);
        let (_, output) = ask(&runtime, &engine, None, None).await;
        let expected = serde_json::json!({ "first": 5, "last": 7 });
        assert_eq!(output, Some(expected.clone()), "live runs {live_runs}");

        // A worker that never ran it replays the journal to the same end.
        let fresh = runtime_holding(cart(), 0).await;
        let (_, output) = ask(&fresh, &FakeEngine { ..engine }, None, None).await;
        assert_eq!(output, Some(expected));
    }
}
