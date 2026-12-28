//! The workflows, tasks and actors the contract worker serves.
//!
//! Every SDK's contract worker implements this same set of named workflows and
//! tasks. Each workflow returns a JSON result describing the durable behavior it
//! observed, so the harness asserts on a client-observable outcome and never
//! inspects engine internals. Keep names and result shapes in step with the
//! other SDKs and with sdk-core's `verify/scenarios.json`.

use orcher_sdk::error::{Error, TaskError, WorkflowError};
use orcher_sdk::prelude::*;

#[derive(Serialize, Deserialize)]
pub struct EchoInput {
    pub message: String,
}

/// Returns its input unchanged. Proves the worker runs and a workflow completes
/// with a result.
#[workflow(name = "echo")]
pub async fn echo(_ctx: WorkflowContext, input: EchoInput) -> Result<EchoInput> {
    Ok(input)
}

/// Empty input for workflows that take no meaningful arguments (deserializes from `{}`).
#[derive(Serialize, Deserialize, Default, Clone)]
pub struct Empty {}

/// Result of catching a durable task failure.
#[derive(Serialize, Deserialize)]
pub struct CatchResult {
    pub caught: bool,
    pub task_type: String,
    pub attempts: u32,
}

/// A task that fails on its only attempt. Exercises the durable task-failure
/// path.
#[task(retry = 1)]
pub async fn always_fail(_ctx: TaskContext, _input: Empty) -> Result<Empty> {
    Err(Error::Task(TaskError::execution_failed(
        "intentional contract failure",
    )))
}

/// A task that always fails, declared with three attempts so the engine retries it
/// to exhaustion. Used to check the reported attempt count, not just that a failure
/// is surfaced.
#[task(retry = 3)]
pub async fn always_fail_retried(_ctx: TaskContext, _input: Empty) -> Result<Empty> {
    Err(Error::Task(TaskError::execution_failed(
        "intentional contract failure (retried)",
    )))
}

/// Runs a task until its retries are exhausted and reports how many attempts the
/// failure says it took. Guards the attempt count specifically: a worker that drops
/// it still reports a failure, and every other assertion here still passes, so
/// nothing else in this suite would notice.
#[workflow(name = "task_retries_exhausted")]
pub async fn task_retries_exhausted(ctx: WorkflowContext, _input: Empty) -> Result<CatchResult> {
    let outcome: Result<Empty> = ctx
        .execute_task(always_fail_retried, Empty::default())
        .await;
    match outcome {
        Ok(_) => Ok(CatchResult {
            caught: false,
            task_type: String::new(),
            attempts: 0,
        }),
        Err(Error::Workflow(WorkflowError::TaskFailed {
            task_type,
            attempts,
            ..
        })) => Ok(CatchResult {
            caught: true,
            task_type,
            attempts,
        }),
        Err(other) => Err(other),
    }
}

/// Runs `task` to its durable outcome and reports whether it failed, and after how
/// many attempts.
async fn attempts_until_failure<T: orcher_sdk::task::IntoTaskName>(
    ctx: &WorkflowContext,
    task: T,
) -> Result<CatchResult> {
    let outcome: Result<Empty> = ctx.execute_task(task, Empty::default()).await;
    match outcome {
        Ok(_) => Ok(CatchResult {
            caught: false,
            task_type: String::new(),
            attempts: 0,
        }),
        Err(Error::Workflow(WorkflowError::TaskFailed {
            task_type,
            attempts,
            ..
        })) => Ok(CatchResult {
            caught: true,
            task_type,
            attempts,
        }),
        Err(other) => Err(other),
    }
}

/// Fails with a type its retry policy lists as non-retryable, so it runs once.
#[task(retry = 3, non_retryable_errors = ["CardDeclined"])]
pub async fn decline_card(_ctx: TaskContext, _input: Empty) -> Result<Empty> {
    Err(TaskError::application("CardDeclined", "card declined").into())
}

/// Fails with a type its policy does not list, so it is retried to exhaustion.
#[task(retry = 3, non_retryable_errors = ["CardDeclined"])]
pub async fn throttle(_ctx: TaskContext, _input: Empty) -> Result<Empty> {
    Err(TaskError::application("Throttled", "slow down").into())
}

/// Fails marked non-retryable under a type its policy does not list, so it runs
/// once: the mark alone decides.
#[task(retry = 3)]
pub async fn close_account(_ctx: TaskContext, _input: Empty) -> Result<Empty> {
    Err(TaskError::non_retryable("AccountClosed", "account closed").into())
}

/// A failure whose type the policy lists as non-retryable is not retried.
#[workflow(name = "task_non_retryable_listed")]
pub async fn task_non_retryable_listed(ctx: WorkflowContext, _input: Empty) -> Result<CatchResult> {
    attempts_until_failure(&ctx, decline_card).await
}

/// What a workflow saw of a task failure's type.
#[derive(Serialize, Deserialize)]
pub struct FailureTypeResult {
    pub caught: bool,
    pub error_type: String,
    pub cancelled: bool,
}

/// Catches a task that fails with a typed error and reports the type the failure
/// carries and whether it reads as a cancellation.
#[workflow(name = "task_failure_type")]
pub async fn task_failure_type(ctx: WorkflowContext, _input: Empty) -> Result<FailureTypeResult> {
    let outcome: Result<Empty> = ctx.execute_task(decline_card, Empty::default()).await;
    match outcome {
        Ok(_) => Ok(FailureTypeResult {
            caught: false,
            error_type: String::new(),
            cancelled: false,
        }),
        Err(Error::Workflow(failure @ WorkflowError::TaskFailed { .. })) => Ok(FailureTypeResult {
            caught: true,
            error_type: failure.task_failure_type().unwrap_or_default().to_string(),
            cancelled: failure.is_task_cancelled(),
        }),
        Err(other) => Err(other),
    }
}

/// A failure raised as non-retryable is not retried.
#[workflow(name = "task_non_retryable_marked")]
pub async fn task_non_retryable_marked(ctx: WorkflowContext, _input: Empty) -> Result<CatchResult> {
    attempts_until_failure(&ctx, close_account).await
}

/// A failure whose type the policy does not list is retried as usual.
#[workflow(name = "task_unlisted_retried")]
pub async fn task_unlisted_retried(ctx: WorkflowContext, _input: Empty) -> Result<CatchResult> {
    attempts_until_failure(&ctx, throttle).await
}

/// Runs a task that fails, catches the durable `TaskFailed` error, and reports what
/// it observed. Guards the durable task-failure decode contract.
#[workflow(name = "catch_task_failure")]
pub async fn catch_task_failure(ctx: WorkflowContext, _input: Empty) -> Result<CatchResult> {
    let outcome: Result<Empty> = ctx.execute_task(always_fail, Empty::default()).await;
    match outcome {
        // The task unexpectedly succeeded. Return a result the harness can see
        // (it expects caught=true) rather than failing the workflow.
        Ok(_) => Ok(CatchResult {
            caught: false,
            task_type: String::new(),
            attempts: 0,
        }),
        Err(Error::Workflow(WorkflowError::TaskFailed {
            task_type,
            attempts,
            ..
        })) => Ok(CatchResult {
            caught: true,
            task_type,
            attempts,
        }),
        // Any other error is unexpected: propagate it so the workflow fails and
        // the harness marks the scenario failed.
        Err(other) => Err(other),
    }
}

#[derive(Serialize, Deserialize)]
pub struct ValueInput {
    pub value: String,
}

#[derive(Serialize, Deserialize)]
pub struct EchoedOutput {
    pub echoed: String,
}

/// Returns its input value under `echoed`. Exercises task-input round-tripping.
#[task]
pub async fn echo_task(_ctx: TaskContext, input: ValueInput) -> Result<EchoedOutput> {
    Ok(EchoedOutput {
        echoed: input.value,
    })
}

/// Passes a value through a task and back. Guards that a task receives its
/// whole input intact.
#[workflow(name = "task_input_roundtrip")]
pub async fn task_input_roundtrip(ctx: WorkflowContext, input: ValueInput) -> Result<EchoedOutput> {
    let out: EchoedOutput = ctx
        .execute_task(echo_task, ValueInput { value: input.value })
        .await?;
    Ok(out)
}

#[derive(Serialize, Deserialize)]
pub struct ChildInput {
    pub n: i64,
}

#[derive(Serialize, Deserialize)]
pub struct ChildOutput {
    pub child_saw: i64,
    pub doubled: i64,
}

/// A child workflow: echoes what it received and doubles it. Proves a child
/// runs its own logic and returns a result to its parent.
#[workflow(name = "contract_child")]
pub async fn contract_child(_ctx: WorkflowContext, input: ChildInput) -> Result<ChildOutput> {
    Ok(ChildOutput {
        child_saw: input.n,
        doubled: input.n * 2,
    })
}

/// Starts a child workflow, waits for its result, and returns it. Guards the
/// full child-workflow round trip: StartChildWorkflow emission, child
/// execution, and the completion decode that resumes the parent. The child
/// must run exactly once, not again on every replay of the parent.
#[workflow(name = "parent_starts_child")]
pub async fn parent_starts_child(ctx: WorkflowContext, input: ChildInput) -> Result<ChildOutput> {
    let out: ChildOutput = ctx.execute_child_workflow("contract_child", input).await?;
    Ok(out)
}

/// The attempt a child ran as when it succeeded.
#[derive(Serialize, Deserialize)]
pub struct ChildAttemptResult {
    pub attempt: i32,
}

/// A child workflow that fails on its first run and succeeds on any later one,
/// reporting the attempt it ran as.
#[workflow(name = "fails_first_run")]
pub async fn fails_first_run(ctx: WorkflowContext, _input: Empty) -> Result<ChildAttemptResult> {
    if ctx.attempt() == 1 {
        return Err(Error::Workflow(WorkflowError::Panic(
            "intentional failure of the first run".to_string(),
        )));
    }
    Ok(ChildAttemptResult {
        attempt: ctx.attempt(),
    })
}

#[derive(Serialize, Deserialize)]
pub struct RetriedChildResult {
    pub child_succeeded: bool,
    pub child_attempt: i32,
}

/// Starts a child workflow with a retry policy of two attempts. The child's
/// first run fails and the engine retries it; the parent receives the second
/// run's success.
#[workflow(name = "parent_retries_child")]
pub async fn parent_retries_child(
    ctx: WorkflowContext,
    _input: Empty,
) -> Result<RetriedChildResult> {
    let options = ChildWorkflowOptions::new().retry_policy(
        orcher_sdk::task::RetryPolicy::default()
            .with_max_attempts(2)
            .with_initial_interval(Duration::from_secs(1)),
    );
    let out: ChildAttemptResult = ctx
        .execute_child_workflow("fails_first_run", Empty::default())
        .options(options)
        .await?;
    Ok(RetriedChildResult {
        child_succeeded: true,
        child_attempt: out.attempt,
    })
}

/// A child workflow that raises a non-retryable error on its first run and
/// succeeds on any later one, so a retry would show as a success.
#[workflow(name = "non_retryable_first_run")]
pub async fn non_retryable_first_run(
    ctx: WorkflowContext,
    _input: Empty,
) -> Result<ChildAttemptResult> {
    if ctx.attempt() == 1 {
        return Err(TaskError::non_retryable("OutOfStock", "out of stock, for good").into());
    }
    Ok(ChildAttemptResult {
        attempt: ctx.attempt(),
    })
}

#[derive(Serialize, Deserialize)]
pub struct NonRetryableChildResult {
    pub non_retryable_child_failed: bool,
    pub plain_child_attempt: i32,
}

/// Starts two child workflows, each with a retry policy of two attempts and
/// each failing its first run: one raising a non-retryable error, which is not
/// retried and fails, and one raising a plain error, which is retried and
/// succeeds on its second run.
#[workflow(name = "parent_non_retryable_child")]
pub async fn parent_non_retryable_child(
    ctx: WorkflowContext,
    _input: Empty,
) -> Result<NonRetryableChildResult> {
    let options = || {
        ChildWorkflowOptions::new().retry_policy(
            orcher_sdk::task::RetryPolicy::default()
                .with_max_attempts(2)
                .with_initial_interval(Duration::from_secs(1)),
        )
    };
    let marked: Result<ChildAttemptResult> = ctx
        .execute_child_workflow("non_retryable_first_run", Empty::default())
        .options(options())
        .await;
    let non_retryable_child_failed = match marked {
        Ok(_) => false,
        Err(Error::Workflow(WorkflowError::ChildWorkflowFailed { .. })) => true,
        Err(other) => return Err(other),
    };
    let plain: ChildAttemptResult = ctx
        .execute_child_workflow("fails_first_run", Empty::default())
        .options(options())
        .await?;
    Ok(NonRetryableChildResult {
        non_retryable_child_failed,
        plain_child_attempt: plain.attempt,
    })
}

#[derive(Serialize, Deserialize, Default)]
pub struct RestartInput {
    #[serde(default)]
    pub count: i64,
}

#[derive(Serialize, Deserialize)]
pub struct RestartResult {
    pub restarted: bool,
    pub count: i64,
}

/// Restarts fresh once, then completes. Guards restart-fresh persistence and
/// that the client following the original execution receives the result of
/// the restarted one.
#[workflow(name = "restart_once")]
pub async fn restart_once(ctx: WorkflowContext, input: RestartInput) -> Result<RestartResult> {
    if input.count == 0 {
        ctx.restart_fresh_with(RestartInput { count: 1 }, None)?;
        // Never observed: the restart is the terminal action, and the SDK
        // discards any return value once a RestartFresh command is emitted.
        return Ok(RestartResult {
            restarted: true,
            count: 0,
        });
    }
    Ok(RestartResult {
        restarted: true,
        count: input.count,
    })
}

#[derive(Serialize, Deserialize)]
pub struct ChildFailResult {
    pub child_failed: bool,
}

/// A child workflow that always fails. Exercises child-failure propagation
/// (engine ChildWorkflowExecutionFailed) and the failure decode.
#[workflow(name = "failing_child")]
pub async fn failing_child(_ctx: WorkflowContext, _input: Empty) -> Result<Empty> {
    Err(Error::Workflow(WorkflowError::Panic(
        "intentional child failure".to_string(),
    )))
}

/// Starts a failing child, catches the durable child failure, and reports it.
/// Guards that a child failure propagates to and is catchable by the parent.
#[workflow(name = "parent_catches_child_failure")]
pub async fn parent_catches_child_failure(
    ctx: WorkflowContext,
    _input: Empty,
) -> Result<ChildFailResult> {
    let outcome: Result<Empty> = ctx
        .execute_child_workflow("failing_child", Empty::default())
        .await;
    match outcome {
        // The child unexpectedly succeeded. Return a result the harness can see
        // (it expects child_failed=true).
        Ok(_) => Ok(ChildFailResult {
            child_failed: false,
        }),
        Err(Error::Workflow(WorkflowError::ChildWorkflowFailed { .. })) => {
            Ok(ChildFailResult { child_failed: true })
        }
        // Any other error is unexpected: propagate it so the workflow fails.
        Err(other) => Err(other),
    }
}

#[derive(Serialize, Deserialize)]
pub struct TwoChildrenResult {
    pub first: i64,
    pub second: i64,
}

/// Starts two child workflows in parallel, then awaits both handles. Both
/// StartChildWorkflow commands are emitted before either result is awaited,
/// because `start_child_workflow` does not suspend. Guards the handle path
/// (`start_child_workflow` + `handle.result()`) and the engine's idempotent
/// child start: when the parent replays after one child completes, re-emitting
/// the still-pending child's start must return the existing child, not spawn a
/// duplicate.
#[workflow(name = "parent_two_children_parallel")]
pub async fn parent_two_children_parallel(
    ctx: WorkflowContext,
    _input: Empty,
) -> Result<TwoChildrenResult> {
    let a = ctx
        .start_child_workflow("contract_child", ChildInput { n: 10 })
        .await?;
    let b = ctx
        .start_child_workflow("contract_child", ChildInput { n: 20 })
        .await?;
    let first: ChildOutput = a.result().await?;
    let second: ChildOutput = b.result().await?;
    Ok(TwoChildrenResult {
        first: first.doubled,
        second: second.doubled,
    })
}

#[derive(Serialize, Deserialize)]
pub struct SleptResult {
    pub slept: bool,
}

/// Sleeps on a durable timer, then completes. Guards the durable-timer round
/// trip: StartTimer emission, the engine firing the timer, and the FireTimer
/// correlation that resumes the workflow by the business timer id on replay.
#[workflow(name = "sleep_once")]
pub async fn sleep_once(ctx: WorkflowContext, _input: Empty) -> Result<SleptResult> {
    ctx.sleep(std::time::Duration::from_secs(1)).await?;
    Ok(SleptResult { slept: true })
}

// --- Event catalog -----------------------------------------------------------
//
// These cover the wait-for-event path end to end: the activation that parks a
// workflow must be accepted, a client must be able to address the parked
// workflow to wake it, and the engine must not dispatch the parked workflow
// again and again while it waits.
//
// Observation is in-process, like the actor gauges: the driver runs the worker,
// so the catalog can tell it when a workflow has actually parked and how many
// times the engine activated it. Both are keyed by the `key` the scenario
// passes as input, because the engine hands the worker its own internal id as
// the workflow id, which the driver never sees.

/// Keys of workflows that have issued their wait and are about to suspend.
pub static PARKED_WORKFLOWS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashSet<String>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashSet::new()));

/// Activations per key: every time the engine ran the workflow function,
/// replays included. A parked workflow should be activated a handful of times
/// (park, wake, complete), not hundreds.
pub static ACTIVATIONS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, u32>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));

fn record_activation(key: &str) -> u32 {
    let mut activations = ACTIVATIONS.lock().unwrap();
    let n = activations.entry(key.to_string()).or_insert(0);
    *n += 1;
    *n
}

fn mark_parked(key: &str) {
    PARKED_WORKFLOWS.lock().unwrap().insert(key.to_string());
}

#[derive(Serialize, Deserialize)]
pub struct KeyedInput {
    pub key: String,
}

#[derive(Serialize, Deserialize)]
pub struct EventEchoResult {
    pub received: serde_json::Value,
    pub activations: u32,
}

/// Parks on `contract_event`, then returns the payload it received together
/// with how many times it was activated to get there.
///
/// Guards the whole event round trip: the parking activation is accepted by
/// the engine, the parked workflow stays parked (one activation, not a storm),
/// a client can wake it by workflow id alone, and the replay consumes the
/// journaled event and completes.
#[workflow(name = "wait_for_event_echo")]
pub async fn wait_for_event_echo(
    ctx: WorkflowContext,
    input: KeyedInput,
) -> Result<EventEchoResult> {
    let count = record_activation(&input.key);
    mark_parked(&input.key);
    let received: serde_json::Value = ctx.wait_for_event("contract_event").await?;
    Ok(EventEchoResult {
        received,
        activations: count,
    })
}

#[derive(Serialize, Deserialize)]
pub struct EventTimeoutResult {
    pub received: Option<serde_json::Value>,
    pub timed_out: bool,
}

/// Parks on `contract_event` with a two-second timeout that nobody satisfies,
/// and reports whether the timeout fired.
///
/// The deadline is a durable timer the SDK starts beside the wait, so the
/// engine fires it even while no worker holds the workflow, and the workflow
/// completes with `timed_out` set.
#[workflow(name = "wait_for_event_timeout")]
pub async fn wait_for_event_timeout(
    ctx: WorkflowContext,
    input: KeyedInput,
) -> Result<EventTimeoutResult> {
    record_activation(&input.key);
    mark_parked(&input.key);
    let received: Option<serde_json::Value> = ctx
        .wait_for_event_with_timeout("contract_event", std::time::Duration::from_secs(2))
        .await?;
    Ok(EventTimeoutResult {
        timed_out: received.is_none(),
        received,
    })
}

// --- Actor catalog -----------------------------------------------------------
//
// `contract_probe` checks the shared/exclusive scheduling contract end to end:
// declared mode, handler registration, engine resolution, dispatch.
// Concurrency is observed through in-process gauges (statics): the engine
// dispatches both operations to this same worker process, so a gauge reaching
// 2 proves real overlap. The gauges cannot live in durable actor state because
// shared operations must stay read-only (the engine rejects their writes, and
// that rejection is itself a scenario).

use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

static EXCLUSIVE_IN_FLIGHT: AtomicI64 = AtomicI64::new(0);

/// Monotonic count of rendezvous entries per actor key. Monotonic (rather
/// than an in-flight gauge) so the first entrant still observes the second
/// even if the second checks, returns, and exits between the first's polls.
static RENDEZVOUS_ENTERED: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, u32>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));

const RENDEZVOUS_DEADLINE_MS: u64 = 5_000;
const RENDEZVOUS_POLL_MS: u64 = 25;
const EXCLUSIVE_HOLD_MS: u64 = 250;

#[derive(Serialize, Deserialize)]
pub struct RendezvousResult {
    pub observed_concurrent: bool,
}

#[derive(Serialize, Deserialize)]
pub struct AloneResult {
    pub alone: bool,
}

#[derive(Serialize, Deserialize)]
pub struct WriteAttemptResult {
    pub write_rejected: bool,
    pub error: String,
}

#[derive(Serialize, Deserialize)]
pub struct WriteRoundtripResult {
    pub write_ok: bool,
    pub value: String,
}

/// Probe actor observing the scheduler's shared/exclusive behavior.
#[actor(name = "contract_probe")]
pub struct ContractProbe;

#[operations]
impl ContractProbe {
    /// Wait until a second shared invocation has entered on this worker.
    ///
    /// If shared operations dispatch concurrently (correct), the second
    /// invocation enters while the first is still waiting, so both observe an
    /// entry count of 2 and return `observed_concurrent: true`. If the
    /// scheduler wrongly serializes them, the first invocation exhausts the
    /// deadline before the second can enter and reports false.
    #[operation(shared)]
    pub async fn shared_rendezvous(ctx: ActorContext) -> Result<RendezvousResult> {
        let key = ctx.key().to_string();
        {
            let mut entered = RENDEZVOUS_ENTERED.lock().unwrap();
            *entered.entry(key.clone()).or_insert(0) += 1;
        }

        let mut waited = 0u64;
        let mut observed;
        loop {
            observed = RENDEZVOUS_ENTERED
                .lock()
                .unwrap()
                .get(&key)
                .copied()
                .unwrap_or(0)
                >= 2;
            if observed || waited >= RENDEZVOUS_DEADLINE_MS {
                break;
            }
            tokio::time::sleep(Duration::from_millis(RENDEZVOUS_POLL_MS)).await;
            waited += RENDEZVOUS_POLL_MS;
        }
        Ok(RendezvousResult {
            observed_concurrent: observed,
        })
    }

    /// Hold the key briefly and report whether any peer overlapped.
    #[operation(exclusive)]
    pub async fn exclusive_probe(_ctx: ActorContext) -> Result<AloneResult> {
        EXCLUSIVE_IN_FLIGHT.fetch_add(1, Ordering::SeqCst);
        let mut alone = EXCLUSIVE_IN_FLIGHT.load(Ordering::SeqCst) == 1;
        tokio::time::sleep(Duration::from_millis(EXCLUSIVE_HOLD_MS)).await;
        alone = alone && EXCLUSIVE_IN_FLIGHT.load(Ordering::SeqCst) == 1;
        EXCLUSIVE_IN_FLIGHT.fetch_sub(1, Ordering::SeqCst);
        Ok(AloneResult { alone })
    }

    /// Attempt a state write from a read-only operation; expect rejection.
    #[operation(shared)]
    pub async fn shared_write_attempt(ctx: ActorContext) -> Result<WriteAttemptResult> {
        match ctx.state().set("probe", &"should-be-rejected").await {
            Ok(()) => Ok(WriteAttemptResult {
                write_rejected: false,
                error: String::new(),
            }),
            Err(e) => Ok(WriteAttemptResult {
                write_rejected: true,
                error: e.to_string().chars().take(200).collect(),
            }),
        }
    }

    /// Returns its one argument as it received it (sdk-core#149).
    #[operation(shared)]
    pub async fn echo_argument(
        _ctx: ActorContext,
        argument: serde_json::Value,
    ) -> Result<serde_json::Value> {
        Ok(serde_json::json!({ "received": argument }))
    }

    /// Control: exclusive writes must succeed and round-trip.
    #[operation(exclusive)]
    pub async fn exclusive_write_roundtrip(
        ctx: ActorContext,
        input: ValueInput,
    ) -> Result<WriteRoundtripResult> {
        ctx.state().set("value", &input.value).await?;
        let read: Option<String> = ctx.state().get("value").await?;
        let read = read.unwrap_or_default();
        Ok(WriteRoundtripResult {
            write_ok: read == input.value,
            value: read,
        })
    }
}

/// Reports back the heartbeat timeout this task was actually given.
///
/// Guards the whole declaration path: declared by the workflow, recorded by
/// the engine, delivered on poll, and readable by the handler.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObservedTimeouts {
    pub heartbeat_secs: Option<u64>,
}

#[task]
pub async fn timeouts_echo_task(ctx: TaskContext, _input: Empty) -> Result<ObservedTimeouts> {
    Ok(ObservedTimeouts {
        heartbeat_secs: ctx.heartbeat_timeout().map(|d| d.as_secs()),
    })
}

// The scenario is about the per-call timeouts in `TaskOptions`, and this is the
// call that takes them.
#[allow(deprecated)]
#[workflow]
pub async fn task_timeouts_echo(ctx: WorkflowContext, _input: Empty) -> Result<ObservedTimeouts> {
    ctx.execute_task_with_options(
        "timeouts_echo_task",
        Empty::default(),
        orcher_sdk::workflow::TaskOptions::default()
            .with_heartbeat_timeout(std::time::Duration::from_secs(15)),
    )
    .await
}

/// Returns the SDK's typed workflow error.
///
/// The assertion is that the message survives the trip. A failure the engine
/// cannot parse still counts as "the workflow failed", so checking the status
/// alone would miss an error that cannot be reported.
#[workflow]
pub async fn typed_failure(_ctx: WorkflowContext, _input: Empty) -> Result<Empty> {
    Err(Error::Workflow(WorkflowError::StateError(
        "deliberate contract failure".to_string(),
    )))
}

#[derive(Serialize, Deserialize)]
pub struct SleepInput {
    pub sleep_secs: u64,
}

/// What a task that outlived its heartbeat timeout saw.
#[derive(Serialize, Deserialize)]
pub struct OutlivedHeartbeat {
    pub runs: u32,
    pub heartbeat_timeout_given: bool,
    pub outlived_heartbeat_timeout: bool,
}

/// How many times this worker process has started the task, by workflow id:
/// a task timed out and retried here runs twice.
static RUNS: std::sync::LazyLock<std::sync::Mutex<std::collections::HashMap<String, u32>>> =
    std::sync::LazyLock::new(Default::default);

/// Sleeps `sleep_secs` with no heartbeat code of its own, and says how many
/// times it has run for its workflow and whether the sleep outlasted the
/// heartbeat timeout it was held to. Only the worker's own heartbeats keep it
/// alive meanwhile.
#[task]
pub async fn sleep_past_heartbeat_timeout(
    ctx: TaskContext,
    input: SleepInput,
) -> Result<OutlivedHeartbeat> {
    let runs = {
        let mut runs = RUNS.lock().unwrap_or_else(|p| p.into_inner());
        let n = runs.entry(ctx.workflow_id().to_string()).or_default();
        *n += 1;
        *n
    };
    tokio::time::sleep(std::time::Duration::from_secs(input.sleep_secs)).await;
    let timeout = ctx.heartbeat_timeout();
    Ok(OutlivedHeartbeat {
        runs,
        heartbeat_timeout_given: timeout.is_some(),
        outlived_heartbeat_timeout: timeout
            .is_some_and(|t| std::time::Duration::from_secs(input.sleep_secs) > t),
    })
}

/// Runs a task that declares no timeouts for longer than its heartbeat
/// timeout.
#[workflow]
pub async fn outlive_heartbeat_timeout(
    ctx: WorkflowContext,
    input: SleepInput,
) -> Result<OutlivedHeartbeat> {
    ctx.execute_task(sleep_past_heartbeat_timeout, input).await
}

#[derive(Serialize, Deserialize)]
pub struct HeartbeatInput {
    pub beats: u32,
    pub interval_ms: u64,
}

/// What a task that heartbeated from its own code saw.
#[derive(Serialize, Deserialize)]
pub struct HeartbeatsSent {
    pub runs: u32,
    pub beats_sent: u32,
    pub heartbeat_timeout_secs: Option<u64>,
}

/// The progress `report_progress` sends with each heartbeat.
#[derive(Serialize, Deserialize)]
pub struct Progress {
    pub done: u32,
    pub of: u32,
}

/// Heartbeats `{done, of}` from its own code `beats` times, `interval_ms`
/// apart, under a 2-second heartbeat timeout, and says how many of those
/// calls succeeded and how many times it has run for its workflow. Sleeps
/// after each heartbeat, the last one included, so the last details are sent
/// before it returns.
#[task(retry = 1, heartbeat_timeout = 2)]
pub async fn report_progress(ctx: TaskContext, input: HeartbeatInput) -> Result<HeartbeatsSent> {
    let runs = {
        let mut runs = RUNS.lock().unwrap_or_else(|p| p.into_inner());
        let n = runs.entry(ctx.workflow_id().to_string()).or_default();
        *n += 1;
        *n
    };
    let mut beats_sent = 0;
    for done in 1..=input.beats {
        ctx.heartbeat_with_details(Some(Progress {
            done,
            of: input.beats,
        }))
        .await?;
        beats_sent += 1;
        tokio::time::sleep(std::time::Duration::from_millis(input.interval_ms)).await;
    }
    Ok(HeartbeatsSent {
        runs,
        beats_sent,
        heartbeat_timeout_secs: ctx.heartbeat_timeout().map(|t| t.as_secs()),
    })
}

/// Runs a task that heartbeats from its own code past its heartbeat timeout.
#[workflow]
pub async fn heartbeat_from_code(
    ctx: WorkflowContext,
    input: HeartbeatInput,
) -> Result<HeartbeatsSent> {
    ctx.execute_task(report_progress, input).await
}

/// What the task that outlived its worker saw.
#[derive(Serialize, Deserialize)]
pub struct SurvivedWorkerDeath {
    pub survived_worker_death: bool,
}

/// Takes its worker process down when run by a worker started with
/// `ORCHER_CONTRACT_DOOMED_WORKER` set, as a worker dying mid-task would;
/// completes on any other.
#[task(retry = 3)]
pub async fn exit_if_worker_doomed(
    _ctx: TaskContext,
    _input: Empty,
) -> Result<SurvivedWorkerDeath> {
    if std::env::var_os("ORCHER_CONTRACT_DOOMED_WORKER").is_some() {
        eprintln!("contract: exit_if_worker_doomed is taking its worker down");
        std::process::exit(3);
    }
    Ok(SurvivedWorkerDeath {
        survived_worker_death: true,
    })
}

/// Runs a task that takes a doomed worker down with it; completes once the
/// task has run to the end on another.
#[workflow]
pub async fn crash_mid_task(ctx: WorkflowContext, _input: Empty) -> Result<SurvivedWorkerDeath> {
    ctx.execute_task(exit_if_worker_doomed, Empty::default())
        .await
}

// ---------------------------------------------------------------------------
// Cancellation: a cancelled workflow is told, once, and may clean up.
// ---------------------------------------------------------------------------

/// Cleanup that takes long enough to be heartbeated. It reports whether it was
/// told to stop: work started after a cancellation request is cleanup, and the
/// engine must let it finish.
#[task(retry = 1)]
pub async fn cancel_cleanup(ctx: TaskContext, _input: Empty) -> Result<String> {
    let started = std::time::Instant::now();
    while started.elapsed() < std::time::Duration::from_millis(2_500) {
        if ctx.is_cancelled() {
            return Ok("interrupted".to_string());
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    Ok("cleaned".to_string())
}

/// A step a saga can undo.
#[task(retry = 1)]
pub async fn cancel_reserve(_ctx: TaskContext, _input: Empty) -> Result<String> {
    Ok("reserved".to_string())
}

/// Undoes `cancel_reserve`.
#[task(retry = 1)]
pub async fn cancel_release(_ctx: TaskContext, _input: Empty) -> Result<String> {
    Ok("released".to_string())
}

/// Parks on a long sleep and lets the cancellation it is told of end it.
#[workflow(name = "cancel_sleep")]
pub async fn cancel_sleep(ctx: WorkflowContext, input: KeyedInput) -> Result<String> {
    mark_parked(&input.key);
    ctx.sleep(std::time::Duration::from_secs(600)).await?;
    Ok("slept".to_string())
}

#[derive(Serialize, Deserialize)]
pub struct CleanupResult {
    pub told: bool,
    pub cleanup: String,
}

/// Parks on a long sleep; when told it is cancelled, runs cleanup and returns,
/// which ends it completed.
#[workflow(name = "cancel_cleanup")]
pub async fn cancel_cleanup_workflow(
    ctx: WorkflowContext,
    input: KeyedInput,
) -> Result<CleanupResult> {
    mark_parked(&input.key);
    match ctx.sleep(std::time::Duration::from_secs(600)).await {
        Ok(()) => Err(Error::Workflow(WorkflowError::StateError(
            "the sleep finished; the cancellation never arrived".to_string(),
        ))),
        Err(Error::Workflow(WorkflowError::Canceled)) => {
            let cleanup: String = ctx.execute_task(cancel_cleanup, Empty::default()).await?;
            Ok(CleanupResult {
                told: ctx.is_cancel_requested(),
                cleanup,
            })
        }
        Err(other) => Err(other),
    }
}

#[derive(Serialize, Deserialize)]
pub struct CompensatedResult {
    pub compensated: u32,
}

/// Reserves, then parks; when told it is cancelled, compensates the
/// reservation and reports how many compensations ran.
#[workflow(name = "cancel_saga")]
pub async fn cancel_saga(ctx: WorkflowContext, input: KeyedInput) -> Result<CompensatedResult> {
    let mut saga = orcher_sdk::workflow::Saga::new();
    let _: String = saga
        .add_step(&ctx, cancel_reserve, Empty::default())
        .with_compensation(cancel_release)
        .execute()
        .await?;
    mark_parked(&input.key);
    match ctx.sleep(std::time::Duration::from_secs(600)).await {
        Ok(()) => Err(Error::Workflow(WorkflowError::StateError(
            "the sleep finished; the cancellation never arrived".to_string(),
        ))),
        Err(Error::Workflow(WorkflowError::Canceled)) => {
            let pending = saga.pending_compensations() as u32;
            saga.compensate(&ctx).await?;
            Ok(CompensatedResult {
                compensated: pending,
            })
        }
        Err(other) => Err(other),
    }
}

// ---------------------------------------------------------------------------
// A cancellation ends the tasks the workflow had queued: a task scheduled
// before the request, that no worker had started, never starts.
// ---------------------------------------------------------------------------

/// What the cleanup task is given: the key, and how the workflow's wait on
/// its queued task ended.
#[derive(Serialize, Deserialize)]
pub struct CleanupInput {
    pub key: String,
    pub queued_task_wait: String,
}

/// The task the workflow queues before it is cancelled. Retries are allowed,
/// so only the cancellation can be what keeps it from running. orcher-verify
/// judges from the engine that it never started.
#[task(retry = 3)]
pub async fn cancel_queued(_ctx: TaskContext, _input: KeyedInput) -> Result<String> {
    Ok("ran".to_string())
}

/// The cleanup the workflow runs once told it is cancelled. It reports how the
/// workflow's wait ended in one heartbeat's details, which orcher-verify reads
/// from the engine.
#[task(retry = 1)]
pub async fn cancel_queued_cleanup(ctx: TaskContext, input: CleanupInput) -> Result<String> {
    ctx.heartbeat_with_details(Some(
        serde_json::json!({ "queued_task_wait": input.queued_task_wait }),
    ))
    .await?;
    Ok("cleaned".to_string())
}

/// Parks on a task no worker can start yet; when the wait ends, passes how
/// to the cleanup, runs it, and lets the cancellation end the run.
#[workflow(name = "cancel_queued_task")]
pub async fn cancel_queued_task(ctx: WorkflowContext, input: KeyedInput) -> Result<String> {
    mark_parked(&input.key);
    let queued: Result<String> = ctx
        .execute_task(
            cancel_queued,
            KeyedInput {
                key: input.key.clone(),
            },
        )
        .await;
    let queued_task_wait = match queued {
        Ok(_) => "completed".to_string(),
        Err(Error::Workflow(WorkflowError::Canceled)) => "cancellation".to_string(),
        Err(Error::Workflow(WorkflowError::TaskFailed { reason, .. })) => {
            format!("task_failed: {reason}")
        }
        // Suspension, while the task is queued, passes through.
        Err(other) => return Err(other),
    };
    let _: String = ctx
        .execute_task(
            cancel_queued_cleanup,
            CleanupInput {
                key: input.key,
                queued_task_wait,
            },
        )
        .await?;
    Err(Error::Workflow(WorkflowError::Canceled))
}

// ---------------------------------------------------------------------------
// A task timing out on its last attempt reaches its workflow.
// ---------------------------------------------------------------------------

/// What the workflow saw of a task that timed out on its only attempt.
#[derive(Serialize, Deserialize)]
pub struct TerminalTimeoutResult {
    pub caught: bool,
    pub task_type: String,
    pub timed_out: bool,
}

/// As `exit_if_worker_doomed`, with a single attempt: the timeout that ends
/// it is its last.
#[task(retry = 1)]
pub async fn exit_if_worker_doomed_once(
    _ctx: TaskContext,
    _input: Empty,
) -> Result<SurvivedWorkerDeath> {
    if std::env::var_os("ORCHER_CONTRACT_DOOMED_WORKER").is_some() {
        eprintln!("contract: exit_if_worker_doomed_once is taking its worker down");
        std::process::exit(3);
    }
    Ok(SurvivedWorkerDeath {
        survived_worker_death: true,
    })
}

/// Runs a task that takes its worker down on its only attempt, catches the
/// failure its timeout ends in, and reports it.
#[workflow(name = "task_timeout_terminal")]
pub async fn task_timeout_terminal(
    ctx: WorkflowContext,
    _input: Empty,
) -> Result<TerminalTimeoutResult> {
    let outcome: Result<SurvivedWorkerDeath> = ctx
        .execute_task(exit_if_worker_doomed_once, Empty::default())
        .await;
    match outcome {
        Ok(_) => Ok(TerminalTimeoutResult {
            caught: false,
            task_type: String::new(),
            timed_out: false,
        }),
        Err(Error::Workflow(WorkflowError::TaskFailed {
            task_type, reason, ..
        })) => Ok(TerminalTimeoutResult {
            caught: true,
            task_type,
            timed_out: reason.to_lowercase().contains("timed out"),
        }),
        Err(other) => Err(other),
    }
}

/// The attempt a run read.
#[derive(Serialize, Deserialize)]
pub struct AttemptResult {
    pub attempt: i32,
}

/// Returns the attempt its run reads. A first run is attempt 1.
#[workflow(name = "report_attempt")]
pub async fn report_attempt(ctx: WorkflowContext, _input: Empty) -> Result<AttemptResult> {
    Ok(AttemptResult {
        attempt: ctx.attempt(),
    })
}

// ---------------------------------------------------------------------------
// A saga's failed compensation reaches the workflow.
// ---------------------------------------------------------------------------

/// The compensations that ran, by workflow, in the order they ran. Kept by the
/// compensation tasks themselves, which run once each: a task is not run again
/// on replay.
static SAGA_RAN: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, Vec<String>>>,
> = std::sync::LazyLock::new(Default::default);

fn record_compensation(key: &str, name: &str) {
    SAGA_RAN
        .lock()
        .unwrap()
        .entry(key.to_string())
        .or_default()
        .push(name.to_string());
}

/// A saga step's input, which its compensation is given too.
#[derive(Serialize, Deserialize, Clone)]
pub struct SagaInput {
    pub key: String,
}

#[task(retry = 1)]
pub async fn saga_reserve(_ctx: TaskContext, _input: SagaInput) -> Result<String> {
    Ok("reserved".to_string())
}

#[task(retry = 1)]
pub async fn saga_charge(_ctx: TaskContext, _input: SagaInput) -> Result<String> {
    Ok("charged".to_string())
}

/// The step that fails, so the saga compensates.
#[task(retry = 1)]
pub async fn saga_ship(_ctx: TaskContext, _input: SagaInput) -> Result<String> {
    Err(Error::Task(TaskError::execution_failed(
        "the carrier refused the parcel",
    )))
}

/// Undoes `saga_reserve`, and succeeds.
#[task(retry = 1)]
pub async fn saga_release(_ctx: TaskContext, input: SagaInput) -> Result<String> {
    record_compensation(&input.key, "saga_release");
    Ok("released".to_string())
}

/// Undoes `saga_charge`, and fails.
#[task(retry = 1)]
pub async fn saga_refund(_ctx: TaskContext, input: SagaInput) -> Result<String> {
    record_compensation(&input.key, "saga_refund");
    Err(Error::Task(TaskError::execution_failed(
        "the refund was declined",
    )))
}

/// Reports the compensations that ran for a workflow.
#[task(retry = 1)]
pub async fn saga_compensations_ran(_ctx: TaskContext, input: SagaInput) -> Result<Vec<String>> {
    Ok(SAGA_RAN
        .lock()
        .unwrap()
        .get(&input.key)
        .cloned()
        .unwrap_or_default())
}

/// Runs the two steps both saga workflows start with.
async fn saga_two_steps(
    ctx: &WorkflowContext,
    saga: &mut orcher_sdk::workflow::Saga,
    input: &SagaInput,
) -> Result<()> {
    let _: String = saga
        .add_step(ctx, saga_reserve, input.clone())
        .with_compensation(saga_release)
        .execute()
        .await?;
    let _: String = saga
        .add_step(ctx, saga_charge, input.clone())
        .with_compensation(saga_refund)
        .execute()
        .await?;
    Ok(())
}

/// Completes two steps with compensations, then runs a step that fails, and
/// reports the failure the saga raised and the compensations that ran.
#[workflow(name = "saga_step_failure")]
pub async fn saga_step_failure(ctx: WorkflowContext, _input: Empty) -> Result<serde_json::Value> {
    let input = SagaInput {
        key: ctx.workflow_id().to_string(),
    };
    let mut saga = orcher_sdk::workflow::Saga::new();
    saga_two_steps(&ctx, &mut saga, &input).await?;
    let outcome: Result<String> = saga
        .add_step(&ctx, saga_ship, input.clone())
        .execute()
        .await;
    let (compensation_failed, failed_compensations, step_failure_kept) = match outcome {
        Err(e) if e.is_suspend() => return Err(e),
        Err(Error::Workflow(WorkflowError::CompensationFailed {
            failed,
            step_failure,
            ..
        })) => (
            true,
            failed.len(),
            step_failure.is_some_and(|step| step.contains("the carrier refused the parcel")),
        ),
        Err(other) => (
            false,
            0,
            other.to_string().contains("the carrier refused the parcel"),
        ),
        Ok(_) => (false, 0, false),
    };
    let ran: Vec<String> = ctx.execute_task(saga_compensations_ran, input).await?;
    Ok(serde_json::json!({
        "compensation_failed": compensation_failed,
        "failed_compensations": failed_compensations,
        "step_failure_kept": step_failure_kept,
        "compensations_ran": ran,
    }))
}

/// Completes two steps with compensations, then compensates the saga itself,
/// and reports what compensating returned and the compensations that ran.
#[workflow(name = "saga_compensate_failure")]
pub async fn saga_compensate_failure(
    ctx: WorkflowContext,
    _input: Empty,
) -> Result<serde_json::Value> {
    let input = SagaInput {
        key: ctx.workflow_id().to_string(),
    };
    let mut saga = orcher_sdk::workflow::Saga::new();
    saga_two_steps(&ctx, &mut saga, &input).await?;
    let (compensation_failed, failed_compensations) = match saga.compensate(&ctx).await {
        Err(e) if e.is_suspend() => return Err(e),
        Err(Error::Workflow(WorkflowError::CompensationFailed { failed, .. })) => {
            (true, failed.len())
        }
        Err(other) => return Err(other),
        Ok(()) => (false, 0),
    };
    let ran: Vec<String> = ctx.execute_task(saga_compensations_ran, input).await?;
    Ok(serde_json::json!({
        "compensation_failed": compensation_failed,
        "failed_compensations": failed_compensations,
        "compensations_ran": ran,
    }))
}

// ---------------------------------------------------------------------------
// A child workflow named differently on replay is held, not started again.
// ---------------------------------------------------------------------------

/// Runs of `counted_child`, by key.
pub static CHILD_RUNS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, u32>>,
> = std::sync::LazyLock::new(Default::default);

/// A child workflow that counts its runs.
#[workflow(name = "counted_child")]
pub async fn counted_child(_ctx: WorkflowContext, input: KeyedInput) -> Result<serde_json::Value> {
    *CHILD_RUNS.lock().unwrap().entry(input.key).or_insert(0) += 1;
    Ok(serde_json::json!({ "ran": true }))
}

/// Names its child after how many times this worker process has run it, which
/// differs on every replay: deliberately not deterministic.
#[workflow(name = "child_id_changes_on_replay")]
pub async fn child_id_changes_on_replay(
    ctx: WorkflowContext,
    input: KeyedInput,
) -> Result<serde_json::Value> {
    let n = record_activation(&input.key);
    let options = ChildWorkflowOptions::new().workflow_id(format!("{}-child-{n}", input.key));
    let child: serde_json::Value = ctx
        .execute_child_workflow(
            "counted_child",
            KeyedInput {
                key: input.key.clone(),
            },
        )
        .options(options)
        .await?;
    Ok(serde_json::json!({ "child": child }))
}

// ---------------------------------------------------------------------------
// A task added ahead of a recorded one is held, not handed its result.
// ---------------------------------------------------------------------------

/// Runs of `replay_counted`, by key.
pub static COUNTED_TASK_RUNS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, u32>>,
> = std::sync::LazyLock::new(Default::default);

/// The step recorded ahead of the place the code later changes.
#[task]
pub async fn replay_first(_ctx: TaskContext, _input: KeyedInput) -> Result<serde_json::Value> {
    Ok(serde_json::json!({ "first": true }))
}

/// The task the changed code adds: it has no place in the run's journal.
#[task]
pub async fn replay_added(_ctx: TaskContext, _input: KeyedInput) -> Result<serde_json::Value> {
    Ok(serde_json::json!({ "added": true }))
}

/// The recorded step the added task lands on. Counts its runs.
#[task(retry = 1)]
pub async fn replay_counted(_ctx: TaskContext, input: KeyedInput) -> Result<serde_json::Value> {
    *COUNTED_TASK_RUNS
        .lock()
        .unwrap()
        .entry(input.key)
        .or_insert(0) += 1;
    Ok(serde_json::json!({ "counted": true }))
}

/// Runs two tasks, and once the second has run, calls a third ahead of it:
/// what a deploy that adds a task does to a run already in flight. The added
/// task stands where the journal recorded `replay_counted`, so replaying is
/// deliberately not deterministic.
#[workflow(name = "task_added_on_replay")]
pub async fn task_added_on_replay(
    ctx: WorkflowContext,
    input: KeyedInput,
) -> Result<serde_json::Value> {
    record_activation(&input.key);
    let keyed = || KeyedInput {
        key: input.key.clone(),
    };
    let changed = COUNTED_TASK_RUNS
        .lock()
        .unwrap()
        .get(&input.key)
        .copied()
        .unwrap_or(0)
        >= 1;
    let first: serde_json::Value = ctx.execute_task(replay_first, keyed()).await?;
    let added: Option<serde_json::Value> = if changed {
        Some(ctx.execute_task(replay_added, keyed()).await?)
    } else {
        None
    };
    let counted: serde_json::Value = ctx.execute_task(replay_counted, keyed()).await?;
    Ok(serde_json::json!({ "first": first, "added": added, "counted": counted }))
}

// ---------------------------------------------------------------------------
// An activation longer than the task timeout runs once.
// ---------------------------------------------------------------------------

/// The steps of `long_activation` that ran, by key, each appended as it ran.
pub static STEPS_RUN: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, Vec<u32>>>,
> = std::sync::LazyLock::new(Default::default);

/// Input of `long_activation`: how many steps to run and how long each takes.
#[derive(Serialize, Deserialize)]
pub struct LongActivationInput {
    pub key: String,
    pub steps: u32,
    pub step_ms: u64,
}

/// Runs `steps` inline steps of `step_ms` each, one after another in a single
/// activation, so the activation lasts longer than a task timeout shorter than
/// their sum. Each step appends its number to the run's list when it runs.
#[workflow(name = "long_activation")]
pub async fn long_activation(
    ctx: WorkflowContext,
    input: LongActivationInput,
) -> Result<serde_json::Value> {
    record_activation(&input.key);
    for i in 0..input.steps {
        let key = input.key.clone();
        let step_ms = input.step_ms;
        let _: u32 = ctx
            .execute("long_step", move || async move {
                tokio::time::sleep(Duration::from_millis(step_ms)).await;
                STEPS_RUN.lock().unwrap().entry(key).or_default().push(i);
                Ok(i)
            })
            .await?;
    }
    Ok(serde_json::json!({ "steps": input.steps }))
}

// ---------------------------------------------------------------------------
// Falsy values, list inputs and several arguments arrive exactly.
// ---------------------------------------------------------------------------

/// Names one of the six falsy values.
#[derive(Serialize, Deserialize)]
pub struct KindInput {
    pub kind: String,
}

const FALSY_KINDS: [&str; 6] = [
    "zero",
    "false",
    "empty_string",
    "null",
    "empty_list",
    "empty_object",
];

fn falsy(kind: &str) -> Result<serde_json::Value> {
    Ok(match kind {
        "zero" => serde_json::json!(0),
        "false" => serde_json::json!(false),
        "empty_string" => serde_json::json!(""),
        "null" => serde_json::Value::Null,
        "empty_list" => serde_json::json!([]),
        "empty_object" => serde_json::json!({}),
        other => {
            return Err(Error::Workflow(WorkflowError::StateError(format!(
                "no falsy value is named {other:?}"
            ))))
        }
    })
}

/// Returns the falsy value its input names.
#[task]
pub async fn falsy_value(_ctx: TaskContext, input: KindInput) -> Result<serde_json::Value> {
    falsy(&input.kind)
}

/// Asks a task for each falsy value and returns what came back, in order.
#[workflow(name = "falsy_task_results")]
pub async fn falsy_task_results(ctx: WorkflowContext, _input: Empty) -> Result<serde_json::Value> {
    let mut values = Vec::new();
    for kind in FALSY_KINDS {
        let value: serde_json::Value = ctx
            .execute_task(
                falsy_value,
                KindInput {
                    kind: kind.to_string(),
                },
            )
            .await?;
        values.push(value);
    }
    Ok(serde_json::json!({ "values": values }))
}

/// Returns the falsy value its input names as its whole result.
#[workflow(name = "falsy_result")]
pub async fn falsy_result(_ctx: WorkflowContext, input: KindInput) -> Result<serde_json::Value> {
    falsy(&input.kind)
}

/// Takes a list as its one input and returns it.
#[task]
pub async fn list_task(
    _ctx: TaskContext,
    items: Vec<serde_json::Value>,
) -> Result<Vec<serde_json::Value>> {
    Ok(items)
}

/// Takes a list as its one input, passes it to a task that takes a list, and
/// reports what each received.
#[workflow(name = "list_input")]
pub async fn list_input(
    ctx: WorkflowContext,
    items: Vec<serde_json::Value>,
) -> Result<serde_json::Value> {
    let task_received: Vec<serde_json::Value> = ctx.execute_task(list_task, items.clone()).await?;
    Ok(serde_json::json!({
        "workflow_received": items,
        "task_received": task_received,
    }))
}

/// Several arguments, by name.
#[derive(Serialize, Deserialize, Clone)]
pub struct SeveralArguments {
    pub name: String,
    pub count: i64,
    pub tags: Vec<String>,
    pub gift: bool,
}

/// Takes several values as a tuple, which travels as a list, and reports them
/// by name.
#[task]
pub async fn several_arguments_task(
    _ctx: TaskContext,
    args: (String, i64, Vec<String>, bool),
) -> Result<SeveralArguments> {
    let (name, count, tags, gift) = args;
    Ok(SeveralArguments {
        name,
        count,
        tags,
        gift,
    })
}

/// Takes several arguments by name, passes them on to a task that takes
/// several values, and reports what each received.
#[workflow(name = "several_arguments")]
pub async fn several_arguments(
    ctx: WorkflowContext,
    input: SeveralArguments,
) -> Result<serde_json::Value> {
    let task_received: SeveralArguments = ctx
        .execute_task(
            several_arguments_task,
            (
                input.name.clone(),
                input.count,
                input.tags.clone(),
                input.gift,
            ),
        )
        .await?;
    Ok(serde_json::json!({
        "workflow_received": input,
        "task_received": task_received,
    }))
}

#[derive(Serialize, Deserialize)]
pub struct ChildrenInput {
    pub children: u32,
}

#[derive(Serialize, Deserialize)]
pub struct ReceivedList {
    pub received: Vec<serde_json::Value>,
}

/// Waits for one `contract_event` and returns its payload.
#[workflow(name = "child_waits_for_event")]
pub async fn child_waits_for_event(
    ctx: WorkflowContext,
    _input: Empty,
) -> Result<serde_json::Value> {
    ctx.wait_for_event("contract_event").await
}

/// Starts `children` children, sends each one `contract_event` carrying its
/// index in the same turn, and returns what each child received, in order.
#[workflow(name = "parent_sends_every_child_an_event")]
pub async fn parent_sends_every_child_an_event(
    ctx: WorkflowContext,
    input: ChildrenInput,
) -> Result<ReceivedList> {
    let mut children = Vec::new();
    for _ in 0..input.children {
        children.push(
            ctx.start_child_workflow("child_waits_for_event", Empty::default())
                .await?,
        );
    }
    for (i, child) in children.iter().enumerate() {
        child.send_event("contract_event", i).await?;
    }
    let mut received = Vec::new();
    for child in &children {
        received.push(child.result().await?);
    }
    Ok(ReceivedList { received })
}

/// Waits for `first`, `second` and `third`, in that order, and returns their
/// payloads.
#[workflow(name = "child_waits_for_three_events")]
pub async fn child_waits_for_three_events(
    ctx: WorkflowContext,
    _input: Empty,
) -> Result<ReceivedList> {
    let mut received = Vec::new();
    for name in ["first", "second", "third"] {
        received.push(ctx.wait_for_event(name).await?);
    }
    Ok(ReceivedList { received })
}

/// Sends one child `first` and `second` in one turn, sleeps a second, sends
/// `third`, and returns what the child received.
#[workflow(name = "parent_sends_one_child_three_events")]
pub async fn parent_sends_one_child_three_events(
    ctx: WorkflowContext,
    _input: Empty,
) -> Result<ReceivedList> {
    let child = ctx
        .start_child_workflow("child_waits_for_three_events", Empty::default())
        .await?;
    child.send_event("first", 1).await?;
    child.send_event("second", 2).await?;
    ctx.sleep(std::time::Duration::from_secs(1)).await?;
    child.send_event("third", 3).await?;
    child.result().await
}
