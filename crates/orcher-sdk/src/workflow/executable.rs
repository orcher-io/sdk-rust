//! How workflow steps run: registered tasks and inline closures.
//!
//! Both kinds of step are journaled. On replay, a step whose result is already
//! in the journal returns that result instead of running again, which keeps
//! workflow code deterministic across runs.
//!
//! - Registered tasks (`execute_task`) are declared with `#[task]`, have typed
//!   inputs and outputs, and are dispatched by the engine to a worker.
//! - Inline closures (`execute`) are defined in the workflow body and run in the
//!   workflow process. Use them for one-off calls that do not merit a task.
//!
//! ## Usage
//!
//! ```rust
//! use orcher_sdk::prelude::*;
//!
//! #[task(retry = 3)]
//! async fn send_email(_ctx: TaskContext, to: String) -> Result<String> {
//!     Ok(format!("sent to {to}"))
//! }
//!
//! #[workflow]
//! async fn notify(ctx: WorkflowContext, user_id: String) -> Result<String> {
//!     // An inline closure
//!     let email: String = ctx
//!         .execute("look_up_email", move || async move { Ok(format!("{user_id}@example.com")) })
//!         .await?;
//!
//!     // A registered task
//!     ctx.execute_task(send_email, email).await
//! }
//! ```

use crate::error::{Error, Result};
use crate::log_text::LogText;
use crate::workflow::WorkflowContext;
use metrics::{counter, histogram};
use serde::{de::DeserializeOwned, Serialize};
use std::future::Future;
use std::marker::PhantomData;
use std::time::Instant;

/// A step that can run inside a workflow and be replayed from the journal.
///
/// [`TaskExecution`] runs a registered `#[task]`; [`ClosureExecution`] runs an
/// inline closure. Both journal their result, and on replay both return the
/// journaled result instead of running again.
///
/// ## Example
///
/// ```rust
/// # use orcher_sdk::prelude::*;
/// # #[task]
/// # async fn my_task(_ctx: TaskContext, input: String) -> Result<String> { Ok(input) }
/// # async fn example(ctx: &WorkflowContext) -> Result<()> {
/// // A registered task
/// let result: String = ctx.execute_task(my_task, "input".to_string()).await?;
///
/// // An inline closure
/// let result: i32 = ctx.execute("fetch_data", || async { Ok(42) }).await?;
/// # Ok(())
/// # }
/// ```
pub trait Executable<O> {
    /// Runs the step, or returns its journaled result when replaying.
    ///
    /// `step_name` names the step; combined with the context's sequence
    /// number it forms the journal key.
    ///
    /// # Errors
    ///
    /// Returns an error if the step fails or its input or result cannot be
    /// serialized or deserialized. A task that has not completed yet returns a
    /// suspension error so the runtime can schedule it.
    fn execute_in_context(
        self,
        ctx: &WorkflowContext,
        step_name: &str,
    ) -> impl Future<Output = Result<O>> + Send;
}

// ============================================================================
// Implementation: Task Execution (from registry)
// ============================================================================

/// A step that runs a registered task with the given input.
///
/// The SDK does not run the task itself. It asks the engine to schedule the
/// task on a worker, using the retry policy and limits declared on `#[task]`,
/// and returns the result once the engine journals it.
pub struct TaskExecution<I, O> {
    input: I,
    options: crate::workflow::TaskOptions,
    _output: PhantomData<O>,
}

impl<I, O> TaskExecution<I, O>
where
    I: Serialize + Send + Sync + 'static,
    O: DeserializeOwned + Send + Sync + 'static,
{
    /// Creates a task step with the given input.
    pub fn new(input: I) -> Self {
        Self {
            input,
            options: crate::workflow::TaskOptions::default(),
            _output: PhantomData,
        }
    }

    /// Runs this call with `options`. What they set overrides what the task
    /// declared on `#[task]`; what they leave unset keeps it. Their `task_id`
    /// is not used: the kernel names every step from its place in the code.
    pub fn with_options(mut self, options: crate::workflow::TaskOptions) -> Self {
        self.options = options;
        self
    }
}

// ============================================================================
// Implementation: Task Execution (from registry)
// ============================================================================

impl<I, O> Executable<O> for TaskExecution<I, O>
where
    I: Serialize + Send + Sync + 'static,
    O: DeserializeOwned + Send + Sync + 'static,
{
    async fn execute_in_context(self, ctx: &WorkflowContext, step_name: &str) -> Result<O> {
        use crate::workflow::command::{ScheduleTaskCommand, TaskRetryPolicy};
        use std::time::Duration;

        let start = Instant::now();

        counter!(
            "orcher.workflow.execute.task.calls",
            "step_name" => step_name.to_string()
        )
        .increment(1);

        // One number from the step counter names the step and is its command's sequence.
        // It is taken once, on every path, so the id is identical on every replay as
        // long as the workflow issues its steps in the same order.
        let sequence = ctx.next_sequence();
        let task_id = ctx.step_id(
            orcher_sdk_core::kernel::step_ids::StepKind::Task,
            sequence,
            || format!("{}_{}", step_name, sequence),
        );
        ctx.reach_step(
            crate::workflow::StepKind::Task,
            &task_id,
            crate::workflow::Called::Work(step_name.to_string()),
        );
        ctx.cancellation_for(&task_id)?;

        // When replaying, the engine has sent the journaled results of completed
        // tasks; look this one up.
        // The state lock is not held across an await: it ends with this block.
        let (replaying, cached_result, held) = {
            let state = ctx.state.lock().unwrap();
            let replaying = state.replaying;
            let cached_result = state.awaited(&task_id).cloned();
            let held = state.held(&task_id);
            if replaying && cached_result.is_some() {
                // Received: the workflow's clock moves to when it was journaled.
                state.observe(&task_id);
            }

            tracing::trace!(
                task_id = %LogText(&task_id),
                step_name = %LogText(&step_name),
                replaying = replaying,
                has_cached = cached_result.is_some(),
                cached_len = cached_result.as_ref().map(|v| v.len()).unwrap_or(0),
                total_pending = state.pending_task_results.len(),
                "Looking up the task's recorded result"
            );
            (replaying, cached_result, held)
        };

        if replaying {
            if let Some(result_bytes) = cached_result {
                let output: O = decode_task_result(&task_id, step_name, &result_bytes)?;

                counter!(
                    "orcher.workflow.execute.cache_hits",
                    "step_name" => step_name.to_string(),
                    "step_type" => "task"
                )
                .increment(1);

                histogram!(
                    "orcher.workflow.step.duration_ms",
                    "step_type" => "task",
                    "step_name" => step_name.to_string(),
                    "cached" => "true"
                )
                .record(start.elapsed().as_millis() as f64);

                return Ok(output);
            }
            // No journaled result: replay has caught up with the journal and this is
            // the next step to run. Fall through to schedule it.
            tracing::info!(
                task_id = %LogText(&task_id),
                step_name = %LogText(&step_name),
                "Task result not in cache during replay - this is a new step, will execute fresh"
            );
        }

        counter!(
            "orcher.workflow.execute.cache_misses",
            "step_name" => step_name.to_string(),
            "step_type" => "task"
        )
        .increment(1);

        let input_bytes = serde_json::to_vec(&self.input).map_err(|e| {
            Error::Serialization(format!(
                "Failed to serialize task input for '{}': {}",
                step_name, e
            ))
        })?;

        tracing::debug!(
            task_id = %LogText(&task_id),
            step_name = %LogText(&step_name),
            "Scheduling task execution (will be sent to server)"
        );

        // The task is not run here. A ScheduleTask command goes to the engine,
        // which journals the schedule, dispatches the task to a worker on the
        // queue, and journals the result when the task completes.
        // A queue override set for this step applies to it only.
        let task_queue = {
            let mut state = ctx.state.lock().unwrap();
            state
                .task_queue_override
                .take()
                .unwrap_or_else(|| ctx.execution().task_queue.clone())
        };
        // Use the retry policy declared on the task (#[task(retry = N)] or
        // retry_policy(...)); tasks without one get the default below.
        let options = self.options;
        let retry_policy = Option::<TaskRetryPolicy>::from(&options)
            .or_else(|| {
                crate::worker::registration::task_retry_policy(step_name).map(|p| TaskRetryPolicy {
                    max_attempts: p.max_attempts,
                    initial_interval: p.initial_interval,
                    max_interval: p.max_interval,
                    backoff_coefficient: p.backoff_coefficient,
                    non_retryable_errors: p.non_retryable_errors,
                })
            })
            .unwrap_or(TaskRetryPolicy {
                max_attempts: 3,
                initial_interval: Duration::from_secs(1),
                max_interval: Duration::from_secs(60),
                backoff_coefficient: 2.0,
                non_retryable_errors: vec![],
            });
        let declared = crate::worker::registration::task_limits(step_name);
        let command = ScheduleTaskCommand {
            sequence,
            task_id: task_id.clone(),
            task_type: step_name.to_string(),
            task_queue,
            input: input_bytes,
            // This call's options, else the limits declared on
            // `#[task(timeout = .., heartbeat_timeout = ..)]`. Without either
            // the task gets 300 seconds.
            timeout: options
                .timeout
                .or_else(|| {
                    declared
                        .and_then(|d| d.timeout_secs)
                        .map(Duration::from_secs)
                })
                .unwrap_or(Duration::from_secs(300)),
            heartbeat_timeout: options.heartbeat_timeout.or_else(|| {
                declared
                    .and_then(|d| d.heartbeat_timeout_secs)
                    .map(Duration::from_secs)
            }),
            queue_timeout: options.queue_timeout,
            retry_policy: Some(retry_policy),
            headers: options.headers,
            // This call's, else declared on `#[task(priority = ..)]`; 0
            // without either.
            priority: options
                .priority
                .or_else(|| declared.and_then(|d| d.priority))
                .unwrap_or(0),
            rate_limit: options.rate_limit,
        };

        // Mark the step as a task so its result is not recorded as a closure.
        {
            let mut state = ctx.state.lock().unwrap();
            state.step_type_map.insert(task_id.clone(), 0); // 0 = Task
        }

        // A task whose result the journal holds is not issued again: it waits
        // for its turn to be handed it.
        if !held {
            ctx.add_command(crate::workflow::command::WorkflowCommand::ScheduleTask(
                command,
            ));
        }

        histogram!(
            "orcher.workflow.step.duration_ms",
            "step_type" => "task",
            "step_name" => step_name.to_string(),
            "cached" => "false"
        )
        .record(start.elapsed().as_millis() as f64);

        // Suspend the workflow. The executor catches this error, sends the queued
        // commands to the engine, and replays the workflow once the task completes;
        // the result is then found in the journal above.
        let reason = format!("Task '{}' scheduled for execution", step_name);
        loop {
            ctx.park_on(&task_id, reason.clone(), vec![task_id.clone()])
                .await?;
            ctx.cancellation_for(&task_id)?;
            if let Some(result_bytes) = ctx.receive_result(&task_id) {
                return decode_task_result(&task_id, step_name, &result_bytes);
            }
        }
    }
}

// ============================================================================
// Implementation: Closure Execution (inline operations)
// ============================================================================

/// A step that runs an inline closure in the workflow process.
///
/// Use it for one-off calls such as an HTTP request or a database query. The
/// closure runs locally, not on a worker. Its result is journaled when the
/// workflow run completes; after that, replay returns the journaled result and
/// the closure does not run again. A closure that has run but whose result has
/// not been journaled yet may run again, so it should be safe to repeat.
///
/// ## Example
///
/// ```rust
/// # use orcher_sdk::prelude::*;
/// #[derive(Serialize, Deserialize)]
/// struct User {
///     name: String,
/// }
///
/// async fn fetch_user(id: u64) -> Result<User> {
///     // An HTTP call in a real program.
///     Ok(User { name: format!("user-{id}") })
/// }
///
/// # async fn example(ctx: &WorkflowContext) -> Result<User> {
/// let user: User = ctx.execute("fetch_user_api", || fetch_user(123)).await?;
/// # Ok(user)
/// # }
/// ```
pub struct ClosureExecution<F, Fut, O> {
    closure: F,
    _marker: PhantomData<(Fut, O)>,
}

impl<F, Fut, O> ClosureExecution<F, Fut, O>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = Result<O>> + Send,
    O: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    /// Creates a closure step. `ctx.execute()` calls this for you.
    pub fn new(closure: F) -> Self {
        Self {
            closure,
            _marker: PhantomData,
        }
    }
}

impl<F, Fut, O> Executable<O> for ClosureExecution<F, Fut, O>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = Result<O>> + Send,
    O: Serialize + DeserializeOwned + Send + Sync + 'static,
{
    async fn execute_in_context(self, ctx: &WorkflowContext, step_name: &str) -> Result<O> {
        let start = Instant::now();

        counter!(
            "orcher.workflow.execute.closure.calls",
            "step_name" => step_name.to_string()
        )
        .increment(1);

        // Sequence-based, so the id is the same on every replay.
        let sequence = ctx.next_sequence();
        let step_id = ctx.step_id(
            orcher_sdk_core::kernel::step_ids::StepKind::Value,
            sequence,
            || format!("{}_{}", step_name, sequence),
        );

        let (replaying, cached_result) = {
            let mut state = ctx.state.lock().unwrap();
            let replaying = state.replaying;
            let cached_result = state.pending_task_results.get(&step_id).cloned();
            if replaying && cached_result.is_some() {
                // Read back, not waited for: the clock stays where the first run had it.
                state.received(&step_id);
                // Sent in its place, satisfied, so a later `patched` call is
                // placed after it.
                state.progress += 1;
                state.reached_steps.push(crate::workflow::ReachedStep {
                    kind: crate::workflow::StepKind::Value,
                    id: step_id.clone(),
                    called: crate::workflow::Called::Value,
                    sequence: None,
                });
            }
            (replaying, cached_result)
        }; // Released before the closure is awaited.

        if replaying {
            if let Some(result_bytes) = cached_result {
                counter!(
                    "orcher.workflow.execute.cache_hits",
                    "step_name" => step_name.to_string(),
                    "step_type" => "closure"
                )
                .increment(1);

                tracing::debug!(
                    step_id = %LogText(&step_id),
                    step_name = %LogText(&step_name),
                    "Replaying closure execution from journal"
                );

                let output: O = serde_json::from_slice(&result_bytes).map_err(|e| {
                    Error::Serialization(format!(
                        "Failed to deserialize closure result for '{}': {}",
                        step_name,
                        crate::payload::read_failure::<O>(&e)
                    ))
                })?;

                histogram!(
                    "orcher.workflow.step.duration_ms",
                    "step_type" => "closure",
                    "step_name" => step_name.to_string(),
                    "cached" => "true"
                )
                .record(start.elapsed().as_millis() as f64);

                return Ok(output);
            }

            // No journaled result: replay has caught up and this is the next step.
            tracing::info!(
                step_id = %LogText(&step_id),
                step_name = %LogText(&step_name),
                "Closure result not in cache during replay - this is a new step, will execute fresh"
            );
        }

        counter!(
            "orcher.workflow.execute.cache_misses",
            "step_name" => step_name.to_string(),
            "step_type" => "closure"
        )
        .increment(1);

        tracing::debug!(
            step_id = %LogText(&step_id),
            step_name = %LogText(&step_name),
            "Executing closure (fresh execution)"
        );

        if ctx.state.lock().unwrap().verifying {
            // A release check replays the code and runs nothing: a closure
            // whose value the history does not record waits here instead,
            // issuing nothing. A verify activation is never held, so nothing
            // wakes it; were it woken, it would wait again.
            loop {
                ctx.park(
                    format!("Closure '{step_name}' is not run when verifying a release"),
                    vec![],
                )
                .await?;
            }
        }
        ctx.state.lock().unwrap().values_run.insert(step_id.clone());
        let exec_result = {
            // What drives the workflow waits for this before it concludes
            // that the code has stopped.
            let _running = ctx.closure_running();
            (self.closure)().await
        };

        // Failed attempts count too.
        {
            let mut state = ctx.state.lock().unwrap();
            let count = state
                .step_attempt_counts
                .entry(step_id.clone())
                .or_insert(0);
            *count += 1;
        }

        let result = match exec_result {
            Ok(r) => r,
            Err(e) => {
                // Record the failure before propagating the error, so
                // extract_failed_closure_commands can report which step failed.
                let failure = crate::workflow::StepFailure {
                    message: e.to_string(),
                    stack_trace: String::new(),
                    source: "ClosureExecution".to_string(),
                    failure_type: "ClosureError".to_string(),
                };
                {
                    let mut state = ctx.state.lock().unwrap();
                    state.pending_task_failures.insert(step_id.clone(), failure);
                    state.step_type_map.insert(step_id.clone(), 1);
                }
                return Err(e);
            }
        };

        let result_bytes = serde_json::to_vec(&result).map_err(|e| {
            Error::Serialization(format!(
                "Failed to serialize closure result for '{}': {}",
                step_name, e
            ))
        })?;

        // The result goes to the engine for journaling with the activation's
        // answer (see extract_closure_commands), and ahead of it now, where the
        // engine records it at once, so a crash later in the activation does
        // not run the closure again.
        {
            let mut state = ctx.state.lock().unwrap();
            state
                .pending_task_results
                .insert(step_id.clone(), result_bytes);
            state.step_type_map.insert(step_id.clone(), 1); // 1 = Closure
        }
        ctx.step_finished();

        tracing::info!(
            step_id = %LogText(&step_id),
            step_name = %LogText(&step_name),
            duration_ms = start.elapsed().as_millis(),
            "Closure executed successfully"
        );

        histogram!(
            "orcher.workflow.step.duration_ms",
            "step_type" => "closure",
            "step_name" => step_name.to_string(),
            "cached" => "false"
        )
        .record(start.elapsed().as_millis() as f64);

        Ok(result)
    }
}

/// Encodes a terminal task failure the way it is journaled: the JSON sentinel
/// that [`decode_task_result`] raises as `TaskFailed`.
///
/// `attempts` is how many times the task ran; the decode side reports it, with
/// the failure's `error_type` and `code`.
pub(crate) fn encode_task_failure(
    message: &str,
    error_type: &str,
    code: crate::error::TaskFailureCode,
    attempts: i32,
) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        crate::error::TASK_FAILED_SENTINEL_KEY: true,
        "message": message,
        "error_type": error_type,
        "code": code.as_str(),
        "attempts": attempts,
    }))
    // A JSON object of strings and a number always serializes.
    .expect("task failure sentinel serializes")
}

/// Decodes the journaled result of the task `task_id`, of type `task_type`.
///
/// A task that failed for good is journaled as a JSON sentinel (see
/// `TASK_FAILED_SENTINEL_KEY`), raised here as a catchable `TaskFailed` error rather
/// than deserialized as a success value, so workflow code and saga compensation can
/// observe the failure. Every way of running a task decodes its result here.
pub(crate) fn decode_task_result<O: DeserializeOwned>(
    task_id: &str,
    task_type: &str,
    result_bytes: &[u8],
) -> Result<O> {
    // A journaled result is never empty; an empty one means the result was lost
    // when it was injected into the context.
    if result_bytes.is_empty() {
        tracing::error!(
            task_id = %LogText(&task_id),
            task_type = %LogText(&task_type),
            "Found an empty journaled task result during replay"
        );
        return Err(Error::Workflow(crate::error::WorkflowError::StateError(
            format!(
                "Invalid replay state: Task '{}' has empty result in cache. \
                 This indicates a bug in result injection or journal conversion.",
                task_type
            ),
        )));
    }

    if let Ok(v) = serde_json::from_slice::<serde_json::Value>(result_bytes) {
        if v.get(crate::error::TASK_FAILED_SENTINEL_KEY)
            .and_then(|b| b.as_bool())
            .unwrap_or(false)
        {
            let reason = v
                .get("message")
                .and_then(|m| m.as_str())
                .unwrap_or("task failed")
                .to_string();
            tracing::info!(
                task_id = %LogText(&task_id),
                task_type = %LogText(&task_type),
                reason = %LogText(&reason),
                "Replaying terminal task failure from journal"
            );
            // A sentinel written before failures carried a type and category
            // decodes with neither.
            let error_type = v
                .get("error_type")
                .and_then(|t| t.as_str())
                .unwrap_or_default()
                .to_string();
            let code = v
                .get("code")
                .and_then(|c| c.as_str())
                .map(crate::error::TaskFailureCode::from_name)
                .unwrap_or_default();
            return Err(Error::Workflow(crate::error::WorkflowError::TaskFailed {
                task_type: task_type.to_string(),
                attempts: v.get("attempts").and_then(|a| a.as_u64()).unwrap_or(1) as u32,
                reason,
                error_type,
                code,
            }));
        }
    }

    serde_json::from_slice(result_bytes).map_err(|e| {
        tracing::error!(
            task_id = %LogText(&task_id),
            task_type = %LogText(&task_type),
            result_len = result_bytes.len(),
            error = %LogText(&e),
            "Failed to deserialize journaled task result"
        );
        Error::Serialization(format!(
            "Failed to deserialize task result for '{}': {} (result length: {})",
            task_type,
            crate::payload::read_failure::<O>(&e),
            result_bytes.len()
        ))
    })
}

// ============================================================================
// Helper Functions for Type Inference
// ============================================================================

/// Wraps a task input in a [`TaskExecution`]; used by `ctx.execute()`.
#[doc(hidden)]
pub fn task_execution<I, O>(input: I) -> TaskExecution<I, O>
where
    I: Serialize + Send + Sync + 'static,
    O: DeserializeOwned + Send + Sync + 'static,
{
    TaskExecution::new(input)
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_task_execution_construction() {
        let _task_exec = TaskExecution::<String, String>::new("input".to_string());
    }
}
