//! Execution runtime: runs workflow and task handlers on work polled by sdk-core.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::{RwLock, Semaphore};

use crate::error::Error;
use crate::payload::Payload;
use crate::worker::registration::{TaskHandlerFn, WorkflowHandlerFn};
use crate::workflow::closure_commands::extract_closure_commands;
use crate::workflow::ReachedStep;
use crate::workflow::{WorkflowCommand, WorkflowContext};
use crate::TaskContext;

use crate::worker::activation::{data, duration, is_terminal, kernel_command, Produced, Refusal};
use crate::worker::live_runs::{HeldRun, LiveRuns, RunningCode};

use orcher_proto::host::v1::{task_outcome, TaskAssignment, TaskOutcome};
use orcher_proto::kernel::v1::{
    command, query_answer, update_answer, Command, EndCancelled, Failure, FailureCode, QueryAnswer,
    UpdateAnswer,
};

/// Limits and defaults for an [`ExecutionRuntime`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RuntimeConfig {
    /// Workflow handlers allowed to run at the same time.
    pub max_concurrent_workflows: usize,
    /// Task handlers allowed to run at the same time.
    pub max_concurrent_tasks: usize,
    /// Queue that scheduled tasks go to when a workflow names none.
    pub default_task_queue: String,
    /// Namespace this runtime executes in.
    pub namespace: String,
    /// Runs whose code is kept suspended between activations, so the next
    /// activation of one goes on from where its code waited instead of
    /// running it from the start (see [`WorkerConfig::max_live_runs`]). 0, the
    /// default, keeps none.
    ///
    /// [`WorkerConfig::max_live_runs`]: crate::worker::WorkerConfig::max_live_runs
    pub max_live_runs: usize,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            max_concurrent_workflows: 100,
            max_concurrent_tasks: 200,
            default_task_queue: "default".to_string(),
            namespace: "default".to_string(),
            max_live_runs: 0,
        }
    }
}

/// Snapshot of execution statistics.
#[derive(Debug, Clone)]
pub struct RuntimeStats {
    /// Workflow tasks started.
    pub workflows_executed: u64,
    /// Workflow tasks that returned a result.
    pub workflows_succeeded: u64,
    /// Workflow tasks that failed.
    pub workflows_failed: u64,
    /// Tasks started.
    pub tasks_executed: u64,
    /// Tasks that returned a result.
    pub tasks_succeeded: u64,
    /// Tasks that failed.
    pub tasks_failed: u64,
}

/// Runs registered workflow and task handlers on work received from sdk-core.
///
/// Semaphores cap how many workflow and task handlers run at once.
pub struct ExecutionRuntime {
    config: RuntimeConfig,
    workflow_handlers: Arc<RwLock<HashMap<String, WorkflowHandlerFn>>>,
    task_handlers: Arc<RwLock<HashMap<String, TaskHandlerFn>>>,
    workflow_semaphore: Arc<Semaphore>,
    task_semaphore: Arc<Semaphore>,
    /// The runs whose code is held between activations.
    live: LiveRuns,

    // Counters reported by `stats()`.
    workflows_executed: AtomicU64,
    workflows_succeeded: AtomicU64,
    workflows_failed: AtomicU64,
    tasks_executed: AtomicU64,
    tasks_succeeded: AtomicU64,
    tasks_failed: AtomicU64,
    last_success_time: std::sync::Mutex<Option<Instant>>,
}

impl ExecutionRuntime {
    /// Creates a runtime with no handlers registered.
    pub fn new(config: RuntimeConfig) -> Self {
        let workflow_semaphore = Arc::new(Semaphore::new(config.max_concurrent_workflows));
        let task_semaphore = Arc::new(Semaphore::new(config.max_concurrent_tasks));

        Self {
            live: LiveRuns::new(config.max_live_runs),
            config,
            workflow_handlers: Arc::new(RwLock::new(HashMap::new())),
            task_handlers: Arc::new(RwLock::new(HashMap::new())),
            workflow_semaphore,
            task_semaphore,
            workflows_executed: AtomicU64::new(0),
            workflows_succeeded: AtomicU64::new(0),
            workflows_failed: AtomicU64::new(0),
            tasks_executed: AtomicU64::new(0),
            tasks_succeeded: AtomicU64::new(0),
            tasks_failed: AtomicU64::new(0),
            last_success_time: std::sync::Mutex::new(None),
        }
    }

    /// Current execution counters.
    pub fn stats(&self) -> RuntimeStats {
        RuntimeStats {
            workflows_executed: self.workflows_executed.load(Ordering::Relaxed),
            workflows_succeeded: self.workflows_succeeded.load(Ordering::Relaxed),
            workflows_failed: self.workflows_failed.load(Ordering::Relaxed),
            tasks_executed: self.tasks_executed.load(Ordering::Relaxed),
            tasks_succeeded: self.tasks_succeeded.load(Ordering::Relaxed),
            tasks_failed: self.tasks_failed.load(Ordering::Relaxed),
        }
    }

    /// When a workflow or task last succeeded, if one has.
    pub fn last_success_time(&self) -> Option<Instant> {
        *self.last_success_time.lock().unwrap()
    }

    /// Registers the handler for workflows of `workflow_type`, replacing any
    /// earlier one.
    pub async fn register_workflow_handler(
        &self,
        workflow_type: impl Into<String>,
        handler: WorkflowHandlerFn,
    ) {
        let workflow_type = workflow_type.into();
        tracing::info!(workflow_type = %workflow_type, "Registering workflow handler in runtime");
        self.workflow_handlers
            .write()
            .await
            .insert(workflow_type, handler);
    }

    /// Registers the handler for tasks of `task_type`, replacing any earlier one.
    pub async fn register_task_handler(
        &self,
        task_type: impl Into<String>,
        handler: TaskHandlerFn,
    ) {
        let task_type = task_type.into();
        tracing::info!(task_type = %task_type, "Registering task handler in runtime");
        self.task_handlers.write().await.insert(task_type, handler);
    }

    /// Drops the code of every run held, as the worker stops.
    pub(crate) fn release_held_runs(&self) {
        self.live.clear();
    }

    /// Whether this runtime holds runs' code between activations.
    #[cfg(test)]
    pub(crate) fn holds_runs(&self) -> bool {
        self.live.enabled()
    }

    /// How many runs' code is held.
    #[cfg(test)]
    pub(crate) fn held_runs(&self) -> usize {
        self.live.len()
    }

    /// Runs one activation as the kernel protocol carries it; returns what
    /// it produced, with the steps the code reached and their kinds. An
    /// activation that cannot be read, or a continuation of a run not held
    /// where it says, is refused, for the protocol error it answers with.
    pub(crate) async fn execute_activation(
        &self,
        activation: orcher_proto::kernel::v1::RunActivation,
        step_finished: Option<crate::workflow::StepFinished>,
    ) -> std::result::Result<(Produced, Vec<ReachedStep>), Refusal> {
        let run_id = activation
            .run
            .as_ref()
            .map(|run| run.run_id.clone())
            .unwrap_or_default();
        let last_sequence = crate::worker::activation::last_sequence(&activation);
        // A release check's activation replays the run under the code being
        // checked, which need not be the code running it: it neither takes
        // nor leaves the run's held code.
        let verify = activation.mode == orcher_proto::kernel::v1::ActivationMode::Verify as i32;
        // sdk-core gave these runs' places to others: their next activations
        // come whole.
        self.live.release(&activation.release_runs);
        // Whether sdk-core holds the run from here on, if its code waits.
        let hold = activation.hold;
        let (ctx, input, asked, held) = if activation.continues {
            // Only a run held where the kernel says it stopped goes on: any
            // other is sent whole at once.
            let Some(held) = self.live.take(&run_id) else {
                return Err(Refusal::run_not_held("the worker does not hold the run"));
            };
            if held.last_sequence != activation.resumes_after {
                return Err(Refusal::run_not_held(format!(
                    "the run's code was given outcomes through {}, not {}",
                    held.last_sequence, activation.resumes_after
                )));
            }
            let asked = crate::worker::activation::continue_load(activation, &held.ctx)?;
            (held.ctx.clone(), None, asked, Some(held))
        } else {
            // A run sent whole runs from the start: what was held of it is
            // dropped.
            if !verify {
                drop(self.live.take(&run_id));
            }
            let loaded = crate::worker::activation::load(activation, &self.config.namespace)?;
            (loaded.ctx, loaded.input, loaded.asked, None)
        };
        if let Some(hook) = step_finished {
            ctx.on_step_finished(hook);
        }
        let execution = ctx.execution().clone();
        self.workflows_executed.fetch_add(1, Ordering::Relaxed);

        let _permit = self
            .workflow_semaphore
            .acquire()
            .await
            .map_err(|e| format!("Failed to acquire execution permit: {e}"))?;
        let (running, continued) = match held {
            Some(held) => {
                // The code goes on from where it waited, with the outcomes
                // loaded.
                ctx.continue_activation();
                let last_sequence = held.last_sequence.max(last_sequence);
                (held.running, Some(last_sequence))
            }
            None => {
                let handler = {
                    let handlers = self.workflow_handlers.read().await;
                    handlers.get(&execution.workflow_type).cloned()
                };
                let Some(handler) = handler else {
                    tracing::error!(
                        workflow_type = %execution.workflow_type,
                        "No handler registered for workflow type"
                    );
                    return Ok((
                        Produced::failed(code_failure(format!(
                            "No handler registered for workflow type: {}",
                            execution.workflow_type
                        ))),
                        Vec::new(),
                    ));
                };
                let input = Payload::from_json(&input.unwrap_or(serde_json::Value::Null))
                    .unwrap_or_else(|_| Payload::new_data(Vec::new()));
                (handler(ctx.clone(), input), None)
            }
        };
        let mut running: RunningCode = running;
        let (produced, reached, suspended) = self
            .run_handler(ctx.clone(), &mut running, &asked, continued.is_some())
            .await;
        // Held on, as sdk-core says, while its code waits on a step and the
        // answer goes on with the run; a run that ended, failed, or could not
        // be answered is not.
        if self.live.enabled()
            && hold
            && !verify
            && suspended
            && produced.failure.is_none()
            && !produced.issued.iter().any(is_terminal)
            // The engine records an update where it takes the answer, which is
            // not where the code has got to: a run that answers one is replayed
            // next, for the update to run where it came, as on every replay.
            && !asked.iter().any(|asked| matches!(asked, Asked::Update { .. }))
        {
            self.live.keep(
                run_id,
                HeldRun {
                    ctx,
                    running,
                    last_sequence: continued.unwrap_or(last_sequence),
                },
            );
        }
        Ok((produced, reached))
    }

    /// Runs the workflow's code once its context holds what history
    /// resolved, answers the queries and updates asked of it, and returns
    /// what the activation produced, with the steps the code reached, and
    /// whether the code is waiting on a step.
    ///
    /// `continued` is a continuation of a run held: its answer carries only
    /// the calls made in it, which may be none.
    pub(crate) async fn run_handler(
        &self,
        ctx: WorkflowContext,
        running: &mut RunningCode,
        asked: &[Asked],
        continued: bool,
    ) -> (Produced, Vec<ReachedStep>, bool) {
        let execution = ctx.execution().clone();
        let (workflow_id, task_queue) = (
            execution.workflow_id.as_str(),
            execution.task_queue.as_str(),
        );
        let handler_result = crate::workflow::drive(&ctx, running).await;

        // Queries and updates run after the handler, because the handler is
        // what registers their handlers on the context.
        let (queries, updates) = self.answer_asked(&ctx, asked).await;
        // The steps the code reached, which sdk-core checks against the
        // journal to tell code that no longer replays the run.
        let reached = ctx.take_reached_steps();

        let produced = match handler_result {
            Ok(output) => {
                let r = self.handle_workflow_completion(
                    Ending::Completed(output),
                    ctx,
                    task_queue,
                    queries,
                    updates,
                );
                self.workflows_succeeded.fetch_add(1, Ordering::Relaxed);
                *self.last_success_time.lock().unwrap() = Some(Instant::now());
                r
            }
            // The cancellation request, delivered to the workflow and not caught, ends
            // it as cancelled, with whatever cleanup it issued before giving up. A
            // `Canceled` error the workflow raised without having been asked is a
            // failure like any other, below.
            Err(Error::Workflow(crate::error::WorkflowError::Canceled))
                if ctx.is_cancel_requested() =>
            {
                tracing::info!(workflow_id = %workflow_id, "Workflow ended as cancelled");
                self.handle_workflow_completion(
                    Ending::Cancelled,
                    ctx,
                    task_queue,
                    queries,
                    updates,
                )
            }
            Err(Error::Workflow(crate::error::WorkflowError::Suspended {
                reason,
                pending_operations,
            })) => {
                tracing::info!(
                    workflow_id = %workflow_id,
                    reason = %reason,
                    pending_count = pending_operations.len(),
                    "Workflow suspended"
                );
                // Suspension is not a failure, so it is not counted as one.
                return (
                    self.handle_workflow_suspension(ctx, task_queue, queries, updates, continued),
                    reached,
                    true,
                );
            }
            Err(e) => {
                tracing::error!(error = %e, "Workflow handler failed");
                self.workflows_failed.fetch_add(1, Ordering::Relaxed);
                // The calls the code made before it failed go with the
                // failure, for sdk-core to check against history; they are
                // never sent. The queries and updates asked go unanswered.
                return (
                    Produced {
                        issued: self.issued_commands(&ctx, task_queue),
                        calls_known: true,
                        ..Produced::failed(workflow_failure(&e))
                    },
                    reached,
                    false,
                );
            }
        };
        (produced, reached, false)
    }

    /// Every command the code issued in this activation, the closures that
    /// ran first, as the kernel protocol carries them.
    fn issued_commands(&self, ctx: &WorkflowContext, task_queue: &str) -> Vec<Command> {
        let mut issued = closure_result_commands(ctx, task_queue);
        let kernel_ids = ctx.kernel_assigns_ids();
        issued.extend(
            ctx.take_commands()
                .into_iter()
                .map(|cmd| kernel_command(cmd, task_queue, kernel_ids)),
        );
        issued
    }

    fn handle_workflow_completion(
        &self,
        ending: Ending,
        ctx: WorkflowContext,
        task_queue: &str,
        queries: Vec<QueryAnswer>,
        updates: Vec<UpdateAnswer>,
    ) -> Produced {
        let mut issued = self.issued_commands(&ctx, task_queue);

        // Complete the workflow only if it did not already emit a terminal
        // command. A workflow that calls `restart_fresh` emits RestartFresh and
        // then returns normally; adding a completion as well would give two
        // terminal commands, which the kernel refuses. When the workflow
        // restarts, its return value is deliberately discarded.
        if !issued.iter().any(is_terminal) {
            issued.push(match ending {
                Ending::Completed(output) => kernel_command(
                    crate::workflow::WorkflowCommand::CompleteWorkflow(
                        crate::workflow::CompleteWorkflowCommand {
                            result: output.data,
                        },
                    ),
                    task_queue,
                    ctx.kernel_assigns_ids(),
                ),
                Ending::Cancelled => Command {
                    what: Some(command::What::EndCancelled(EndCancelled::default())),
                    ..Default::default()
                },
            });
        }

        Produced {
            issued,
            queries,
            updates,
            ..Default::default()
        }
    }

    fn handle_workflow_suspension(
        &self,
        ctx: WorkflowContext,
        task_queue: &str,
        queries: Vec<QueryAnswer>,
        updates: Vec<UpdateAnswer>,
        continued: bool,
    ) -> Produced {
        let sdk_commands = ctx.take_commands();

        // A continuation's answer carries only what the code did in it: a
        // step waiting on what has still not come issues nothing again.
        if sdk_commands.is_empty() && !continued {
            return Produced::failed(code_failure(
                "Workflow suspended without generating commands".to_string(),
            ));
        }

        // The closures that ran in this activation are reported with it. A result
        // reported only on completion is not in the journal the next activation
        // replays, so the closure would run again on every activation until the
        // workflow finished.
        let mut issued = closure_result_commands(&ctx, task_queue);
        let kernel_ids = ctx.kernel_assigns_ids();
        issued.extend(
            sdk_commands
                .into_iter()
                .map(|cmd| kernel_command(cmd, task_queue, kernel_ids)),
        );

        Produced {
            issued,
            queries,
            updates,
            ..Default::default()
        }
    }

    /// The workflow types registered.
    pub(crate) async fn workflow_types(&self) -> Vec<String> {
        self.workflow_handlers
            .read()
            .await
            .keys()
            .cloned()
            .collect()
    }

    /// The task types registered.
    pub(crate) async fn task_types(&self) -> Vec<String> {
        self.task_handlers.read().await.keys().cloned().collect()
    }

    /// Runs a task the worker host handed over and returns its outcome: its
    /// value, or its failure with the type and retryability the task gave.
    /// Heartbeats the task records, and its cancellation, go through `host`.
    pub(crate) async fn execute_assignment(
        &self,
        assignment: TaskAssignment,
        host: &orcher_sdk_core::EncodedHost,
        log_failure: bool,
    ) -> TaskOutcome {
        let token = assignment.token.clone();
        let run = assignment.run.clone().unwrap_or_default();
        let ctx = TaskContext::with_host(
            run.workflow_id,
            run.run_id,
            assignment.task_id.clone(),
            assignment.attempt as i32,
            assignment
                .heartbeat_timeout
                .as_ref()
                .map(|d| std::time::Duration::new(d.seconds.max(0) as u64, d.nanos.max(0) as u32)),
            host.clone(),
            token.clone(),
        )
        .with_rate_limit(
            assignment
                .rate_limit
                .as_ref()
                .filter(|limit| !limit.key.is_empty())
                .map(|limit| crate::task::RateLimit::new(limit.key.clone(), limit.cost)),
        );
        let rate_limit_use = ctx.rate_limit_use();
        let usage = ctx.usage();
        let cancelled = ctx.cancellation_token().clone();
        let attempt = ctx.attempt();
        let input = assignment
            .input
            .into_iter()
            .next()
            .map(|payload| payload.data)
            .unwrap_or_default();
        let mut rate_limited_for = None;
        let result = match self
            .run_task(ctx, &assignment.task_type, input, &mut rate_limited_for)
            .await
        {
            Ok(output) => task_outcome::Result::Value(data(output)),
            Err(error) => {
                let failure = reported_failure(&error);
                // Said once, here, unless a logging interceptor says it: the
                // run sees only the last attempt's failure, so without it the
                // failures before a retry would go unseen. A cancelled task
                // was meant to stop.
                if log_failure && !cancelled.is_cancelled() {
                    tracing::warn!(
                        task = %assignment.task_type,
                        task_id = %assignment.task_id,
                        attempt,
                        error = %failure.message,
                        "task failed"
                    );
                }
                task_outcome::Result::Failure(failure)
            }
        };
        let usage = usage.lock().unwrap_or_else(|e| e.into_inner()).to_proto();
        TaskOutcome {
            token,
            result: Some(result),
            rate_limit_used_cost: rate_limit_use.used(),
            rate_limited_for: rate_limited_for.map(duration),
            usage,
            ..Default::default()
        }
    }

    /// Runs a task's handler with its context and input.
    // The error is sdk-core's own, reported as it is; its size is not this
    // crate's to change.
    #[allow(clippy::result_large_err)]
    async fn run_task(
        &self,
        ctx: TaskContext,
        task_type: &str,
        input: Vec<u8>,
        rate_limited_for: &mut Option<std::time::Duration>,
    ) -> orcher_sdk_core::Result<Vec<u8>> {
        self.tasks_executed.fetch_add(1, Ordering::Relaxed);
        tracing::info!(
            task_id = %ctx.task_id(),
            task_type = %task_type,
            "Executing task in sdk-rust runtime"
        );

        let _permit = self.task_semaphore.acquire().await.map_err(|e| {
            self.tasks_failed.fetch_add(1, Ordering::Relaxed);
            orcher_sdk_core::Error::internal(format!("Failed to acquire task permit: {}", e))
        })?;

        let handler = {
            let handlers = self.task_handlers.read().await;
            handlers.get(task_type).cloned()
        };
        let Some(handler) = handler else {
            self.tasks_failed.fetch_add(1, Ordering::Relaxed);
            return Err(orcher_sdk_core::Error::internal(format!(
                "No handler registered for task type: {}",
                task_type
            )));
        };

        let input = Payload::new_data(input);
        match handler(ctx, input).await {
            Ok(output) => {
                self.tasks_succeeded.fetch_add(1, Ordering::Relaxed);
                *self.last_success_time.lock().unwrap() = Some(Instant::now());
                Ok(output.data)
            }
            Err(e) => {
                self.tasks_failed.fetch_add(1, Ordering::Relaxed);
                if let crate::Error::Task(crate::error::TaskError::RateLimited {
                    retry_after,
                    ..
                }) = &e
                {
                    *rate_limited_for = Some(*retry_after);
                }
                Err(task_failure(e))
            }
        }
    }

    /// Answers the activation's updates, then its queries, so a query sees
    /// what an update in the same activation changed.
    ///
    /// Must run after the workflow handler, which registers the query and
    /// update handlers on the context.
    async fn answer_asked(
        &self,
        ctx: &WorkflowContext,
        asked: &[Asked],
    ) -> (Vec<QueryAnswer>, Vec<UpdateAnswer>) {
        let mut queries = Vec::new();
        let mut updates = Vec::new();

        for asked in asked {
            match asked {
                Asked::Query { id, name, args } => queries.push(QueryAnswer {
                    query_id: id.clone(),
                    answer: Some(match ctx.handle_query_request(name, args) {
                        Ok(output) => query_answer::Answer::Value(data(output)),
                        Err(e) => query_answer::Answer::Failure(Failure {
                            message: e.to_string(),
                            ..Default::default()
                        }),
                    }),
                    ..Default::default()
                }),
                Asked::Update { id, name, args } => updates.push(UpdateAnswer {
                    update_id: id.clone(),
                    answer: Some(match ctx.handle_update_request(name, args.clone()).await {
                        Ok(output) => update_answer::Answer::Value(data(output)),
                        // No handler ran, so nothing changed: a refusal.
                        Err(e) if !ctx.has_update_handler(name) => {
                            update_answer::Answer::Rejected(update_failure(e))
                        }
                        // The handler failed: what it changed before may stand.
                        Err(e) => update_answer::Answer::Failed(update_failure(e)),
                    }),
                    ..Default::default()
                }),
            }
        }

        (queries, updates)
    }
}

/// Records that a child ended without a result, so `result()` raises
/// `ChildWorkflowFailed` with `message` on replay.
pub(crate) fn inject_child_failure(ctx: &WorkflowContext, workflow_id: &str, message: &str) {
    ctx.inject_step_result(
        format!("child:{workflow_id}"),
        crate::workflow::handle::encode_child_failure(message),
    );
}

/// A query or update asked of the workflow in an activation.
pub(crate) enum Asked {
    /// A query: read-only, answered from the workflow's state.
    Query {
        id: String,
        name: String,
        /// Its arguments, as the one JSON payload the client sends.
        args: Vec<u8>,
    },
    /// An update: may change the workflow's state.
    Update {
        id: String,
        name: String,
        args: Vec<u8>,
    },
}

/// How a workflow's code ended, for the terminal command it gets.
enum Ending {
    /// It returned this output.
    Completed(Payload),
    /// It gave up on a cancellation request it had been told of.
    Cancelled,
}

/// Converts a task's error into the failure reported to the server.
///
/// The server decides whether to retry from the error type it receives. A
/// failure the task named with
/// [`TaskError::Application`](crate::error::TaskError::Application) is sent
/// under that type, with its non-retryable flag. Any other error has no type
/// a retry policy could list, and is reported as an internal error.
fn task_failure(error: crate::Error) -> orcher_sdk_core::Error {
    match error {
        crate::Error::Task(crate::error::TaskError::Application {
            error_type,
            message,
            non_retryable,
        }) => orcher_sdk_core::TaskFailure::new(message)
            .with_type(error_type)
            .with_non_retryable(non_retryable)
            .into(),
        crate::Error::Task(crate::error::TaskError::RateLimited { message, .. }) => {
            orcher_sdk_core::TaskFailure::new(message)
                .with_type("RateLimited")
                .into()
        }
        other => orcher_sdk_core::Error::internal(other.to_string()),
    }
}

/// A handler's error as the failure the host reports: the type and
/// retryability a [`TaskError::Application`](crate::error::TaskError::Application)
/// names, or only the message for any other error.
#[cfg(feature = "auto-register")]
pub(crate) fn failure_of(error: crate::Error) -> Failure {
    reported_failure(&task_failure(error))
}

fn reported_failure(error: &orcher_sdk_core::Error) -> Failure {
    match error.task_failure() {
        Some(failure) => Failure {
            message: failure.message.clone(),
            error_type: failure.error_type.clone().unwrap_or_default(),
            non_retryable: failure.non_retryable,
            ..Default::default()
        },
        None => Failure {
            message: error.to_string(),
            ..Default::default()
        },
    }
}

/// An update handler's error as the failure its caller is told of: the
/// message and type a [`TaskError::Application`](crate::error::TaskError::Application)
/// names, or only the message for any other error.
fn update_failure(error: Error) -> Failure {
    match error {
        Error::Task(crate::error::TaskError::Application {
            error_type,
            message,
            ..
        }) => Failure {
            message,
            error_type,
            ..Default::default()
        },
        other => Failure {
            message: other.to_string(),
            ..Default::default()
        },
    }
}

/// The failure reported to the core for a workflow handler's error.
///
/// Non-determinism is reported as such, so the core fails the execution as
/// non-deterministic and not retryable instead of as an ordinary workflow
/// error: the same code against the same journal would fail the same way.
///
/// Any other error is retryable, so the workflow's retry policy decides,
/// unless the workflow code raised it as non-retryable the way task code
/// does: a [`TaskError::non_retryable`](crate::error::TaskError::non_retryable).
/// A task's failure the workflow passes on is the workflow's own failure,
/// retryable like any other.
fn workflow_failure(error: &Error) -> Failure {
    match error {
        Error::Workflow(crate::error::WorkflowError::NonDeterministic(_)) => Failure {
            message: error.to_string(),
            non_retryable: true,
            code: FailureCode::NonDeterminism as i32,
            ..Default::default()
        },
        _ => Failure {
            message: error.to_string(),
            non_retryable: matches!(
                error,
                Error::Task(crate::error::TaskError::Application {
                    non_retryable: true,
                    ..
                })
            ),
            code: FailureCode::Application as i32,
            ..Default::default()
        },
    }
}

/// A failure of the workflow's run that its code did not raise: retryable,
/// so the workflow's retry policy decides.
fn code_failure(message: String) -> Failure {
    Failure {
        message,
        non_retryable: false,
        code: FailureCode::Application as i32,
        ..Default::default()
    }
}

/// `RecordStepResult` commands for the closures that ran in this activation, in the
/// order they ran.
///
/// They go ahead of the activation's other commands: those include any terminal
/// command, which must come last, and the step the workflow suspended on, which it
/// issued after the closures had finished. A closure command that cannot be
/// converted is logged and skipped.
fn closure_result_commands(ctx: &WorkflowContext, task_queue: &str) -> Vec<Command> {
    let mut closure_commands = match extract_closure_commands(ctx) {
        Ok(cmds) => cmds,
        Err(e) => {
            tracing::warn!(error = %e, "Failed to extract closure commands");
            return Vec::new();
        }
    };
    // Extracted from a map; a closure's step id ends in its step number, after
    // `_` for this SDK's own ids and `-` for the kernel's.
    closure_commands.sort_by_key(|cmd| {
        cmd.step_name
            .rsplit(['_', '-'])
            .next()
            .and_then(|n| n.parse::<u64>().ok())
            .unwrap_or(u64::MAX)
    });
    closure_commands
        .into_iter()
        .map(|cmd| {
            kernel_command(
                WorkflowCommand::RecordStepResult(cmd),
                task_queue,
                ctx.kernel_assigns_ids(),
            )
        })
        .collect()
}

/// Every durable call the code has made so far in an activation it is still
/// running, as its answer will carry them: what the worker hands over when
/// an inline step finishes.
pub(crate) fn calls_so_far(ctx: &WorkflowContext, task_queue: &str) -> Vec<Command> {
    let mut calls = closure_result_commands(ctx, task_queue);
    let kernel_ids = ctx.kernel_assigns_ids();
    calls.extend(
        ctx.commands_so_far()
            .into_iter()
            .map(|cmd| kernel_command(cmd, task_queue, kernel_ids)),
    );
    calls
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::TaskError;

    #[test]
    fn a_named_task_failure_keeps_its_type_and_mark() {
        let reported = task_failure(TaskError::non_retryable("CardDeclined", "declined").into());
        let failure = reported.task_failure().expect("a typed failure");
        assert_eq!(failure.error_type.as_deref(), Some("CardDeclined"));
        assert!(failure.non_retryable);
        assert_eq!(reported.to_string(), "declined");

        let reported = task_failure(TaskError::application("Throttled", "slow down").into());
        let failure = reported.task_failure().expect("a typed failure");
        assert_eq!(failure.error_type.as_deref(), Some("Throttled"));
        assert!(!failure.non_retryable);

        let reported = task_failure(TaskError::execution_failed("boom").into());
        assert!(
            reported.task_failure().is_none(),
            "an unnamed error has no type"
        );
    }

    /// A task's handler reports what it used against its rate limit through
    /// its context, and a provider's refusal as a `RateLimited` failure with
    /// the wait the provider asked for.
    #[tokio::test]
    async fn a_tasks_rate_limit_use_and_refusal_reach_its_outcome() {
        let runtime = ExecutionRuntime::new(RuntimeConfig::default());
        let used: TaskHandlerFn = Arc::new(|ctx, _input| {
            Box::pin(async move {
                assert_eq!(ctx.rate_limit().map(|l| l.cost()), Some(1_200));
                ctx.record_rate_limit_use(830);
                Ok(Payload::new_data(b"{}".to_vec()))
            })
        });
        let refused: TaskHandlerFn = Arc::new(|_ctx, _input| {
            Box::pin(async move {
                Err(TaskError::rate_limited(
                    std::time::Duration::from_secs(20),
                    "429 Too Many Requests",
                )
                .into())
            })
        });
        runtime.register_task_handler("ask", used).await;
        runtime.register_task_handler("refused", refused).await;
        let context = || {
            TaskContext::new("wf".into(), "run".into(), "ask_0".into(), 1, None)
                .with_rate_limit(Some(crate::task::RateLimit::new("openai", 1_200)))
        };

        let ctx = context();
        let rate_limit_use = ctx.rate_limit_use();
        let mut rate_limited_for = None;
        runtime
            .run_task(ctx, "ask", Vec::new(), &mut rate_limited_for)
            .await
            .expect("the task succeeds");
        assert_eq!(rate_limit_use.used(), 830);
        assert_eq!(rate_limited_for, None);

        let ctx = context();
        let rate_limit_use = ctx.rate_limit_use();
        let error = runtime
            .run_task(ctx, "refused", Vec::new(), &mut rate_limited_for)
            .await
            .expect_err("the provider refused");
        assert_eq!(rate_limited_for, Some(std::time::Duration::from_secs(20)));
        assert_eq!(rate_limit_use.used(), 0, "nothing recorded");
        let failure = reported_failure(&error);
        assert_eq!(failure.error_type, "RateLimited");
        assert!(!failure.non_retryable);
        assert_eq!(failure.message, "429 Too Many Requests");
    }

    /// An agent loop's model calls add up on the attempt's outcome, and a
    /// failed attempt still reports what it used.
    #[tokio::test]
    async fn a_tasks_usage_adds_up_and_reaches_its_outcome_whatever_its_result() {
        let runtime = ExecutionRuntime::new(RuntimeConfig::default());
        let agent: TaskHandlerFn = Arc::new(|ctx, _input| {
            Box::pin(async move {
                ctx.record_usage(1_000, 120)
                    .finish_reason("tool_calls")?
                    .cost(0.0041, "USD")?;
                ctx.record_usage(1_300, 250)
                    .finish_reason("stop")?
                    .cost(0.0059, "USD")?;
                Err(TaskError::application("Unparsed", "the reply did not parse").into())
            })
        });
        runtime.register_task_handler("agent", agent).await;
        let ctx = TaskContext::new("wf".into(), "run".into(), "agent_0".into(), 1, None);
        let usage = ctx.usage();
        runtime
            .run_task(ctx, "agent", Vec::new(), &mut None)
            .await
            .expect_err("the task fails");
        let sent = usage
            .lock()
            .unwrap()
            .to_proto()
            .expect("usage was recorded");
        assert_eq!((sent.input_tokens, sent.output_tokens), (2_300, 370));
        assert_eq!(sent.finish_reason, "stop");
        assert_eq!((sent.cost_micros, sent.currency.as_str()), (10_000, "USD"));
    }

    #[test]
    fn a_non_deterministic_workflow_is_reported_as_non_determinism() {
        let reported = workflow_failure(&Error::Workflow(
            crate::error::WorkflowError::non_deterministic("step 3 changed"),
        ));
        assert_eq!(reported.code, FailureCode::NonDeterminism as i32);
        assert!(reported.non_retryable);
        assert!(reported.message.contains("step 3 changed"));

        let reported = workflow_failure(&Error::Workflow(crate::error::WorkflowError::Panic(
            "boom".into(),
        )));
        assert_eq!(reported.code, FailureCode::Application as i32);
    }

    /// A workflow's failure is non-retryable only when its code raised it as
    /// non-retryable, the way task code does; any other error is left to the
    /// workflow's retry policy, a task's failure passed on included.
    #[test]
    fn a_workflow_failure_is_non_retryable_only_when_raised_so() {
        let raised = workflow_failure(&TaskError::non_retryable("OutOfStock", "gone").into());
        assert!(raised.non_retryable);
        assert!(raised.message.contains("gone"));

        for error in [
            TaskError::application("Throttled", "slow down").into(),
            TaskError::execution_failed("boom").into(),
            Error::Workflow(crate::error::WorkflowError::Panic("boom".into())),
            Error::Workflow(crate::error::WorkflowError::task_failed(
                "charge", 3, "declined",
            )),
        ] {
            let reported = workflow_failure(&error);
            assert!(
                !reported.non_retryable,
                "{error:?} was reported non-retryable"
            );
        }
    }

    #[test]
    fn test_runtime_config_default() {
        let config = RuntimeConfig::default();
        assert_eq!(config.max_concurrent_workflows, 100);
        assert_eq!(config.max_concurrent_tasks, 200);
        assert_eq!(config.default_task_queue, "default");
    }

    #[tokio::test]
    async fn test_runtime_handler_registration() {
        let runtime = ExecutionRuntime::new(RuntimeConfig::default());

        let handler: WorkflowHandlerFn =
            Arc::new(|_ctx, _input| Box::pin(async move { Ok(Payload::new_data(Vec::new())) }));

        runtime
            .register_workflow_handler("TestWorkflow", handler)
            .await;

        let handlers = runtime.workflow_handlers.read().await;
        assert!(handlers.contains_key("TestWorkflow"));
    }

    #[tokio::test]
    async fn test_runtime_task_handler_registration() {
        let runtime = ExecutionRuntime::new(RuntimeConfig::default());

        let handler: TaskHandlerFn =
            Arc::new(|_ctx, _input| Box::pin(async move { Ok(Payload::new_data(Vec::new())) }));

        runtime.register_task_handler("TestTask", handler).await;

        let handlers = runtime.task_handlers.read().await;
        assert!(handlers.contains_key("TestTask"));
    }
}
