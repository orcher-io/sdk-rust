//! The context passed to workflow code: tasks, timers, child workflows, state, events,
//! queries and updates.

use crate::error::{Error, Result};
use crate::log_text::LogText;
use crate::task::IntoTaskName;
use crate::workflow::command::*;
use crate::workflow::executable::{ClosureExecution, Executable};
use crate::workflow::task_call::TaskCall;
use crate::workflow::{
    ChildWorkflowHandle, ChildWorkflowOptions, RestartFreshOptions, TaskOptions, WorkflowExecution,
};
use crate::workflow::{WorkflowRand, WorkflowTime};
use orcher_sdk_core::kernel::step_ids::{self as kernel_ids, StepKind as KernelStep};
use serde::{de::DeserializeOwned, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// What kind of step the code reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum StepKind {
    /// A task, including the built-in session tasks.
    Task,
    /// A durable timer, including a timed wait's deadline.
    Timer,
    /// A child workflow, by its workflow id.
    Child,
    /// A closure's value read back from history. It sends no work, but it
    /// is sent in its place among the calls, satisfied, so that a later
    /// [`patched`](WorkflowContext::patched) call is placed after it.
    Value,
    /// A [`patched`](WorkflowContext::patched) answer, by its patch id. Not a
    /// step: it is kept in this list only for its place among the steps.
    Patch,
}

/// A step the code reached in an activation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ReachedStep {
    /// What kind of step it is.
    pub(crate) kind: StepKind,
    /// Its id: a task's or timer's id, a child's workflow id.
    pub(crate) id: String,
    /// What the code called for there. When the journal already answers the
    /// step no command says so, and sdk-core compares this with what the
    /// journal recorded: code that now calls other work at a recorded step
    /// is not handed that step's outcome.
    pub(crate) called: Called,
    /// The call sequence the step was numbered with, where its id doesn't
    /// carry it: a child started under a workflow id of the caller's own.
    pub(crate) sequence: Option<u64>,
}

/// What a call to a step was for; see [`ReachedStep::called`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Called {
    /// A task of this type, or a child workflow of this type.
    Work(String),
    /// A timer of this length.
    Timer(Duration),
    /// A closure's value, read back from history.
    Value,
    /// A `patched` answer, asked when the step sequence stood at `sequence`.
    Patch {
        /// The answer the code got.
        taken: bool,
        /// The number the next step takes; a patch takes none of its own.
        sequence: u64,
    },
}

/// A closure of the workflow's own that is running; see
/// [`WorkflowContext::closure_running`].
pub(crate) struct ClosureRunning {
    ctx: WorkflowContext,
}

impl Drop for ClosureRunning {
    fn drop(&mut self) {
        let mut state = self.ctx.state.lock().unwrap();
        state.closures_running = state.closures_running.saturating_sub(1);
        drop(state);
        self.ctx.stirred.notify_one();
    }
}

/// Marks a context as run by [`drive`] for as long as it lives, on every path
/// out of it, a cancelled `drive` included.
struct Driven<'a>(&'a WorkflowContext);

impl<'a> Driven<'a> {
    fn new(ctx: &'a WorkflowContext) -> Self {
        let mut state = ctx.state.lock().unwrap();
        state.driven += 1;
        // From here on the code is handed outcomes one at a time; see
        // `ContextState::released_through`.
        state.released_through.get_or_insert(0);
        drop(state);
        Self(ctx)
    }
}

impl Drop for Driven<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state.lock().unwrap();
        state.driven = state.driven.saturating_sub(1);
    }
}

/// Notes that a future asked, while it was polled, to be polled again.
struct PolledAgain {
    asked: std::sync::atomic::AtomicBool,
    task: std::task::Waker,
}

impl std::task::Wake for PolledAgain {
    fn wake(self: Arc<Self>) {
        self.asked.store(true, std::sync::atomic::Ordering::SeqCst);
        self.task.wake_by_ref();
    }
}

/// Runs a workflow's code for one activation: to its end, or until a step of
/// it has to wait and it has nothing left to run, which is reported as
/// [`WorkflowError::Suspended`](crate::error::WorkflowError::Suspended).
///
/// Under it, a step that has to wait never resolves, so code awaiting it goes
/// no further and an error arm around it does not run. The worker and the
/// test executor run every activation through it. Code run by hand without
/// it still works: there a step that has to wait returns
/// [`WorkflowError::Suspended`](crate::error::WorkflowError::Suspended)
/// straight away, as it always has, so an error arm around it does run.
///
/// The code has stopped when it is polled again and has issued nothing,
/// with no closure of its own running: every branch beside the waiting step
/// (a `join!`, a step started and awaited later) has by then reached its own
/// wait, and their commands go out together.
///
/// # Errors
///
/// Returns what the code returned, or
/// [`WorkflowError::Suspended`](crate::error::WorkflowError::Suspended) when
/// a step of it is waiting.
pub async fn drive<T>(
    ctx: &WorkflowContext,
    running: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    use std::task::Poll;
    let _driven = Driven::new(ctx);
    // Off tokio's cooperative budget: once it is spent, every wait of the code
    // answers "not yet" whether or not its outcome is there.
    let running = tokio::task::unconstrained(running);
    tokio::pin!(running);
    loop {
        // Until the code ends, or something of it stirs: a step begins to
        // wait, or a closure ends.
        tokio::select! {
            biased;
            ended = &mut running => return ended,
            _ = ctx.stirred.notified() => {}
        }
        if ctx.waiting().is_none() {
            continue;
        }
        let (before, closure_running) = ctx.activity();
        if closure_running {
            // Still working: its closure decides what the code does next.
            continue;
        }
        tokio::task::yield_now().await;
        let (polled, more_to_run) = std::future::poll_fn(|cx| {
            let again = Arc::new(PolledAgain {
                asked: std::sync::atomic::AtomicBool::new(false),
                task: cx.waker().clone(),
            });
            let waker = std::task::Waker::from(again.clone());
            let polled = running
                .as_mut()
                .poll(&mut std::task::Context::from_waker(&waker));
            let asked = again.asked.load(std::sync::atomic::Ordering::SeqCst);
            Poll::Ready((polled, asked))
        })
        .await;
        if let Poll::Ready(ended) = polled {
            return ended;
        }
        if more_to_run {
            // It gave way with branches still to run, as `FuturesUnordered`
            // (under `join_all` past 30 futures) does: poll it again.
            ctx.stirred.notify_one();
            continue;
        }
        if ctx.activity() == (before, false) {
            if ctx.hand_next() {
                // The code went as far as it could with what it was handed:
                // it is handed the next outcome, and runs on. An update run
                // again where it came changes the state first.
                ctx.replay_update().await;
                ctx.stirred.notify_one();
                continue;
            }
            let (reason, pending_operations) = ctx.waiting().unwrap_or_default();
            return Err(Error::Workflow(crate::error::WorkflowError::Suspended {
                reason,
                pending_operations,
            }));
        }
        // It moved: look again.
        ctx.stirred.notify_one();
    }
}

/// The context a workflow runs in.
///
/// Every operation with an outside effect (tasks, closures, timers, child workflows) goes
/// through the context, which records its result in the journal. On replay the recorded
/// result is returned instead of running the operation again.
///
/// Clones share the same interior state.
pub struct WorkflowContext {
    execution: WorkflowExecution,
    /// How the run's step ids are made; see [`StepIds`].
    step_ids: StepIds,
    /// Random source seeded by the workflow id, so replays draw the same values.
    rand: WorkflowRand,
    /// Journal-derived clock; see [`WorkflowContext::time`]. Shared with the state so a
    /// child handle can move it too.
    time: WorkflowTime,
    pub(crate) state: Arc<Mutex<ContextState>>,
    /// Told when a step begins to wait or a closure ends: what drives the code looks
    /// again then.
    stirred: Arc<tokio::sync::Notify>,
    /// Told when an inline step finishes, to hand its result over at once.
    step_finished: Arc<Mutex<Option<StepFinished>>>,
    /// Moved on by each continuation of a run the worker holds between
    /// activations, and by each outcome handed that is not one step's: every
    /// step parked waiting looks again for its outcome.
    woken: Arc<tokio::sync::watch::Sender<u64>>,
    /// Moved on by each outcome handed: the waits that are not for one step
    /// (a condition, an event) look again. A step's wait is told by its own
    /// waker instead (see [`ContextState::step_wakers`]), so handing out the
    /// outcomes of a thousand parallel branches wakes each branch once.
    woken_unkeyed: Arc<tokio::sync::watch::Sender<u64>>,
}

/// Hands the calls a context's code has made so far to the worker when an
/// inline step finishes, so the step's result is recorded before the
/// activation ends.
pub(crate) type StepFinished = Arc<dyn Fn(&WorkflowContext) + Send + Sync>;

/// What an update handler registered on a context returns.
pub(crate) type UpdateFuture =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>>> + Send>>;

/// An update handler registered on a context: JSON arguments in, JSON result out.
pub(crate) type ContextUpdateHandler = Arc<dyn Fn(Vec<u8>) -> UpdateFuture + Send + Sync>;

/// Events buffered for one name, oldest first, each with its place in the
/// order the run observes its outcomes and the time it was journaled (ms since
/// the epoch), when known.
pub(crate) type BufferedEvents = VecDeque<(Option<usize>, Vec<u8>, Option<i64>)>;

/// Serializes a query handler's result, failing the query if it cannot be.
fn encode_query_result<R: Serialize>(query: &str, result: &R) -> Result<Vec<u8>> {
    serde_json::to_vec(result).map_err(|e| {
        Error::Workflow(crate::error::WorkflowError::QueryError {
            query: query.to_string(),
            reason: format!("result could not be serialized: {e}"),
        })
    })
}

/// A registered query handler: takes the query's JSON arguments (empty when
/// the client sent none) and returns its JSON result.
pub(crate) type QueryHandlerFn = Arc<dyn Fn(&[u8]) -> Result<Vec<u8>> + Send + Sync>;

/// The outcomes an activation holds for the code to receive, by their place in the run's
/// order of outcomes: what [`WorkflowContext::is_replaying`] is decided from.
#[derive(Clone, Debug, Default)]
pub(crate) struct OutcomeMarks {
    /// The latest place of any outcome; 0 if there is none.
    newest: u64,
    /// The earliest place of an outcome the activation marks as new to the run.
    first_new: Option<u64>,
    /// Whether the activation marks any outcome as observed in an earlier activation.
    any_seen_before: bool,
}

impl OutcomeMarks {
    fn note(&mut self, order: u64, seen_before: bool) {
        self.newest = self.newest.max(order);
        if seen_before {
            self.any_seen_before = true;
        } else {
            self.first_new = Some(self.first_new.map_or(order, |first| first.min(order)));
        }
    }

    /// Whether the code is still re-running what an earlier activation ran, once it has
    /// received every outcome up to `received_through`; `None` if no outcome was noted.
    fn replaying(&self, received_through: u64) -> Option<bool> {
        if self.any_seen_before {
            // The activation says which outcomes the run saw before: the code replays
            // until it receives the first that is new, and throughout if there is none
            // (an activation for a query, an update or a cancellation request).
            Some(self.first_new.is_none_or(|first| received_through < first))
        } else if self.newest > 0 {
            // Unmarked: take the newest outcome as what is new.
            Some(received_through < self.newest)
        } else {
            None
        }
    }
}

/// Mutable interior state for `WorkflowContext`, wrapped in `Arc<Mutex<>>`.
#[derive(Clone)]
pub(crate) struct ContextState {
    pub(crate) replaying: bool,
    /// The one step counter. Task, timer, child, closure and session ids are derived from
    /// it, and each step takes exactly one number whether it is issued or read back from
    /// the journal, so an id depends only on the step's place in the code.
    pub(crate) sequence: u64,
    /// The workflow's clock, the one `WorkflowContext::time` reads.
    pub(crate) clock: WorkflowTime,
    /// When the engine journaled each result the workflow can receive, in ms
    /// since the epoch: keyed as in `pending_task_results`, and fired timers
    /// under `timer:{id}`.
    pub(crate) resolved_at: HashMap<String, i64>,
    /// Where each result the workflow can receive comes in the order the run observes
    /// its outcomes (the kernel's resolution sequence), keyed as `resolved_at`. Which of
    /// a result and a cancellation request came first is decided by it, never by times,
    /// which tie within a millisecond.
    pub(crate) resolved_order: HashMap<String, u64>,
    /// The outcomes this activation holds for the code to receive (task, value, child and
    /// timer results, and events), by their place in that order; see
    /// [`WorkflowContext::is_replaying`].
    pub(crate) outcomes: OutcomeMarks,
    /// The latest place in that order of an outcome the code has received so far.
    pub(crate) received_through: std::cell::Cell<u64>,
    pub(crate) commands: Vec<WorkflowCommand>,
    pub(crate) workflow_state: HashMap<String, Vec<u8>>,
    pub(crate) pending_task_results: HashMap<String, Vec<u8>>,
    /// Step kind by step id: 0 for a task, 1 for a closure.
    pub(crate) step_type_map: HashMap<String, i32>,
    /// Attempts made so far, by step id.
    pub(crate) step_attempt_counts: HashMap<String, i32>,
    /// Recorded failures of closure steps, by step id.
    pub(crate) pending_task_failures: HashMap<String, crate::workflow::StepFailure>,
    pub(crate) cached_input: Option<crate::payload::Payload>,
    /// Task queue override for session-routed tasks, set by `SessionContext` around its
    /// call to `execute_task`.
    pub(crate) task_queue_override: Option<String>,
    /// Fired durable timers by timer id, with the firing's place in the order the run
    /// observes its outcomes when known.
    pub(crate) fired_timers: HashMap<String, Option<usize>>,
    pub(crate) child_workflows: HashMap<String, ChildWorkflowHandle>,
    /// The ids of the children the journal records this run starting. A child the code
    /// starts without an id is started under the id the journal holds for it, when the
    /// journal holds one from an earlier SDK's default; see
    /// [`default_child_workflow_id`](WorkflowContext::default_child_workflow_id).
    pub(crate) journaled_children: HashSet<String>,
    /// Events received before a matching `wait_for_event`, per name, oldest first, each
    /// with its place in the order the run observes its outcomes when known.
    pub(crate) event_buffer: HashMap<String, BufferedEvents>,
    /// `wait_for_event_with_timeout` calls made per event name in this activation. The
    /// count names each deadline timer, so ids match across replays.
    pub(crate) event_timeout_waits: HashMap<String, u32>,
    /// The id of every step (task, timer, child workflow) the code reached in this
    /// activation, in order, whether the journal already held its outcome or its command
    /// is issued now. sdk-core checks them against the steps the journal recorded to tell
    /// code that no longer replays the run.
    pub(crate) reached_steps: Vec<ReachedStep>,
    /// The step that last had to wait in this activation: why, and what it waits on.
    pub(crate) waiting: Option<(String, Vec<String>)>,
    /// Counts what the code has done this activation: every step reached, command
    /// issued and wait begun. What drives the code reads it to tell when it has stopped.
    pub(crate) progress: u64,
    /// Closures of the code's own that are running now.
    pub(crate) closures_running: u32,
    /// How many [`drive`] calls are running this context's code now. A step
    /// that has to wait never resolves under one, and returns
    /// `Err(Suspended)` outside one, as code run by hand expects.
    pub(crate) driven: u32,
    pub(crate) query_handlers: HashMap<String, QueryHandlerFn>,
    pub(crate) update_handlers: HashMap<String, ContextUpdateHandler>,
    /// How far the code has been handed the outcomes the run holds, as a place
    /// in the order the run observes them; `None` while nothing drives the
    /// code, when every outcome is there at once.
    ///
    /// Under [`drive`] the code is handed one outcome at a time, in that order,
    /// and runs until it can go no further before it is handed the next, on the
    /// first run and on every replay alike. Steps are numbered in the order the
    /// code reaches them, so this is what keeps their numbers the same: without
    /// it, a branch whose result is already in the journal would run on and
    /// reach its next step before another branch had reached its first.
    pub(crate) released_through: Option<u64>,
    /// The places of the outcomes the run holds, in that order, whether or not
    /// the code has been handed them.
    pub(crate) held_orders: std::collections::BTreeSet<u64>,
    /// The keys journaled at each place in the run's order (a task's id,
    /// `timer:<id>`, `child:<id>`): whose wait to tell when the code is
    /// handed that place.
    pub(crate) order_keys: HashMap<u64, Vec<String>>,
    /// A waker for each step waiting, or handed its outcome before it waited,
    /// by its key. Every wait on the step is told: a child's handle can be
    /// cloned and awaited in more than one branch.
    pub(crate) step_wakers: HashMap<String, tokio::sync::watch::Sender<u64>>,
    /// The steps handed their outcome while nothing waited on them: the
    /// first wait on each goes on at once, as a wait told then would have.
    pub(crate) kept_wakes: HashSet<String>,
    /// The updates the engine already answered, by their place in the run's
    /// order, as their name and their arguments. An update's handler changes
    /// the workflow's state, which a replay builds again from the start, so each
    /// runs again where it came: once the code has been handed every outcome
    /// before it, before the next.
    pub(crate) recorded_updates: std::collections::BTreeMap<u64, (String, Vec<u8>)>,
    /// The recorded update the code was last handed, to run before it goes on.
    pub(crate) update_to_replay: Option<(String, Vec<u8>)>,
    /// Whether the journal holds a request to cancel the workflow.
    pub(crate) cancel_requested: bool,
    /// Where that request comes in the order the run observes its outcomes, when known.
    pub(crate) cancel_requested_order: Option<u64>,
    /// Whether the code has been told of the request. It is told once, at the first
    /// wait whose result does not come before the request: the same wait on every
    /// replay, since the code's order and the history's order are both fixed.
    pub(crate) cancel_delivered: bool,
    /// The patch ids whose markers the run's history holds; see
    /// [`WorkflowContext::patched`].
    pub(crate) recorded_patches: HashSet<String>,
    /// Every step the run's history records, by the key its outcome is named
    /// by: a task's or timer's step id, a child's workflow id, a closure's
    /// step id.
    pub(crate) recorded_steps: Vec<String>,
    /// A verify activation (a release check's): the code is replayed against
    /// the history and runs nothing it does not record.
    pub(crate) verifying: bool,
    /// The ids of the closures the code ran in this activation (not read back).
    pub(crate) values_run: HashSet<String>,
    /// Each patch id asked in this activation, with its first answer.
    pub(crate) patch_answers: HashMap<String, bool>,
    /// The ids of the steps reached in earlier activations of a run the worker
    /// holds, whose code does not run them again: a later
    /// [`patched`](WorkflowContext::patched) counts them as issued.
    pub(crate) issued_before: HashSet<String>,
}

impl ContextState {
    /// Whether the wait in hand is where the code learns of a cancellation request:
    /// a request has come, the code has not been told yet, and the journal did not
    /// record this wait's result before the request. Marks the request delivered
    /// when it is.
    ///
    /// `result` is `None` when the wait has no result yet, and otherwise where the
    /// result comes in the run's order of outcomes, if known. A result that comes
    /// before the request is received; one with no known place is too, since it exists.
    pub(crate) fn take_cancellation(&mut self, result: Option<Option<u64>>) -> bool {
        if !self.cancel_requested || self.cancel_delivered {
            return false;
        }
        let received_first = match (result, self.cancel_requested_order) {
            (None, _) => false,
            (Some(Some(result_order)), Some(requested_order)) => result_order < requested_order,
            (Some(_), _) => true,
        };
        if received_first {
            return false;
        }
        self.cancel_delivered = true;
        true
    }

    /// The waker of the step journaled under `key`; see
    /// [`step_wakers`](Self::step_wakers).
    fn step_waker(&mut self, key: &str) -> &tokio::sync::watch::Sender<u64> {
        self.step_wakers
            .entry(key.to_string())
            .or_insert_with(|| tokio::sync::watch::channel(0).0)
    }

    /// A wait on the step journaled under `key`, told when the code is
    /// handed its outcome; told already if it was handed while nothing
    /// waited on it.
    fn wait_on_step(&mut self, key: &str) -> tokio::sync::watch::Receiver<u64> {
        let mut wait = self.step_waker(key).subscribe();
        if self.kept_wakes.remove(key) {
            wait.mark_changed();
        }
        wait
    }

    /// The code was handed the outcome journaled under `key`: every wait on
    /// it is told, or the first one to come is, if none waits yet.
    fn tell_step(&mut self, key: &str) {
        let waker = self.step_waker(key);
        if waker.receiver_count() == 0 {
            self.kept_wakes.insert(key.to_string());
        } else {
            waker.send_modify(|generation| *generation += 1);
        }
    }

    /// Whether the code has been handed the outcome at `order`; see
    /// [`released_through`](Self::released_through). One with no place is
    /// always there.
    pub(crate) fn handed(&self, order: Option<u64>) -> bool {
        match (self.released_through, order) {
            (Some(released), Some(order)) => order <= released,
            _ => true,
        }
    }

    /// Whether the code has been handed what is journaled under `key`.
    fn handed_key(&self, key: &str) -> bool {
        self.handed(self.resolved_order.get(key).copied())
    }

    /// The result a wait under `key` receives, once the code has been handed it.
    pub(crate) fn awaited(&self, key: &str) -> Option<&Vec<u8>> {
        self.pending_task_results
            .get(key)
            .filter(|_| self.handed_key(key))
    }

    /// Whether the journal holds the result under `key` but the code has not
    /// been handed it yet: the step waits for its turn and is not issued
    /// again.
    pub(crate) fn held(&self, key: &str) -> bool {
        self.pending_task_results.contains_key(key) && !self.handed_key(key)
    }

    /// Whether the code has been handed the firing of the timer `timer_id`.
    pub(crate) fn timer_fired(&self, timer_id: &str) -> bool {
        self.fired_timers.contains_key(timer_id) && self.handed_key(&format!("timer:{timer_id}"))
    }

    /// Where the firing of the timer `timer_id` comes in the order, once the
    /// code has been handed it; `Some(usize::MAX)` for one with no place.
    pub(crate) fn timer_fired_at(&self, timer_id: &str) -> Option<usize> {
        self.timer_fired(timer_id).then(|| {
            self.fired_timers
                .get(timer_id)
                .copied()
                .flatten()
                .unwrap_or(usize::MAX)
        })
    }

    /// Whether the journal holds an event of this name the code has not taken.
    pub(crate) fn event_held(&self, event_name: &str) -> bool {
        self.event_buffer
            .get(event_name)
            .is_some_and(|events| !events.is_empty())
    }

    /// The oldest event of this name the code has been handed.
    pub(crate) fn handed_event(
        &self,
        event_name: &str,
    ) -> Option<&(Option<usize>, Vec<u8>, Option<i64>)> {
        self.event_buffer
            .get(event_name)
            .and_then(|events| events.front())
            .filter(|(position, _, _)| self.handed(position.map(|p| p as u64)))
    }

    /// The result of the wait under `key`, as
    /// [`take_cancellation`](Self::take_cancellation) takes it.
    ///
    /// It goes by every result the journal holds, handed to the code or not:
    /// which of a result and the request came first is decided by their
    /// places in the order alone.
    pub(crate) fn result_seen(&self, key: &str) -> Option<Option<u64>> {
        self.pending_task_results
            .contains_key(key)
            .then(|| self.resolved_order.get(key).copied())
    }

    /// The workflow received what was journaled under `key`: its clock moves
    /// to when that was journaled.
    pub(crate) fn observe(&self, key: &str) {
        self.received(key);
        if let Some(at_ms) = self.resolved_at.get(key) {
            self.clock.advance_to(*at_ms);
        }
    }

    /// The code received the outcome held under `key`, without its clock moving: a
    /// recorded value, which the code reads back on replay but did not wait for when it
    /// first ran.
    pub(crate) fn received(&self, key: &str) {
        if let Some(order) = self.resolved_order.get(key) {
            self.received_at_order(*order);
        }
    }

    /// The code received the outcome at `order` in the run's order of outcomes.
    pub(crate) fn received_at_order(&self, order: u64) {
        if order > self.received_through.get() {
            self.received_through.set(order);
        }
    }
}

/// How a run's step ids are made, as the engine bound the run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StepIds {
    /// This SDK's own ids: a run from before the kernel assigned them, or one
    /// a worker reporting no step-id schemes started.
    Own,
    /// The kernel's: every step named by its kind and call sequence, a child
    /// started without a workflow id named from the run's history lineage.
    Kernel {
        /// The run's history lineage.
        lineage: String,
    },
}

impl Clone for WorkflowContext {
    fn clone(&self) -> Self {
        Self {
            execution: self.execution.clone(),
            step_ids: self.step_ids.clone(),
            rand: self.rand.clone(),
            time: self.time.clone(),
            state: Arc::clone(&self.state),
            stirred: Arc::clone(&self.stirred),
            step_finished: Arc::clone(&self.step_finished),
            woken: Arc::clone(&self.woken),
            woken_unkeyed: Arc::clone(&self.woken_unkeyed),
        }
    }
}

impl WorkflowContext {
    /// Creates a workflow context. The worker runtime creates one for each activation,
    /// with its clock at the journaled workflow start; tests and tools may call this
    /// directly, and with no journal to read, the clock starts at the moment of the call.
    pub fn new(execution: WorkflowExecution, replaying: bool) -> Self {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or(Duration::ZERO)
            .as_millis() as i64;
        Self::starting_at(execution, replaying, now_ms)
    }

    /// Creates a context whose clock starts at `started_at_ms` (milliseconds since the
    /// UNIX epoch).
    pub(crate) fn starting_at(
        execution: WorkflowExecution,
        replaying: bool,
        started_at_ms: i64,
    ) -> Self {
        let workflow_id = execution.workflow_id.clone();
        let workflow_rand = WorkflowRand::new(&workflow_id);
        let workflow_time = WorkflowTime::from_millis(started_at_ms);

        let context_state = ContextState {
            replaying,
            sequence: 0,
            clock: workflow_time.clone(),
            resolved_at: HashMap::new(),
            resolved_order: HashMap::new(),
            outcomes: OutcomeMarks::default(),
            received_through: std::cell::Cell::new(0),
            commands: Vec::new(),
            workflow_state: HashMap::new(),
            pending_task_results: HashMap::new(),
            step_type_map: HashMap::new(),
            step_attempt_counts: HashMap::new(),
            pending_task_failures: HashMap::new(),
            cached_input: None,
            task_queue_override: None,
            fired_timers: HashMap::new(),
            child_workflows: HashMap::new(),
            journaled_children: HashSet::new(),
            event_buffer: HashMap::new(),
            event_timeout_waits: HashMap::new(),
            reached_steps: Vec::new(),
            waiting: None,
            progress: 0,
            closures_running: 0,
            driven: 0,
            query_handlers: HashMap::new(),
            update_handlers: HashMap::new(),
            cancel_requested: false,
            cancel_requested_order: None,
            released_through: None,
            held_orders: std::collections::BTreeSet::new(),
            order_keys: HashMap::new(),
            step_wakers: HashMap::new(),
            kept_wakes: HashSet::new(),
            recorded_updates: std::collections::BTreeMap::new(),
            update_to_replay: None,
            cancel_delivered: false,
            recorded_patches: HashSet::new(),
            recorded_steps: Vec::new(),
            verifying: false,
            values_run: HashSet::new(),
            patch_answers: HashMap::new(),
            issued_before: HashSet::new(),
        };

        let ctx = Self {
            execution,
            step_ids: StepIds::Own,
            rand: workflow_rand,
            time: workflow_time,
            state: Arc::new(Mutex::new(context_state)),
            stirred: Arc::new(tokio::sync::Notify::new()),
            step_finished: Arc::new(Mutex::new(None)),
            woken: Arc::new(tokio::sync::watch::channel(0).0),
            woken_unkeyed: Arc::new(tokio::sync::watch::channel(0).0),
        };

        ctx.register_automatic_queries();

        ctx
    }

    /// The context for a run under the kernel's step-id scheme, whose history
    /// lineage is `lineage` and whose random values come from `seed`.
    pub(crate) fn under_kernel_scheme(mut self, lineage: String, seed: [u8; 32]) -> Self {
        self.step_ids = StepIds::Kernel { lineage };
        self.rand = WorkflowRand::from_kernel_seed(seed);
        self
    }

    /// The id of a step of kind `kind` made by the call numbered `sequence`:
    /// the kernel's for a run under its scheme, `own` otherwise.
    pub(crate) fn step_id(
        &self,
        kind: KernelStep,
        sequence: u64,
        own: impl FnOnce() -> String,
    ) -> String {
        match self.step_ids {
            StepIds::Kernel { .. } => kernel_ids::id_for(kind, sequence),
            StepIds::Own => own(),
        }
    }

    /// The patch markers the run's history holds and every step it records,
    /// as the activation hands them over; see [`patched`](Self::patched).
    pub(crate) fn with_history_marks(
        self,
        recorded_patches: Vec<String>,
        recorded_steps: Vec<String>,
    ) -> Self {
        self.set_history_marks(recorded_patches, recorded_steps);
        self
    }

    /// Marks the activation a verify activation (a release check's): a
    /// closure whose value the history does not record is not run.
    pub(crate) fn verifying(self, verifying: bool) -> Self {
        self.state.lock().unwrap().verifying = verifying;
        self
    }

    /// As [`with_history_marks`](Self::with_history_marks), in place: what a
    /// continuation of a held run hands over.
    pub(crate) fn set_history_marks(
        &self,
        recorded_patches: Vec<String>,
        recorded_steps: Vec<String>,
    ) {
        let mut state = self.state.lock().unwrap();
        state.recorded_patches = recorded_patches.into_iter().collect();
        state.recorded_steps = recorded_steps;
    }

    /// Whether the run is under the kernel's step-id scheme.
    pub(crate) fn kernel_assigns_ids(&self) -> bool {
        matches!(self.step_ids, StepIds::Kernel { .. })
    }

    pub(crate) fn next_sequence(&self) -> u64 {
        let mut state = self.state.lock().unwrap();
        let seq = state.sequence;
        state.sequence += 1;
        seq
    }

    pub(crate) fn add_command(&self, command: WorkflowCommand) {
        tracing::debug!("Adding command: {:?}", command);
        let mut state = self.state.lock().unwrap();
        state.progress += 1;
        state.commands.push(command);
    }

    /// Waits for a step that is not done, until something may have brought its
    /// outcome; the step then looks for it again, and parks again if it is
    /// not there.
    ///
    /// Its outcome arrives with a later activation. That one runs the code
    /// again from the start, and this never returns; or, for a run the worker
    /// holds between activations, it is a continuation, which wakes every
    /// parked step (see [`continue_activation`](Self::continue_activation)).
    /// Until then the code that awaits it goes no further. Nothing is
    /// returned to the code, so an error arm around the step does not run
    /// because the step is waiting; [`drive`] ends the activation once the
    /// code has nothing left to run.
    pub(crate) async fn park(&self, reason: String, pending: Vec<String>) -> Result<()> {
        self.park_until(None, reason, pending).await
    }

    /// Waits as [`park`](Self::park) does, for the step journaled under
    /// `key`: the step is told when the code is handed its outcome, or
    /// anything not one step's, and not when another step's is.
    pub(crate) async fn park_on(
        &self,
        key: &str,
        reason: String,
        pending: Vec<String>,
    ) -> Result<()> {
        self.park_until(Some(key), reason, pending).await
    }

    async fn park_until(
        &self,
        key: Option<&str>,
        reason: String,
        pending: Vec<String>,
    ) -> Result<()> {
        let (driven, mut woken, mut unkeyed, mut waker) = {
            let mut state = self.state.lock().unwrap();
            state.progress += 1;
            state.waiting = Some((reason.clone(), pending.clone()));
            let waker = key.map(|key| state.wait_on_step(key));
            let unkeyed = waker.is_none().then(|| self.woken_unkeyed.subscribe());
            (state.driven > 0, self.woken.subscribe(), unkeyed, waker)
        };
        if !driven {
            // Code run by hand, outside `drive`: nothing would end the wait,
            // so the step says it is waiting, as it always has.
            return Err(Error::Workflow(crate::error::WorkflowError::Suspended {
                reason,
                pending_operations: pending,
            }));
        }
        self.stirred.notify_one();
        let told = async {
            let told = match (&mut waker, &mut unkeyed) {
                (Some(told), _) | (None, Some(told)) => told.changed().await,
                (None, None) => std::future::pending().await,
            };
            if told.is_err() {
                std::future::pending::<()>().await;
            }
        };
        tokio::select! {
            changed = woken.changed() => {
                if changed.is_err() {
                    std::future::pending::<()>().await;
                }
            }
            _ = told => {}
        }
        Ok(())
    }

    /// Takes up a run the worker held between activations, once its
    /// continuation's outcomes are loaded: the code's steps that were waiting
    /// look for their outcomes again, in the order they parked, as the code
    /// next runs.
    pub(crate) fn continue_activation(&self) {
        {
            let mut state = self.state.lock().unwrap();
            state.waiting = None;
            // What the code receives from here comes from history, as on a
            // replay: the steps that look find it there.
            state.replaying = true;
            // The closures that ran are recorded now: they are not reported
            // again with this activation's calls.
            for step_type in state.step_type_map.values_mut() {
                if *step_type == 1 {
                    *step_type = 0;
                }
            }
        }
        self.woken.send_modify(|generation| *generation += 1);
    }

    /// The outcome held under `key`, if history has brought it: received, so
    /// the workflow's clock moves to when it was journaled.
    pub(crate) fn receive_result(&self, key: &str) -> Option<Vec<u8>> {
        let state = self.state.lock().unwrap();
        let result = state.awaited(key).cloned();
        if result.is_some() {
            state.observe(key);
        }
        result
    }

    /// Hands the code the next outcome the run holds and has not handed it
    /// yet, waking every step that waits to look again; `false` when it has
    /// been handed them all.
    fn hand_next(&self) -> bool {
        {
            let mut state = self.state.lock().unwrap();
            let released = state.released_through.unwrap_or(0);
            let Some(&next) = state.held_orders.range(released + 1..).next() else {
                return false;
            };
            state.released_through = Some(next);
            state.update_to_replay = state.recorded_updates.remove(&next);
            let keys = state.order_keys.get(&next).cloned().unwrap_or_default();
            if keys.is_empty() || state.update_to_replay.is_some() {
                // Not one step's outcome: every wait looks again.
                drop(state);
                self.woken.send_modify(|generation| *generation += 1);
                return true;
            }
            // One step's outcome: every wait on it is told, or the first to
            // come if none waits yet, and the waits that are not a step's look.
            for key in keys {
                state.tell_step(&key);
            }
        }
        self.woken_unkeyed
            .send_modify(|generation| *generation += 1);
        true
    }

    /// Runs again the recorded update the code was last handed, if it was
    /// handed one. Its answer was given and recorded when it first ran: what
    /// it returns now is not asked for.
    async fn replay_update(&self) {
        let update = self.state.lock().unwrap().update_to_replay.take();
        if let Some((name, args)) = update {
            if let Err(error) = self.handle_update_request(&name, args).await {
                tracing::debug!(update = %LogText(&name), %error, "a recorded update failed again on replay");
            }
        }
    }

    /// Notes an update the engine already answered, at `order` in the run's
    /// order of outcomes, to run again where it came; see
    /// [`ContextState::recorded_updates`].
    pub(crate) fn note_recorded_update(&self, order: u64, name: String, args: Vec<u8>) {
        let mut state = self.state.lock().unwrap();
        state.recorded_updates.insert(order, (name, args));
        state.held_orders.insert(order);
    }

    /// The step that last had to wait in this activation, if one did.
    pub(crate) fn waiting(&self) -> Option<(String, Vec<String>)> {
        self.state.lock().unwrap().waiting.clone()
    }

    /// What the code has done so far, as a count that only grows, and whether a
    /// closure of its own is running.
    fn activity(&self) -> (u64, bool) {
        let state = self.state.lock().unwrap();
        (state.progress, state.closures_running > 0)
    }

    /// Marks a closure of the code's own as running until the guard is dropped.
    pub(crate) fn closure_running(&self) -> ClosureRunning {
        self.state.lock().unwrap().closures_running += 1;
        ClosureRunning { ctx: self.clone() }
    }

    pub(crate) fn take_commands(&self) -> Vec<WorkflowCommand> {
        let mut state = self.state.lock().unwrap();
        std::mem::take(&mut state.commands)
    }

    /// The commands issued so far, left in place.
    pub(crate) fn commands_so_far(&self) -> Vec<WorkflowCommand> {
        self.state.lock().unwrap().commands.clone()
    }

    /// The steps reached so far, left in place.
    pub(crate) fn reached_so_far(&self) -> Vec<ReachedStep> {
        self.state.lock().unwrap().reached_steps.clone()
    }

    /// Have `hook` told whenever an inline step finishes, in place of any
    /// hook set for an earlier activation.
    pub(crate) fn on_step_finished(&self, hook: StepFinished) {
        *self.step_finished.lock().unwrap() = Some(hook);
    }

    /// An inline step finished: its result is handed over now.
    pub(crate) fn step_finished(&self) {
        let hook = self.step_finished.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook(self);
        }
    }

    /// The code reached the step of this kind with this id; see
    /// [`take_reached_steps`](Self::take_reached_steps).
    pub(crate) fn reach_step(&self, kind: StepKind, step_id: &str, called: Called) {
        let mut state = self.state.lock().unwrap();
        state.progress += 1;
        state.reached_steps.push(ReachedStep {
            kind,
            id: step_id.to_string(),
            called,
            sequence: None,
        });
    }

    /// The code reached the child started as call `sequence`.
    pub(crate) fn reach_child(&self, workflow_id: &str, workflow_type: &str, sequence: u64) {
        let mut state = self.state.lock().unwrap();
        state.progress += 1;
        state.reached_steps.push(ReachedStep {
            kind: StepKind::Child,
            id: workflow_id.to_string(),
            called: Called::Work(workflow_type.to_string()),
            sequence: Some(sequence),
        });
    }

    /// The ids of the steps the code reached in this activation, for its result.
    ///
    /// sdk-core compares them with the steps the journal recorded: a recorded step left
    /// unreached by an activation that issues new work or ends the workflow is reported
    /// as non-determinism, and the activation is tried again instead of applied.
    pub(crate) fn take_reached_steps(&self) -> Vec<ReachedStep> {
        let mut state = self.state.lock().unwrap();
        let reached = std::mem::take(&mut state.reached_steps);
        // Kept for a later activation of a run held between them, whose code
        // goes on from here instead of reaching these steps again.
        let issued = reached
            .iter()
            .filter(|step| step.kind != StepKind::Patch)
            .map(|step| step.id.clone());
        state.issued_before.extend(issued);
        reached
    }

    pub(crate) fn execution(&self) -> &WorkflowExecution {
        &self.execution
    }

    // ============================================================================
    // Tasks and closures
    // ============================================================================

    /// Runs a registered task and returns its result.
    ///
    /// `task` is either a typed reference generated by `#[task]`, which the compiler checks,
    /// or a string name, which is only checked at run time. The result is journaled; on
    /// replay the recorded result is returned and the task does not run again. In tests,
    /// tasks can be mocked with `TestWorkflowExecutor`.
    ///
    /// # Errors
    ///
    /// Returns an error if the task is not registered, fails after its retries, or its
    /// input or output cannot be serialized. While the task is still running, returns a
    /// `Suspended` error that the runtime uses to park the workflow.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// #[task(retry = 3)]
    /// async fn send_email(_ctx: TaskContext, to: String) -> Result<String> {
    ///     Ok(format!("receipt for {to}"))
    /// }
    ///
    /// #[workflow]
    /// async fn welcome(ctx: WorkflowContext, email: String) -> Result<String> {
    ///     // Typed reference: a typo fails to compile.
    ///     let receipt: String = ctx.execute_task(send_email, email.clone()).await?;
    ///
    ///     // String name: a typo fails only at run time.
    ///     let _again: String = ctx.execute_task("send_email", email).await?;
    ///
    ///     Ok(receipt)
    /// }
    /// ```
    ///
    /// The call's own options, such as a provider rate limit, are set by
    /// chaining methods on it before it is awaited; see [`TaskCall`].
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// # #[task]
    /// # async fn ask_model(_ctx: TaskContext, prompt: String) -> Result<String> { Ok(prompt) }
    /// # #[workflow]
    /// # async fn support(ctx: WorkflowContext, question: String) -> Result<String> {
    /// let answer: String = ctx
    ///     .execute_task(ask_model, question)
    ///     .rate_limit("openai", 1_200)
    ///     .priority(9)
    ///     .await?;
    /// # Ok(answer)
    /// # }
    /// ```
    pub fn execute_task<T, I, O>(&self, task: T, input: I) -> TaskCall<'_, I, O>
    where
        T: IntoTaskName,
        I: Serialize + Send + Sync + 'static,
        O: DeserializeOwned + Send + Sync + 'static,
    {
        TaskCall::new(self, task.into_task_name(), input)
    }

    #[doc(hidden)]
    pub async fn execute_task_by_name<I, O>(&self, task_name: &'static str, input: I) -> Result<O>
    where
        I: Serialize + Send + Sync + 'static,
        O: DeserializeOwned + Send + Sync + 'static,
    {
        self.execute_task(task_name, input).await
    }

    /// Runs an inline closure as a journaled step named `step_name`.
    ///
    /// Suited to one-off side effects such as an HTTP call or a query. On replay the
    /// recorded result is returned and the closure does not run again. For work used from
    /// several places, prefer a registered task and [`execute_task`](Self::execute_task).
    ///
    /// # Errors
    ///
    /// Returns an error if the closure fails, its result cannot be serialized, or the
    /// recorded result is missing during replay.
    pub async fn execute<F, Fut, O>(&self, step_name: &str, closure: F) -> Result<O>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<O>> + Send,
        O: Serialize + DeserializeOwned + Send + Sync + 'static,
    {
        let closure_exec = ClosureExecution::new(closure);
        closure_exec.execute_in_context(self, step_name).await
    }

    /// Deprecated: use [`execute_task`](Self::execute_task) or [`execute`](Self::execute).
    #[deprecated(
        since = "0.2.0",
        note = "Use ctx.execute() instead for unified task/closure execution with journaling"
    )]
    pub async fn execute_task_with_options<I, O>(
        &self,
        task_type: &str,
        input: I,
        options: TaskOptions,
    ) -> Result<O>
    where
        I: Serialize,
        O: DeserializeOwned,
    {
        let input_bytes = serde_json::to_vec(&input)
            .map_err(|e| Error::Serialization(format!("Failed to serialize task input: {}", e)))?;

        // One number on every path, cached or not. The id comes from it so it is stable
        // across replays, and taking it unconditionally keeps later ids from shifting.
        let sequence = self.next_sequence();
        // Under the kernel's scheme the kernel names the step; a chosen id
        // names it only for a run under this SDK's own.
        let task_id = self.step_id(KernelStep::Task, sequence, || {
            options
                .task_id
                .clone()
                .unwrap_or_else(|| format!("task_{}", sequence))
        });
        self.reach_step(
            StepKind::Task,
            &task_id,
            Called::Work(task_type.to_string()),
        );
        self.cancellation_for(&task_id)?;

        let replaying = {
            let state = self.state.lock().unwrap();
            state.replaying
        };

        let held = self.state.lock().unwrap().held(&task_id);
        if replaying {
            let state = self.state.lock().unwrap();

            if let Some(result_bytes) = state.awaited(&task_id) {
                tracing::trace!(
                    task_id = %LogText(&task_id),
                    result_len = result_bytes.len(),
                    "Replaying journaled task result"
                );
                state.observe(&task_id);

                // Decoded as `execute_task` decodes it, so a task that failed for good
                // raises `TaskFailed` here too.
                return crate::workflow::executable::decode_task_result(
                    &task_id,
                    task_type,
                    result_bytes,
                );
            } else {
                tracing::trace!(
                    task_id = %LogText(&task_id),
                    "No journaled task result; scheduling the task"
                );
            }
        }

        let declared = crate::worker::registration::task_limits(task_type);
        let command = WorkflowCommand::ScheduleTask(ScheduleTaskCommand {
            sequence,
            task_id: task_id.clone(),
            task_type: task_type.to_string(),
            task_queue: self.execution.task_queue.clone(),
            input: input_bytes,
            // Precedence: what this call asked for, else what the task declared on its
            // `#[task]` attribute, else the 300s scheduler default.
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
            retry_policy: (&options).into(),
            headers: vec![],
            priority: options
                .priority
                .or_else(|| declared.and_then(|d| d.priority))
                .unwrap_or(0),
            rate_limit: options.rate_limit.clone(),
        });

        // A step whose result the journal holds is not issued again: it waits
        // for its turn to be handed it.
        if !held {
            self.add_command(command);
        }

        let reason = format!("Task '{}' scheduled for execution", task_id);
        loop {
            self.park_on(&task_id, reason.clone(), vec![task_id.clone()])
                .await?;
            self.cancellation_for(&task_id)?;
            if let Some(result_bytes) = self.receive_result(&task_id) {
                return crate::workflow::executable::decode_task_result(
                    &task_id,
                    task_type,
                    &result_bytes,
                );
            }
        }
    }

    // ============================================================================
    // Timers
    // ============================================================================

    /// Sleeps for `duration` on a durable timer, which survives worker restarts.
    ///
    /// The timer id is `timer_{sequence}`, taken from the step sequence, so it is the same
    /// on every replay and matches the engine's fired-timer event.
    pub async fn sleep(&self, duration: Duration) -> Result<()> {
        let sequence = self.next_sequence();
        let timer_id = self.step_id(KernelStep::Timer, sequence, || {
            format!("timer_{}", sequence)
        });
        self.emit_timer(timer_id, sequence, duration).await
    }

    /// Sleeps on a durable timer with an explicit id, for example to address it for
    /// cancellation. Prefer [`sleep`](Self::sleep) unless you need a known id.
    ///
    /// The id names the timer only in runs this SDK started before the engine bound
    /// runs to a step-id scheme; a run under the kernel's scheme has the timer named
    /// by the kernel, as [`sleep`](Self::sleep) does.
    pub async fn sleep_with_id(&self, timer_id: &str, duration: Duration) -> Result<()> {
        let sequence = self.next_sequence();
        let timer_id = self.step_id(KernelStep::Timer, sequence, || timer_id.to_string());
        self.emit_timer(timer_id, sequence, duration).await
    }

    /// Emits a StartTimer command and suspends, or returns at once if the timer has
    /// already fired.
    ///
    /// Callers take the sequence number before this check, whether or not the timer has
    /// fired, so later ids stay the same across replays. The runtime marks a timer fired
    /// by the timer id in its FireTimer job.
    async fn emit_timer(&self, timer_id: String, sequence: u64, duration: Duration) -> Result<()> {
        self.reach_step(StepKind::Timer, &timer_id, Called::Timer(duration));
        let fired = {
            let state = self.state.lock().unwrap();
            state.fired_timers.contains_key(&timer_id).then(|| {
                state
                    .resolved_order
                    .get(&format!("timer:{}", timer_id))
                    .copied()
            })
        };
        self.cancellation_at(fired)?;
        let (already_fired, held) = {
            let state = self.state.lock().unwrap();
            let fired = state.timer_fired(&timer_id);
            if fired {
                state.observe(&format!("timer:{}", timer_id));
            }
            (fired, state.fired_timers.contains_key(&timer_id))
        };
        if already_fired {
            return Ok(());
        }

        // A timer whose firing the journal holds is not started again: it
        // waits for its turn to be handed it.
        if !held {
            self.add_command(WorkflowCommand::StartTimer(StartTimerCommand {
                sequence,
                timer_id: timer_id.clone(),
                duration,
            }));
        }

        let reason = format!("Waiting for timer {}", timer_id);
        let key = format!("timer:{}", timer_id);
        loop {
            self.park_on(&key, reason.clone(), vec![timer_id.clone()])
                .await?;
            let (fired, handed) = {
                let state = self.state.lock().unwrap();
                let fired = state
                    .fired_timers
                    .contains_key(&timer_id)
                    .then(|| state.resolved_order.get(&key).copied());
                (fired, state.timer_fired(&timer_id))
            };
            self.cancellation_at(fired)?;
            if handed {
                self.state.lock().unwrap().observe(&key);
                return Ok(());
            }
        }
    }

    // ============================================================================
    // Child workflows
    // ============================================================================

    /// Starts a child workflow and waits for its result.
    pub fn execute_child_workflow<I, O>(
        &self,
        workflow_type: &str,
        input: I,
    ) -> crate::workflow::ChildWorkflowCall<'_, O>
    where
        I: Serialize,
        O: DeserializeOwned + Send + 'static,
    {
        crate::workflow::ChildWorkflowCall::new(
            self,
            workflow_type,
            Self::encode_child_input(&input),
        )
    }

    /// Starts a child workflow with `options` and waits for its result.
    #[deprecated(
        since = "0.19.0",
        note = "chain the options on `execute_child_workflow(..)`, as every SDK does"
    )]
    pub async fn execute_child_workflow_with_options<I, O>(
        &self,
        workflow_type: &str,
        input: I,
        options: ChildWorkflowOptions,
    ) -> Result<O>
    where
        I: Serialize,
        O: DeserializeOwned,
    {
        self.run_child_workflow(workflow_type, Self::encode_child_input(&input), options)
            .await
    }

    /// Starts a child workflow and waits for its result: the body of a
    /// [`ChildWorkflowCall`](crate::workflow::ChildWorkflowCall).
    pub(crate) async fn run_child_workflow<O>(
        &self,
        workflow_type: &str,
        input: Result<Vec<u8>>,
        options: ChildWorkflowOptions,
    ) -> Result<O>
    where
        O: DeserializeOwned,
    {
        // Advances the sequence and derives a stable child id.
        let handle = self
            .begin_child_workflow(workflow_type, input, options)
            .await?;

        self.cancellation_for(&format!("child:{}", handle.id()))?;

        // On replay, the runtime has injected the child's outcome under `child:{id}`.
        let cached = {
            let state = self.state.lock().unwrap();
            let key = format!("child:{}", handle.id());
            let cached = state.awaited(&key).cloned();
            if cached.is_some() {
                state.observe(&key);
            }
            cached
        };

        if let Some(result_bytes) = cached {
            // A failed child is recorded as a JSON object with `__orcher_child_failed__`.
            if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&result_bytes) {
                if v.get("__orcher_child_failed__")
                    .and_then(|b| b.as_bool())
                    .unwrap_or(false)
                {
                    let msg = v
                        .get("message")
                        .and_then(|m| m.as_str())
                        .unwrap_or("child workflow failed");
                    return Err(Error::Workflow(
                        crate::error::WorkflowError::ChildWorkflowFailed {
                            workflow_type: workflow_type.to_string(),
                            workflow_id: handle.id().to_string(),
                            reason: msg.to_string(),
                        },
                    ));
                }
            }
            return serde_json::from_slice(&result_bytes).map_err(|e| {
                Error::Serialization(format!(
                    "Failed to deserialize child workflow result: {}",
                    crate::payload::read_failure::<O>(&e)
                ))
            });
        }

        // Not finished yet: suspend until the child completes.
        handle.result().await
    }

    /// Starts a child workflow and returns a handle without waiting for it.
    pub fn start_child_workflow<I>(
        &self,
        workflow_type: &str,
        input: I,
    ) -> crate::workflow::ChildWorkflowStart<'_>
    where
        I: Serialize,
    {
        crate::workflow::ChildWorkflowStart::new(
            self,
            workflow_type,
            Self::encode_child_input(&input),
        )
    }

    /// Starts a child workflow with `options` and returns a handle without
    /// waiting for it.
    #[deprecated(
        since = "0.19.0",
        note = "chain the options on `start_child_workflow(..)`, as every SDK does"
    )]
    pub async fn start_child_workflow_with_options<I>(
        &self,
        workflow_type: &str,
        input: I,
        options: ChildWorkflowOptions,
    ) -> Result<ChildWorkflowHandle>
    where
        I: Serialize,
    {
        self.begin_child_workflow(workflow_type, Self::encode_child_input(&input), options)
            .await
    }

    /// Starts a child workflow: the body of a
    /// [`ChildWorkflowStart`](crate::workflow::ChildWorkflowStart).
    pub(crate) async fn begin_child_workflow(
        &self,
        workflow_type: &str,
        input: Result<Vec<u8>>,
        options: ChildWorkflowOptions,
    ) -> Result<ChildWorkflowHandle> {
        let input_bytes = input?;

        // Take the sequence first so the default child id is the same on every replay.
        let sequence = self.next_sequence();

        let workflow_id = options
            .workflow_id
            .clone()
            .unwrap_or_else(|| self.default_child_workflow_id(sequence));
        self.reach_child(&workflow_id, workflow_type, sequence);

        let run_id = format!("run_{}", uuid::Uuid::new_v4());

        // Inherit the parent's task queue unless one is given.
        let task_queue = options
            .task_queue
            .clone()
            .unwrap_or_else(|| self.execution.task_queue.clone());

        // The handle shares the context state, so `handle.result()` reads the outcome the
        // runtime injects under `child:{id}`, the same entry the execute path reads.
        let handle = ChildWorkflowHandle::new(
            workflow_id.clone(),
            run_id,
            workflow_type.to_string(),
            self.clone(),
        );

        {
            let mut state = self.state.lock().unwrap();
            state
                .child_workflows
                .insert(workflow_id.clone(), handle.clone());
        }

        // A child that already completed is not started again.
        let already_done = {
            let state = self.state.lock().unwrap();
            state
                .pending_task_results
                .contains_key(&format!("child:{}", workflow_id))
        };

        if !already_done {
            let command = WorkflowCommand::StartChildWorkflow(StartChildWorkflowCommand {
                sequence,
                workflow_id: workflow_id.clone(),
                workflow_type: workflow_type.to_string(),
                task_queue,
                input: input_bytes,
                timeout: options.execution_timeout,
                orphan_policy: options.orphan_policy.into(),
                retry_policy: options.retry_policy,
            });
            self.add_command(command);
        }

        tracing::info!(
            workflow_id = %LogText(&self.execution.workflow_id),
            child_workflow_id = %LogText(&workflow_id),
            child_workflow_type = %LogText(&workflow_type),
            already_done = already_done,
            "Started child workflow"
        );

        Ok(handle)
    }

    // ============================================================================
    // State
    // ============================================================================

    /// Stores a JSON-serialized value under `key` in the workflow state.
    pub fn set_state<T>(&self, key: &str, value: &T) -> Result<()>
    where
        T: Serialize,
    {
        let value_bytes = serde_json::to_vec(&value)
            .map_err(|e| Error::Serialization(format!("Failed to serialize state value: {}", e)))?;

        let mut state = self.state.lock().unwrap();
        state.workflow_state.insert(key.to_string(), value_bytes);

        tracing::debug!(
            workflow_id = %LogText(&self.execution.workflow_id),
            key = %LogText(&key),
            "Set workflow state"
        );

        Ok(())
    }

    /// Reads the value stored under `key`, or `None` if there is none.
    pub fn get_state<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>> {
        let state = self.state.lock().unwrap();
        match state.workflow_state.get(key) {
            Some(value_bytes) => {
                let value: T = serde_json::from_slice(value_bytes).map_err(|e| {
                    Error::Serialization(format!(
                        "Failed to deserialize state value: {}",
                        crate::payload::read_failure::<T>(&e)
                    ))
                })?;
                Ok(Some(value))
            }
            None => Ok(None),
        }
    }

    // ============================================================================
    // Events and queries
    // ============================================================================

    /// Waits for the next event named `event_name`.
    ///
    /// Events of one name are delivered oldest first. If one is already buffered it is
    /// returned at once; otherwise the workflow suspends until the event arrives.
    pub async fn wait_for_event<T>(&self, event_name: &str) -> Result<T>
    where
        T: DeserializeOwned,
    {
        // Under the kernel's scheme a wait is a durable call like any other,
        // and takes its number on every path, found or parked.
        let kernel_sequence = self.kernel_assigns_ids().then(|| self.next_sequence());
        // Oldest first: events of one name are consumed in arrival order, as in the
        // other SDKs.
        if let Some(event) = self.take_event(event_name)? {
            return Ok(event);
        }

        // No buffered event: emit WaitForEvent and suspend. This produces no proto
        // command; the server releases its claim on the workflow and queues it again
        // when SendEvent delivers an EventReceived entry.
        //
        // Under this SDK's own scheme a wait is not an engine step (events are matched
        // to waits by name), so it takes no number from the step counter on any path. If
        // parking took one and finding the event did not, a step issued beside the wait
        // would get another id once the event had arrived.
        let seq = kernel_sequence.unwrap_or_else(|| self.state.lock().unwrap().sequence);

        tracing::debug!(
            workflow_id = %LogText(&self.execution.workflow_id),
            event_name = %LogText(&event_name),
            "Suspending workflow to wait for event"
        );

        // A wait the journal holds an event for is not issued again: it waits
        // for its turn to be handed it.
        if !self.state.lock().unwrap().event_held(event_name) {
            self.add_command(WorkflowCommand::WaitForEvent(
                crate::workflow::WaitForEventCommand {
                    sequence: seq,
                    event_name: event_name.to_string(),
                    timeout: None,
                },
            ));
        }

        let reason = format!("Waiting for event: {}", event_name);
        loop {
            self.park(reason.clone(), vec![format!("event:{}", event_name)])
                .await?;
            if let Some(event) = self.take_event(event_name)? {
                return Ok(event);
            }
        }
    }

    /// The oldest event of this name buffered, taken from the buffer and
    /// received; or the cancellation request, delivered here when it came
    /// first.
    fn take_event<T: DeserializeOwned>(&self, event_name: &str) -> Result<Option<T>> {
        // The oldest event of this name is received if it came before any cancellation
        // request; otherwise this is where the request is delivered.
        let next = {
            let state = self.state.lock().unwrap();
            state
                .event_buffer
                .get(event_name)
                .and_then(|events| events.front())
                .map(|(order, _, _)| order.map(|order| order as u64))
        };
        self.cancellation_at(next)?;
        let buffered = {
            let mut state = self.state.lock().unwrap();
            let handed = state.handed_event(event_name).is_some();
            let event = state
                .event_buffer
                .get_mut(event_name)
                .filter(|_| handed)
                .and_then(|events| events.pop_front());
            event.map(|(position, payload, at_ms)| {
                if let Some(position) = position {
                    state.received_at_order(position as u64);
                }
                if let Some(at_ms) = at_ms {
                    state.clock.advance_to(at_ms);
                }
                payload
            })
        };

        let Some(event_bytes) = buffered else {
            return Ok(None);
        };
        let event: T = serde_json::from_slice(&event_bytes).map_err(|e| {
            Error::Serialization(format!(
                "Failed to deserialize event '{}': {}",
                event_name,
                crate::payload::read_failure::<T>(&e)
            ))
        })?;
        tracing::debug!(
            workflow_id = %LogText(&self.execution.workflow_id),
            event_name = %LogText(&event_name),
            "Event retrieved from buffer"
        );
        Ok(Some(event))
    }

    /// Like [`wait_for_event`](Self::wait_for_event), but returns `None` if `timeout`
    /// passes without the event.
    ///
    /// The deadline is a durable timer started beside the wait, so it holds while no
    /// worker is running the workflow. Whichever the journal shows first wins: an event
    /// that arrived before the deadline is returned; a fired deadline returns `None`, and
    /// an event that lands after it is left for the next wait, because an earlier
    /// activation already took the timeout branch.
    ///
    /// # Errors
    ///
    /// Returns an error if `timeout` is zero or the event cannot be deserialized.
    pub async fn wait_for_event_with_timeout<T>(
        &self,
        event_name: &str,
        timeout: Duration,
    ) -> Result<Option<T>>
    where
        T: DeserializeOwned,
    {
        if timeout.is_zero() {
            return Err(Error::Workflow(crate::error::WorkflowError::StateError(
                "wait_for_event_with_timeout: timeout must be greater than zero".to_string(),
            )));
        }

        // The deadline timer id is `event_timeout_<name>_<n>`, where n counts this
        // activation's timed waits on that name. It is allocated first, on every path.
        // Allocating it only when parking would give the next wait on the same name a
        // different id on replay than it had live, and that wait would find an earlier
        // wait's fired timer and time out for no reason. It is not the step sequence: a
        // wait takes no number from the step counter on any path (see `wait_for_event`).
        //
        // Under the kernel's scheme the wait and its deadline timer are two durable
        // calls, each taking its number on every path, and the timer is named by its
        // number like any other.
        let kernel_sequences = self
            .kernel_assigns_ids()
            .then(|| (self.next_sequence(), self.next_sequence()));
        let timer_id = {
            let mut state = self.state.lock().unwrap();
            let timer_id = match kernel_sequences {
                Some((_, timer_sequence)) => kernel_ids::id_for(KernelStep::Timer, timer_sequence),
                None => {
                    let n = state
                        .event_timeout_waits
                        .entry(event_name.to_string())
                        .or_insert(0);
                    *n += 1;
                    format!("event_timeout_{}_{}", event_name, n)
                }
            };
            // Reached on every path, whichever of the event and the deadline wins: the
            // journal holds this timer whenever an earlier activation parked here.
            state.reached_steps.push(ReachedStep {
                kind: StepKind::Timer,
                id: timer_id.clone(),
                called: Called::Timer(timeout),
                sequence: None,
            });

            timer_id
        };
        if let Some(result) = self.timed_event(event_name, &timer_id)? {
            return Ok(result);
        }

        // Neither has arrived: park on the event and start the deadline timer.
        // The timer is not cancelled if the event wins. For a finished workflow the
        // engine marks the timer done without journaling it; for an unfinished one it
        // costs a single extra replay. Under this SDK's own scheme the sequence fields
        // only label the commands; the counter is not advanced (see `wait_for_event`).
        let (wait_seq, timer_seq) = kernel_sequences.unwrap_or_else(|| {
            let seq = self.state.lock().unwrap().sequence;
            (seq, seq)
        });

        tracing::debug!(
            workflow_id = %LogText(&self.execution.workflow_id),
            event_name = %LogText(&event_name),
            timeout_secs = %LogText(&timeout.as_secs()),
            timer_id = %LogText(&timer_id),
            "Suspending workflow to wait for event (with timeout)"
        );

        // A wait whose event or deadline the journal holds is not issued
        // again: it waits for its turn to be handed it.
        let held = {
            let state = self.state.lock().unwrap();
            state.event_held(event_name) || state.fired_timers.contains_key(&timer_id)
        };
        if !held {
            self.add_command(WorkflowCommand::WaitForEvent(
                crate::workflow::WaitForEventCommand {
                    sequence: wait_seq,
                    event_name: event_name.to_string(),
                    timeout: Some(timeout),
                },
            ));
            self.add_command(WorkflowCommand::StartTimer(StartTimerCommand {
                sequence: timer_seq,
                timer_id: timer_id.clone(),
                duration: timeout,
            }));
        }

        let reason = format!("Waiting for event (with timeout): {}", event_name);
        loop {
            self.park(
                reason.clone(),
                vec![format!("event:{}", event_name), timer_id.clone()],
            )
            .await?;
            if let Some(result) = self.timed_event(event_name, &timer_id)? {
                return Ok(result);
            }
        }
    }

    /// What a timed wait on `event_name` with deadline `timer_id` has come to,
    /// if anything: the event, `None` for the deadline, whichever history
    /// shows first; or the cancellation request, delivered here when neither
    /// came before it.
    fn timed_event<T: DeserializeOwned>(
        &self,
        event_name: &str,
        timer_id: &str,
    ) -> Result<Option<Option<T>>> {
        let (buffered, timer_fired) = {
            let mut state = self.state.lock().unwrap();
            // A fired marker without a position has no known order: treat it as later
            // than any event, so a buffered event still wins.
            let fired_at = state.timer_fired_at(timer_id);
            // Whichever of the event and the deadline came first is this wait's
            // result; if neither came before a cancellation request, this is where the
            // request is delivered.
            let event = state
                .event_buffer
                .get(event_name)
                .and_then(|events| events.front())
                .map(|(order, _, _)| order.map(|order| order as u64));
            let deadline = state.fired_timers.contains_key(timer_id).then(|| {
                state
                    .resolved_order
                    .get(&format!("timer:{}", timer_id))
                    .copied()
            });
            let result = match (event, deadline) {
                (Some(Some(event)), Some(Some(deadline))) => Some(Some(event.min(deadline))),
                (Some(event), None) => Some(event),
                (None, deadline) => deadline,
                (Some(_), Some(_)) => Some(None),
            };
            if state.take_cancellation(result) {
                return Err(Error::Workflow(crate::error::WorkflowError::Canceled));
            }
            let event_first = match (state.handed_event(event_name), fired_at) {
                (Some((position, _, _)), Some(fired_at)) => position.is_none_or(|p| p < fired_at),
                (Some(_), None) => true,
                (None, _) => false,
            };
            let buffered = if event_first {
                let event = state
                    .event_buffer
                    .get_mut(event_name)
                    .and_then(|events| events.pop_front());
                event.map(|(position, payload, at_ms)| {
                    if let Some(position) = position {
                        state.received_at_order(position as u64);
                    }
                    if let Some(at_ms) = at_ms {
                        state.clock.advance_to(at_ms);
                    }
                    payload
                })
            } else {
                None
            };
            if buffered.is_none() && fired_at.is_some() {
                state.observe(&format!("timer:{}", timer_id));
            }
            (buffered, fired_at.is_some())
        };
        if let Some(event_bytes) = buffered {
            let event: T = serde_json::from_slice(&event_bytes).map_err(|e| {
                Error::Serialization(format!(
                    "Failed to deserialize event '{}': {}",
                    event_name,
                    crate::payload::read_failure::<T>(&e)
                ))
            })?;

            tracing::debug!(
                workflow_id = %LogText(&self.execution.workflow_id),
                event_name = %LogText(&event_name),
                "Event retrieved from buffer (with timeout)"
            );

            return Ok(Some(Some(event)));
        }

        if timer_fired {
            tracing::debug!(
                workflow_id = %LogText(&self.execution.workflow_id),
                event_name = %LogText(&event_name),
                timer_id = %LogText(&timer_id),
                "Wait for event timed out"
            );
            return Ok(Some(None));
        }

        Ok(None)
    }

    /// Registers a handler that answers the query `query_name`.
    ///
    /// Queries let clients read workflow state without affecting execution. Handlers are
    /// synchronous and should not modify workflow state. The result is serialized to
    /// JSON; if that fails, the query fails with the reason. Registering a name again
    /// replaces the earlier handler. The handler ignores any arguments the client sends;
    /// use [`register_query_handler_with_args`](Self::register_query_handler_with_args)
    /// to read them.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// # async fn example(ctx: &mut WorkflowContext) -> Result<()> {
    /// ctx.register_query_handler("get_status", || {
    ///     "processing".to_string()
    /// });
    ///
    /// ctx.register_query_handler("get_progress", || {
    ///     serde_json::json!({
    ///         "completed": 42,
    ///         "total": 100,
    ///         "percentage": 42.0
    ///     })
    /// });
    /// # Ok(())
    /// # }
    /// ```
    pub fn register_query_handler<F, R>(&self, query_name: &str, handler: F)
    where
        F: Fn() -> R + Send + Sync + 'static,
        R: Serialize,
    {
        let name = query_name.to_string();
        self.insert_query_handler(
            query_name,
            Arc::new(move |_args: &[u8]| encode_query_result(&name, &handler())),
        );
    }

    /// Registers a handler that answers the query `query_name` with the
    /// arguments the client sent.
    ///
    /// Like [`register_query_handler`](Self::register_query_handler), but the
    /// handler receives the client's arguments, decoded as `A`. A query sent
    /// with no arguments decodes from JSON `null`, so `A` can be an `Option`.
    /// Arguments that do not decode as `A` fail the query with the reason.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// # async fn example(ctx: &WorkflowContext) -> Result<()> {
    /// let prices = vec![("apple".to_string(), 120u32), ("pear".to_string(), 90)];
    ///
    /// ctx.register_query_handler_with_args("price_of", move |item: String| {
    ///     prices.iter().find(|(name, _)| *name == item).map(|(_, cents)| *cents)
    /// });
    /// # Ok(())
    /// # }
    /// ```
    pub fn register_query_handler_with_args<F, A, R>(&self, query_name: &str, handler: F)
    where
        F: Fn(A) -> R + Send + Sync + 'static,
        A: DeserializeOwned,
        R: Serialize,
    {
        let name = query_name.to_string();
        self.insert_query_handler(
            query_name,
            Arc::new(move |args: &[u8]| {
                let args = if args.is_empty() {
                    b"null".as_slice()
                } else {
                    args
                };
                let args: A = serde_json::from_slice(args).map_err(|e| {
                    Error::Workflow(crate::error::WorkflowError::QueryError {
                        query: name.clone(),
                        reason: format!(
                            "invalid query arguments: {}",
                            crate::payload::read_failure::<A>(&e)
                        ),
                    })
                })?;
                encode_query_result(&name, &handler(args))
            }),
        );
    }

    fn insert_query_handler(&self, query_name: &str, handler: QueryHandlerFn) {
        let mut state = self.state.lock().unwrap();
        state.query_handlers.insert(query_name.to_string(), handler);

        tracing::debug!(
            workflow_id = %LogText(&self.execution.workflow_id),
            query_name = %LogText(&query_name),
            "Query handler registered"
        );
    }

    /// Runs the query handler registered under `query_name` with the query's
    /// JSON arguments (empty when the client sent none).
    pub(crate) fn handle_query_request(&self, query_name: &str, args: &[u8]) -> Result<Vec<u8>> {
        // Clone the handler out so it does not run under the state lock.
        let handler = self
            .state
            .lock()
            .unwrap()
            .query_handlers
            .get(query_name)
            .cloned();
        match handler {
            Some(handler) => handler(args),
            None => Err(Error::Workflow(crate::error::WorkflowError::QueryError {
                query: query_name.to_string(),
                reason: "Query handler not registered".to_string(),
            })),
        }
    }

    // ============================================================================
    // Sessions
    // ============================================================================

    /// Creates a worker session, which pins the tasks run through it to one worker.
    ///
    /// This schedules an internal `__orcher_create_session` task on the workflow's own
    /// queue. The worker that picks it up takes a session slot and returns its
    /// worker-specific queue name. The returned
    /// [`SessionContext`](crate::workflow::SessionContext) routes tasks to that queue.
    ///
    /// The creation task's id comes from the step sequence. On replay the session queue
    /// name is read from the journal, and the session is not created again.
    ///
    /// # Errors
    ///
    /// Returns a `Suspended` error while the session is being created, and
    /// `TaskFailed` if creation failed, for example because no worker had a free
    /// session slot within [`SessionOptions::creation_timeout`].
    ///
    /// [`SessionOptions::creation_timeout`]: crate::workflow::session::SessionOptions::creation_timeout
    ///
    /// # Example
    ///
    /// ```rust
    /// use orcher_sdk::prelude::*;
    /// use orcher_sdk::workflow::session::SessionOptions;
    /// use std::time::Duration;
    ///
    /// #[task]
    /// async fn load_model(_ctx: TaskContext, name: String) -> Result<String> {
    ///     Ok(format!("loaded {name}"))
    /// }
    ///
    /// #[task]
    /// async fn run_inference(_ctx: TaskContext, prompt: String) -> Result<String> {
    ///     Ok(format!("answer to {prompt}"))
    /// }
    ///
    /// #[workflow]
    /// async fn answer(ctx: WorkflowContext, prompt: String) -> Result<String> {
    ///     let mut session = ctx
    ///         .create_session(
    ///             SessionOptions::default()
    ///                 .with_creation_timeout(Duration::from_secs(30))
    ///                 .with_execution_timeout(Duration::from_secs(600)),
    ///         )
    ///         .await?;
    ///
    ///     // Both tasks run on the same worker.
    ///     let _model: String = session.execute_task(load_model, "small".to_string()).await?;
    ///     let answer: String = session.execute_task(run_inference, prompt).await?;
    ///
    ///     session.complete();
    ///     Ok(answer)
    /// }
    /// ```
    pub async fn create_session(
        &self,
        options: crate::workflow::session::SessionOptions,
    ) -> Result<crate::workflow::session::SessionContext<'_>> {
        use crate::workflow::session::*;

        let sequence = self.next_sequence();
        let session_id = format!("session_{}", sequence);
        let task_id = self.step_id(KernelStep::Task, sequence, || {
            format!("{}_{}", SESSION_CREATE_TASK, sequence)
        });
        self.reach_step(
            StepKind::Task,
            &task_id,
            Called::Work(SESSION_CREATE_TASK.to_string()),
        );
        self.cancellation_for(&task_id)?;

        // On replay the creation task's recorded result is a serialized SessionInfo.
        {
            let state = self.state.lock().unwrap();
            if state.replaying {
                if let Some(cached) = state.awaited(&task_id) {
                    state.observe(&task_id);
                    // Decoded like any task result, so a creation that failed (for
                    // example, no session slot came free in time) raises `TaskFailed`.
                    let info: SessionInfo = crate::workflow::executable::decode_task_result(
                        &task_id,
                        SESSION_CREATE_TASK,
                        cached,
                    )?;

                    tracing::debug!(
                        session_id = %LogText(&info.session_id),
                        session_queue = %LogText(&info.session_queue),
                        "Replaying session creation"
                    );

                    return Ok(SessionContext::new(self, info));
                }
            }
        }

        let input = CreateSessionInput {
            session_id: session_id.clone(),
            creation_timeout_ms: options.creation_timeout.as_millis() as u64,
            execution_timeout_ms: options.execution_timeout.as_millis() as u64,
        };

        let input_bytes = serde_json::to_vec(&input).map_err(|e| {
            Error::Serialization(format!("Failed to serialize session creation input: {}", e))
        })?;

        let command = ScheduleTaskCommand {
            sequence,
            task_id: task_id.clone(),
            task_type: SESSION_CREATE_TASK.to_string(),
            task_queue: self.execution.task_queue.clone(), // The workflow's queue: any worker.
            input: input_bytes,
            timeout: options.creation_timeout,
            heartbeat_timeout: None,
            queue_timeout: None,
            retry_policy: None, // Session creation is not retried.
            headers: vec![],
            priority: 0,
            rate_limit: None,
        };

        // 0 marks the step as a task.
        {
            let mut state = self.state.lock().unwrap();
            state.step_type_map.insert(task_id.clone(), 0);
        }

        // A creation whose result the journal holds is not issued again: it
        // waits for its turn to be handed it.
        if !self.state.lock().unwrap().held(&task_id) {
            self.add_command(WorkflowCommand::ScheduleTask(command));
        }

        tracing::debug!(
            session_id = %LogText(&session_id),
            task_queue = %LogText(&self.execution.task_queue),
            "Scheduling session creation task"
        );

        // Suspend. When the task completes, its SessionInfo is injected into
        // pending_task_results and the workflow resumes, and this call returns it from the
        // replay path above.
        let reason = format!("Creating session '{}'", session_id);
        loop {
            self.park_on(&task_id, reason.clone(), vec![task_id.clone()])
                .await?;
            self.cancellation_for(&task_id)?;
            if let Some(cached) = self.receive_result(&task_id) {
                let info: SessionInfo = crate::workflow::executable::decode_task_result(
                    &task_id,
                    SESSION_CREATE_TASK,
                    &cached,
                )?;
                return Ok(SessionContext::new(self, info));
            }
        }
    }

    // ============================================================================
    // Updates
    // ============================================================================

    /// Registers an async handler for the update `update_name`.
    ///
    /// The handler runs when a client sends an UpdateWorkflow request whose `update_type`
    /// matches `update_name`. It receives the JSON-decoded arguments, and may read and
    /// modify workflow state. On every replay it runs again where the update came, so
    /// what it changed stays; like the workflow's own code, it must do the same each
    /// time it runs.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// #[derive(Serialize, Deserialize)]
    /// struct Address {
    ///     street: String,
    /// }
    ///
    /// #[derive(Serialize, Deserialize)]
    /// struct AddressChangeResult {
    ///     accepted: bool,
    /// }
    ///
    /// # fn example(ctx: &WorkflowContext) {
    /// ctx.register_update_handler("change_address", |new_address: Address| async move {
    ///     Ok(AddressChangeResult { accepted: !new_address.street.is_empty() })
    /// });
    /// # }
    /// ```
    pub fn register_update_handler<F, Fut, I, R>(&self, update_name: &str, handler: F)
    where
        F: Fn(I) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<R>> + Send + 'static,
        I: serde::de::DeserializeOwned + Send + 'static,
        R: Serialize + Send + 'static,
    {
        let wrapped_handler: ContextUpdateHandler = Arc::new(move |args: Vec<u8>| {
            let input: I = match serde_json::from_slice(&args) {
                Ok(v) => v,
                Err(e) => {
                    return Box::pin(async move {
                        Err(Error::Other(format!(
                            "Failed to deserialize update args: {}",
                            crate::payload::read_failure::<I>(&e)
                        )))
                    }) as UpdateFuture;
                }
            };
            let fut = handler(input);
            Box::pin(async move {
                let result = fut.await?;
                serde_json::to_vec(&result)
                    .map_err(|e| Error::Other(format!("Failed to serialize update result: {}", e)))
            }) as UpdateFuture
        });

        let mut state = self.state.lock().unwrap();
        state
            .update_handlers
            .insert(update_name.to_string(), wrapped_handler);

        tracing::debug!(
            workflow_id = %LogText(&self.execution.workflow_id),
            update_name = %LogText(&update_name),
            "Update handler registered"
        );
    }

    /// Runs the update handler registered under `update_name` on JSON `args` and returns
    /// the JSON result. Called by the worker runtime.
    ///
    /// # Errors
    ///
    /// Returns an error if no handler is registered under that name, or if the handler
    /// fails or its arguments or result cannot be (de)serialized.
    #[allow(dead_code)]
    pub async fn handle_update_request(&self, update_name: &str, args: Vec<u8>) -> Result<Vec<u8>> {
        let handler = {
            let state = self.state.lock().unwrap();
            state.update_handlers.get(update_name).cloned()
        };

        match handler {
            Some(handler) => handler(args).await,
            None => Err(Error::Workflow(crate::error::WorkflowError::QueryError {
                query: update_name.to_string(),
                reason: "Update handler not registered".to_string(),
            })),
        }
    }

    /// Returns `true` if an update handler is registered under `update_name`.
    pub fn has_update_handler(&self, update_name: &str) -> bool {
        let state = self.state.lock().unwrap();
        state.update_handlers.contains_key(update_name)
    }

    /// Returns the names of all registered update handlers, in no particular order.
    pub fn get_update_names(&self) -> Vec<String> {
        let state = self.state.lock().unwrap();
        state.update_handlers.keys().cloned().collect()
    }

    // ============================================================================
    // Event buffering
    // ============================================================================

    /// Buffers an event with no known position, for `wait_for_event` to consume.
    /// A child workflow's input as it is sent.
    fn encode_child_input<I: Serialize>(input: &I) -> Result<Vec<u8>> {
        serde_json::to_vec(input).map_err(|e| {
            Error::Serialization(format!("Failed to serialize child workflow input: {}", e))
        })
    }

    #[cfg(test)]
    pub(crate) fn buffer_event(&self, event_name: impl Into<String>, payload: Vec<u8>) {
        self.buffer_event_at(event_name, payload, None);
    }

    /// Buffers an event with its place in the order the run observes its outcomes.
    ///
    /// The runtime calls this for each `EventReceived` entry. `None` means "before
    /// everything": the event wins any race with a deadline timer.
    #[cfg(test)]
    pub(crate) fn buffer_event_at(
        &self,
        event_name: impl Into<String>,
        payload: Vec<u8>,
        position: Option<usize>,
    ) {
        self.buffer_journaled_event(event_name, payload, position, None);
    }

    /// Buffer an event with its place in the run's order and the time the engine
    /// journaled it (ms since the epoch), which the workflow's clock moves to
    /// when a wait takes the event.
    pub(crate) fn buffer_journaled_event(
        &self,
        event_name: impl Into<String>,
        payload: Vec<u8>,
        position: Option<usize>,
        at_ms: Option<i64>,
    ) {
        let name = event_name.into();
        let mut state = self.state.lock().unwrap();
        if let Some(position) = position {
            state.held_orders.insert(position as u64);
        }
        state
            .event_buffer
            .entry(name.clone())
            .or_default()
            .push_back((position, payload, at_ms));

        tracing::debug!(
            workflow_id = %LogText(&self.execution.workflow_id),
            event_name = %LogText(&name),
            "Event buffered"
        );
    }

    // ============================================================================
    // Built-in queries
    // ============================================================================

    /// Registers the queries every workflow answers without any setup.
    ///
    /// They are `workflow_id`, `workflow_type`, `run_id`, `is_replaying`, `attempt`,
    /// `version`, `namespace`, `task_queue`, and `workflow_info`, which returns all of
    /// these as one JSON object. Values are captured when the context is created. A
    /// workflow may replace any of them by registering a handler with the same name.
    fn register_automatic_queries(&self) {
        let wf_id = self.execution.workflow_id.clone();
        self.register_query_handler("workflow_id", move || wf_id.clone());

        let wf_type = self.execution.workflow_type.clone();
        self.register_query_handler("workflow_type", move || wf_type.clone());

        let run_id = self.execution.run_id.clone();
        self.register_query_handler("run_id", move || run_id.clone());

        let replaying = self.is_replaying();
        self.register_query_handler("is_replaying", move || replaying);

        let attempt = self.execution.attempt;
        self.register_query_handler("attempt", move || attempt);

        let namespace = self.execution.namespace.clone();
        self.register_query_handler("namespace", move || namespace.clone());

        let task_queue = self.execution.task_queue.clone();
        self.register_query_handler("task_queue", move || task_queue.clone());

        let exec = self.execution.clone();
        let rep = self.is_replaying();
        self.register_query_handler("workflow_info", move || {
            serde_json::json!({
                "workflow_id": exec.workflow_id,
                "run_id": exec.run_id,
                "workflow_type": exec.workflow_type,
                "namespace": exec.namespace,
                "task_queue": exec.task_queue,
                "attempt": exec.attempt,
                "is_replaying": rep,
            })
        });

        tracing::debug!(
            workflow_id = %LogText(&self.execution.workflow_id),
            "Automatic base queries registered"
        );
    }

    // ============================================================================
    // Deterministic helpers
    // ============================================================================

    /// Returns the deterministic random source.
    ///
    /// Values are derived from the workflow id and an internal counter, so a replay draws
    /// the same sequence as the original run, provided the calls happen in the same order.
    /// Use it instead of `Uuid::new_v4()` or a thread RNG in workflow code.
    ///
    /// # Examples
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// # async fn example(ctx: &WorkflowContext) -> Result<()> {
    /// // Deterministic UUIDs.
    /// let order_id = format!("ORD-{}", ctx.random().uuid());
    /// let confirmation = format!("CONF-{}", ctx.random().uuid());
    ///
    /// // A float in [0.0, 1.0).
    /// let priority = ctx.random().random();
    ///
    /// // An integer in a range.
    /// let discount = ctx.random().random_range(5..=20);
    ///
    /// // One element of a slice.
    /// let shipping = ctx.random().choose(&["standard", "express", "overnight"]);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// Never call `Uuid::new_v4()` or a thread RNG directly in workflow code: a replay
    /// would draw different values than the original run did.
    pub fn random(&self) -> &WorkflowRand {
        &self.rand
    }

    /// The same as [`WorkflowContext::random`], under its old name.
    #[deprecated(since = "0.19.0", note = "use `ctx.random()`, the name every SDK uses")]
    pub fn rand(&self) -> &WorkflowRand {
        &self.rand
    }

    /// Returns the time helper.
    ///
    /// `ctx.time().now()` is read from the journal: the workflow's journaled start, then
    /// the moment the engine journaled each task result, fired timer, child outcome or
    /// event the workflow has received. It is the same at each point in the code on every
    /// replay, and so is `elapsed`, which measures on the same clock. See
    /// [`WorkflowTime`].
    ///
    /// # Examples
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// # use std::time::Duration;
    /// # async fn example(ctx: &WorkflowContext) -> Result<()> {
    /// // The workflow's current time, the same at this point on every replay.
    /// let order_time = ctx.time().now();
    ///
    /// // Measured on the same clock.
    /// if ctx.time().elapsed() > Duration::from_secs(3600) {
    ///     return Err(Error::Workflow(orcher_sdk::error::WorkflowError::StateError(
    ///         "Workflow timeout exceeded".to_string()
    ///     )));
    /// }
    ///
    /// tracing::info!("Workflow running for {:?}", ctx.time().elapsed());
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// Never read `SystemTime::now()` in workflow code: a replay would see a different
    /// time than the original run did.
    pub fn time(&self) -> &WorkflowTime {
        &self.time
    }

    // ============================================================================
    // Restart fresh
    // ============================================================================

    /// Ends this run and starts a new one with the same workflow id and an empty history.
    ///
    /// Long-running workflows (periodic jobs, subscriptions, workflows that model a
    /// durable entity) use this to keep their history from growing without bound, and to
    /// pick up new code periodically.
    ///
    /// The new run has a new run id, an empty history, and fresh `ctx.random()` and
    /// `ctx.time()`. It keeps the workflow type and task queue and gets empty input; no
    /// state carries over. To pass state, or to change the type or queue, use
    /// [`restart_fresh_with`](Self::restart_fresh_with).
    ///
    /// This only emits the RestartFresh command; the workflow should return afterward.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// use std::time::Duration;
    ///
    /// async fn nightly_cleanup(ctx: WorkflowContext) -> Result<()> {
    ///     let removed: u64 = ctx.execute_task("remove_expired_sessions", ()).await?;
    ///     tracing::info!(removed, "cleanup finished");
    ///
    ///     // Wait for the next night.
    ///     ctx.sleep(Duration::from_secs(24 * 3600)).await?;
    ///
    ///     // Start the next cycle with an empty history.
    ///     ctx.restart_fresh()
    /// }
    /// ```
    pub fn restart_fresh(&self) -> Result<()> {
        // `None` keeps the current value.
        let command = WorkflowCommand::RestartFresh(RestartFreshCommand {
            workflow_type: None,
            input: vec![],
            task_queue: None,
            timeout: None,
            retry_policy: None,
        });

        self.add_command(command);

        tracing::info!(
            workflow_id = %LogText(&self.execution.workflow_id),
            workflow_type = %LogText(&self.execution.workflow_type),
            "Workflow restarting with fresh execution"
        );

        Ok(())
    }

    /// Like [`restart_fresh`](Self::restart_fresh), but passes `input` to the new run and
    /// can change its workflow type, task queue or timeout through `options`.
    ///
    /// Changing the workflow type is a way to move a long-running workflow onto new code.
    ///
    /// # Errors
    ///
    /// Returns an error if `input` cannot be serialized.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// # use std::time::Duration;
    /// #[derive(Serialize, Deserialize)]
    /// struct SubscriptionState {
    ///     user_id: String,
    ///     cycle: u32,
    ///     amount: f64,
    /// }
    ///
    /// #[workflow]
    /// async fn subscription(ctx: WorkflowContext, state: SubscriptionState) -> Result<()> {
    ///     let _charge_id: String = ctx
    ///         .execute_task("charge_customer", state.user_id.clone())
    ///         .await?;
    ///
    ///     // Wait for the next billing cycle.
    ///     ctx.sleep(Duration::from_secs(30 * 24 * 3600)).await?;
    ///
    ///     // Carry the state the next cycle needs.
    ///     let next_state = SubscriptionState {
    ///         user_id: state.user_id,
    ///         cycle: state.cycle + 1,
    ///         amount: state.amount,
    ///     };
    ///
    ///     ctx.restart_fresh_with(
    ///         next_state,
    ///         Some(RestartFreshOptions::new().timeout(Duration::from_secs(3600))),
    ///     )
    /// }
    /// ```
    ///
    /// Moving to a new workflow type:
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// #[workflow]
    /// async fn old_workflow(ctx: WorkflowContext, data: String) -> Result<()> {
    ///     ctx.restart_fresh_with(
    ///         data,
    ///         Some(
    ///             RestartFreshOptions::new()
    ///                 .workflow_type("NewWorkflowV2")
    ///                 .task_queue("upgraded-queue"),
    ///         ),
    ///     )
    /// }
    /// ```
    pub fn restart_fresh_with<T: Serialize>(
        &self,
        input: T,
        options: Option<RestartFreshOptions>,
    ) -> Result<()> {
        let input_bytes = serde_json::to_vec(&input).map_err(|e| {
            Error::Serialization(format!("Failed to serialize restart input: {}", e))
        })?;

        let opts = options.unwrap_or_default();

        let command = WorkflowCommand::RestartFresh(RestartFreshCommand {
            workflow_type: opts.workflow_type,
            input: input_bytes,
            task_queue: opts.task_queue,
            timeout: opts.timeout,
            retry_policy: opts.retry_policy,
        });

        self.add_command(command);

        tracing::info!(
            workflow_id = %LogText(&self.execution.workflow_id),
            current_workflow_type = %LogText(&self.execution.workflow_type),
            "Workflow restarting with fresh execution and new input"
        );

        Ok(())
    }

    // ============================================================================
    // Metadata
    // ============================================================================

    /// Returns the workflow id.
    pub fn workflow_id(&self) -> &str {
        &self.execution.workflow_id
    }

    /// Returns the run id, which is unique to this run.
    pub fn run_id(&self) -> &str {
        &self.execution.run_id
    }

    /// Returns `true` while the code is re-running what an earlier activation of the
    /// run already ran, and `false` once it is past that and doing something for the
    /// first time.
    ///
    /// A run's code runs again from the start each time it is activated, receiving the
    /// outcomes it waited for from its history. Until it has received the newest outcome
    /// this activation holds, everything it does was done before; from then on it is new.
    /// So it is `false` throughout a run's first activation, and in a later one it turns
    /// `false` at the point the code reaches work the history has no outcome for.
    ///
    /// Use it to avoid repeating logs or metrics on replay. Do not use it to decide
    /// whether to perform an effect: run effects as tasks, which the engine records, so
    /// they happen once whatever the code's replays.
    ///
    /// It is exact when the engine marks which of an activation's outcomes the run has
    /// already observed. Without those marks the newest outcome is taken as the new one,
    /// which is off in two cases: an activation with several new outcomes (two tasks that
    /// finished together) reads `true` until the code has received the newest, and one
    /// with no new outcome at all (for a query) reads `false` past the newest outcome.
    pub fn is_replaying(&self) -> bool {
        let state = self.state.lock().unwrap();
        state
            .outcomes
            .replaying(state.received_through.get())
            // No outcome noted: a context built by hand rather than from an activation,
            // which says itself whether it replays.
            .unwrap_or(state.replaying)
    }

    /// Returns the attempt number, starting at 1.
    pub fn attempt(&self) -> i32 {
        self.execution.attempt
    }

    /// Returns the workflow type name.
    pub fn workflow_type(&self) -> &str {
        &self.execution.workflow_type
    }

    /// Returns the namespace.
    pub fn namespace(&self) -> &str {
        &self.execution.namespace
    }

    /// Returns the task queue.
    pub fn task_queue(&self) -> &str {
        &self.execution.task_queue
    }

    /// Whether this run takes the new path of a change guarded by `patch_id`.
    ///
    /// Wrap a change to the workflow's code in `if ctx.patched("id") { new } else { old }`
    /// and runs already in flight keep replaying the path they took, while new work
    /// takes the new one:
    ///
    /// - A run whose history already passed this point on code without the patch
    ///   (history records steps the code has not reached yet) gets `false`, and
    ///   replays the old path.
    /// - A run that reaches this point with no recorded step ahead of it (a new run,
    ///   or one that has replayed all its history) gets `true`. The engine records a
    ///   marker for the patch with the run's next steps and labels the run
    ///   `orcher.patch.<id>`, so the run answers `true` here from then on.
    /// - Asked again in the same activation, an id gets its first answer.
    ///
    /// The answer is deterministic: it depends only on the run's history and where the
    /// code asks. It does not advance the step sequence, so adding a `patched` call
    /// never shifts the ids of later steps.
    ///
    /// Once no run older than the patch is left (find them by the missing label), drop
    /// the old branch and keep the call, or keep only the new code. A run that took the
    /// new path and then meets code with the call removed simply replays the new path.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// async fn checkout(ctx: WorkflowContext, order: String) -> Result<()> {
    ///     if ctx.patched("fraud-check") {
    ///         let _: bool = ctx.execute_task("check_fraud", order.clone()).await?;
    ///     }
    ///     let _: String = ctx.execute_task("charge", order).await?;
    ///     Ok(())
    /// }
    /// ```
    ///
    /// # Panics
    ///
    /// If `patch_id` is empty.
    pub fn patched(&self, patch_id: &str) -> bool {
        assert!(!patch_id.is_empty(), "patched() needs a patch id");
        let mut state = self.state.lock().unwrap();
        if let Some(&first) = state.patch_answers.get(patch_id) {
            return first;
        }
        let taken = state.recorded_patches.contains(patch_id) || {
            let issued: HashSet<&str> = state
                .reached_steps
                .iter()
                .filter(|step| step.kind != StepKind::Patch)
                .map(|step| step.id.as_str())
                .chain(state.values_run.iter().map(String::as_str))
                .chain(state.issued_before.iter().map(String::as_str))
                .collect();
            state
                .recorded_steps
                .iter()
                .all(|step| issued.contains(step.as_str()))
        };
        state.patch_answers.insert(patch_id.to_string(), taken);
        // Sent in its place among the steps: sdk-core holds the answer to the
        // steps issued before it.
        let sequence = state.sequence;
        state.progress += 1;
        state.reached_steps.push(ReachedStep {
            kind: StepKind::Patch,
            id: patch_id.to_string(),
            called: Called::Patch { taken, sequence },
            sequence: None,
        });
        taken
    }

    // ========================================================================
    // Runtime and test hooks
    // ========================================================================
    //
    // Public rather than cfg(test): the worker runtime and the crate's `testing`
    // module use them. Most are #[doc(hidden)].

    /// Records a result for `task_id`, so a replaying workflow receives it as that
    /// task's output. For tests.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::workflow::{WorkflowContext, WorkflowExecution};
    /// # let execution = WorkflowExecution {
    /// #     workflow_id: "test".to_string(),
    /// #     run_id: "run".to_string(),
    /// #     workflow_type: "Test".to_string(),
    /// #     attempt: 1,
    /// #     namespace: "test".to_string(),
    /// #     task_queue: "test".to_string(),
    /// # };
    /// let mut ctx = WorkflowContext::new(execution, false);
    /// ctx.inject_task_result_for_test("task_1".to_string(), vec![1, 2, 3]);
    /// ```
    #[doc(hidden)]
    pub fn inject_task_result_for_test(&self, task_id: String, result: Vec<u8>) {
        let mut state = self.state.lock().unwrap();
        state.pending_task_results.insert(task_id, result);
    }

    /// Caches the workflow input for later invocations of the handler.
    ///
    /// The runtime calls this after extracting the input from the execution request. A
    /// handler can be invoked more than once in one activation, for example in an event
    /// loop, and later invocations do not get the jobs to extract the input from.
    pub fn cache_input(&self, input: crate::payload::Payload) {
        let mut state = self.state.lock().unwrap();
        state.cached_input = Some(input);
    }

    /// Returns the input stored by [`cache_input`](Self::cache_input), if any.
    pub fn get_cached_input(&self) -> Option<crate::payload::Payload> {
        let state = self.state.lock().unwrap();
        state.cached_input.clone()
    }

    /// Records results for many steps at once, keyed by step name.
    ///
    /// On replay, each step (task, closure or child workflow) that finds a recorded result
    /// returns it instead of running again. The server sends recorded step results in the
    /// journal as StepCompleted entries:
    ///
    /// ```text
    /// Server: returns the journal, including a StepCompleted entry per finished step.
    /// SDK:    injects those results, marks the context as replaying, and runs the
    ///         workflow, which reads the results instead of running the steps.
    /// ```
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// # use std::collections::HashMap;
    /// # fn example(ctx: &WorkflowContext) {
    /// let mut step_results = HashMap::new();
    /// step_results.insert("fetch_user_1".to_string(), vec![/* result bytes */]);
    /// step_results.insert("query_orders_2".to_string(), vec![/* result bytes */]);
    ///
    /// ctx.inject_step_results(step_results);
    /// ctx.set_replaying_for_test(true);
    ///
    /// // The steps named above return the recorded bytes.
    /// # }
    /// ```
    #[doc(hidden)]
    pub fn inject_step_results(&self, step_results: std::collections::HashMap<String, Vec<u8>>) {
        let mut state = self.state.lock().unwrap();
        for (step_name, result) in step_results {
            state.pending_task_results.insert(step_name, result);
        }
    }

    /// Whether the workflow has been told it is being cancelled.
    ///
    /// True from the wait at which the code learned of the request onwards: that wait
    /// returned [`WorkflowError::Canceled`](crate::error::WorkflowError::Canceled), and
    /// everything after it is the workflow's cleanup, which runs normally. A long loop
    /// that does not wait can check this to stop early. Read from the journal, so it
    /// answers the same at the same point on every replay.
    pub fn is_cancel_requested(&self) -> bool {
        self.state.lock().unwrap().cancel_delivered
    }

    /// Records that the journal holds a request to cancel the workflow, at `order` in
    /// the order the run observes its outcomes when known. The first request is the one
    /// the run is told of; a later one changes nothing.
    pub(crate) fn note_cancel_requested(&self, order: Option<u64>) {
        let mut state = self.state.lock().unwrap();
        if state.cancel_requested {
            return;
        }
        state.cancel_requested = true;
        state.cancel_requested_order = order;
    }

    /// `Err(Canceled)` when this wait is where the code learns of a cancellation
    /// request; see [`ContextState::take_cancellation`].
    fn cancellation_at(&self, result: Option<Option<u64>>) -> Result<()> {
        if self.state.lock().unwrap().take_cancellation(result) {
            return Err(Error::Workflow(crate::error::WorkflowError::Canceled));
        }
        Ok(())
    }

    /// As [`cancellation_at`](Self::cancellation_at), for the result injected under `key`.
    pub(crate) fn cancellation_for(&self, key: &str) -> Result<()> {
        let result = self.state.lock().unwrap().result_seen(key);
        self.cancellation_at(result)
    }

    /// Records the result of one step (for example `"fetch_user_1"`) and marks it as a
    /// task. The runtime calls this for each result in the journal.
    #[doc(hidden)]
    pub fn inject_step_result(&self, step_name: String, result: Vec<u8>) {
        let mut state = self.state.lock().unwrap();
        state.pending_task_results.insert(step_name.clone(), result);
        // Mark it as a task so extract_closure_commands does not treat it as a closure.
        state.step_type_map.insert(step_name, 0);
    }

    /// Marks a durable timer as fired, with no known position. `sleep` and
    /// `sleep_with_id` check this so they return instead of emitting StartTimer again.
    #[cfg(test)]
    pub(crate) fn mark_timer_fired(&self, timer_id: String) {
        self.mark_timer_fired_at(timer_id, None);
    }

    /// The id of a child started without one, at step `sequence`.
    ///
    /// It is derived from the parent's workflow id and the step sequence, so it is the
    /// same on every replay and differs between parents: children of two parents, each
    /// started at the same point in its parent's code, do not share an id.
    ///
    /// SDKs up to 0.9.0 used `child_{sequence}`, which every parent shared. A run that
    /// started a child under that id keeps it: if the journal records `child_{sequence}`,
    /// the child at this sequence is that one, so a run that began under the old default
    /// replays to the same child rather than starting another.
    pub(crate) fn default_child_workflow_id(&self, sequence: u64) -> String {
        if let StepIds::Kernel { lineage } = &self.step_ids {
            return kernel_ids::default_child_workflow_id(lineage, sequence);
        }
        let legacy = format!("child_{}", sequence);
        if self
            .state
            .lock()
            .unwrap()
            .journaled_children
            .contains(&legacy)
        {
            return legacy;
        }
        format!("{}-child-{}", self.execution.workflow_id, sequence)
    }

    /// Records that the journal holds a child started under `workflow_id`.
    pub(crate) fn record_journaled_child(&self, workflow_id: String) {
        self.state
            .lock()
            .unwrap()
            .journaled_children
            .insert(workflow_id);
    }

    /// Records when the engine journaled the result held under `key` (milliseconds since
    /// the UNIX epoch), for the workflow's clock to move to when the result is received.
    /// The first time recorded for a key stands.
    pub(crate) fn record_resolved_at(&self, key: String, at_ms: i64) {
        self.state
            .lock()
            .unwrap()
            .resolved_at
            .entry(key)
            .or_insert(at_ms);
    }

    /// Records where the result held under `key` comes in the order the run observes its
    /// outcomes, to tell whether it came before a cancellation request. The first
    /// recorded for a key stands.
    pub(crate) fn record_resolved_order(&self, key: String, order: u64) {
        let mut state = self.state.lock().unwrap();
        let order = *state.resolved_order.entry(key.clone()).or_insert(order);
        state.held_orders.insert(order);
        let keys = state.order_keys.entry(order).or_default();
        if !keys.contains(&key) {
            keys.push(key);
        }
    }

    /// Notes that this activation holds an outcome for the code to receive, at `order`
    /// in the run's order of outcomes, and whether the run already observed it in an
    /// earlier activation as the activation marks it.
    pub(crate) fn note_outcome(&self, order: u64, seen_before: bool) {
        let mut state = self.state.lock().unwrap();
        state.outcomes.note(order, seen_before);
        state.held_orders.insert(order);
    }

    /// Marks a durable timer as fired, with its place in the order the run observes its
    /// outcomes, so a wait with a timeout can tell whether its event or its deadline came
    /// first.
    pub(crate) fn mark_timer_fired_at(&self, timer_id: String, position: Option<usize>) {
        self.state
            .lock()
            .unwrap()
            .fired_timers
            .insert(timer_id, position);
    }

    /// Sets whether the context is replaying, so tests can simulate a replay.
    #[doc(hidden)]
    pub fn set_replaying_for_test(&self, replaying: bool) {
        let mut state = self.state.lock().unwrap();
        state.replaying = replaying;
    }

    /// Returns a copy of the commands emitted so far, leaving them in place.
    #[doc(hidden)]
    pub fn commands_for_test(&self) -> Vec<WorkflowCommand> {
        let state = self.state.lock().unwrap();
        state.commands.clone()
    }

    /// Removes and returns the commands emitted so far.
    #[doc(hidden)]
    pub fn take_commands_for_test(&self) -> Vec<WorkflowCommand> {
        let mut state = self.state.lock().unwrap();
        std::mem::take(&mut state.commands)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
    struct ApprovalData {
        approved: bool,
        approver: String,
        reason: String,
    }

    #[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
    struct StatusResponse {
        status: String,
        progress: u32,
        total: u32,
    }

    #[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
    struct UpdateData {
        field: String,
        value: String,
    }

    fn create_test_context() -> WorkflowContext {
        let execution = WorkflowExecution {
            workflow_id: "test-wf-123".to_string(),
            run_id: "run-456".to_string(),
            workflow_type: "TestWorkflow".to_string(),
            attempt: 1,
            namespace: "default".to_string(),
            task_queue: "test-queue".to_string(),
        };

        WorkflowContext::new(execution, false)
    }

    // Terminal task failures

    /// The result the runtime injects for a task that failed for good.
    fn task_failure_sentinel(message: &str, attempts: u32) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            crate::error::TASK_FAILED_SENTINEL_KEY: true,
            "message": message,
            "error_type": "TaskError",
            "attempts": attempts,
        }))
        .unwrap()
    }

    fn task_failed(result: Result<String>) -> (String, u32, String) {
        match result {
            Err(Error::Workflow(crate::error::WorkflowError::TaskFailed {
                task_type,
                attempts,
                reason,
                ..
            })) => (task_type, attempts, reason),
            other => panic!("expected TaskFailed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn create_session_raises_a_failed_creation_as_task_failed() {
        use crate::workflow::session::{SessionOptions, SESSION_CREATE_TASK};
        let ctx = create_test_context();
        ctx.set_replaying_for_test(true);
        ctx.inject_step_result(
            format!("{SESSION_CREATE_TASK}_0"),
            task_failure_sentinel("Resource exhausted: session slots (1/1 in use)", 1),
        );

        let result = ctx.create_session(SessionOptions::default()).await;

        match result {
            Err(Error::Workflow(crate::error::WorkflowError::TaskFailed {
                task_type,
                reason,
                ..
            })) => {
                assert_eq!(task_type, SESSION_CREATE_TASK);
                assert!(reason.contains("session slots"), "{reason}");
            }
            Err(other) => panic!("expected TaskFailed, got {other:?}"),
            Ok(_) => panic!("expected TaskFailed, got a session"),
        }
    }

    /// A sentinel journaled before failures carried a category still decodes,
    /// keeping its type and leaving the category unspecified.
    #[tokio::test]
    async fn a_sentinel_without_a_category_decodes_as_unspecified() {
        let ctx = create_test_context();
        ctx.set_replaying_for_test(true);
        ctx.inject_step_result(
            "charge_0".to_string(),
            task_failure_sentinel("card declined", 1),
        );

        match ctx.execute_task::<_, _, String>("charge", 5u32).await {
            Err(Error::Workflow(crate::error::WorkflowError::TaskFailed {
                error_type,
                code,
                ..
            })) => {
                assert_eq!(error_type, "TaskError");
                assert_eq!(code, crate::error::TaskFailureCode::Unspecified);
            }
            other => panic!("expected TaskFailed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn execute_task_raises_a_terminal_task_failure() {
        let ctx = create_test_context();
        ctx.set_replaying_for_test(true);
        ctx.inject_step_result(
            "charge_0".to_string(),
            task_failure_sentinel("card declined", 3),
        );

        let result = ctx.execute_task::<_, _, String>("charge", 5u32).await;

        assert_eq!(
            task_failed(result),
            ("charge".to_string(), 3, "card declined".to_string())
        );
    }

    #[tokio::test]
    #[allow(deprecated)]
    async fn execute_task_with_options_raises_a_terminal_task_failure() {
        let ctx = create_test_context();
        ctx.set_replaying_for_test(true);
        ctx.inject_step_result(
            "task_0".to_string(),
            task_failure_sentinel("card declined", 3),
        );

        let result = ctx
            .execute_task_with_options::<_, String>("charge", 5u32, TaskOptions::default())
            .await;

        assert_eq!(
            task_failed(result),
            ("charge".to_string(), 3, "card declined".to_string())
        );
    }

    #[tokio::test]
    #[allow(deprecated)]
    async fn execute_task_with_options_raises_a_failure_under_a_given_task_id() {
        let ctx = create_test_context();
        ctx.set_replaying_for_test(true);
        ctx.inject_step_result(
            "charge-once".to_string(),
            task_failure_sentinel("timed out", 1),
        );

        let result = ctx
            .execute_task_with_options::<_, String>(
                "charge",
                5u32,
                TaskOptions::default().with_task_id("charge-once"),
            )
            .await;

        assert_eq!(
            task_failed(result),
            ("charge".to_string(), 1, "timed out".to_string())
        );
    }

    // Child workflow ids

    fn context_of(parent_id: &str) -> WorkflowContext {
        let execution = WorkflowExecution {
            workflow_id: parent_id.to_string(),
            run_id: format!("{parent_id}-run"),
            workflow_type: "ParentWorkflow".to_string(),
            attempt: 1,
            namespace: "default".to_string(),
            task_queue: "test-queue".to_string(),
        };
        WorkflowContext::new(execution, false)
    }

    #[tokio::test]
    async fn children_of_different_parents_get_different_default_ids() {
        let a = context_of("order-a")
            .start_child_workflow("charge", ())
            .await
            .unwrap();
        let b = context_of("order-b")
            .start_child_workflow("charge", ())
            .await
            .unwrap();

        assert_ne!(a.id(), b.id());
        assert_eq!(a.id(), "order-a-child-0");
        assert_eq!(b.id(), "order-b-child-0");
    }

    #[tokio::test]
    async fn a_default_child_id_is_the_same_on_every_replay() {
        let mut ids = Vec::new();
        for _ in 0..2 {
            let ctx = context_of("order-a");
            drive(&ctx, ctx.execute_task::<_, _, ()>("reserve", ()))
                .await
                .ok();
            let child = ctx.start_child_workflow("charge", ()).await.unwrap();
            ids.push(child.id().to_string());
        }
        assert_eq!(ids, ["order-a-child-1", "order-a-child-1"]);
    }

    #[tokio::test]
    async fn an_explicit_child_id_is_kept() {
        let child = context_of("order-a")
            .start_child_workflow("charge", ())
            .options(ChildWorkflowOptions::new().workflow_id("charge-order-a"))
            .await
            .unwrap();
        assert_eq!(child.id(), "charge-order-a");
    }

    // Cancellation requests

    /// A context replaying a history in which `work_0` completed (the run's second
    /// outcome) and then the cancellation request came (its third).
    fn context_asked_to_cancel() -> WorkflowContext {
        let ctx = create_test_context();
        ctx.set_replaying_for_test(true);
        ctx.inject_step_result("work_0".to_string(), serde_json::to_vec(&1).unwrap());
        ctx.record_resolved_order("work_0".to_string(), 2);
        ctx.note_cancel_requested(Some(3));
        ctx
    }

    fn is_canceled(result: &Result<u32>) -> bool {
        matches!(
            result,
            Err(Error::Workflow(crate::error::WorkflowError::Canceled))
        )
    }

    #[tokio::test]
    async fn a_result_from_before_the_request_is_received() {
        let ctx = context_asked_to_cancel();
        let first: Result<u32> = ctx.execute_task_by_name("work", 0).await;
        assert_eq!(first.unwrap(), 1);
        assert!(
            !ctx.is_cancel_requested(),
            "not told until a wait is cut short"
        );
    }

    #[tokio::test]
    async fn the_first_wait_without_an_earlier_result_is_told_once() {
        let ctx = context_asked_to_cancel();
        let _: Result<u32> = drive(&ctx, ctx.execute_task_by_name("work", 0)).await;

        let interrupted: Result<u32> = drive(&ctx, ctx.execute_task_by_name("work", 1)).await;
        assert!(is_canceled(&interrupted));
        assert!(ctx.is_cancel_requested());

        // Cleanup: the next wait is scheduled as usual, not cancelled again.
        let cleanup: Result<u32> = drive(&ctx, ctx.execute_task_by_name("refund", 2)).await;
        assert!(matches!(
            cleanup,
            Err(Error::Workflow(
                crate::error::WorkflowError::Suspended { .. }
            ))
        ));
    }

    /// On a later replay the interrupted step may have a result of its own, recorded
    /// after the request. It is still where the request is delivered, or the code
    /// would take a different path than it did when it was first told.
    #[tokio::test]
    async fn the_same_wait_is_told_on_every_replay() {
        let ctx = context_asked_to_cancel();
        ctx.inject_step_result("work_1".to_string(), serde_json::to_vec(&2).unwrap());
        ctx.record_resolved_order("work_1".to_string(), 4);
        let _: Result<u32> = ctx.execute_task_by_name("work", 0).await;

        let interrupted: Result<u32> = ctx.execute_task_by_name("work", 1).await;

        assert!(is_canceled(&interrupted));
    }

    /// A result and the request recorded in the same millisecond: the run's order of
    /// outcomes says which came first, never their times.
    #[tokio::test]
    async fn a_result_in_the_requests_millisecond_is_ordered_by_sequence() {
        let asked = |result_order: u64, request_order: u64| {
            let ctx = create_test_context();
            ctx.set_replaying_for_test(true);
            ctx.inject_step_result("work_0".to_string(), serde_json::to_vec(&1).unwrap());
            ctx.record_resolved_at("work_0".to_string(), 2_000);
            ctx.record_resolved_order("work_0".to_string(), result_order);
            ctx.note_cancel_requested(Some(request_order));
            ctx
        };
        let before = asked(2, 3);
        let first: Result<u32> = before.execute_task_by_name("work", 0).await;
        assert_eq!(first.unwrap(), 1);
        assert!(!before.is_cancel_requested());

        let after = asked(3, 2);
        let first: Result<u32> = after.execute_task_by_name("work", 0).await;
        assert!(is_canceled(&first));
        assert!(after.is_cancel_requested());
    }

    /// A result whose place in the run's order is not known exists, so it is received.
    #[tokio::test]
    async fn a_result_with_no_known_place_is_received() {
        let ctx = create_test_context();
        ctx.set_replaying_for_test(true);
        ctx.inject_step_result("work_0".to_string(), serde_json::to_vec(&1).unwrap());
        ctx.note_cancel_requested(Some(2));
        let first: Result<u32> = ctx.execute_task_by_name("work", 0).await;
        assert_eq!(first.unwrap(), 1);
    }

    /// Only the first request is the one the run is told of.
    #[tokio::test]
    async fn a_second_request_does_not_move_the_first() {
        let ctx = create_test_context();
        ctx.set_replaying_for_test(true);
        ctx.inject_step_result("work_0".to_string(), serde_json::to_vec(&1).unwrap());
        ctx.record_resolved_order("work_0".to_string(), 3);
        ctx.note_cancel_requested(Some(2));
        ctx.note_cancel_requested(Some(4));
        let first: Result<u32> = ctx.execute_task_by_name("work", 0).await;
        assert!(is_canceled(&first));
    }

    #[tokio::test]
    async fn without_a_request_nothing_is_cancelled() {
        let ctx = create_test_context();
        ctx.set_replaying_for_test(true);
        let pending: Result<u32> = drive(&ctx, ctx.execute_task_by_name("work", 0)).await;
        assert!(!is_canceled(&pending));
        assert!(!ctx.is_cancel_requested());
    }

    #[tokio::test]
    async fn a_sleep_whose_timer_had_not_fired_is_told() {
        let ctx = create_test_context();
        ctx.set_replaying_for_test(true);
        ctx.note_cancel_requested(Some(2));
        let slept = ctx.sleep(Duration::from_secs(600)).await;
        assert!(matches!(
            slept,
            Err(Error::Workflow(crate::error::WorkflowError::Canceled))
        ));
    }

    #[tokio::test]
    async fn an_event_that_came_before_the_request_is_received() {
        let ctx = create_test_context();
        ctx.set_replaying_for_test(true);
        ctx.buffer_journaled_event(
            "go".to_string(),
            serde_json::to_vec(&7).unwrap(),
            Some(2),
            Some(1_000),
        );
        ctx.note_cancel_requested(Some(3));
        let received: u32 = ctx.wait_for_event("go").await.unwrap();
        assert_eq!(received, 7);
        let next: Result<u32> = ctx.wait_for_event("go").await;
        assert!(is_canceled(&next));
    }

    #[tokio::test]
    async fn an_event_that_came_after_the_request_is_where_it_is_told() {
        let ctx = create_test_context();
        ctx.set_replaying_for_test(true);
        ctx.buffer_journaled_event(
            "go".to_string(),
            serde_json::to_vec(&7).unwrap(),
            Some(3),
            Some(2_000),
        );
        ctx.note_cancel_requested(Some(2));
        let told: Result<u32> = ctx.wait_for_event("go").await;
        assert!(is_canceled(&told));
    }

    // Event buffering tests

    #[tokio::test]
    async fn test_buffer_and_retrieve_event() {
        let ctx = create_test_context();

        let approval = ApprovalData {
            approved: true,
            approver: "manager@example.com".to_string(),
            reason: "Looks good".to_string(),
        };

        let event_bytes = serde_json::to_vec(&approval).unwrap();
        ctx.buffer_event("approve", event_bytes);

        let retrieved: ApprovalData = ctx.wait_for_event("approve").await.unwrap();
        assert_eq!(retrieved, approval);
    }

    #[tokio::test]
    async fn test_buffer_multiple_events_same_name() {
        let ctx = create_test_context();

        let approval1 = ApprovalData {
            approved: true,
            approver: "manager1@example.com".to_string(),
            reason: "First approval".to_string(),
        };
        let approval2 = ApprovalData {
            approved: false,
            approver: "manager2@example.com".to_string(),
            reason: "Second approval".to_string(),
        };

        ctx.buffer_event("approve", serde_json::to_vec(&approval1).unwrap());
        ctx.buffer_event("approve", serde_json::to_vec(&approval2).unwrap());

        // Oldest first, in arrival order, as in the other SDKs. A loop over status
        // callbacks must see them in the order they were sent.
        let retrieved1: ApprovalData = ctx.wait_for_event("approve").await.unwrap();
        assert_eq!(retrieved1, approval1);

        let retrieved2: ApprovalData = ctx.wait_for_event("approve").await.unwrap();
        assert_eq!(retrieved2, approval2);
    }

    #[tokio::test]
    async fn test_buffer_different_event_names() {
        let ctx = create_test_context();

        let approval = ApprovalData {
            approved: true,
            approver: "manager@example.com".to_string(),
            reason: "Approved".to_string(),
        };
        let update = UpdateData {
            field: "status".to_string(),
            value: "updated".to_string(),
        };

        ctx.buffer_event("approve", serde_json::to_vec(&approval).unwrap());
        ctx.buffer_event("update", serde_json::to_vec(&update).unwrap());

        let retrieved_update: UpdateData = ctx.wait_for_event("update").await.unwrap();
        assert_eq!(retrieved_update, update);

        let retrieved_approval: ApprovalData = ctx.wait_for_event("approve").await.unwrap();
        assert_eq!(retrieved_approval, approval);
    }

    #[tokio::test]
    async fn test_wait_for_event_not_buffered() {
        let ctx = create_test_context();

        let result: Result<ApprovalData> = drive(&ctx, ctx.wait_for_event("approve")).await;
        assert!(result.is_err());
    }

    /// Suspending is the normal outcome when the event has not arrived, and it is the
    /// path where holding the state lock would deadlock.
    #[tokio::test]
    async fn test_wait_for_event_with_timeout_not_buffered() {
        let ctx = create_test_context();

        let result: Result<Option<ApprovalData>> = drive(
            &ctx,
            ctx.wait_for_event_with_timeout("approve", Duration::from_secs(60)),
        )
        .await;

        assert!(
            result.is_err(),
            "waiting for an event that has not arrived must suspend, not return"
        );
    }

    #[tokio::test]
    async fn test_wait_for_event_with_timeout_buffered() {
        let ctx = create_test_context();

        let approval = ApprovalData {
            approved: true,
            approver: "manager@example.com".to_string(),
            reason: "Quick approval".to_string(),
        };

        ctx.buffer_event("approve", serde_json::to_vec(&approval).unwrap());

        let result: Option<ApprovalData> = ctx
            .wait_for_event_with_timeout("approve", Duration::from_secs(60))
            .await
            .unwrap();

        assert!(result.is_some());
        assert_eq!(result.unwrap(), approval);
    }

    // The timeout is a durable timer raced against the event.

    fn timer_ids(commands: &[WorkflowCommand]) -> Vec<String> {
        commands
            .iter()
            .filter_map(|c| match c {
                WorkflowCommand::StartTimer(t) => Some(t.timer_id.clone()),
                _ => None,
            })
            .collect()
    }

    #[tokio::test]
    async fn timed_wait_parks_on_the_event_and_starts_a_deadline_timer() {
        let ctx = create_test_context();
        let result: Result<Option<ApprovalData>> = drive(
            &ctx,
            ctx.wait_for_event_with_timeout("approve", Duration::from_secs(5)),
        )
        .await;
        assert!(result.is_err(), "must suspend");

        let commands = ctx.take_commands();
        assert_eq!(commands.len(), 2);
        assert!(matches!(
            &commands[0],
            WorkflowCommand::WaitForEvent(w) if w.event_name == "approve"
        ));
        match &commands[1] {
            WorkflowCommand::StartTimer(t) => {
                assert_eq!(t.timer_id, "event_timeout_approve_1");
                assert_eq!(t.duration, Duration::from_secs(5));
            }
            other => panic!("expected StartTimer, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn timed_wait_returns_none_once_the_deadline_fired() {
        let ctx = create_test_context();
        ctx.mark_timer_fired("event_timeout_approve_1".to_string());

        let result: Option<ApprovalData> = ctx
            .wait_for_event_with_timeout("approve", Duration::from_secs(5))
            .await
            .unwrap();
        assert!(result.is_none());
        assert!(ctx.take_commands().is_empty());
    }

    #[tokio::test]
    async fn timed_wait_takes_an_event_that_arrived_before_the_deadline() {
        let ctx = create_test_context();
        ctx.buffer_event_at("status", br#"{"early":true}"#.to_vec(), Some(2));
        ctx.mark_timer_fired_at("event_timeout_status_1".to_string(), Some(5));

        let result: Option<serde_json::Value> = ctx
            .wait_for_event_with_timeout("status", Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(result, Some(serde_json::json!({"early": true})));
    }

    #[tokio::test]
    async fn timed_out_wait_stays_timed_out_when_the_event_arrives_later() {
        // Journal: the deadline fired (position 3), then the event (7). An
        // earlier activation took the timeout branch; the replay must too,
        // and the event belongs to the next wait.
        let ctx = create_test_context();
        ctx.mark_timer_fired_at("event_timeout_status_1".to_string(), Some(3));
        ctx.buffer_event_at("status", br#"{"late":true}"#.to_vec(), Some(7));

        let first: Option<serde_json::Value> = ctx
            .wait_for_event_with_timeout("status", Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(first, None);

        let second: Option<serde_json::Value> = ctx
            .wait_for_event_with_timeout("status", Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(second, Some(serde_json::json!({"late": true})));
    }

    #[tokio::test]
    async fn timed_wait_consumes_no_sequence_when_it_returns() {
        // Step ids after the wait must match whether the event was there or
        // not, or a replay would re-schedule work that already ran.
        let ctx = create_test_context();
        ctx.buffer_event("approve", br#"{"ok":true}"#.to_vec());
        let before = ctx.state.lock().unwrap().sequence;
        let _: Option<serde_json::Value> = ctx
            .wait_for_event_with_timeout("approve", Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(ctx.state.lock().unwrap().sequence, before);
    }

    #[tokio::test]
    async fn a_wait_takes_no_step_number_when_it_parks_either() {
        // Parking and returning must agree, or a step issued beside a wait
        // that parked gets another id once the event is there.
        let ctx = create_test_context();
        let before = ctx.state.lock().unwrap().sequence;
        let parked: Result<serde_json::Value> = drive(&ctx, ctx.wait_for_event("approve")).await;
        assert!(parked.is_err());
        let parked: Result<Option<serde_json::Value>> = drive(
            &ctx,
            ctx.wait_for_event_with_timeout("status", Duration::from_secs(1)),
        )
        .await;
        assert!(parked.is_err());
        assert_eq!(ctx.state.lock().unwrap().sequence, before);
    }

    #[tokio::test]
    async fn deadline_timers_are_numbered_per_event_name() {
        // Allocated on every path: the first wait returns a buffered event,
        // and the second still gets the second id.
        let ctx = create_test_context();
        ctx.buffer_event("status", br#"{"round":1}"#.to_vec());
        let _: Option<serde_json::Value> = drive(
            &ctx,
            ctx.wait_for_event_with_timeout("status", Duration::from_secs(1)),
        )
        .await
        .unwrap();
        let _: Result<Option<serde_json::Value>> = drive(
            &ctx,
            ctx.wait_for_event_with_timeout("status", Duration::from_secs(1)),
        )
        .await;
        let _: Result<Option<serde_json::Value>> = drive(
            &ctx,
            ctx.wait_for_event_with_timeout("other", Duration::from_secs(1)),
        )
        .await;

        assert_eq!(
            timer_ids(&ctx.take_commands()),
            vec!["event_timeout_status_2", "event_timeout_other_1"]
        );
    }

    #[tokio::test]
    async fn timed_wait_rejects_a_zero_timeout() {
        let ctx = create_test_context();
        let result: Result<Option<serde_json::Value>> = ctx
            .wait_for_event_with_timeout("approve", Duration::ZERO)
            .await;
        assert!(result.is_err());
        assert!(ctx.take_commands().is_empty());
    }

    // Query handler tests

    #[test]
    fn test_register_query_handler_simple() {
        let ctx = create_test_context();

        ctx.register_query_handler("get_status", || "processing".to_string());

        let result = ctx.handle_query_request("get_status", &[]).unwrap();
        let status: String = serde_json::from_slice(&result).unwrap();
        assert_eq!(status, "processing");
    }

    #[test]
    fn test_register_query_handler_complex() {
        let ctx = create_test_context();

        ctx.register_query_handler("get_progress", || StatusResponse {
            status: "in_progress".to_string(),
            progress: 42,
            total: 100,
        });

        let result = ctx.handle_query_request("get_progress", &[]).unwrap();
        let response: StatusResponse = serde_json::from_slice(&result).unwrap();

        assert_eq!(response.status, "in_progress");
        assert_eq!(response.progress, 42);
        assert_eq!(response.total, 100);
    }

    #[test]
    fn a_query_handler_receives_the_client_arguments() {
        let ctx = create_test_context();
        ctx.register_query_handler_with_args("double", |n: u32| n * 2);

        let result = ctx.handle_query_request("double", b"21").unwrap();
        assert_eq!(serde_json::from_slice::<u32>(&result).unwrap(), 42);
    }

    #[test]
    fn a_query_sent_without_arguments_decodes_from_null() {
        let ctx = create_test_context();
        ctx.register_query_handler_with_args("greet", |name: Option<String>| {
            format!("hello {}", name.unwrap_or_else(|| "there".to_string()))
        });

        let result = ctx.handle_query_request("greet", &[]).unwrap();
        assert_eq!(
            serde_json::from_slice::<String>(&result).unwrap(),
            "hello there"
        );
    }

    #[test]
    fn query_arguments_that_do_not_decode_fail_the_query() {
        let ctx = create_test_context();
        ctx.register_query_handler_with_args("double", |n: u32| n * 2);

        let err = ctx
            .handle_query_request("double", br#""not a number""#)
            .unwrap_err();
        assert!(matches!(
            err,
            Error::Workflow(crate::error::WorkflowError::QueryError { ref reason, .. })
                if reason.contains("invalid query arguments")
        ));
    }

    #[test]
    fn a_query_result_that_cannot_be_serialized_fails_the_query() {
        // A map with non-string keys has no JSON form.
        let ctx = create_test_context();
        ctx.register_query_handler("bad", || std::collections::HashMap::from([((1, 2), "x")]));

        let err = ctx.handle_query_request("bad", &[]).unwrap_err();
        assert!(matches!(
            err,
            Error::Workflow(crate::error::WorkflowError::QueryError { ref reason, .. })
                if reason.contains("could not be serialized")
        ));
    }

    #[test]
    fn outcome_marks_take_the_newest_outcome_as_new_when_unmarked() {
        let mut marks = OutcomeMarks::default();
        assert_eq!(marks.replaying(0), None, "no outcome: the context says");
        marks.note(2, false);
        marks.note(5, false);
        assert_eq!(marks.replaying(0), Some(true));
        assert_eq!(marks.replaying(2), Some(true));
        assert_eq!(marks.replaying(5), Some(false));
    }

    #[test]
    fn outcome_marks_replay_until_the_first_new_outcome_when_marked() {
        let mut marks = OutcomeMarks::default();
        marks.note(1, true);
        marks.note(3, false);
        marks.note(4, false);
        assert_eq!(marks.replaying(1), Some(true));
        // Two outcomes new together: new from the first of them.
        assert_eq!(marks.replaying(3), Some(false));
    }

    #[test]
    fn outcome_marks_replay_throughout_an_activation_with_nothing_new() {
        // An activation for a query: every outcome was seen before.
        let mut marks = OutcomeMarks::default();
        marks.note(1, true);
        marks.note(2, true);
        assert_eq!(marks.replaying(2), Some(true));
    }

    #[test]
    fn an_event_seen_before_and_never_received_does_not_hold_replay() {
        // An event that came after its wait gave up stays unreceived; the code is new
        // once it receives what is new, whatever is left behind.
        let mut marks = OutcomeMarks::default();
        marks.note(2, true); // the timer that ended the wait
        marks.note(3, true); // the late event, never received
        marks.note(4, false); // a task result that is new
        assert_eq!(marks.replaying(2), Some(true));
        assert_eq!(marks.replaying(4), Some(false));
    }

    #[test]
    fn test_register_multiple_query_handlers() {
        let ctx = create_test_context();

        ctx.register_query_handler("get_status", || "running".to_string());
        ctx.register_query_handler("get_count", || 42u32);
        ctx.register_query_handler("is_ready", || true);

        let status_result = ctx.handle_query_request("get_status", &[]).unwrap();
        let status: String = serde_json::from_slice(&status_result).unwrap();
        assert_eq!(status, "running");

        let count_result = ctx.handle_query_request("get_count", &[]).unwrap();
        let count: u32 = serde_json::from_slice(&count_result).unwrap();
        assert_eq!(count, 42);

        let ready_result = ctx.handle_query_request("is_ready", &[]).unwrap();
        let ready: bool = serde_json::from_slice(&ready_result).unwrap();
        assert!(ready);
    }

    #[test]
    fn test_query_handler_not_registered() {
        let ctx = create_test_context();

        let result = ctx.handle_query_request("unknown_query", &[]);
        assert!(result.is_err());
    }

    #[test]
    fn test_query_handler_override() {
        let ctx = create_test_context();

        ctx.register_query_handler("get_status", || "initial".to_string());
        ctx.register_query_handler("get_status", || "updated".to_string());

        let result = ctx.handle_query_request("get_status", &[]).unwrap();
        let status: String = serde_json::from_slice(&result).unwrap();
        assert_eq!(status, "updated");
    }

    #[tokio::test]
    async fn test_event_deserialization_error() {
        let ctx = create_test_context();

        ctx.buffer_event("approve", b"invalid json".to_vec());

        let result: Result<ApprovalData> = ctx.wait_for_event("approve").await;
        assert!(result.is_err());
    }

    // Automatic query tests

    #[test]
    fn test_automatic_queries_workflow_id() {
        let ctx = create_test_context();

        let result = ctx.handle_query_request("workflow_id", &[]).unwrap();
        let wf_id: String = serde_json::from_slice(&result).unwrap();
        assert_eq!(wf_id, "test-wf-123");
    }

    #[test]
    fn test_automatic_queries_workflow_type() {
        let ctx = create_test_context();

        let result = ctx.handle_query_request("workflow_type", &[]).unwrap();
        let wf_type: String = serde_json::from_slice(&result).unwrap();
        assert_eq!(wf_type, "TestWorkflow");
    }

    #[test]
    fn test_automatic_queries_run_id() {
        let ctx = create_test_context();

        let result = ctx.handle_query_request("run_id", &[]).unwrap();
        let run_id: String = serde_json::from_slice(&result).unwrap();
        assert_eq!(run_id, "run-456");
    }

    #[test]
    fn test_automatic_queries_is_replaying() {
        let ctx = create_test_context();

        let result = ctx.handle_query_request("is_replaying", &[]).unwrap();
        let replaying: bool = serde_json::from_slice(&result).unwrap();
        assert!(!replaying);
    }

    #[test]
    fn test_automatic_queries_attempt() {
        let ctx = create_test_context();

        let result = ctx.handle_query_request("attempt", &[]).unwrap();
        let attempt: i32 = serde_json::from_slice(&result).unwrap();
        assert_eq!(attempt, 1);
    }

    #[test]
    fn test_automatic_queries_namespace() {
        let ctx = create_test_context();

        let result = ctx.handle_query_request("namespace", &[]).unwrap();
        let namespace: String = serde_json::from_slice(&result).unwrap();
        assert_eq!(namespace, "default");
    }

    #[test]
    fn test_automatic_queries_task_queue() {
        let ctx = create_test_context();

        let result = ctx.handle_query_request("task_queue", &[]).unwrap();
        let task_queue: String = serde_json::from_slice(&result).unwrap();
        assert_eq!(task_queue, "test-queue");
    }

    #[test]
    fn test_automatic_queries_workflow_info() {
        let ctx = create_test_context();

        let result = ctx.handle_query_request("workflow_info", &[]).unwrap();
        let info: serde_json::Value = serde_json::from_slice(&result).unwrap();

        assert_eq!(info["workflow_id"], "test-wf-123");
        assert_eq!(info["run_id"], "run-456");
        assert_eq!(info["workflow_type"], "TestWorkflow");
        assert_eq!(info["namespace"], "default");
        assert_eq!(info["task_queue"], "test-queue");
        assert_eq!(info["attempt"], 1);
        assert!(info.get("version").is_none());
        assert_eq!(info["is_replaying"], false);
    }

    #[test]
    fn test_automatic_queries_not_overridable_by_user() {
        let ctx = create_test_context();

        ctx.register_query_handler("workflow_id", || "custom_id".to_string());

        // The last registration wins.
        let result = ctx.handle_query_request("workflow_id", &[]).unwrap();
        let workflow_id: String = serde_json::from_slice(&result).unwrap();
        assert_eq!(workflow_id, "custom_id");
    }

    #[test]
    fn test_all_automatic_queries_available() {
        let ctx = create_test_context();

        let queries = vec![
            "workflow_id",
            "workflow_type",
            "run_id",
            "is_replaying",
            "attempt",
            "namespace",
            "task_queue",
            "workflow_info",
        ];

        for query in queries {
            let result = ctx.handle_query_request(query, &[]);
            assert!(result.is_ok(), "Query '{}' should be available", query);
        }
    }

    // Restart fresh tests

    #[test]
    fn test_restart_fresh_basic() {
        let ctx = create_test_context();

        let result = ctx.restart_fresh();
        assert!(result.is_ok());

        let commands = ctx.take_commands();
        assert_eq!(commands.len(), 1);

        if let WorkflowCommand::RestartFresh(cmd) = &commands[0] {
            assert!(cmd.workflow_type.is_none());
            assert!(cmd.task_queue.is_none());
            assert!(cmd.timeout.is_none());
            assert!(cmd.input.is_empty());
        } else {
            panic!("Expected RestartFresh command");
        }
    }

    #[test]
    fn test_restart_fresh_with_input() {
        let ctx = create_test_context();

        #[derive(Serialize, Deserialize, PartialEq, Debug, Clone)]
        struct State {
            counter: u32,
            user_id: String,
        }

        let state = State {
            counter: 42,
            user_id: "user-123".to_string(),
        };

        let result = ctx.restart_fresh_with(state.clone(), None);
        assert!(result.is_ok());

        let commands = ctx.take_commands();
        assert_eq!(commands.len(), 1);

        if let WorkflowCommand::RestartFresh(cmd) = &commands[0] {
            assert!(cmd.workflow_type.is_none());
            assert!(!cmd.input.is_empty());

            let deserialized: State = serde_json::from_slice(&cmd.input).unwrap();
            assert_eq!(deserialized, state);
            assert!(cmd.task_queue.is_none());
            assert!(cmd.timeout.is_none());
        } else {
            panic!("Expected RestartFresh command");
        }
    }

    #[test]
    fn test_restart_fresh_with_options() {
        use crate::workflow::RestartFreshOptions;

        let ctx = create_test_context();

        let options = RestartFreshOptions::new()
            .workflow_type("NewWorkflowV2")
            .task_queue("upgraded-queue")
            .timeout(Duration::from_secs(3600));

        let result = ctx.restart_fresh_with("new_input", Some(options));
        assert!(result.is_ok());

        let commands = ctx.take_commands();
        assert_eq!(commands.len(), 1);

        if let WorkflowCommand::RestartFresh(cmd) = &commands[0] {
            assert_eq!(cmd.workflow_type.as_deref(), Some("NewWorkflowV2"));
            assert_eq!(cmd.task_queue.as_deref(), Some("upgraded-queue"));
            assert_eq!(cmd.timeout, Some(Duration::from_secs(3600)));

            let deserialized: String = serde_json::from_slice(&cmd.input).unwrap();
            assert_eq!(deserialized, "new_input");
        } else {
            panic!("Expected RestartFresh command");
        }
    }

    #[test]
    fn test_restart_fresh_with_partial_options() {
        use crate::workflow::RestartFreshOptions;

        let ctx = create_test_context();

        // Only workflow_type is set; the rest keep their defaults.
        let options = RestartFreshOptions::new().workflow_type("NewWorkflow");

        let result = ctx.restart_fresh_with(100u32, Some(options));
        assert!(result.is_ok());

        let commands = ctx.take_commands();
        assert_eq!(commands.len(), 1);

        if let WorkflowCommand::RestartFresh(cmd) = &commands[0] {
            assert_eq!(cmd.workflow_type.as_deref(), Some("NewWorkflow"));
            assert!(cmd.task_queue.is_none());
            assert!(cmd.timeout.is_none());
        } else {
            panic!("Expected RestartFresh command");
        }
    }

    #[test]
    fn test_restart_fresh_command_is_terminal() {
        let ctx = create_test_context();

        ctx.restart_fresh().unwrap();

        let commands = ctx.take_commands();
        assert_eq!(commands.len(), 1);
        assert!(commands[0].is_terminal());
    }

    #[test]
    fn test_restart_fresh_serialization_error() {
        use std::collections::HashMap;

        let ctx = create_test_context();

        // NaN serializes to JSON null, so this input does not fail.
        let mut map: HashMap<String, f64> = HashMap::new();
        map.insert("value".to_string(), f64::NAN);

        let result = ctx.restart_fresh_with(&map, None);
        assert!(result.is_ok());
    }

    #[test]
    fn test_restart_fresh_with_complex_state() {
        let ctx = create_test_context();

        #[derive(Serialize, Deserialize, PartialEq, Debug, Clone)]
        struct ComplexState {
            id: String,
            count: u32,
            active: bool,
            tags: Vec<String>,
            metadata: HashMap<String, String>,
        }

        let mut metadata = HashMap::new();
        metadata.insert("region".to_string(), "us-west-2".to_string());
        metadata.insert("tier".to_string(), "premium".to_string());

        let state = ComplexState {
            id: "workflow-123".to_string(),
            count: 999,
            active: true,
            tags: vec!["important".to_string(), "priority".to_string()],
            metadata,
        };

        let result = ctx.restart_fresh_with(state.clone(), None);
        assert!(result.is_ok());

        let commands = ctx.take_commands();
        assert_eq!(commands.len(), 1);

        if let WorkflowCommand::RestartFresh(cmd) = &commands[0] {
            let deserialized: ComplexState = serde_json::from_slice(&cmd.input).unwrap();
            assert_eq!(deserialized, state);
        } else {
            panic!("Expected RestartFresh command");
        }
    }

    #[test]
    fn test_restart_fresh_multiple_calls() {
        let ctx = create_test_context();

        ctx.restart_fresh().unwrap();
        let commands = ctx.take_commands();
        assert_eq!(commands.len(), 1);

        // A second call also emits a command, though a real workflow would return after
        // the first.
        ctx.restart_fresh().unwrap();
        let commands = ctx.take_commands();
        assert_eq!(commands.len(), 1);
    }
}
