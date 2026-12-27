//! A task call a workflow makes: [`WorkflowContext::execute_task`] returns
//! one, its options set by chained methods before it is awaited.

use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use serde::{de::DeserializeOwned, Serialize};

use crate::error::Result;
use crate::workflow::executable::{Executable, TaskExecution};
use crate::workflow::{RetryPolicy, TaskOptions, WorkflowContext};

/// A call of a registered task, from [`WorkflowContext::execute_task`].
///
/// Await it for the task's result. Before that, its methods set this call's
/// options; what they set overrides what the task declared on `#[task]`, and
/// what they leave unset keeps it.
///
/// ```rust
/// # use orcher_sdk::prelude::*;
/// # use std::time::Duration;
/// #[task]
/// async fn ask_model(_ctx: TaskContext, prompt: String) -> Result<String> {
///     Ok(prompt)
/// }
///
/// #[workflow]
/// async fn support(ctx: WorkflowContext, question: String) -> Result<String> {
///     let expected = question.len() as u64 / 4 + 500;
///     ctx.execute_task(ask_model, question)
///         .rate_limit("openai", expected)
///         .timeout(Duration::from_secs(60))
///         .await
/// }
/// ```
///
/// It is a [`Future`], so calls can be joined or raced like any other:
/// nothing is scheduled until it is first polled, so its options are always
/// set before the task is.
#[must_use = "a task call does nothing until it is awaited"]
pub struct TaskCall<'a, I, O> {
    ctx: &'a WorkflowContext,
    task_name: &'static str,
    /// The input and options, until the call is first polled.
    pending: Option<(I, TaskOptions)>,
    /// An option that could not be set, returned when the call is awaited.
    refused: Option<crate::error::Error>,
    /// The queue the task is sent to in place of the run's, for a session.
    queue: Option<String>,
    running: Option<Pin<Box<dyn Future<Output = Result<O>> + Send + 'a>>>,
    _output: PhantomData<fn() -> O>,
}

// The input is moved out, never pinned, and the running future is boxed.
impl<I, O> Unpin for TaskCall<'_, I, O> {}

impl<'a, I, O> TaskCall<'a, I, O>
where
    I: Serialize + Send + Sync + 'static,
    O: DeserializeOwned + Send + Sync + 'static,
{
    pub(crate) fn new(ctx: &'a WorkflowContext, task_name: &'static str, input: I) -> Self {
        Self {
            ctx,
            task_name,
            pending: Some((input, TaskOptions::default())),
            refused: None,
            queue: None,
            running: None,
            _output: PhantomData,
        }
    }

    /// Sends the task to `queue` instead of the run's queue.
    pub(crate) fn on_queue(mut self, queue: String) -> Self {
        self.queue = Some(queue);
        self
    }

    /// Fails the call with `error` when it is awaited, before anything is scheduled.
    pub(crate) fn refuse(mut self, error: crate::error::Error) -> Self {
        self.refused.get_or_insert(error);
        self
    }

    fn with(mut self, set: impl FnOnce(&mut TaskOptions)) -> Self {
        if let Some((_, options)) = self.pending.as_mut() {
            set(options);
        }
        self
    }

    /// Runs the task under a provider rate limit: it starts only when `key`
    /// has `cost` left. See [`RateLimit`](crate::task::RateLimit).
    pub fn rate_limit(self, key: impl Into<String>, cost: u64) -> Self {
        let limit = crate::task::RateLimit::new(key, cost);
        self.with(|options| options.rate_limit = Some(limit))
    }

    /// Sends a header with the task: `value` JSON-encoded under `name`. The
    /// task reads it, and the engine records it with the step. Setting the
    /// same name again replaces the value.
    ///
    /// A value that does not serialize fails the call when it is awaited,
    /// before the task is scheduled.
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// # #[task]
    /// # async fn ask_model(_ctx: TaskContext, prompt: String) -> Result<String> { Ok(prompt) }
    /// #[workflow]
    /// async fn support(ctx: WorkflowContext, question: String) -> Result<String> {
    ///     ctx.execute_task(ask_model, question)
    ///         .header(
    ///             "orcher.llm",
    ///             serde_json::json!({"kind": "llm", "provider": "openai", "model": "gpt-4o"}),
    ///         )
    ///         .await
    /// }
    /// ```
    pub fn header(mut self, name: impl Into<String>, value: impl Serialize) -> Self {
        let name = name.into();
        match serde_json::to_vec(&value) {
            Ok(encoded) => self.with(|options| {
                options.headers.retain(|(set, _)| *set != name);
                options.headers.push((name, encoded));
            }),
            Err(error) => {
                self.refused
                    .get_or_insert(crate::error::Error::Serialization(format!(
                        "header {name:?} is not JSON: {error}"
                    )));
                self
            }
        }
    }

    /// Sets the dispatch priority; higher starts first among waiting tasks.
    pub fn priority(self, priority: u32) -> Self {
        self.with(|options| options.priority = Some(priority))
    }

    /// Sets the maximum time for one run of the task.
    pub fn timeout(self, timeout: Duration) -> Self {
        self.with(|options| options.timeout = Some(timeout))
    }

    /// Sets the maximum time between heartbeats before the run is failed.
    pub fn heartbeat_timeout(self, timeout: Duration) -> Self {
        self.with(|options| options.heartbeat_timeout = Some(timeout))
    }

    /// Sets how long the task may wait in its queue before a worker starts it.
    pub fn queue_timeout(self, timeout: Duration) -> Self {
        self.with(|options| options.queue_timeout = Some(timeout))
    }

    /// Sets how the task is retried on failure.
    pub fn retry_policy(self, retry_policy: RetryPolicy) -> Self {
        self.with(|options| options.retry_policy = Some(retry_policy))
    }

    /// Sets all of this call's options at once, replacing any set before.
    /// Their `task_id` is not used: the kernel names every step from its place
    /// in the code.
    pub fn options(self, options: TaskOptions) -> Self {
        self.with(|current| *current = options)
    }
}

impl<'a, I, O> Future for TaskCall<'a, I, O>
where
    I: Serialize + Send + Sync + 'static,
    O: DeserializeOwned + Send + Sync + 'static,
{
    type Output = Result<O>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if let Some(refused) = this.refused.take() {
            this.pending = None;
            return Poll::Ready(Err(refused));
        }
        if let Some((input, options)) = this.pending.take() {
            let (ctx, task_name) = (this.ctx, this.task_name);
            if let Some(queue) = this.queue.take() {
                // TaskExecution takes this override when it schedules the
                // task, which it does when first polled, just below.
                ctx.state.lock().unwrap().task_queue_override = Some(queue);
            }
            this.running = Some(Box::pin(
                TaskExecution::<I, O>::new(input)
                    .with_options(options)
                    .execute_in_context(ctx, task_name),
            ));
        }
        this.running
            .as_mut()
            .expect("a task call polled after it finished")
            .as_mut()
            .poll(cx)
    }
}
