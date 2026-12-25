//! Child workflow calls a workflow makes: [`WorkflowContext::execute_child_workflow`]
//! and [`WorkflowContext::start_child_workflow`] return them, their options
//! set by chained methods before they are awaited, as task calls are.

use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use serde::de::DeserializeOwned;

use crate::error::Result;
use crate::workflow::WorkflowContext;
use crate::workflow::{ChildWorkflowHandle, ChildWorkflowOptions, OrphanPolicy, RetryPolicy};

type Running<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

/// What both kinds of child call hold until they are first polled.
struct Pending {
    workflow_type: String,
    input: Result<Vec<u8>>,
    options: ChildWorkflowOptions,
}

macro_rules! child_options {
    () => {
        /// The child's workflow id. Without it, one is derived from the
        /// parent's id and where the child is started, the same on every
        /// replay.
        pub fn workflow_id(self, workflow_id: impl Into<String>) -> Self {
            let workflow_id = workflow_id.into();
            self.with(|options| options.workflow_id = Some(workflow_id))
        }

        /// The task queue the child runs on; the parent's when unset.
        pub fn task_queue(self, task_queue: impl Into<String>) -> Self {
            let task_queue = task_queue.into();
            self.with(|options| options.task_queue = Some(task_queue))
        }

        /// The longest the child may run.
        pub fn execution_timeout(self, timeout: Duration) -> Self {
            self.with(|options| options.execution_timeout = Some(timeout))
        }

        /// What happens to the child when the parent closes.
        pub fn orphan_policy(self, policy: OrphanPolicy) -> Self {
            self.with(|options| options.orphan_policy = policy)
        }

        /// How the child is retried when a run of it fails; see
        /// [`ChildWorkflowOptions::retry_policy`].
        pub fn retry_policy(self, policy: RetryPolicy) -> Self {
            self.with(|options| options.retry_policy = Some(policy))
        }

        /// Sets every option at once, replacing those chained before.
        pub fn options(self, options: ChildWorkflowOptions) -> Self {
            self.with(|set| *set = options)
        }

        fn with(mut self, set: impl FnOnce(&mut ChildWorkflowOptions)) -> Self {
            if let Some(pending) = self.pending.as_mut() {
                set(&mut pending.options);
            }
            self
        }
    };
}

/// A child workflow run to its end, from
/// [`WorkflowContext::execute_child_workflow`]. Await it for the child's
/// result.
///
/// ```rust,no_run
/// # use orcher_sdk::prelude::*;
/// # use std::time::Duration;
/// # async fn example(ctx: WorkflowContext) -> Result<()> {
/// let receipt: String = ctx
///     .execute_child_workflow("charge", 42)
///     .task_queue("payments")
///     .execution_timeout(Duration::from_secs(300))
///     .await?;
/// # let _ = receipt;
/// # Ok(())
/// # }
/// ```
///
/// Nothing is started until it is first polled.
#[must_use = "a child workflow call does nothing until it is awaited"]
pub struct ChildWorkflowCall<'a, O> {
    ctx: &'a WorkflowContext,
    pending: Option<Pending>,
    running: Option<Running<'a, O>>,
    _output: PhantomData<fn() -> O>,
}

impl<O> Unpin for ChildWorkflowCall<'_, O> {}

impl<'a, O> ChildWorkflowCall<'a, O>
where
    O: DeserializeOwned + Send + 'static,
{
    pub(crate) fn new(
        ctx: &'a WorkflowContext,
        workflow_type: &str,
        input: Result<Vec<u8>>,
    ) -> Self {
        Self {
            ctx,
            pending: Some(Pending {
                workflow_type: workflow_type.to_string(),
                input,
                options: ChildWorkflowOptions::default(),
            }),
            running: None,
            _output: PhantomData,
        }
    }

    child_options!();
}

impl<'a, O> Future for ChildWorkflowCall<'a, O>
where
    O: DeserializeOwned + Send + 'static,
{
    type Output = Result<O>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if let Some(pending) = this.pending.take() {
            let ctx = this.ctx;
            this.running = Some(Box::pin(async move {
                ctx.run_child_workflow(&pending.workflow_type, pending.input, pending.options)
                    .await
            }));
        }
        this.running
            .as_mut()
            .expect("a child workflow call polled after it finished")
            .as_mut()
            .poll(cx)
    }
}

/// A child workflow started without waiting for it, from
/// [`WorkflowContext::start_child_workflow`]. Await it for the child's
/// handle; its options are chained as on a [`ChildWorkflowCall`].
#[must_use = "a child workflow start does nothing until it is awaited"]
pub struct ChildWorkflowStart<'a> {
    ctx: &'a WorkflowContext,
    pending: Option<Pending>,
    running: Option<Running<'a, ChildWorkflowHandle>>,
}

impl Unpin for ChildWorkflowStart<'_> {}

impl<'a> ChildWorkflowStart<'a> {
    pub(crate) fn new(
        ctx: &'a WorkflowContext,
        workflow_type: &str,
        input: Result<Vec<u8>>,
    ) -> Self {
        Self {
            ctx,
            pending: Some(Pending {
                workflow_type: workflow_type.to_string(),
                input,
                options: ChildWorkflowOptions::default(),
            }),
            running: None,
        }
    }

    child_options!();
}

impl<'a> Future for ChildWorkflowStart<'a> {
    type Output = Result<ChildWorkflowHandle>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if let Some(pending) = this.pending.take() {
            let ctx = this.ctx;
            this.running = Some(Box::pin(async move {
                ctx.begin_child_workflow(&pending.workflow_type, pending.input, pending.options)
                    .await
            }));
        }
        this.running
            .as_mut()
            .expect("a child workflow start polled after it finished")
            .as_mut()
            .poll(cx)
    }
}
