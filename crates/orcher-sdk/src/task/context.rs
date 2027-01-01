//! The context passed to a task while it runs.

use crate::error::{Error, Result};
use crate::log_text::LogText;
use serde::Serialize;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::sync::mpsc;

/// The context a task runs in.
///
/// Through it a task reports progress with heartbeats, learns that it has been
/// canceled, reads metadata about the attempt, and gets a logger.
///
/// ## Heartbeats
///
/// The worker heartbeats every task it runs on its own, at a third of the
/// task's heartbeat timeout, so a long task needs no heartbeat code to stay
/// alive, and one whose worker dies is timed out and retried. A task calls
/// `heartbeat` to report progress: the details are sent with the next
/// heartbeat due. They are not handed to a later attempt; a retried task
/// starts without them, so keep anything it must resume from in its own
/// storage. The heartbeat's answer is also how the engine asks a task to stop; see
/// [`is_cancelled`](Self::is_cancelled).
///
/// ```rust
/// # use orcher_sdk::prelude::*;
/// async fn long_task(ctx: &TaskContext, items: Vec<String>) -> Result<()> {
///     for (i, item) in items.iter().enumerate() {
///         // Process item
///         process_item(item).await?;
///
///         // Report progress every 10 items.
///         if i % 10 == 0 {
///             ctx.heartbeat().await?;
///         }
///     }
///     Ok(())
/// }
/// # async fn process_item(item: &str) -> Result<()> { Ok(()) }
/// ```
pub struct TaskContext {
    workflow_id: String,

    run_id: String,

    task_id: String,

    /// Starts at 1.
    attempt: i32,

    heartbeat_timeout: Option<Duration>,

    /// Channel to a heartbeat consumer, for contexts not run by the task driver.
    heartbeat_tx: Option<mpsc::UnboundedSender<HeartbeatMessage>>,

    /// Canceled when the task should stop.
    cancellation_token: Arc<tokio_util::sync::CancellationToken>,

    /// The worker host running the task, and the task's token: `heartbeat`
    /// reports through it.
    host: Option<(orcher_sdk_core::EncodedHost, Vec<u8>)>,

    /// The provider rate limit the task runs under, as its workflow asked.
    rate_limit: Option<crate::task::RateLimit>,

    /// What the task reports against its rate limit, read back by the worker
    /// once the task ends.
    rate_limit_use: Arc<RateLimitUse>,

    /// What the task used of a model, read back by the worker once the task
    /// ends.
    usage: Arc<std::sync::Mutex<crate::task::TaskUsage>>,
}

/// What a task reported against its rate limit.
#[derive(Debug, Default)]
pub(crate) struct RateLimitUse {
    /// What the attempt actually used; 0 when not recorded.
    used: std::sync::atomic::AtomicU64,
}

impl RateLimitUse {
    /// What the attempt actually used; 0 when not recorded.
    pub(crate) fn used(&self) -> u64 {
        self.used.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// A heartbeat sent through `heartbeat_tx`.
#[derive(Debug, Clone)]
#[allow(dead_code)] // Used internally for heartbeat communication
pub(crate) struct HeartbeatMessage {
    /// The task sending the heartbeat.
    pub task_id: String,

    /// Progress details, serialized as JSON.
    pub details: Option<Vec<u8>>,

    /// When the heartbeat was sent.
    pub timestamp: SystemTime,
}

/// Records a heartbeat with the worker host, as the encoded host messages
/// carry it, and returns the host's answer. The host encodes its answer from
/// the same protocol, so one that does not decode is a bug on one side or the
/// other: logged as an error, and the heartbeat reported as failed.
fn heartbeat_through(
    host: &orcher_sdk_core::EncodedHost,
    token: &[u8],
    details: Option<Vec<u8>>,
) -> Result<orcher_proto::host::v1::HeartbeatAnswer> {
    use orcher_proto::prost::Message;
    let heartbeat = orcher_proto::host::v1::TaskHeartbeat {
        token: token.to_vec(),
        details: details.map(|data| orcher_proto::kernel::v1::Payload {
            data,
            metadata: [("encoding".to_string(), b"json".to_vec())].into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let failed = |message: String| {
        tracing::error!("{}", LogText(&message));
        Error::Task(crate::error::TaskError::HeartbeatFailed(message))
    };
    let answer = host
        .heartbeat(&heartbeat.encode_to_vec())
        .map_err(|e| failed(format!("The worker host refused the heartbeat: {e}")))?;
    orcher_proto::host::v1::HeartbeatAnswer::decode(answer.as_slice()).map_err(|e| {
        failed(format!(
            "The worker host answered the heartbeat with bytes that are not a HeartbeatAnswer: {e}"
        ))
    })
}

/// The attempt a task runs, counted from 1.
///
/// An engine that does not number the attempt sends 0, as engines up to 0.5.4
/// did for every attempt, retries included; that reads as 1, so a first
/// attempt is never reported as attempt 0.
fn counted_from_one(attempt: i32) -> i32 {
    attempt.max(1)
}

impl TaskContext {
    /// Create a task context with no heartbeat consumer.
    #[cfg_attr(not(test), allow(dead_code))] // The worker builds one with its heartbeat.
    pub(crate) fn new(
        workflow_id: String,
        run_id: String,
        task_id: String,
        attempt: i32,
        heartbeat_timeout: Option<Duration>,
    ) -> Self {
        Self {
            workflow_id,
            run_id,
            task_id,
            attempt: counted_from_one(attempt),
            heartbeat_timeout,
            heartbeat_tx: None,
            cancellation_token: Arc::new(tokio_util::sync::CancellationToken::new()),
            host: None,
            rate_limit: None,
            rate_limit_use: Arc::default(),
            usage: Arc::default(),
        }
    }

    /// Create a task context for a task the worker host is running.
    /// `heartbeat` reports through the host, and the context is cancelled
    /// when the engine asks the task to stop (the host learns of it from the
    /// heartbeats it sends) or the worker stops.
    pub(crate) fn with_host(
        workflow_id: String,
        run_id: String,
        task_id: String,
        attempt: i32,
        heartbeat_timeout: Option<Duration>,
        host: orcher_sdk_core::EncodedHost,
        token: Vec<u8>,
    ) -> Self {
        let cancellation_token = tokio_util::sync::CancellationToken::new();
        {
            let (host, token, cancel) = (host.clone(), token.clone(), cancellation_token.clone());
            // Ends when the task is asked to stop, or once its outcome is
            // reported.
            tokio::spawn(async move {
                if host.task_cancelled(&token).await {
                    cancel.cancel();
                }
            });
        }
        Self {
            workflow_id,
            run_id,
            task_id,
            attempt: counted_from_one(attempt),
            heartbeat_timeout,
            heartbeat_tx: None,
            cancellation_token: Arc::new(cancellation_token),
            host: Some((host, token)),
            rate_limit: None,
            rate_limit_use: Arc::default(),
            usage: Arc::default(),
        }
    }

    /// Create a task context that sends heartbeats through `heartbeat_tx`.
    #[allow(dead_code)] // Used by service executor for heartbeat support
    pub(crate) fn with_heartbeat_channel(
        workflow_id: String,
        run_id: String,
        task_id: String,
        attempt: i32,
        heartbeat_timeout: Option<Duration>,
        heartbeat_tx: mpsc::UnboundedSender<HeartbeatMessage>,
        cancellation_token: Arc<tokio_util::sync::CancellationToken>,
    ) -> Self {
        Self {
            workflow_id,
            run_id,
            task_id,
            attempt: counted_from_one(attempt),
            heartbeat_timeout,
            heartbeat_tx: Some(heartbeat_tx),
            cancellation_token,
            host: None,
            rate_limit: None,
            rate_limit_use: Arc::default(),
            usage: Arc::default(),
        }
    }

    // ============================================================================
    // Heartbeat
    // ============================================================================

    /// Send a heartbeat to indicate the task is still running.
    ///
    /// The worker already heartbeats the task on its own while it runs; this
    /// adds one from the task's code, folded into the same stream: it never
    /// waits, and however often it is called no more heartbeats are sent than
    /// the worker's timer sends. Fails once the task has been cancelled.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// async fn my_task(ctx: &TaskContext) -> Result<()> {
    ///     for i in 0..100 {
    ///         // Do some work
    ///         heavy_operation(i).await?;
    ///
    ///         // Report progress on every iteration.
    ///         ctx.heartbeat().await?;
    ///     }
    ///     Ok(())
    /// }
    /// # async fn heavy_operation(i: i32) -> Result<()> { Ok(()) }
    /// ```
    pub async fn heartbeat(&self) -> Result<()> {
        self.heartbeat_with_details::<()>(None).await
    }

    /// Send a heartbeat with optional progress details.
    ///
    /// The details can be any serializable value. They report progress only:
    /// a retried attempt does not receive them.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// # use serde::Serialize;
    /// #[derive(Serialize)]
    /// struct Progress {
    ///     current: u32,
    ///     total: u32,
    /// }
    ///
    /// async fn my_task(ctx: &TaskContext) -> Result<()> {
    ///     let total = 100;
    ///     for current in 0..total {
    ///         // Do work
    ///         process_item(current).await?;
    ///
    ///         // Report how far the task has got.
    ///         ctx.heartbeat_with_details(Some(Progress { current, total })).await?;
    ///     }
    ///     Ok(())
    /// }
    /// # async fn process_item(i: u32) -> Result<()> { Ok(()) }
    /// ```
    pub async fn heartbeat_with_details<T>(&self, details: Option<T>) -> Result<()>
    where
        T: Serialize,
    {
        if self.cancellation_token.is_cancelled() {
            return Err(Error::Task(crate::error::TaskError::Canceled));
        }

        let details_bytes = match details {
            Some(d) => {
                let bytes = serde_json::to_vec(&d).map_err(|e| {
                    Error::Serialization(format!("Failed to serialize heartbeat details: {}", e))
                })?;
                Some(bytes)
            }
            None => None,
        };

        // Handed to the driver, which sends it with the next heartbeat due.
        if let Some((host, token)) = &self.host {
            if heartbeat_through(host, token, details_bytes)?.cancel_requested {
                self.cancellation_token.cancel();
            }
        } else if let Some(tx) = &self.heartbeat_tx {
            let has_details = details_bytes.is_some();
            let message = HeartbeatMessage {
                task_id: self.task_id.clone(),
                details: details_bytes,
                timestamp: SystemTime::now(),
            };

            // The channel is unbounded, so this never blocks.
            tx.send(message).map_err(|_| {
                Error::Task(crate::error::TaskError::HeartbeatFailed(
                    "Heartbeat channel closed".to_string(),
                ))
            })?;

            tracing::debug!(
                task_id = %LogText(&self.task_id),
                workflow_id = %LogText(&self.workflow_id),
                has_details = has_details,
                "Heartbeat sent"
            );
        } else {
            // No consumer (for example in tests): the heartbeat is dropped.
            tracing::trace!(
                task_id = %LogText(&self.task_id),
                "Heartbeat called but no channel configured (testing mode)"
            );
        }

        Ok(())
    }

    // ============================================================================
    // Metadata
    // ============================================================================

    /// Get the workflow ID this task belongs to.
    pub fn workflow_id(&self) -> &str {
        &self.workflow_id
    }

    /// Get the workflow run ID.
    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    /// Get the unique task ID.
    pub fn task_id(&self) -> &str {
        &self.task_id
    }

    /// Get the current attempt number, starting at 1.
    ///
    /// Useful for behaving differently on retries.
    pub fn attempt(&self) -> i32 {
        self.attempt
    }

    /// Get the heartbeat timeout, if configured.
    pub fn heartbeat_timeout(&self) -> Option<Duration> {
        self.heartbeat_timeout
    }

    /// The provider rate limit this task runs under, as its workflow asked
    /// with [`TaskOptions::with_rate_limit`]; `None` without one.
    ///
    /// [`TaskOptions::with_rate_limit`]: crate::workflow::TaskOptions::with_rate_limit
    pub fn rate_limit(&self) -> Option<&crate::task::RateLimit> {
        self.rate_limit.as_ref()
    }

    /// Records what this attempt actually used against its rate limit, such
    /// as the tokens a model call reported, whatever its result.
    ///
    /// The engine charged the limit's key the cost the workflow expected when
    /// the task started, and corrects it to this once the task ends. The last
    /// call wins; without one the expected cost stands. Does nothing for a
    /// task with no rate limit.
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// async fn ask(ctx: TaskContext, prompt: String) -> Result<String> {
    ///     let (answer, tokens) = call_model(&prompt).await?;
    ///     ctx.record_rate_limit_use(tokens);
    ///     Ok(answer)
    /// }
    /// # async fn call_model(_: &str) -> Result<(String, u64)> { Ok((String::new(), 0)) }
    /// ```
    pub fn record_rate_limit_use(&self, used: u64) {
        self.rate_limit_use
            .used
            .store(used, std::sync::atomic::Ordering::Relaxed);
    }

    /// A stream of the task's workflow run, to write to as the task goes,
    /// such as a model's tokens. Clients read it with
    /// [`WorkflowHandle::stream`](crate::client::WorkflowHandle::stream),
    /// live, while the run goes on. See [`StreamWriter`](crate::stream::StreamWriter).
    pub fn stream(&self, name: impl Into<String>) -> crate::stream::StreamWriter {
        crate::stream::StreamWriter::new(
            name.into(),
            self.host
                .as_ref()
                .map(|(host, token)| (host.clone(), crate::stream::Writer::Task(token.clone()))),
            Some(Arc::clone(&self.cancellation_token)),
        )
    }

    /// Records what one model call used: the tokens sent and the tokens it
    /// produced. Chain why it stopped and what it cost onto the record.
    ///
    /// Calls add up: a task that calls a model three times records three
    /// times, and the engine stores the sum with the attempt's outcome,
    /// whatever its result. See [`UsageRecord`](crate::task::UsageRecord).
    pub fn record_usage(
        &self,
        input_tokens: u64,
        output_tokens: u64,
    ) -> crate::task::UsageRecord<'_> {
        {
            let mut usage = self.usage.lock().unwrap_or_else(|e| e.into_inner());
            usage.input_tokens = usage.input_tokens.saturating_add(input_tokens);
            usage.output_tokens = usage.output_tokens.saturating_add(output_tokens);
        }
        crate::task::UsageRecord::new(&self.usage)
    }

    /// What the task used of a model, for the worker to read once the task
    /// ends.
    pub(crate) fn usage(&self) -> Arc<std::sync::Mutex<crate::task::TaskUsage>> {
        Arc::clone(&self.usage)
    }

    /// Sets the rate limit the task runs under, as its assignment named it.
    pub(crate) fn with_rate_limit(mut self, rate_limit: Option<crate::task::RateLimit>) -> Self {
        self.rate_limit = rate_limit;
        self
    }

    /// What the task reports against its rate limit, for the worker to read
    /// once the task ends.
    pub(crate) fn rate_limit_use(&self) -> Arc<RateLimitUse> {
        Arc::clone(&self.rate_limit_use)
    }

    /// Check if this is a retry attempt.
    pub fn is_retry(&self) -> bool {
        self.attempt > 1
    }

    /// Check if the task has been cancelled.
    ///
    /// A long-running task should check this periodically and return early
    /// once it is set.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// use orcher_sdk::error::TaskError;
    ///
    /// async fn long_task(ctx: &TaskContext) -> Result<()> {
    ///     for i in 0..1000 {
    ///         // Check for cancellation
    ///         if ctx.is_cancelled() {
    ///             return Err(Error::Task(TaskError::Canceled));
    ///         }
    ///
    ///         // Do work...
    ///         process_item(i).await?;
    ///     }
    ///     Ok(())
    /// }
    /// # async fn process_item(i: i32) -> Result<()> { Ok(()) }
    /// ```
    pub fn is_cancelled(&self) -> bool {
        self.cancellation_token.is_cancelled()
    }

    /// Get the task's cancellation token.
    ///
    /// Use it with `tokio::select!` to stop waiting on work as soon as the
    /// task is canceled.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// use orcher_sdk::error::TaskError;
    ///
    /// async fn cancellable_task(ctx: &TaskContext) -> Result<()> {
    ///     let token = ctx.cancellation_token();
    ///     let work = async {
    ///         // Do long-running work
    ///         tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
    ///         Ok(())
    ///     };
    ///
    ///     tokio::select! {
    ///         result = work => result,
    ///         _ = token.cancelled() => {
    ///             Err(Error::Task(TaskError::Canceled))
    ///         }
    ///     }
    /// }
    /// ```
    pub fn cancellation_token(&self) -> Arc<tokio_util::sync::CancellationToken> {
        Arc::clone(&self.cancellation_token)
    }

    // ============================================================================
    // Logging
    // ============================================================================

    /// Get a logger for this task.
    ///
    /// The logger carries the task's metadata.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// async fn my_task(ctx: &TaskContext) -> Result<()> {
    ///     let logger = ctx.logger();
    ///     tracing::info!(
    ///         workflow_id = logger.workflow_id(),
    ///         task_id = logger.task_id(),
    ///         attempt = logger.attempt(),
    ///         "task started"
    ///     );
    ///     Ok(())
    /// }
    /// ```
    pub fn logger(&self) -> TaskLogger {
        TaskLogger {
            workflow_id: self.workflow_id.clone(),
            run_id: self.run_id.clone(),
            task_id: self.task_id.clone(),
            attempt: self.attempt,
        }
    }
}

/// Task metadata for structured logging, from [`TaskContext::logger`].
pub struct TaskLogger {
    workflow_id: String,
    run_id: String,
    task_id: String,
    attempt: i32,
}

impl TaskLogger {
    /// Get the logging target for this task.
    pub fn target(&self) -> String {
        format!("orcher_sdk::task::{}", self.task_id)
    }

    /// Get the workflow ID.
    pub fn workflow_id(&self) -> &str {
        &self.workflow_id
    }

    /// Get the run ID.
    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    /// Get the task ID.
    pub fn task_id(&self) -> &str {
        &self.task_id
    }

    /// Get the attempt number.
    pub fn attempt(&self) -> i32 {
        self.attempt
    }
}
