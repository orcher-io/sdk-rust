//! Options for how a task is executed, and information about an attempt.

use std::time::Duration;

/// A provider rate limit a task runs under, such as a model provider's
/// tokens per minute.
///
/// The engine starts the task only when the limit's `key` has `cost` left, as
/// the namespace settings `rate_limit.<key>.requests_per_minute`,
/// `.tokens_per_minute` and `.max_in_flight` allow. Every task naming the same
/// key shares it, across workflows and workers. Once the task runs it can
/// correct the cost with [`TaskContext::record_rate_limit_use`], and report
/// the provider's own refusal with [`TaskError::rate_limited`].
///
/// [`TaskContext::record_rate_limit_use`]: crate::task::TaskContext::record_rate_limit_use
/// [`TaskError::rate_limited`]: crate::error::TaskError::rate_limited
///
/// # Example
///
/// ```rust
/// # use orcher_sdk::task::RateLimit;
/// // A model call expected to use about 1,200 tokens.
/// let limit = RateLimit::new("openai", 1_200);
/// assert_eq!(limit.key(), "openai");
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RateLimit {
    key: String,
    cost: u64,
}

impl RateLimit {
    /// A limit on `key`, the task expected to use `cost` of it: tokens for a
    /// tokens-per-minute limit. 0 counts as 1.
    pub fn new(key: impl Into<String>, cost: u64) -> Self {
        Self {
            key: key.into(),
            cost,
        }
    }

    /// The limit's key, as the namespace settings name it.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// What the task was expected to use.
    pub fn cost(&self) -> u64 {
        self.cost
    }
}

/// Timeouts and retry settings for executing a task.
///
/// # Example
///
/// ```rust
/// # use orcher_sdk::task::TaskExecutionOptions;
/// # use std::time::Duration;
/// let options = TaskExecutionOptions::default()
///     .with_timeout(Duration::from_secs(300))
///     .with_heartbeat_timeout(Duration::from_secs(30))
///     .with_retry_initial_interval(Duration::from_secs(1));
/// ```
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct TaskExecutionOptions {
    /// Maximum execution time.
    pub timeout: Option<Duration>,

    /// How long the task may go without a heartbeat before it is considered lost.
    pub heartbeat_timeout: Option<Duration>,

    /// Delay before the first retry.
    pub retry_initial_interval: Option<Duration>,

    /// Upper bound on the delay between retries.
    pub retry_max_interval: Option<Duration>,

    /// Factor the retry delay is multiplied by after each attempt.
    pub retry_backoff_coefficient: Option<f64>,
}

impl TaskExecutionOptions {
    /// Set the maximum execution time.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Set the heartbeat timeout.
    pub fn with_heartbeat_timeout(mut self, timeout: Duration) -> Self {
        self.heartbeat_timeout = Some(timeout);
        self
    }

    /// Set the initial retry interval.
    pub fn with_retry_initial_interval(mut self, interval: Duration) -> Self {
        self.retry_initial_interval = Some(interval);
        self
    }

    /// Set the maximum retry interval.
    pub fn with_retry_max_interval(mut self, interval: Duration) -> Self {
        self.retry_max_interval = Some(interval);
        self
    }

    /// Set the retry backoff coefficient.
    pub fn with_retry_backoff_coefficient(mut self, coefficient: f64) -> Self {
        self.retry_backoff_coefficient = Some(coefficient);
        self
    }
}

/// Information about one attempt at executing a task.
#[derive(Debug, Clone)]
pub struct TaskInfo {
    /// The task type name.
    pub task_type: String,

    /// The ID of the workflow that scheduled the task.
    pub workflow_id: String,

    /// The workflow run ID.
    pub run_id: String,

    /// The task ID.
    pub task_id: String,

    /// The attempt number, starting at 1.
    pub attempt: i32,

    /// The task queue the task was scheduled on.
    pub task_queue: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_task_execution_options_defaults() {
        let options = TaskExecutionOptions::default();
        assert!(options.timeout.is_none());
        assert!(options.heartbeat_timeout.is_none());
        assert!(options.retry_initial_interval.is_none());
        assert!(options.retry_max_interval.is_none());
        assert!(options.retry_backoff_coefficient.is_none());
    }

    #[test]
    fn test_task_info() {
        let info = TaskInfo {
            task_type: "ProcessPayment".to_string(),
            workflow_id: "wf-123".to_string(),
            run_id: "run-456".to_string(),
            task_id: "task-789".to_string(),
            attempt: 1,
            task_queue: "payments".to_string(),
        };

        assert_eq!(info.task_type, "ProcessPayment");
        assert_eq!(info.workflow_id, "wf-123");
        assert_eq!(info.task_id, "task-789");
    }
}
