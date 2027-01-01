//! Built-in metrics interceptor.

use orcher_sdk_core::interceptor::{InterceptorContext, InterceptorHook, OperationType};
use std::collections::BTreeMap;
use std::sync::Mutex;

/// The names every Orcher SDK gives these metrics when it exports them. The
/// `orcher.worker.` prefix keeps them apart from the engine's own metrics.
pub mod names {
    /// Workflow runs started (labels: `orcher.workflow.type`).
    pub const WORKFLOW_STARTED: &str = "orcher.worker.workflow.started";
    /// Workflow runs completed (labels: `orcher.workflow.type`).
    pub const WORKFLOW_COMPLETED: &str = "orcher.worker.workflow.completed";
    /// Workflow runs failed (labels: `orcher.workflow.type`).
    pub const WORKFLOW_FAILED: &str = "orcher.worker.workflow.failed";
    /// Workflow run duration in seconds, from the run's start to its end
    /// (labels: `orcher.workflow.type`, `orcher.outcome`).
    pub const WORKFLOW_DURATION: &str = "orcher.worker.workflow.duration";
    /// Task attempts started (labels: `orcher.task.name`).
    pub const TASK_STARTED: &str = "orcher.worker.task.started";
    /// Task attempts completed (labels: `orcher.task.name`).
    pub const TASK_COMPLETED: &str = "orcher.worker.task.completed";
    /// Task attempts failed (labels: `orcher.task.name`).
    pub const TASK_FAILED: &str = "orcher.worker.task.failed";
    /// Task attempts after the first (labels: `orcher.task.name`).
    pub const TASK_RETRY: &str = "orcher.worker.task.retry";
    /// Task attempt duration in seconds (labels: `orcher.task.name`, `orcher.outcome`).
    pub const TASK_DURATION: &str = "orcher.worker.task.duration";
}

/// Collects counts and durations of workflow runs and task attempts.
///
/// A workflow run is counted once when it starts and once when it ends,
/// however many activations it takes, and timed from its start to its end. A
/// run that was cancelled or restarted fresh is not counted as failed. The
/// counts are kept per workflow type and per task name, never per workflow
/// ID, and durations are in seconds, as in every Orcher SDK; the names to
/// export them under are in [`metric_names`](crate::interceptor::metric_names).
///
/// The counters live in process memory and are read with
/// [`MetricsInterceptor::snapshot()`]: add it to a worker with
/// [`WorkerBuilder::shared_interceptor`](crate::worker::WorkerBuilder::shared_interceptor)
/// to keep a handle. To export the same metrics through OpenTelemetry, with
/// histograms, use `interceptor::otel::MetricsInterceptor` (feature
/// `opentelemetry`).
///
/// ## Example
///
/// ```rust
/// # use orcher_sdk::interceptor::{InterceptorChain, MetricsInterceptor};
/// # use std::sync::Arc;
/// let metrics = Arc::new(MetricsInterceptor::new());
/// let mut chain = InterceptorChain::new();
/// chain.add_kept(metrics.clone());
///
/// // Later, read the counters.
/// let snap = metrics.snapshot();
/// println!("workflow runs started: {}", snap.workflows.started);
/// ```
pub struct MetricsInterceptor {
    state: Mutex<MetricsSnapshot>,
}

/// Counts and durations for one kind of execution, or one name.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ExecutionStats {
    /// Runs (or attempts) started.
    pub started: u64,
    /// Runs (or attempts) that completed.
    pub completed: u64,
    /// Runs (or attempts) that failed.
    pub failed: u64,
    /// Workflow runs that were cancelled. Always 0 for tasks.
    pub cancelled: u64,
    /// Workflow runs that restarted with fresh history. Always 0 for tasks.
    pub restarted_fresh: u64,
    /// Task attempts after the first. Always 0 for workflows.
    pub retries: u64,
    /// Seconds spent in the runs (or attempts) that ended, whatever their
    /// outcome.
    pub seconds: f64,
}

impl ExecutionStats {
    /// Runs (or attempts) that ended, whatever their outcome.
    pub fn ended(&self) -> u64 {
        self.completed + self.failed + self.cancelled + self.restarted_fresh
    }
}

/// Snapshot of interceptor metrics at a point in time.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct MetricsSnapshot {
    /// All workflow runs.
    pub workflows: ExecutionStats,
    /// All task attempts (actor calls included).
    pub tasks: ExecutionStats,
    /// Workflow runs by workflow type.
    pub by_workflow_type: BTreeMap<String, ExecutionStats>,
    /// Task attempts by task name.
    pub by_task_name: BTreeMap<String, ExecutionStats>,
}

enum End {
    Completed,
    Failed,
    Cancelled,
    RestartedFresh,
}

impl MetricsInterceptor {
    /// Create a new metrics interceptor with all counters at zero.
    pub fn new() -> Self {
        Self {
            state: Mutex::new(MetricsSnapshot::default()),
        }
    }

    /// Take a consistent snapshot of all counters.
    pub fn snapshot(&self) -> MetricsSnapshot {
        self.state.lock().expect("metrics lock").clone()
    }

    fn update(&self, ctx: &InterceptorContext, f: impl Fn(&mut ExecutionStats)) {
        let mut state = self.state.lock().expect("metrics lock");
        let state = &mut *state;
        let (all, by_name) = match ctx.operation_type {
            OperationType::Workflow => (&mut state.workflows, &mut state.by_workflow_type),
            OperationType::Task | OperationType::Actor => {
                (&mut state.tasks, &mut state.by_task_name)
            }
        };
        f(all);
        f(by_name.entry(ctx.operation_name.clone()).or_default());
    }

    fn ended(&self, ctx: &InterceptorContext, end: End, duration_ms: u64) {
        let seconds = duration_ms as f64 / 1000.0;
        self.update(ctx, |stats| {
            match end {
                End::Completed => stats.completed += 1,
                End::Failed => stats.failed += 1,
                End::Cancelled => stats.cancelled += 1,
                End::RestartedFresh => stats.restarted_fresh += 1,
            }
            stats.seconds += seconds;
        });
    }
}

impl Default for MetricsInterceptor {
    fn default() -> Self {
        Self::new()
    }
}

impl InterceptorHook for MetricsInterceptor {
    fn name(&self) -> &str {
        "metrics"
    }

    fn before_execution(&self, ctx: &InterceptorContext) {
        let retry = ctx.operation_type != OperationType::Workflow && ctx.attempt > 1;
        self.update(ctx, |stats| {
            stats.started += 1;
            if retry {
                stats.retries += 1;
            }
        });
    }

    fn after_execution(&self, ctx: &InterceptorContext, duration_ms: u64) {
        let end = match ctx.metadata.get("outcome").map(String::as_str) {
            Some("cancelled") => End::Cancelled,
            Some("restarted_fresh") => End::RestartedFresh,
            _ => End::Completed,
        };
        self.ended(ctx, end, duration_ms);
    }

    fn on_error(&self, ctx: &InterceptorContext, _error: &str, duration_ms: u64) {
        self.ended(ctx, End::Failed, duration_ms);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_and_seconds_by_name_and_outcome() {
        let m = MetricsInterceptor::new();
        let wf = InterceptorContext::workflow("wf-1", "Order", 1, "default", "q");
        let mut cancelled = InterceptorContext::workflow("wf-2", "Order", 1, "default", "q");
        cancelled
            .metadata
            .insert("outcome".into(), "cancelled".into());
        let task = InterceptorContext::task("t-1", "Process", 1, "default", "q");
        let retry = InterceptorContext::task("t-1", "Process", 2, "default", "q");

        m.before_execution(&wf);
        m.after_execution(&wf, 1500);
        m.before_execution(&cancelled);
        m.after_execution(&cancelled, 500);
        m.before_execution(&task);
        m.on_error(&task, "boom", 10);
        m.before_execution(&retry);
        m.after_execution(&retry, 20);

        let snap = m.snapshot();
        assert_eq!(snap.workflows.started, 2);
        assert_eq!(snap.workflows.completed, 1);
        assert_eq!(snap.workflows.failed, 0);
        assert_eq!(snap.workflows.cancelled, 1);
        assert_eq!(snap.workflows.ended(), 2);
        assert!((snap.workflows.seconds - 2.0).abs() < 1e-9);
        assert_eq!(snap.by_workflow_type["Order"], snap.workflows);

        assert_eq!(snap.tasks.started, 2);
        assert_eq!(snap.tasks.completed, 1);
        assert_eq!(snap.tasks.failed, 1);
        assert_eq!(snap.tasks.retries, 1);
        assert!((snap.tasks.seconds - 0.03).abs() < 1e-9);
        assert_eq!(snap.by_task_name["Process"], snap.tasks);
        // Never per workflow ID.
        assert!(!snap.by_workflow_type.contains_key("wf-1"));
    }
}
