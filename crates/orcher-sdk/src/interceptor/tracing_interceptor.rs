//! Built-in tracing interceptor using `tracing` spans.

use orcher_sdk_core::interceptor::{InterceptorContext, InterceptorHook};

/// Wraps each workflow activation and task attempt the worker runs in an
/// `orcher.execution` span, at the `INFO` level.
///
/// The span is open for the whole execution, so it has the execution's start
/// and end, and spans and events from the workflow's or task's own code nest
/// under it. It carries the operation type, ID, name, attempt, task queue and
/// namespace as fields, and `error` when the execution fails. It works with
/// any `tracing` subscriber; to export spans to Jaeger or an OpenTelemetry
/// collector, use one with an OpenTelemetry layer (`tracing-opentelemetry`).
///
/// The worker opens the span when the interceptor is added with
/// [`WorkerBuilder::interceptor`](crate::worker::WorkerBuilder::interceptor)
/// or [`InterceptorChain::add`](crate::interceptor::InterceptorChain::add).
/// Added as a shared `Arc` with `add_shared`, it only logs the start and end
/// of each execution.
///
/// ## Example
///
/// ```rust
/// # use orcher_sdk::interceptor::{InterceptorChain, TracingInterceptor};
/// let mut chain = InterceptorChain::new();
/// chain.add(TracingInterceptor::new());
/// ```
pub struct TracingInterceptor {
    _private: (),
}

impl TracingInterceptor {
    /// Create a new tracing interceptor.
    pub fn new() -> Self {
        Self { _private: () }
    }
}

impl Default for TracingInterceptor {
    fn default() -> Self {
        Self::new()
    }
}

/// The span an execution runs in when a [`TracingInterceptor`] is in the
/// chain.
pub(crate) fn execution_span(ctx: &InterceptorContext) -> tracing::Span {
    tracing::info_span!(
        "orcher.execution",
        otel.name = %ctx.operation_name,
        operation = %ctx.operation_type,
        id = %ctx.operation_id,
        name = %ctx.operation_name,
        attempt = ctx.attempt,
        task_queue = %ctx.task_queue,
        namespace = %ctx.namespace,
        error = tracing::field::Empty,
    )
}

impl InterceptorHook for TracingInterceptor {
    fn name(&self) -> &str {
        "tracing"
    }

    // The worker calls these inside the execution's span, so the events are
    // its first and last.

    fn before_execution(&self, ctx: &InterceptorContext) {
        tracing::debug!(
            operation = %ctx.operation_type,
            id = %ctx.operation_id,
            "Execution started"
        );
    }

    fn after_execution(&self, ctx: &InterceptorContext, duration_ms: u64) {
        tracing::debug!(
            operation = %ctx.operation_type,
            id = %ctx.operation_id,
            duration_ms = duration_ms,
            "Execution completed"
        );
    }

    fn on_error(&self, ctx: &InterceptorContext, error: &str, duration_ms: u64) {
        tracing::Span::current().record("error", error);
        tracing::debug!(
            operation = %ctx.operation_type,
            id = %ctx.operation_id,
            duration_ms = duration_ms,
            error = %error,
            "Execution failed"
        );
    }
}
