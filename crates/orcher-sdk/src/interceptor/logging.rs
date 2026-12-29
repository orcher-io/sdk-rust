//! Built-in logging interceptor.

use orcher_sdk_core::interceptor::{InterceptorContext, InterceptorHook};

/// Logs when each workflow run and task attempt starts and ends.
///
/// A workflow run is logged once when it starts and once when it ends,
/// however many activations it takes, with its duration in seconds from its
/// start. Inputs and results are never logged: they can hold personal data
/// or be encrypted. Events go through the `tracing` crate: `INFO` for
/// starts, completions, cancellations and fresh restarts, `ERROR` for
/// failures.
///
/// ## Example
///
/// ```rust
/// # use orcher_sdk::interceptor::{InterceptorChain, LoggingInterceptor};
/// let mut chain = InterceptorChain::new();
/// chain.add(LoggingInterceptor::new());
/// ```
pub struct LoggingInterceptor {
    _private: (),
}

impl LoggingInterceptor {
    /// Create a new logging interceptor.
    pub fn new() -> Self {
        Self { _private: () }
    }
}

impl Default for LoggingInterceptor {
    fn default() -> Self {
        Self::new()
    }
}

fn run_id(ctx: &InterceptorContext) -> &str {
    ctx.metadata.get("run_id").map(String::as_str).unwrap_or("")
}

fn seconds(duration_ms: u64) -> String {
    format!("{:.3}s", duration_ms as f64 / 1000.0)
}

impl InterceptorHook for LoggingInterceptor {
    fn name(&self) -> &str {
        "logging"
    }

    fn before_execution(&self, ctx: &InterceptorContext) {
        tracing::info!(
            operation = %ctx.operation_type,
            id = %ctx.operation_id,
            run = %run_id(ctx),
            name = %ctx.operation_name,
            attempt = ctx.attempt,
            task_queue = %ctx.task_queue,
            "Execution started"
        );
    }

    fn after_execution(&self, ctx: &InterceptorContext, duration_ms: u64) {
        let message = match ctx.metadata.get("outcome").map(String::as_str) {
            Some("cancelled") => "Execution cancelled",
            Some("restarted_fresh") => "Execution restarted fresh",
            _ => "Execution completed",
        };
        tracing::info!(
            operation = %ctx.operation_type,
            id = %ctx.operation_id,
            run = %run_id(ctx),
            name = %ctx.operation_name,
            attempt = ctx.attempt,
            duration = %seconds(duration_ms),
            "{message}"
        );
    }

    fn on_error(&self, ctx: &InterceptorContext, error: &str, duration_ms: u64) {
        tracing::error!(
            operation = %ctx.operation_type,
            id = %ctx.operation_id,
            run = %run_id(ctx),
            name = %ctx.operation_name,
            attempt = ctx.attempt,
            duration = %seconds(duration_ms),
            error = %error,
            "Execution failed"
        );
    }
}
