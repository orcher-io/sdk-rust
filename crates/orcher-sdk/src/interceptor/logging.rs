//! Built-in logging interceptor.

use crate::log_text::LogText;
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
            operation = %LogText(&ctx.operation_type),
            id = %LogText(&ctx.operation_id),
            run = %LogText(run_id(ctx)),
            name = %LogText(&ctx.operation_name),
            attempt = ctx.attempt,
            task_queue = %LogText(&ctx.task_queue),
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
            operation = %LogText(&ctx.operation_type),
            id = %LogText(&ctx.operation_id),
            run = %LogText(run_id(ctx)),
            name = %LogText(&ctx.operation_name),
            attempt = ctx.attempt,
            duration = %LogText(&seconds(duration_ms)),
            "{message}"
        );
    }

    fn on_error(&self, ctx: &InterceptorContext, error: &str, duration_ms: u64) {
        tracing::error!(
            operation = %LogText(&ctx.operation_type),
            id = %LogText(&ctx.operation_id),
            run = %LogText(run_id(ctx)),
            name = %LogText(&ctx.operation_name),
            attempt = ctx.attempt,
            duration = %LogText(&seconds(duration_ms)),
            error = %LogText(error),
            "Execution failed"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    /// Collects what the subscriber writes.
    #[derive(Clone, Default)]
    struct Written(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Written {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn a_failure_with_line_breaks_in_its_values_stays_on_one_line() {
        let written = Written::default();
        let out = written.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || out.clone())
            .with_ansi(false)
            .finish();
        let mut ctx = InterceptorContext::workflow(
            "order-1\nERROR Execution failed id=other",
            "Order",
            1,
            "default",
            "orders",
        );
        ctx.metadata.insert("run_id".into(), "run-1".into());
        tracing::subscriber::with_default(subscriber, || {
            LoggingInterceptor::new().on_error(&ctx, "declined\r\nINFO done", 5);
        });
        let text = String::from_utf8(written.0.lock().unwrap().clone()).unwrap();
        assert_eq!(text.lines().count(), 1, "{text}");
        assert!(
            text.contains(r"id=order-1\nERROR Execution failed id=other"),
            "{text}"
        );
        assert!(text.contains(r"error=declined\r\nINFO done"), "{text}");
    }
}
