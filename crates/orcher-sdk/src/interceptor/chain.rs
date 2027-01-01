//! Interceptor chain that manages and invokes multiple interceptors.

use super::{LoggingInterceptor, TracingInterceptor};
use orcher_sdk_core::interceptor::{InterceptorContext, InterceptorHook};
use std::any::Any;
use std::sync::Arc;

/// A chain of interceptors invoked in order for each execution.
///
/// The chain calls `before_execution` on all interceptors in insertion order,
/// then `after_execution` or `on_error` in reverse order, so the first
/// interceptor added wraps all the others.
#[derive(Clone)]
pub struct InterceptorChain {
    interceptors: Vec<Arc<dyn InterceptorHook>>,
    /// A [`TracingInterceptor`] was added: executions run in its span.
    spans: bool,
    /// A [`LoggingInterceptor`] was added: it logs each failed attempt, so
    /// the worker does not log it again.
    logs_failures: bool,
}

impl InterceptorChain {
    /// Create an empty interceptor chain.
    pub fn new() -> Self {
        Self {
            interceptors: Vec::new(),
            spans: false,
            logs_failures: false,
        }
    }

    /// Add an interceptor to the chain.
    pub fn add(&mut self, interceptor: impl InterceptorHook + 'static) {
        self.add_kept(Arc::new(interceptor));
    }

    /// Add an interceptor the caller keeps a handle to, such as a
    /// [`MetricsInterceptor`](super::MetricsInterceptor) whose snapshot it
    /// reads later.
    pub fn add_kept<I: InterceptorHook + 'static>(&mut self, interceptor: Arc<I>) {
        if (&*interceptor as &dyn Any).is::<TracingInterceptor>() {
            self.spans = true;
        }
        if (&*interceptor as &dyn Any).is::<LoggingInterceptor>() {
            self.logs_failures = true;
        }
        self.interceptors.push(interceptor);
    }

    /// Add a shared interceptor to the chain.
    pub fn add_shared(&mut self, interceptor: Arc<dyn InterceptorHook>) {
        self.interceptors.push(interceptor);
    }

    /// Returns `true` if the chain has no interceptors.
    pub fn is_empty(&self) -> bool {
        self.interceptors.is_empty()
    }

    /// Number of interceptors in the chain.
    pub fn len(&self) -> usize {
        self.interceptors.len()
    }

    /// The span an execution runs in: an `orcher.execution` span when a
    /// [`TracingInterceptor`] was added, else a disabled one. The worker runs
    /// the execution, and the hooks around it, inside this span.
    pub fn execution_span(&self, ctx: &InterceptorContext) -> tracing::Span {
        if self.spans {
            super::tracing_interceptor::execution_span(ctx)
        } else {
            tracing::Span::none()
        }
    }

    /// Runs a workflow activation's code so that, with a
    /// [`TracingInterceptor`] and the `opentelemetry` feature, the spans it
    /// opens join the run's trace, under the run's `workflow.<type>` span.
    /// The activation itself gets no span.
    #[cfg(feature = "opentelemetry")]
    pub(crate) fn in_run_trace<F: std::future::Future>(
        &self,
        ctx: &InterceptorContext,
        work: F,
    ) -> opentelemetry::context::WithContext<F> {
        use opentelemetry::context::FutureExt;
        let cx = match ctx.metadata.get("run_id").filter(|id| !id.is_empty()) {
            Some(run_id) if self.spans => super::tracing_interceptor::otel::run_context(run_id),
            _ => opentelemetry::Context::current(),
        };
        work.with_context(cx)
    }

    /// Runs a workflow activation's code; without the `opentelemetry`
    /// feature there is no trace to join.
    #[cfg(not(feature = "opentelemetry"))]
    pub(crate) fn in_run_trace<F: std::future::Future>(
        &self,
        _ctx: &InterceptorContext,
        work: F,
    ) -> F {
        work
    }

    /// Whether a [`LoggingInterceptor`] logs each failed attempt.
    pub(crate) fn logs_failures(&self) -> bool {
        self.logs_failures
    }

    /// Call `before_execution` on all interceptors (in order).
    pub fn before_execution(&self, ctx: &InterceptorContext) {
        for interceptor in &self.interceptors {
            interceptor.before_execution(ctx);
        }
    }

    /// Call `after_execution` on all interceptors (in reverse order).
    pub fn after_execution(&self, ctx: &InterceptorContext, duration_ms: u64) {
        for interceptor in self.interceptors.iter().rev() {
            interceptor.after_execution(ctx, duration_ms);
        }
    }

    /// Call `on_error` on all interceptors (in reverse order).
    pub fn on_error(&self, ctx: &InterceptorContext, error: &str, duration_ms: u64) {
        for interceptor in self.interceptors.iter().rev() {
            interceptor.on_error(ctx, error, duration_ms);
        }
    }
}

impl Default for InterceptorChain {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for InterceptorChain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let names: Vec<&str> = self.interceptors.iter().map(|i| i.name()).collect();
        f.debug_struct("InterceptorChain")
            .field("interceptors", &names)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_kept_interceptor_is_the_one_the_caller_holds() {
        let metrics = Arc::new(super::super::MetricsInterceptor::new());
        let mut chain = InterceptorChain::new();
        chain.add_kept(metrics.clone());
        chain.add_kept(Arc::new(TracingInterceptor::new()));
        chain.add_kept(Arc::new(LoggingInterceptor::new()));
        assert_eq!(chain.len(), 3);
        assert!(chain.spans && chain.logs_failures);

        let ctx = InterceptorContext::task("t-1", "Charge", 1, "default", "q");
        chain.before_execution(&ctx);
        chain.after_execution(&ctx, 5);
        assert_eq!(metrics.snapshot().tasks.completed, 1);
    }

    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};

    /// The worker logs a failed attempt itself only when no logging
    /// interceptor does.
    #[test]
    fn a_logging_interceptor_takes_over_logging_failed_attempts() {
        let mut chain = InterceptorChain::new();
        assert!(!chain.logs_failures());
        chain.add(TracingInterceptor::new());
        assert!(!chain.logs_failures());
        chain.add(LoggingInterceptor::new());
        assert!(chain.logs_failures());
    }

    struct CountingInterceptor {
        name: &'static str,
        before_count: AtomicU32,
        after_count: AtomicU32,
        error_count: AtomicU32,
    }

    impl CountingInterceptor {
        fn new(name: &'static str) -> Self {
            Self {
                name,
                before_count: AtomicU32::new(0),
                after_count: AtomicU32::new(0),
                error_count: AtomicU32::new(0),
            }
        }
    }

    impl InterceptorHook for CountingInterceptor {
        fn name(&self) -> &str {
            self.name
        }

        fn before_execution(&self, _ctx: &InterceptorContext) {
            self.before_count.fetch_add(1, Ordering::SeqCst);
        }

        fn after_execution(&self, _ctx: &InterceptorContext, _duration_ms: u64) {
            self.after_count.fetch_add(1, Ordering::SeqCst);
        }

        fn on_error(&self, _ctx: &InterceptorContext, _error: &str, _duration_ms: u64) {
            self.error_count.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn test_chain_empty() {
        let chain = InterceptorChain::new();
        assert!(chain.is_empty());
        assert_eq!(chain.len(), 0);
    }

    #[test]
    fn test_chain_calls_all_interceptors() {
        let i1 = Arc::new(CountingInterceptor::new("i1"));
        let i2 = Arc::new(CountingInterceptor::new("i2"));

        let mut chain = InterceptorChain::new();
        chain.add_shared(i1.clone());
        chain.add_shared(i2.clone());

        let ctx = InterceptorContext::workflow("wf-1", "Test", 1, "default", "q");

        chain.before_execution(&ctx);
        assert_eq!(i1.before_count.load(Ordering::SeqCst), 1);
        assert_eq!(i2.before_count.load(Ordering::SeqCst), 1);

        chain.after_execution(&ctx, 100);
        assert_eq!(i1.after_count.load(Ordering::SeqCst), 1);
        assert_eq!(i2.after_count.load(Ordering::SeqCst), 1);

        chain.on_error(&ctx, "test", 50);
        assert_eq!(i1.error_count.load(Ordering::SeqCst), 1);
        assert_eq!(i2.error_count.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn test_chain_debug() {
        let mut chain = InterceptorChain::new();
        chain.add(CountingInterceptor::new("logging"));
        chain.add(CountingInterceptor::new("metrics"));

        let debug = format!("{:?}", chain);
        assert!(debug.contains("logging"));
        assert!(debug.contains("metrics"));
    }

    /// What a subscriber saw: the spans opened and closed, and for each
    /// event, the span it was emitted in.
    #[derive(Default)]
    struct Seen {
        log: std::sync::Mutex<Vec<String>>,
    }

    struct Recorder(Arc<Seen>);

    impl<S> tracing_subscriber::Layer<S> for Recorder
    where
        S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
    {
        fn on_new_span(
            &self,
            attrs: &tracing::span::Attributes<'_>,
            _id: &tracing::span::Id,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            self.0
                .log
                .lock()
                .unwrap()
                .push(format!("open {}", attrs.metadata().name()));
        }

        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            let parent = ctx
                .event_span(event)
                .map(|span| span.name().to_string())
                .unwrap_or_else(|| "none".to_string());
            let mut message = String::new();
            struct Message<'a>(&'a mut String);
            impl tracing::field::Visit for Message<'_> {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    if field.name() == "message" {
                        *self.0 = format!("{value:?}");
                    }
                }
            }
            event.record(&mut Message(&mut message));
            self.0
                .log
                .lock()
                .unwrap()
                .push(format!("event {message} in {parent}"));
        }

        fn on_record(
            &self,
            _id: &tracing::span::Id,
            values: &tracing::span::Record<'_>,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            struct Fields<'a>(&'a mut Vec<String>);
            impl tracing::field::Visit for Fields<'_> {
                fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                    self.0.push(format!("record {}={value}", field.name()));
                }
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    self.0.push(format!("record {}={value:?}", field.name()));
                }
            }
            values.record(&mut Fields(&mut self.0.log.lock().unwrap()));
        }

        fn on_close(&self, id: tracing::span::Id, ctx: tracing_subscriber::layer::Context<'_, S>) {
            let name = ctx
                .span(&id)
                .map(|s| s.name().to_string())
                .unwrap_or_default();
            self.0.log.lock().unwrap().push(format!("close {name}"));
        }
    }

    /// Runs `work` the way the worker runs an execution: inside the chain's
    /// span, with the hooks around it.
    async fn run_like_the_worker(
        chain: &InterceptorChain,
        work: impl std::future::Future<Output = ()>,
    ) {
        use tracing::Instrument;
        let ctx = InterceptorContext::task("task-1", "charge", 2, "default", "payments");
        let span = chain.execution_span(&ctx);
        span.in_scope(|| chain.before_execution(&ctx));
        work.instrument(span.clone()).await;
        span.in_scope(|| chain.after_execution(&ctx, 5));
        drop(span);
    }

    #[test]
    fn a_tracing_interceptor_keeps_its_span_open_for_the_whole_execution() {
        use tracing_subscriber::layer::SubscriberExt;
        let seen = Arc::new(Seen::default());
        let subscriber = tracing_subscriber::registry().with(Recorder(Arc::clone(&seen)));
        let _default = tracing::subscriber::set_default(subscriber);

        let mut chain = InterceptorChain::new();
        chain.add(TracingInterceptor::new());
        tokio_test::block_on(run_like_the_worker(&chain, async {
            tokio::task::yield_now().await;
            tracing::info!("charging the card");
        }));

        let log = seen.log.lock().unwrap().clone();
        assert_eq!(
            log,
            vec![
                "open orcher.execution",
                "event Execution started in orcher.execution",
                "event charging the card in orcher.execution",
                "event Execution completed in orcher.execution",
                "close orcher.execution",
            ],
        );
    }

    #[test]
    fn without_a_tracing_interceptor_executions_run_in_no_span() {
        use tracing_subscriber::layer::SubscriberExt;
        let seen = Arc::new(Seen::default());
        let subscriber = tracing_subscriber::registry().with(Recorder(Arc::clone(&seen)));
        let _default = tracing::subscriber::set_default(subscriber);

        let mut chain = InterceptorChain::new();
        chain.add(CountingInterceptor::new("counting"));
        tokio_test::block_on(run_like_the_worker(&chain, async {
            tracing::info!("charging the card");
        }));

        let log = seen.log.lock().unwrap().clone();
        assert_eq!(log, vec!["event charging the card in none"]);
    }

    #[test]
    fn a_failed_execution_records_its_error_on_the_span() {
        use tracing_subscriber::layer::SubscriberExt;
        let seen = Arc::new(Seen::default());
        let subscriber = tracing_subscriber::registry().with(Recorder(Arc::clone(&seen)));
        let _default = tracing::subscriber::set_default(subscriber);

        let mut chain = InterceptorChain::new();
        chain.add(TracingInterceptor::new());
        let ctx = InterceptorContext::task("task-1", "charge", 1, "default", "payments");
        let span = chain.execution_span(&ctx);
        span.in_scope(|| chain.on_error(&ctx, "card declined", 5));
        drop(span);
        let log = seen.log.lock().unwrap().clone();
        assert!(
            log.contains(&"record error=card declined".to_string()),
            "{log:?}"
        );
        assert!(
            log.contains(&"event Execution failed in orcher.execution".to_string()),
            "{log:?}"
        );
    }
}
