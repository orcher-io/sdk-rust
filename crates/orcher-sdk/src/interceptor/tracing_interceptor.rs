//! Built-in tracing interceptor using `tracing` spans.

use crate::log_text::LogText;
use orcher_sdk_core::interceptor::{InterceptorContext, InterceptorHook};

/// Wraps each task attempt the worker runs in an `orcher.execution` span, at
/// the `INFO` level, exported as `task.<name>` with the attributes
/// `orcher.task.name`, `orcher.task.id`, `orcher.task.attempt`,
/// `orcher.workflow.id` and `orcher.workflow.run_id`, as in every Orcher SDK.
///
/// With the `opentelemetry` feature, each workflow run is one trace, whose
/// IDs come from its run ID ([`run_trace_ids`]) as in every Orcher SDK: its
/// task spans join it, and when the run ends a `workflow.<type>` span from
/// the run's start to its end is sent through `opentelemetry::global`. See
/// [`otel::RunIdGenerator`].
///
/// A task's span is open for the whole attempt, so it has the attempt's start
/// and end, and spans and events from the task's own code nest under it. It
/// carries `error` when the attempt fails.
///
/// A workflow's activations get no span of their own, as in Go and
/// TypeScript: a run can take many activations, and replays them. Spans that
/// workflow code opens still join the run's trace, under `workflow.<type>`,
/// with the `opentelemetry` feature; its events belong to no Orcher span.
///
/// It works with any `tracing` subscriber; to export spans to Jaeger or an
/// OpenTelemetry collector, use one with an OpenTelemetry layer
/// (`tracing-opentelemetry`).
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

/// The trace ID and the workflow span ID of a workflow run, made from its
/// run ID: the first 16 and the next 8 bytes of its SHA-256 hash. Every
/// Orcher SDK makes them the same way, so a run's spans share one trace
/// whatever language its workers and its parent are in.
pub fn run_trace_ids(run_id: &str) -> ([u8; 16], [u8; 8]) {
    use sha2::{Digest, Sha256};
    let hash = Sha256::digest(run_id.as_bytes());
    let mut trace = [0u8; 16];
    let mut span = [0u8; 8];
    trace.copy_from_slice(&hash[..16]);
    span.copy_from_slice(&hash[16..24]);
    (trace, span)
}

#[cfg(feature = "opentelemetry")]
fn run_id(ctx: &InterceptorContext) -> Option<&str> {
    ctx.metadata
        .get("run_id")
        .map(String::as_str)
        .filter(|id| !id.is_empty())
}

/// The span an execution runs in when a [`TracingInterceptor`] is in the
/// chain: `task.<name>` for a task attempt and `actor.<name>` for an actor
/// operation, with the attributes every Orcher SDK gives them. A workflow
/// activation gets none: the run's one span, `workflow.<type>`, is sent when
/// the run ends, as in Go and TypeScript.
pub(crate) fn execution_span(ctx: &InterceptorContext) -> tracing::Span {
    use orcher_sdk_core::interceptor::OperationType;
    let of_workflow = ctx.metadata.get("workflow_id").map(String::as_str);
    let of_run = ctx.metadata.get("run_id").map(String::as_str);
    let span = match ctx.operation_type {
        OperationType::Workflow => return tracing::Span::none(),
        OperationType::Task => tracing::info_span!(
            "orcher.execution",
            otel.name = %format_args!("task.{}", LogText(&ctx.operation_name)),
            orcher.task.name = %LogText(&ctx.operation_name),
            orcher.task.id = %LogText(&ctx.operation_id),
            orcher.task.attempt = ctx.attempt,
            orcher.workflow.id = of_workflow.map(|v| tracing::field::display(LogText(v))),
            orcher.workflow.run_id = of_run.map(|v| tracing::field::display(LogText(v))),
            error = tracing::field::Empty,
        ),
        OperationType::Actor => tracing::info_span!(
            "orcher.execution",
            otel.name = %format_args!("actor.{}", LogText(&ctx.operation_name)),
            orcher.actor.name = %LogText(&ctx.operation_name),
            orcher.actor.key = %LogText(&ctx.operation_id),
            error = tracing::field::Empty,
        ),
    };
    #[cfg(feature = "opentelemetry")]
    if let Some(run_id) = run_id(ctx) {
        use tracing_opentelemetry::OpenTelemetrySpanExt;
        // No OpenTelemetry layer, or the span is off: nothing to join.
        let _ = span.set_parent(otel::run_context(run_id));
    }
    span
}

/// One OpenTelemetry trace for each workflow run, with the `opentelemetry`
/// feature.
#[cfg(feature = "opentelemetry")]
pub mod otel {
    pub use super::super::otel_metrics::MetricsInterceptor;
    use super::run_trace_ids;
    use opentelemetry::trace::{
        Span as _, SpanContext, SpanId, Status, TraceContextExt, TraceFlags, TraceId, TraceState,
        Tracer as _,
    };
    use opentelemetry::{Context, KeyValue};
    use opentelemetry_sdk::trace::{IdGenerator, RandomIdGenerator};
    use std::cell::Cell;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, SystemTime};

    thread_local! {
        static NEXT_IDS: Cell<Option<(TraceId, SpanId)>> = const { Cell::new(None) };
    }

    static GENERATOR_MADE: AtomicBool = AtomicBool::new(false);

    /// Gives each workflow run's span the IDs of
    /// [`run_trace_ids`](super::run_trace_ids), as every Orcher SDK does,
    /// and every other span random ones. Install it on the tracer provider
    /// that `opentelemetry::global` serves:
    ///
    /// ```rust,ignore
    /// let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
    ///     .with_id_generator(orcher_sdk::interceptor::otel::RunIdGenerator::new())
    ///     .build();
    /// opentelemetry::global::set_tracer_provider(provider);
    /// ```
    ///
    /// Without it, the run's span gets a random span ID under a parent with
    /// the run's IDs: the trace is still the run's, but the span the other
    /// SDKs' spans name as their parent is not the one this SDK sends.
    #[derive(Debug)]
    pub struct RunIdGenerator {
        random: RandomIdGenerator,
    }

    impl RunIdGenerator {
        /// Create the generator.
        pub fn new() -> Self {
            GENERATOR_MADE.store(true, Ordering::Relaxed);
            Self {
                random: RandomIdGenerator::default(),
            }
        }
    }

    impl Default for RunIdGenerator {
        fn default() -> Self {
            Self::new()
        }
    }

    impl IdGenerator for RunIdGenerator {
        fn new_trace_id(&self) -> TraceId {
            NEXT_IDS
                .with(Cell::get)
                .map(|(trace, _)| trace)
                .unwrap_or_else(|| self.random.new_trace_id())
        }

        fn new_span_id(&self) -> SpanId {
            NEXT_IDS
                .with(Cell::get)
                .map(|(_, span)| span)
                .unwrap_or_else(|| self.random.new_span_id())
        }
    }

    fn ids(run_id: &str) -> (TraceId, SpanId) {
        let (trace, span) = run_trace_ids(run_id);
        (TraceId::from_bytes(trace), SpanId::from_bytes(span))
    }

    /// A context whose parent is the run's span, for the spans of the run's
    /// activations and tasks.
    pub(crate) fn run_context(run_id: &str) -> Context {
        let (trace, span) = ids(run_id);
        Context::new().with_remote_span_context(SpanContext::new(
            trace,
            span,
            TraceFlags::SAMPLED,
            true,
            TraceState::default(),
        ))
    }

    /// Send the run's span, from the run's start to now, through the global
    /// tracer provider.
    pub(crate) fn send_run_span(
        run_id: &str,
        workflow_id: &str,
        workflow_type: &str,
        outcome: &str,
        error: Option<&str>,
        took: Duration,
    ) {
        let tracer = opentelemetry::global::tracer("orcher");
        let end = SystemTime::now();
        let builder = tracer
            .span_builder(format!("workflow.{workflow_type}"))
            .with_start_time(end.checked_sub(took).unwrap_or(end))
            .with_attributes([
                KeyValue::new("orcher.workflow.id", workflow_id.to_string()),
                KeyValue::new("orcher.workflow.run_id", run_id.to_string()),
                KeyValue::new("orcher.workflow.type", workflow_type.to_string()),
                KeyValue::new("orcher.outcome", outcome.to_string()),
            ]);
        let mut span = if GENERATOR_MADE.load(Ordering::Relaxed) {
            NEXT_IDS.with(|next| next.set(Some(ids(run_id))));
            let span = tracer.build_with_context(builder, &Context::new());
            NEXT_IDS.with(|next| next.set(None));
            span
        } else {
            tracer.build_with_context(builder, &run_context(run_id))
        };
        match (outcome, error) {
            (_, Some(message)) => span.set_status(Status::error(message.to_string())),
            ("completed", None) => span.set_status(Status::Ok),
            // Cancelled or restarted fresh: neither a success nor an error.
            _ => {}
        }
        span.end_with_timestamp(end);
    }
}

#[cfg(feature = "opentelemetry")]
fn run_span(ctx: &InterceptorContext, error: Option<&str>, duration_ms: u64) {
    use orcher_sdk_core::interceptor::OperationType;
    if ctx.operation_type != OperationType::Workflow {
        return;
    }
    let Some(run_id) = run_id(ctx) else { return };
    let outcome = ctx
        .metadata
        .get("outcome")
        .map(String::as_str)
        .unwrap_or(if error.is_some() {
            "failed"
        } else {
            "completed"
        });
    otel::send_run_span(
        run_id,
        &ctx.operation_id,
        &ctx.operation_name,
        outcome,
        error,
        std::time::Duration::from_millis(duration_ms),
    );
}

impl InterceptorHook for TracingInterceptor {
    fn name(&self) -> &str {
        "tracing"
    }

    // The worker calls these inside the execution's span, so the events are
    // its first and last.

    fn before_execution(&self, ctx: &InterceptorContext) {
        tracing::debug!(
            operation = %LogText(&ctx.operation_type),
            id = %LogText(&ctx.operation_id),
            "Execution started"
        );
    }

    fn after_execution(&self, ctx: &InterceptorContext, duration_ms: u64) {
        #[cfg(feature = "opentelemetry")]
        run_span(ctx, None, duration_ms);
        tracing::debug!(
            operation = %LogText(&ctx.operation_type),
            id = %LogText(&ctx.operation_id),
            duration_ms = duration_ms,
            "Execution completed"
        );
    }

    fn on_error(&self, ctx: &InterceptorContext, error: &str, duration_ms: u64) {
        tracing::Span::current().record("error", error);
        #[cfg(feature = "opentelemetry")]
        run_span(ctx, Some(error), duration_ms);
        tracing::debug!(
            operation = %LogText(&ctx.operation_type),
            id = %LogText(&ctx.operation_id),
            duration_ms = duration_ms,
            error = %LogText(error),
            "Execution failed"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_ids_are_the_sha256_of_the_run_id() {
        // sha256("run-1"), as Go and Python make them.
        let (trace, span) = run_trace_ids("run-1");
        let hex = |b: &[u8]| b.iter().map(|x| format!("{x:02x}")).collect::<String>();
        assert_eq!(hex(&trace), "4e65d3fbe8ad6535681b021b30785b12");
        assert_eq!(hex(&span), "b6c0e3f8878859a4");
    }

    #[cfg(feature = "opentelemetry")]
    #[test]
    fn a_run_is_one_trace_whose_span_is_the_parent_of_its_tasks() {
        use crate::interceptor::InterceptorChain;
        use opentelemetry::trace::{SpanId, TraceId, TracerProvider as _};
        use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
        use tracing_subscriber::layer::SubscriberExt;

        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_id_generator(otel::RunIdGenerator::new())
            .with_simple_exporter(exporter.clone())
            .build();
        opentelemetry::global::set_tracer_provider(provider.clone());
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));

        let mut chain = InterceptorChain::new();
        chain.add(TracingInterceptor::new());
        let mut run = InterceptorContext::workflow("order-7", "order", 1, "default", "q");
        run.metadata.insert("run_id".into(), "run-1".into());
        let mut task = InterceptorContext::task("t-1", "charge", 1, "default", "q");
        task.metadata.insert("run_id".into(), "run-1".into());
        task.metadata.insert("workflow_id".into(), "order-7".into());

        tracing::subscriber::with_default(subscriber, || {
            let span = chain.execution_span(&task);
            span.in_scope(|| {
                chain.before_execution(&task);
                chain.after_execution(&task, 5);
            });
            drop(span);
            // The workflow's own code opens a span: it joins the run's trace.
            let span = chain.execution_span(&run);
            tokio_test::block_on(chain.in_run_trace(&run, async {
                drop(tracing::info_span!("reserve stock"));
            }));
            drop(span);
            run.metadata.insert("outcome".into(), "completed".into());
            let span = chain.execution_span(&run);
            span.in_scope(|| chain.after_execution(&run, 5_000));
            drop(span);
        });
        provider.force_flush().unwrap();

        let (trace, span_id) = run_trace_ids("run-1");
        let (trace, span_id) = (TraceId::from_bytes(trace), SpanId::from_bytes(span_id));
        let spans = exporter.get_finished_spans().unwrap();
        let own = spans.iter().find(|s| s.name == "reserve stock").unwrap();
        let workflow = spans.iter().find(|s| s.name == "workflow.order").unwrap();
        assert_eq!(workflow.span_context.trace_id(), trace);
        assert_eq!(workflow.span_context.span_id(), span_id);
        assert_eq!(workflow.parent_span_id, SpanId::INVALID);
        let took = workflow
            .end_time
            .duration_since(workflow.start_time)
            .unwrap();
        assert!(took >= std::time::Duration::from_secs(5));

        let executions: Vec<_> = spans
            .iter()
            .filter(|s| s.name != "workflow.order" && s.name != "reserve stock")
            .collect();
        // The workflow code's own span is under the run's.
        assert_eq!(own.span_context.trace_id(), trace);
        assert_eq!(own.parent_span_id, span_id);

        // The task's span, under the run's; a workflow activation has none.
        assert_eq!(executions.len(), 1);
        let task = executions[0];
        assert_eq!(task.name, "task.charge");
        assert_eq!(task.span_context.trace_id(), trace);
        assert_eq!(task.parent_span_id, span_id);
        let attribute = |key: &str| {
            task.attributes
                .iter()
                .find(|kv| kv.key.as_str() == key)
                .map(|kv| kv.value.to_string())
        };
        assert_eq!(attribute("orcher.task.name").as_deref(), Some("charge"));
        assert_eq!(attribute("orcher.task.id").as_deref(), Some("t-1"));
        assert_eq!(attribute("orcher.task.attempt").as_deref(), Some("1"));
        assert_eq!(attribute("orcher.workflow.id").as_deref(), Some("order-7"));
        assert_eq!(
            attribute("orcher.workflow.run_id").as_deref(),
            Some("run-1")
        );
    }
}
