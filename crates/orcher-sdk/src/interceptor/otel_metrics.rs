//! The worker's metrics through OpenTelemetry, as in the other Orcher SDKs.

use super::metric_names as names;
use opentelemetry::metrics::{Counter, Histogram, Meter, MeterProvider};
use opentelemetry::KeyValue;
use orcher_sdk_core::interceptor::{InterceptorContext, InterceptorHook, OperationType};

/// The name of this instrumentation.
const SCOPE: &str = "orcher-sdk";

const WORKFLOW_TYPE: &str = "orcher.workflow.type";
const TASK_NAME: &str = "orcher.task.name";
const ACTOR_NAME: &str = "orcher.actor.name";
const ACTOR_OPERATION: &str = "orcher.actor.operation";
const OUTCOME: &str = "orcher.outcome";

const LONG_DURATIONS: [f64; 14] = [
    0.1,
    0.5,
    1.0,
    5.0,
    10.0,
    30.0,
    60.0,
    300.0,
    900.0,
    3600.0,
    4.0 * 3600.0,
    24.0 * 3600.0,
    7.0 * 24.0 * 3600.0,
    30.0 * 24.0 * 3600.0,
];
const SHORT_DURATIONS: [f64; 16] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 300.0, 1800.0,
    3600.0,
];

/// Measures one kind of execution.
struct Instruments {
    started: Counter<u64>,
    completed: Counter<u64>,
    failed: Counter<u64>,
    duration: Histogram<f64>,
}

impl Instruments {
    fn new(meter: &Meter, name: &str, what: &str, bounds: &[f64]) -> Self {
        let counter = |suffix: &str, verb: &str| {
            meter
                .u64_counter(format!("orcher.worker.{name}.{suffix}"))
                .with_description(format!("{verb} {what}"))
                .build()
        };
        Self {
            started: counter("started", "Started"),
            completed: counter("completed", "Completed"),
            failed: counter("failed", "Failed"),
            duration: meter
                .f64_histogram(format!("orcher.worker.{name}.duration"))
                .with_description(format!("How long {what} took"))
                .with_unit("s")
                .with_boundaries(bounds.to_vec())
                .build(),
        }
    }

    fn end(&self, which: &[KeyValue], duration_ms: u64, outcome: &str) {
        match outcome {
            "completed" => self.completed.add(1, which),
            "failed" => self.failed.add(1, which),
            _ => {}
        }
        let mut with_outcome = which.to_vec();
        with_outcome.push(KeyValue::new(OUTCOME, outcome.to_string()));
        self.duration
            .record(duration_ms as f64 / 1000.0, &with_outcome);
    }
}

/// Counts and times what a worker runs, through OpenTelemetry:
///
/// ```text
/// orcher.worker.workflow.started, .completed, .failed         by workflow type
/// orcher.worker.workflow.duration                             and outcome
/// orcher.worker.task.started, .completed, .failed, .retry     by task name
/// orcher.worker.task.duration                                 and outcome
/// orcher.worker.actor.operation.started, .completed, .failed  by actor and operation
/// orcher.worker.actor.operation.duration                      and outcome
/// ```
///
/// The names, attributes and histogram buckets are the ones Go's
/// `orcherotel.NewMetricsInterceptor` and TypeScript's `metricsInterceptor`
/// from `@orcher/otel` use, so one dashboard serves workers in every SDK.
/// Durations are in seconds. A workflow is counted and timed once per run,
/// waits included, however often its code is replayed. A task counts per
/// attempt, and retry counts those after the first. The outcome is
/// completed, failed, cancelled or restarted_fresh; the last two are counted
/// as neither completed nor failed. No metric carries a workflow ID.
///
/// Rust workers don't run interceptors around actor operations yet, so the
/// `orcher.worker.actor.operation.*` metrics stay empty until they do.
///
/// ```rust,ignore
/// use orcher_sdk::interceptor::otel::MetricsInterceptor;
///
/// let worker = WorkerBuilder::new()
///     .interceptor(MetricsInterceptor::new()) // opentelemetry::global's provider
///     .build()
///     .await?;
/// ```
pub struct MetricsInterceptor {
    workflows: Instruments,
    tasks: Instruments,
    operations: Instruments,
    retries: Counter<u64>,
}

impl MetricsInterceptor {
    /// Measures with the meter provider that `opentelemetry::global` serves.
    pub fn new() -> Self {
        Self::with_meter(opentelemetry::global::meter(SCOPE))
    }

    /// Measures with the given meter provider.
    pub fn with_meter_provider(provider: &impl MeterProvider) -> Self {
        Self::with_meter(provider.meter(SCOPE))
    }

    fn with_meter(meter: Meter) -> Self {
        Self {
            workflows: Instruments::new(&meter, "workflow", "workflow runs", &LONG_DURATIONS),
            tasks: Instruments::new(&meter, "task", "task attempts", &SHORT_DURATIONS),
            operations: Instruments::new(
                &meter,
                "actor.operation",
                "actor operations",
                &SHORT_DURATIONS,
            ),
            retries: meter
                .u64_counter(names::TASK_RETRY)
                .with_description("Task attempts after the first")
                .build(),
        }
    }

    fn which<'a>(&'a self, ctx: &InterceptorContext) -> (&'a Instruments, Vec<KeyValue>) {
        let name = ctx.operation_name.clone();
        match ctx.operation_type {
            OperationType::Workflow => (&self.workflows, vec![KeyValue::new(WORKFLOW_TYPE, name)]),
            OperationType::Task => (&self.tasks, vec![KeyValue::new(TASK_NAME, name)]),
            OperationType::Actor => {
                let mut which = vec![KeyValue::new(ACTOR_NAME, name)];
                if let Some(operation) = ctx.metadata.get("operation") {
                    which.push(KeyValue::new(ACTOR_OPERATION, operation.clone()));
                }
                (&self.operations, which)
            }
        }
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
        let (instruments, which) = self.which(ctx);
        instruments.started.add(1, &which);
        if ctx.operation_type == OperationType::Task && ctx.attempt > 1 {
            self.retries.add(1, &which);
        }
    }

    fn after_execution(&self, ctx: &InterceptorContext, duration_ms: u64) {
        let (instruments, which) = self.which(ctx);
        let outcome = ctx
            .metadata
            .get("outcome")
            .map(String::as_str)
            .filter(|outcome| matches!(*outcome, "cancelled" | "restarted_fresh"))
            .unwrap_or("completed");
        instruments.end(&which, duration_ms, outcome);
    }

    fn on_error(&self, ctx: &InterceptorContext, _error: &str, duration_ms: u64) {
        let (instruments, which) = self.which(ctx);
        instruments.end(&which, duration_ms, "failed");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
    use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};

    fn sums(exporter: &InMemoryMetricExporter) -> std::collections::BTreeMap<String, u64> {
        let mut found = std::collections::BTreeMap::new();
        for resource in exporter.get_finished_metrics().unwrap() {
            for scope in resource.scope_metrics() {
                for metric in scope.metrics() {
                    let total = match metric.data() {
                        AggregatedMetrics::U64(MetricData::Sum(sum)) => {
                            sum.data_points().map(|p| p.value()).sum()
                        }
                        AggregatedMetrics::F64(MetricData::Histogram(h)) => {
                            h.data_points().map(|p| p.count()).sum()
                        }
                        _ => 0,
                    };
                    *found.entry(metric.name().to_string()).or_default() += total;
                }
            }
        }
        found
    }

    #[test]
    fn counts_and_times_under_the_shared_names() {
        let exporter = InMemoryMetricExporter::default();
        let provider = SdkMeterProvider::builder()
            .with_reader(PeriodicReader::builder(exporter.clone()).build())
            .build();
        let m = MetricsInterceptor::with_meter_provider(&provider);

        let wf = InterceptorContext::workflow("wf-1", "Order", 1, "default", "q");
        let mut cancelled = InterceptorContext::workflow("wf-2", "Order", 1, "default", "q");
        cancelled
            .metadata
            .insert("outcome".into(), "cancelled".into());
        let task = InterceptorContext::task("t-1", "Charge", 1, "default", "q");
        let retry = InterceptorContext::task("t-1", "Charge", 2, "default", "q");

        m.before_execution(&wf);
        m.after_execution(&wf, 1500);
        m.before_execution(&cancelled);
        m.after_execution(&cancelled, 500);
        m.before_execution(&task);
        m.on_error(&task, "boom", 10);
        m.before_execution(&retry);
        m.after_execution(&retry, 20);
        provider.force_flush().unwrap();

        let got = sums(&exporter);
        assert_eq!(got[names::WORKFLOW_STARTED], 2);
        assert_eq!(got[names::WORKFLOW_COMPLETED], 1);
        assert!(!got.contains_key(names::WORKFLOW_FAILED));
        assert_eq!(got[names::WORKFLOW_DURATION], 2);
        assert_eq!(got[names::TASK_STARTED], 2);
        assert_eq!(got[names::TASK_COMPLETED], 1);
        assert_eq!(got[names::TASK_FAILED], 1);
        assert_eq!(got[names::TASK_RETRY], 1);
        assert_eq!(got[names::TASK_DURATION], 2);

        // No metric carries a workflow ID.
        for resource in exporter.get_finished_metrics().unwrap() {
            let text = format!("{resource:?}");
            assert!(!text.contains("wf-1"), "{text}");
        }
    }
}
