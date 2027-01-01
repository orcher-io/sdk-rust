//! Interceptor framework for cross-cutting concerns.
//!
//! Provides `InterceptorChain` for managing interceptors, and built-in
//! interceptors for logging, metrics, and tracing.
//!
//! ## Usage
//!
//! ```rust,no_run
//! # use orcher_sdk::prelude::*;
//! # use orcher_sdk::interceptor::{InterceptorChain, LoggingInterceptor, MetricsInterceptor, TracingInterceptor};
//! # async fn example() -> Result<()> {
//! let service = Worker::builder()
//!     .server_url("http://localhost:50051")
//!     .task_queue("orders")
//!     .interceptor(LoggingInterceptor::new())
//!     .interceptor(MetricsInterceptor::new())
//!     .interceptor(TracingInterceptor::new())
//!     .build()
//!     .await?;
//! # Ok(())
//! # }
//! ```

mod chain;
mod logging;
mod metrics;
#[cfg(feature = "opentelemetry")]
mod otel_metrics;
mod tracing_interceptor;

pub use chain::InterceptorChain;
pub use logging::LoggingInterceptor;
pub use metrics::{names as metric_names, ExecutionStats, MetricsInterceptor, MetricsSnapshot};
#[cfg(feature = "opentelemetry")]
pub use tracing_interceptor::otel;
pub use tracing_interceptor::{run_trace_ids, TracingInterceptor};

pub use orcher_sdk_core::interceptor::{InterceptorContext, InterceptorHook, OperationType};
