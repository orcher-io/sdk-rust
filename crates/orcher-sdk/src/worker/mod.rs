//! Workers: processes that poll the orchestrator and run workflows and tasks.
//!
//! A [`Worker`] polls one task queue, runs the registered workflow and task
//! handlers within its concurrency limits, reports results, and shuts down
//! without dropping results it already holds.
//!
//! ## Example
//!
//! ```rust,no_run
//! use orcher_sdk::prelude::*;
//!
//! #[tokio::main]
//! async fn main() -> Result<()> {
//!     // Configure a worker for one task queue.
//!     let service = Worker::builder()
//!         .server_url("http://localhost:50051")
//!         .namespace("default")
//!         .task_queue("my-queue")
//!         .max_concurrent_workflows(10)
//!         .max_concurrent_tasks(20)
//!         .build()
//!         .await?;
//!
//!     // Runs until shutdown.
//!     service.run().await?;
//!
//!     Ok(())
//! }
//! ```
//!
//! ## Architecture
//!
//! The worker host (`orcher-sdk-host`, shared with the Python and TypeScript
//! SDKs) does the polling and all gRPC traffic, worker registration,
//! sessions, actor registration and shutdown; it hands work over by pull, as
//! encoded protocol messages. This crate decodes them with its own generated
//! code and runs the handlers, through [`ExecutionRuntime`]: workflow
//! activations as the kernel protocol carries them, tasks and actor
//! operations as host messages.

mod activation;
mod builder;
mod live_runs;
mod pressure;
mod run_hooks;
pub mod runtime;

#[cfg(test)]
mod replay_tests;

#[cfg(feature = "auto-register")]
pub mod registry;

#[cfg(not(feature = "auto-register"))]
mod registry;

use crate::log_text::LogText;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;

pub mod registration;

pub use builder::WorkerBuilder;
pub use live_runs::MAX_LIVE_RUNS_ENV;
pub use orcher_sdk_core::PressureLimits;
pub use orcher_sdk_core::Transport;
pub use registry::Registry;
pub use runtime::{ExecutionRuntime, RuntimeConfig, RuntimeStats};

use crate::interceptor::InterceptorChain;
use tracing::Instrument;

use crate::error::{Error, Result};

#[cfg(feature = "auto-register")]
use orcher_proto::host::v1::{actor_result, ActorMode, ActorOperation, ActorResult};
use orcher_proto::host::v1::{task_outcome, TaskAssignment};
use orcher_proto::prost::Message;
use orcher_sdk_core::observability::WireMetricsSnapshot;
use orcher_sdk_core::{EncodedHost, Host, HostConfig, Registrations};

/// Health status of a worker, as reported by [`Worker::get_health`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthStatus {
    /// Operating normally.
    Healthy,
    /// Running, but with problems such as an elevated error rate.
    Degraded,
    /// Not functioning properly.
    Unhealthy,
}

impl std::fmt::Display for HealthStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Healthy => write!(f, "HEALTHY"),
            Self::Degraded => write!(f, "DEGRADED"),
            Self::Unhealthy => write!(f, "UNHEALTHY"),
        }
    }
}

/// Health report for a worker.
#[derive(Debug, Clone)]
pub struct HealthReport {
    /// Overall health status.
    pub status: HealthStatus,
    /// Human-readable explanation of the status.
    pub message: String,
    /// Execution statistics the status was derived from.
    pub stats: RuntimeStats,
}

/// Runs workflows and tasks for one task queue.
///
/// A worker polls the orchestrator for work, executes the registered workflow,
/// task and actor handlers, and reports results back. The worker host does the
/// polling and gRPC; [`ExecutionRuntime`] stores and runs the handlers.
///
/// Create one with [`WorkerBuilder`], start it with [`run()`](Worker::run), and
/// stop it gracefully with [`shutdown()`](Worker::shutdown).
///
/// ## Example
///
/// ```rust,no_run
/// # use orcher_sdk::prelude::*;
/// # async fn example() -> Result<()> {
/// let service = Worker::builder()
///     .server_url("http://localhost:50051")
///     .task_queue("orders")
///     .max_concurrent_workflows(50)
///     .build()
///     .await?;
///
/// service.run().await?;
/// # Ok(())
/// # }
/// ```
pub struct Worker {
    config: WorkerConfig,

    /// Owns the handlers and executes them.
    runtime: Arc<ExecutionRuntime>,

    /// Workflow, task and actor handlers registered with this worker.
    registry: Arc<RwLock<Registry>>,

    /// Invokes actor operation handlers.
    #[cfg(feature = "auto-register")]
    actor_executor: Option<Arc<crate::actor::ActorExecutor>>,

    /// ID of this worker instance, sent at worker registration.
    #[allow(dead_code)]
    service_id: String,

    /// Broadcasting on this tells every listener to stop.
    shutdown_tx: tokio::sync::broadcast::Sender<()>,

    /// When the worker was created; the baseline for health checks before
    /// the first success.
    started_at: std::time::Instant,

    /// Hooks run around every execution, for logging, metrics and tracing.
    interceptor_chain: Arc<InterceptorChain>,

    /// The worker host once [`run`](Self::run) has started it, kept after it
    /// stops so its wire measurements stay readable.
    host: std::sync::Mutex<Option<Host>>,
}

/// Configuration for a [`Worker`].
#[derive(Clone)]
#[non_exhaustive]
pub struct WorkerConfig {
    /// Server URL, for example `http://localhost:50051`.
    ///
    /// Defaults to the `ORCHER_SERVER_URL` environment variable, else
    /// `http://localhost:50051`. An empty value counts as not set.
    pub server_url: String,

    /// Namespace. Defaults to the `ORCHER_NAMESPACE` environment variable,
    /// else `"default"`. An empty value counts as not set.
    pub namespace: String,

    /// Task queue to poll.
    pub task_queue: String,

    /// Identity reported to the server, for observability.
    pub identity: String,

    /// Maximum concurrent workflow executions (default: 100).
    pub max_concurrent_workflows: usize,

    /// Maximum concurrent task executions (default: 200).
    pub max_concurrent_tasks: usize,

    /// Number of concurrent workflow pollers (default: 4)
    pub workflow_poller_count: usize,

    /// Number of concurrent task pollers (default: 4)
    pub task_poller_count: usize,

    /// Number of concurrent actor operation pollers (default: 4)
    pub actor_poller_count: usize,

    /// Maximum concurrent actor operation executions (default: 100)
    pub max_concurrent_actor_operations: usize,

    /// Has no effect: the worker holds long polls open.
    #[deprecated(since = "0.19.0", note = "has no effect: workers hold long polls open")]
    pub poll_interval: Duration,

    /// Interval of the worker and actor registration heartbeats (default: 10 seconds).
    pub heartbeat_interval: Duration,

    /// Organization to act for (optional).
    ///
    /// When set, requests carry it in the `X-Organization-Id` header, which the
    /// server uses for organization-level quotas and billing attribution.
    pub organization_id: Option<String>,

    /// API key that authenticates with the server (optional).
    ///
    /// When set, every gRPC request carries an `authorization: Bearer <key>` header.
    /// Obtain a key by registering a service with the orchestrator.
    /// Defaults to the `ORCHER_API_KEY` environment variable; an empty key
    /// counts as not set.
    pub api_key: Option<String>,

    /// Send no API key on any call the worker makes, also when
    /// `ORCHER_API_KEY` is set (default: false). Set it with
    /// [`WorkerBuilder::no_api_key`](crate::worker::WorkerBuilder::no_api_key).
    pub no_api_key: bool,

    /// Codec chain applied to every payload the worker sends to the engine
    /// and removed from every payload it receives (optional).
    ///
    /// It must match the codec chain of the clients that start and call the
    /// worker's workflows.
    pub codec_chain: Option<Arc<crate::payload::codec::CodecChain>>,

    /// Whether payloads the codec chain did not produce are refused. See
    /// [`WorkerBuilder::reject_unencrypted`](crate::WorkerBuilder::reject_unencrypted).
    pub reject_unencrypted: bool,

    /// Encryption of every payload. See [`WorkerBuilder::encryption`](crate::WorkerBuilder::encryption).
    pub encryption: Option<crate::Encryption>,

    /// Compression of every payload. See [`WorkerBuilder::compression`](crate::WorkerBuilder::compression).
    pub compression: Option<crate::Compression>,

    /// The code release this worker is running (optional).
    ///
    /// Sent on every poll and at registration; the server binds an execution to
    /// the version that first claims it. The value is opaque: it is never parsed
    /// or ordered. Defaults to the `ORCHER_VERSION_ID` environment variable.
    pub version_id: Option<String>,

    /// TLS settings (default: None).
    ///
    /// `None` follows the URL scheme: `https://` connects over TLS verified
    /// against the system trust store, `http://` in plaintext. Set it to trust a
    /// private CA, present a client certificate (mTLS) or override the server
    /// name. It applies to every connection the worker opens: workflow, task
    /// and actor polling, and worker registration.
    pub tls: Option<crate::client::ClientTlsConfig>,

    /// Maximum number of concurrent worker sessions (default: 10).
    ///
    /// Sessions pin a series of tasks to a single worker. Each session
    /// occupies one slot. When all slots are in use, the worker that picked up
    /// a `create_session()` waits for one of its own slots to be released, up
    /// to the session's creation timeout; it does not pass the creation on to
    /// another worker. If none frees in time, `create_session()` returns
    /// `TaskFailed`.
    pub max_sessions: usize,

    /// How long a stopping worker lets the work it is running finish before
    /// handing what is left back to the engine (default: 30 seconds).
    pub shutdown_grace_time: Duration,

    /// How many runs' workflow code the worker keeps suspended between
    /// activations ("live runs"; default: the `ORCHER_MAX_LIVE_RUNS`
    /// environment variable, else 0, none). Unless the code sets the number,
    /// the worker builder refuses a variable that is not a whole number of at
    /// least 0.
    ///
    /// A run held goes on from where its code waited when its next outcome
    /// comes, instead of running its code again from the start over its whole
    /// history, so an activation costs the same however long the run.
    /// sdk-core decides which runs are held: with more runs active than the
    /// limit, the ones it holds stay held while they are active, and a held
    /// run gives its place to another only once idle for a minute. A run not
    /// held runs its code from the start, as every activation does with none
    /// held. A held run keeps its code's memory between activations.
    pub max_live_runs: usize,

    /// The limits over which the worker stops claiming new work (default:
    /// none): how late the async runtime runs a ready task and how many
    /// tasks wait in its global queue, which the worker measures every second,
    /// and the process's memory and share of the machine's CPU, which
    /// sdk-core samples. Work in hand goes on, and claiming resumes once every
    /// signal is back under 80% of its limit.
    pub pressure_limits: PressureLimits,

    /// How the worker receives its work (default: [`Transport::Poll`]):
    /// long-polling the engine, or one stream per worker process on which the
    /// engine pushes work, which falls back to polling when the engine does
    /// not serve it.
    pub transport: Transport,
}

impl Default for WorkerConfig {
    #[allow(deprecated)]
    fn default() -> Self {
        let identity = format!("orcher-rust-{}", uuid::Uuid::new_v4());
        Self {
            server_url: crate::environment::server_url(""),
            namespace: crate::environment::namespace(""),
            task_queue: "default".to_string(),
            identity,
            max_concurrent_workflows: 100,
            max_concurrent_tasks: 200,
            workflow_poller_count: 4,
            task_poller_count: 4,
            actor_poller_count: 4,
            max_concurrent_actor_operations: 100,
            poll_interval: Duration::from_millis(100),
            heartbeat_interval: Duration::from_secs(10),
            organization_id: None,
            api_key: None, // ORCHER_API_KEY, read when the worker is built
            no_api_key: false,
            codec_chain: None,
            reject_unencrypted: false,
            encryption: None,
            compression: None,
            // The release is normally set by the deployment, so read it from
            // the environment rather than requiring a builder call.
            version_id: std::env::var("ORCHER_VERSION_ID")
                .ok()
                .filter(|v| !v.trim().is_empty()),
            max_sessions: 10,
            shutdown_grace_time: Duration::from_secs(30),
            max_live_runs: live_runs::max_live_runs_from_env(),
            pressure_limits: PressureLimits::new(),
            transport: Transport::default(),
            tls: None,
        }
    }
}

impl WorkerConfig {
    /// Creates the default configuration, which reads `ORCHER_VERSION_ID`
    /// from the environment.
    pub fn from_env() -> Self {
        Self::default()
    }
}

impl std::fmt::Debug for WorkerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerConfig")
            .field("server_url", &self.server_url)
            .field("namespace", &self.namespace)
            .field("task_queue", &self.task_queue)
            .field("identity", &self.identity)
            .field("max_concurrent_workflows", &self.max_concurrent_workflows)
            .field("max_concurrent_tasks", &self.max_concurrent_tasks)
            .field("workflow_poller_count", &self.workflow_poller_count)
            .field("task_poller_count", &self.task_poller_count)
            .field("actor_poller_count", &self.actor_poller_count)
            .field(
                "max_concurrent_actor_operations",
                &self.max_concurrent_actor_operations,
            )
            .field("heartbeat_interval", &self.heartbeat_interval)
            .field("organization_id", &self.organization_id)
            .field("tls", &self.tls)
            .field("api_key", &self.api_key.as_ref().map(|_| "***"))
            .field(
                "codec_chain",
                &self
                    .codec_chain
                    .as_ref()
                    .map(|c| format!("<CodecChain len={}>", c.len())),
            )
            .field("reject_unencrypted", &self.reject_unencrypted)
            .field("version_id", &self.version_id)
            .field("max_live_runs", &self.max_live_runs)
            .field("pressure_limits", &self.pressure_limits)
            .field("transport", &self.transport)
            .field("shutdown_grace_time", &self.shutdown_grace_time)
            .finish()
    }
}

impl Worker {
    /// Returns a [`WorkerBuilder`], the usual way to create a worker.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// let builder = Worker::builder();
    /// ```
    pub fn builder() -> WorkerBuilder {
        WorkerBuilder::new()
    }

    /// The execution runtime, for registering handlers directly.
    pub fn runtime(&self) -> &Arc<ExecutionRuntime> {
        &self.runtime
    }

    /// The registry of workflow and task handlers, for inspection.
    pub fn registry(&self) -> &Arc<RwLock<Registry>> {
        &self.registry
    }

    /// The actor executor, if actors are registered.
    #[cfg(feature = "auto-register")]
    pub fn actor_executor(&self) -> Option<&Arc<crate::actor::ActorExecutor>> {
        self.actor_executor.as_ref()
    }

    /// The worker's configuration.
    pub fn config(&self) -> &WorkerConfig {
        &self.config
    }

    /// Returns a snapshot of execution counts: executed, succeeded and failed,
    /// for workflows and tasks.
    pub fn get_stats(&self) -> RuntimeStats {
        self.runtime.stats()
    }

    /// Returns the worker's health, derived from its error rate and the time
    /// since its last success.
    ///
    /// - **Healthy**: no executions yet, or an error rate of at most 10% and a
    ///   success within the last 30 s.
    /// - **Degraded**: error rate above 10%, or no success for over 30 s.
    /// - **Unhealthy**: error rate above 50%, or no success for over 60 s.
    pub fn get_health(&self) -> HealthReport {
        let stats = self.runtime.stats();
        let total = stats.workflows_executed + stats.tasks_executed;
        let failures = stats.workflows_failed + stats.tasks_failed;

        // Before the first success, measure from when the worker was created.
        let last_success = self.runtime.last_success_time();
        let secs_since_success = last_success
            .map(|t| t.elapsed().as_secs())
            .unwrap_or(self.started_at.elapsed().as_secs());

        let (status, message) = if total == 0 {
            (HealthStatus::Healthy, "No executions yet".to_string())
        } else {
            let error_rate = failures as f64 / total as f64;

            if error_rate > 0.5 || secs_since_success > 60 {
                (
                    HealthStatus::Unhealthy,
                    format!(
                        "Error rate: {:.1}%, last success: {}s ago",
                        error_rate * 100.0,
                        secs_since_success
                    ),
                )
            } else if error_rate > 0.1 || secs_since_success > 30 {
                (
                    HealthStatus::Degraded,
                    format!(
                        "Error rate: {:.1}%, last success: {}s ago",
                        error_rate * 100.0,
                        secs_since_success
                    ),
                )
            } else {
                (HealthStatus::Healthy, "Operating normally".to_string())
            }
        };

        HealthReport {
            status,
            message,
            stats,
        }
    }

    /// Requests a graceful shutdown.
    ///
    /// Signals [`run()`](Self::run) to stop the drivers, which first send the
    /// results they already hold. Call it from another task or a signal handler
    /// while `run()` is active; it returns immediately.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// # async fn example(service: std::sync::Arc<Worker>) -> Result<()> {
    /// // From a signal handler or another task:
    /// service.shutdown();
    /// # Ok(())
    /// # }
    /// ```
    pub fn shutdown(&self) {
        tracing::info!("Shutdown requested");
        let _ = self.shutdown_tx.send(());
    }

    /// What this worker's calls to the engine have done, by RPC method
    /// (calls, latency, outcomes, retries), and the work it has handed to its
    /// code and reported back. The same measurements every language SDK
    /// reports, to export as you like. `None` until [`run`](Self::run) has
    /// started the worker; still readable after it stops.
    pub fn wire_metrics(&self) -> Option<WireMetricsSnapshot> {
        self.host
            .lock()
            .ok()
            .and_then(|host| host.as_ref().map(Host::wire_metrics))
    }

    /// The configured TLS settings as sdk-core takes them. An `https://`
    /// address without any is verified against the system trust store by
    /// core itself.
    fn core_tls(&self) -> Option<orcher_sdk_core::TlsConfig> {
        self.config.tls.as_ref().map(crate::tls::to_core)
    }

    /// The worker host's configuration, from this worker's.
    fn host_config(&self) -> HostConfig {
        let c = &self.config;
        let mut config = HostConfig::new(&c.server_url, &c.task_queue)
            .with_namespace(&c.namespace)
            .with_identity(&c.identity)
            .with_concurrency(
                c.max_concurrent_workflows as u32,
                c.max_concurrent_tasks as u32,
                c.max_concurrent_actor_operations as u32,
            )
            .with_pollers(
                c.workflow_poller_count,
                c.task_poller_count,
                c.actor_poller_count,
            )
            .with_heartbeat_interval(c.heartbeat_interval)
            .with_max_sessions(c.max_sessions)
            .with_shutdown_grace(c.shutdown_grace_time)
            .with_live_runs(c.max_live_runs)
            .with_sdk("rust", env!("CARGO_PKG_VERSION"))
            // A workflow failure is marked non-retryable only when the
            // workflow code raised it so (see `workflow_failure`).
            .with_protocol_version(orcher_sdk_core::worker_protocol::WORKFLOW_FAILURE_RETRYABILITY)
            // New runs take the kernel's step ids, random values and child
            // ids; runs this SDK started before keep its own.
            .with_step_ids([
                orcher_sdk_core::StepIdScheme::Kernel,
                orcher_sdk_core::StepIdScheme::RustV0,
            ])
            // In a release check's activation no closure the history does not
            // record is run (`ClosureExecution`), so a worker with a release
            // takes part in checks of it.
            .with_verify_activations();
        if let Some(api_key) = c.api_key.as_ref().filter(|_| !c.no_api_key) {
            config = config.with_api_key(api_key);
        }
        if let Some(organization_id) = &c.organization_id {
            config = config.with_organization_id(organization_id);
        }
        if let Some(version_id) = &c.version_id {
            config = config.with_version_id(version_id);
        }
        if let Some(tls) = self.core_tls() {
            config = config.with_tls(tls);
        }
        if let Some(chain) = &c.codec_chain {
            let seal = orcher_sdk_core::payload::PayloadSeal::from(chain.clone());
            config.connection = config
                .connection
                .with_payload_seal(if c.reject_unencrypted {
                    seal.sealed_only()
                } else {
                    seal
                });
        }
        // The worker holds a run only when the activation says to and drops
        // the runs it is told to release (`live_runs`), so sdk-core decides
        // which runs are held.
        if c.max_live_runs > 0 {
            config = config.with_kernel_held_live_runs();
        }
        // Over any of these the worker claims no new work; the runtime's
        // delay and queue depth are what the worker reports (`pressure`).
        config
            .with_pressure_limits(c.pressure_limits)
            .with_transport(c.transport)
    }

    /// What the worker runs: the workflows and tasks in its runtime, and the
    /// actor operations in its registry.
    async fn registrations(&self) -> Registrations {
        #[allow(unused_mut)]
        let mut registrations = Registrations::new(
            self.runtime.workflow_types().await,
            self.runtime.task_types().await,
            [] as [&str; 0],
        );
        #[cfg(feature = "auto-register")]
        {
            let registry = self.registry.read().await;
            let mut handlers = Vec::new();
            for (actor, operations) in registry.actor_handlers() {
                for (operation, registration) in operations {
                    handlers.push(match registration.mode {
                        crate::actor::types::OperationMode::Shared => {
                            orcher_sdk_core::ActorHandler::shared(actor, operation)
                        }
                        crate::actor::types::OperationMode::Exclusive => {
                            orcher_sdk_core::ActorHandler::exclusive(actor, operation)
                        }
                    });
                }
            }
            registrations = registrations.with_actor_handlers(handlers);
        }
        registrations
    }

    /// Runs the worker until shutdown is requested.
    ///
    /// The worker host (`orcher-sdk-host`) polls for work, reports results,
    /// registers the worker and its actor handlers, and runs sessions; this
    /// runs the handlers for the work it hands over, as many at a time as
    /// the worker is configured for. On [`shutdown()`](Self::shutdown) the
    /// host stops claiming work, gives the work running its shutdown grace,
    /// hands back workflow activations still unanswered, and deregisters the
    /// worker.
    ///
    /// # Errors
    ///
    /// Returns [`WorkerError::StartupFailed`] if the worker cannot start:
    /// nothing is registered, the engine cannot be reached, or the actor
    /// service refuses the worker's actor handlers.
    ///
    /// [`WorkerError::StartupFailed`]: crate::error::WorkerError::StartupFailed
    pub async fn run(&self) -> Result<()> {
        // Listen before anything else: a shutdown asked for while the worker is
        // still starting would otherwise go unheard, and the worker would run on.
        let mut shutdown_rx = self.shutdown_tx.subscribe();

        tracing::info!(
            identity = %LogText(&self.config.identity),
            namespace = %LogText(&self.config.namespace),
            task_queue = %LogText(&self.config.task_queue),
            "Starting ORCHER Worker"
        );

        self.register_handlers_from_registry().await?;

        let host = tokio::select! {
            started = Host::start(self.host_config(), self.registrations().await) => {
                started.map_err(|e| {
                    Error::Worker(crate::error::WorkerError::StartupFailed(e.to_string()))
                })?
            }
            _ = shutdown_rx.recv() => {
                tracing::info!("Shutdown requested while the worker was starting");
                return Ok(());
            }
        };

        if let Ok(mut held) = self.host.lock() {
            *held = Some(host.clone());
        }
        let workflows = tokio::spawn(run_workflows(
            host.encoded(),
            Arc::clone(&self.runtime),
            Arc::clone(&self.interceptor_chain),
            self.config.max_concurrent_workflows,
            self.config.namespace.clone(),
        ));
        let tasks = tokio::spawn(run_tasks(
            host.encoded(),
            Arc::clone(&self.runtime),
            Arc::clone(&self.interceptor_chain),
            self.config.max_concurrent_tasks,
            self.config.namespace.clone(),
        ));
        #[cfg(feature = "auto-register")]
        let actors = self.actor_executor.clone().map(|executor| {
            tokio::spawn(run_actors(
                host.encoded(),
                executor,
                self.config.max_concurrent_actor_operations,
            ))
        });

        // The runtime's own signal, when sdk-core is to stop claiming work by
        // it: the process's CPU and memory it samples itself.
        let limits = &self.config.pressure_limits;
        let reporting =
            (limits.max_loop_delay.is_some() || limits.max_queue_depth.is_some()).then(|| {
                tokio::spawn(pressure::report_pressure(
                    host.clone(),
                    pressure::REPORT_EVERY,
                ))
            });

        tracing::info!(identity = %LogText(&self.config.identity), "Worker started");
        let _ = shutdown_rx.recv().await;
        tracing::info!("Shutdown signal received");

        if let Some(reporting) = reporting {
            reporting.abort();
        }
        // Drains: the pulls end once the host has handed over what it had and
        // the work running has had its grace.
        host.shutdown().await;
        let _ = workflows.await;
        let _ = tasks.await;
        self.runtime.release_held_runs();
        #[cfg(feature = "auto-register")]
        if let Some(actors) = actors {
            let _ = actors.await;
        }

        tracing::info!("Worker stopped");
        Ok(())
    }

    /// Copies the handlers collected in the registry into the runtime.
    async fn register_handlers_from_registry(&self) -> Result<()> {
        #[cfg(feature = "auto-register")]
        let registry = self.registry.read().await;

        #[cfg(feature = "auto-register")]
        {
            for name in registry.workflow_names() {
                if let Some(registration) = registry.get_workflow(name) {
                    if let Some(handler) = &registration.handler {
                        tracing::debug!(workflow_type = %LogText(&name), "Registering workflow handler");
                        self.runtime
                            .register_workflow_handler(name.to_string(), handler.clone())
                            .await;
                    }
                }
            }

            for name in registry.task_names() {
                if let Some(registration) = registry.get_task(name) {
                    if let Some(handler) = &registration.handler {
                        tracing::debug!(task_type = %LogText(&name), "Registering task handler");
                        self.runtime
                            .register_task_handler(name.to_string(), handler.clone())
                            .await;
                    }
                }
            }

            tracing::info!(
                workflows = registry.workflow_count(),
                tasks = registry.task_count(),
                "Handlers registered in execution runtime"
            );
        }

        #[cfg(not(feature = "auto-register"))]
        {
            tracing::debug!("auto-register feature not enabled, no handlers to register");
        }

        Ok(())
    }
}

/// Runs the workflow activations the host hands over, at most `limit` at a
/// time: a pull is made only with room to run what it brings.
async fn run_workflows(
    host: EncodedHost,
    runtime: Arc<ExecutionRuntime>,
    interceptors: Arc<InterceptorChain>,
    limit: usize,
    namespace: String,
) {
    let room = Arc::new(tokio::sync::Semaphore::new(limit.max(1)));
    let clocks = Arc::new(run_hooks::RunClocks::default());
    loop {
        let Ok(permit) = Arc::clone(&room).acquire_owned().await else {
            return;
        };
        let Some(encoded) = host.next_activation().await else {
            return;
        };
        let (host, runtime, interceptors, namespace, clocks) = (
            host.clone(),
            Arc::clone(&runtime),
            Arc::clone(&interceptors),
            namespace.clone(),
            Arc::clone(&clocks),
        );
        tokio::spawn(async move {
            // What the host hands over is answered whether or not it can be
            // read: bytes that are not an activation are refused as a
            // protocol error, logged as one.
            let activation = match activation::decode_activation(&encoded) {
                Ok(activation) => activation,
                Err(message) => {
                    let refused = activation::unreadable(message).encode_to_vec();
                    if let Err(e) = host.complete_activation(&refused).await {
                        tracing::error!(error = %LogText(&e), "Failed to refuse the unreadable activation");
                    }
                    drop(permit);
                    return;
                }
            };
            let run = activation.run.clone().unwrap_or_default();
            let mut ictx = orcher_sdk_core::interceptor::InterceptorContext::workflow(
                &run.workflow_id,
                &run.workflow_type,
                1,
                &namespace,
                &run.task_queue,
            );
            ictx.metadata.insert("run_id".into(), run.run_id.clone());
            // The interceptors hear of a run once when it begins and once when
            // it ends, however many activations it takes.
            let begins = run_hooks::begins_run(&activation);
            clocks.note(&run.run_id, &activation);
            let span = interceptors.execution_span(&ictx);
            if begins {
                span.in_scope(|| interceptors.before_execution(&ictx));
            }
            let start = std::time::Instant::now();
            let answer = interceptors
                .in_run_trace(
                    &ictx,
                    runtime.run_activation_reporting(activation, host.clone()),
                )
                .await;
            if let Some(end) = run_hooks::run_end(&answer) {
                let took = clocks.ended(&run.run_id).unwrap_or_else(|| start.elapsed());
                let duration_ms = took.as_millis() as u64;
                ictx.metadata.insert("outcome".into(), end.outcome().into());
                span.in_scope(|| match &end {
                    run_hooks::RunEnd::Failed(message) => {
                        interceptors.on_error(&ictx, message, duration_ms)
                    }
                    _ => interceptors.after_execution(&ictx, duration_ms),
                });
            }
            drop(span);
            if let Err(e) = host.complete_activation(&answer.encode_to_vec()).await {
                tracing::error!(error = %LogText(&e), "Failed to hand the workflow activation's answer back");
            }
            drop(permit);
        });
    }
}

/// Runs the tasks the host hands over, at most `limit` at a time.
async fn run_tasks(
    host: EncodedHost,
    runtime: Arc<ExecutionRuntime>,
    interceptors: Arc<InterceptorChain>,
    limit: usize,
    namespace: String,
) {
    let room = Arc::new(tokio::sync::Semaphore::new(limit.max(1)));
    loop {
        let Ok(permit) = Arc::clone(&room).acquire_owned().await else {
            return;
        };
        let Some(assignment) = host.next_task().await else {
            return;
        };
        // A task that cannot be read has no token to report an outcome
        // under: logged as the bug it is, and left to the engine's timeout.
        let assignment = match TaskAssignment::decode(assignment.as_slice()) {
            Ok(assignment) => assignment,
            Err(e) => {
                tracing::error!(
                    error = %LogText(&e),
                    "The worker host handed over bytes that are not a TaskAssignment"
                );
                continue;
            }
        };
        let (host, runtime, interceptors, namespace) = (
            host.clone(),
            Arc::clone(&runtime),
            Arc::clone(&interceptors),
            namespace.clone(),
        );
        tokio::spawn(async move {
            let task_queue = assignment
                .run
                .as_ref()
                .map(|run| run.task_queue.clone())
                .unwrap_or_default();
            let mut ictx = orcher_sdk_core::interceptor::InterceptorContext::task(
                &assignment.task_id,
                &assignment.task_type,
                assignment.attempt.max(1),
                &namespace,
                &task_queue,
            );
            if let Some(run) = assignment.run.as_ref() {
                ictx.metadata.insert("run_id".into(), run.run_id.clone());
                ictx.metadata
                    .insert("workflow_id".into(), run.workflow_id.clone());
            }
            let span = interceptors.execution_span(&ictx);
            span.in_scope(|| interceptors.before_execution(&ictx));
            let start = std::time::Instant::now();
            let outcome = runtime
                .execute_assignment(assignment, &host, !interceptors.logs_failures())
                .instrument(span.clone())
                .await;
            let duration_ms = start.elapsed().as_millis() as u64;
            span.in_scope(|| match &outcome.result {
                Some(task_outcome::Result::Failure(failure)) => {
                    interceptors.on_error(&ictx, &failure.message, duration_ms)
                }
                _ => interceptors.after_execution(&ictx, duration_ms),
            });
            drop(span);
            if let Err(e) = host.complete_task(&outcome.encode_to_vec()).await {
                tracing::error!(error = %LogText(&e), "Failed to report the task's outcome");
            }
            drop(permit);
        });
    }
}

/// Runs the actor operations the host hands over, at most `limit` at a time.
/// State is read and written through the host.
#[cfg(feature = "auto-register")]
async fn run_actors(host: EncodedHost, executor: Arc<crate::actor::ActorExecutor>, limit: usize) {
    let room = Arc::new(tokio::sync::Semaphore::new(limit.max(1)));
    loop {
        let Ok(permit) = Arc::clone(&room).acquire_owned().await else {
            return;
        };
        let Some(operation) = host.next_actor_operation().await else {
            return;
        };
        // An operation that cannot be read has no id to report a result
        // under: logged as the bug it is, and left to the engine's timeout.
        let operation = match ActorOperation::decode(operation.as_slice()) {
            Ok(operation) => operation,
            Err(e) => {
                tracing::error!(
                    error = %LogText(&e),
                    "The worker host handed over bytes that are not an ActorOperation"
                );
                continue;
            }
        };
        let (host, executor) = (host.clone(), Arc::clone(&executor));
        tokio::spawn(async move {
            let result = run_actor_operation(host.host(), &executor, &operation).await;
            let result = ActorResult {
                operation_id: operation.operation_id,
                execution_id: operation.execution_id,
                result: Some(result),
                ..Default::default()
            };
            if let Err(e) = host.complete_actor_operation(&result.encode_to_vec()).await {
                tracing::error!(error = %LogText(&e), "Failed to report the actor operation's result");
            }
            drop(permit);
        });
    }
}

#[cfg(feature = "auto-register")]
async fn run_actor_operation(
    host: &Host,
    executor: &crate::actor::ActorExecutor,
    operation: &ActorOperation,
) -> actor_result::Result {
    tracing::info!(
        actor = %LogText(&operation.actor_name),
        key = %LogText(&operation.key),
        operation = %LogText(&operation.operation),
        operation_id = %LogText(&operation.operation_id),
        shared = operation.mode == ActorMode::Shared as i32,
        "Executing actor operation"
    );
    let state = Arc::new(
        crate::actor::ActorStateClient::from_host(host.clone())
            .for_operation(&operation.operation_id),
    );
    let context = crate::actor::ActorContextBuilder::new(
        crate::actor::ActorKey::new(operation.actor_name.clone(), operation.key.clone()),
        state,
    )
    .execution_id(&operation.execution_id)
    .host(host.encoded(), &operation.operation_id)
    .build();
    let payload = operation
        .payload
        .as_ref()
        .map(|payload| payload.data.clone())
        .unwrap_or_default();
    match executor
        .execute(
            &operation.actor_name,
            &operation.key,
            &operation.operation,
            payload,
            context,
        )
        .await
    {
        Ok(output) => actor_result::Result::Value(activation::data(output)),
        Err(error) => actor_result::Result::Failure(runtime::failure_of(error)),
    }
}

impl std::fmt::Debug for Worker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Worker")
            .field("server_url", &self.config.server_url)
            .field("namespace", &self.config.namespace)
            .field("task_queue", &self.config.task_queue)
            .field("identity", &self.config.identity)
            .field(
                "max_concurrent_workflows",
                &self.config.max_concurrent_workflows,
            )
            .field("max_concurrent_tasks", &self.config.max_concurrent_tasks)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_service_config_defaults() {
        let config = WorkerConfig::default();
        assert_eq!(config.server_url, "http://localhost:50051");
        assert_eq!(config.namespace, "default");
        assert_eq!(config.task_queue, "default");
        assert!(config.identity.starts_with("orcher-rust-"));
        assert_eq!(config.max_concurrent_workflows, 100);
        assert_eq!(config.max_concurrent_tasks, 200);
        assert_eq!(config.workflow_poller_count, 4);
        assert_eq!(config.task_poller_count, 4);
        assert_eq!(config.actor_poller_count, 4);
        assert_eq!(config.max_concurrent_actor_operations, 100);
        assert!(!config.reject_unencrypted);
    }

    #[tokio::test]
    async fn a_worker_rejecting_unencrypted_payloads_refuses_what_the_chain_did_not_seal() {
        let worker = Worker::builder()
            .task_queue("sealed")
            .encryption(crate::Encryption::new([7; 32]))
            .reject_unencrypted()
            .build()
            .await
            .expect("built");
        let seal = worker
            .host_config()
            .connection
            .payload_seal
            .expect("sealed");
        assert!(seal.is_sealed_only());

        let worker = Worker::builder()
            .task_queue("sealed")
            .encryption(crate::Encryption::new([7; 32]))
            .build()
            .await
            .expect("built");
        let seal = worker
            .host_config()
            .connection
            .payload_seal
            .expect("sealed");
        assert!(!seal.is_sealed_only());
    }

    #[tokio::test]
    async fn a_worker_rejecting_unencrypted_payloads_without_a_chain_is_refused() {
        let Err(refused) = Worker::builder()
            .task_queue("sealed")
            .reject_unencrypted()
            .build()
            .await
        else {
            panic!("a worker rejecting unencrypted payloads was built without a chain");
        };
        assert!(
            refused.to_string().contains("reject_unencrypted"),
            "{refused}"
        );
    }
}
