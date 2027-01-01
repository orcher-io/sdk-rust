//! Builder for configuring and creating a [`Worker`].

use super::runtime::{ExecutionRuntime, RuntimeConfig};
use super::Registry;
use super::{InterceptorChain, Worker, WorkerConfig};
use crate::error::{Error, Result};
use crate::interceptor::InterceptorHook;
use crate::log_text::LogText;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;

/// Configures and builds a [`Worker`].
///
/// With the `auto-register` feature, handlers declared with the SDK's macros
/// are collected when the builder is created.
///
/// ## Example
///
/// ```rust,no_run
/// # use orcher_sdk::prelude::*;
/// # async fn example() -> Result<()> {
/// let service = WorkerBuilder::new()
///     .server_url("http://localhost:50051")
///     .namespace("production")
///     .task_queue("orders")
///     .identity("order-service-1")
///     .max_concurrent_workflows(50)
///     .max_concurrent_tasks(100)
///     .build()
///     .await?;
/// # Ok(())
/// # }
/// ```
pub struct WorkerBuilder {
    pub(crate) config: WorkerConfig,
    registry: Registry,
    interceptor_chain: InterceptorChain,
    /// Whether the code set the number of live runs, which then wins over
    /// `ORCHER_MAX_LIVE_RUNS`.
    max_live_runs_set: bool,
}

impl WorkerBuilder {
    /// Creates a builder with the default configuration.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// let builder = WorkerBuilder::new();
    /// ```
    pub fn new() -> Self {
        let config = WorkerConfig::default();

        let registry = Registry::new();

        #[cfg(feature = "auto-register")]
        let registry = {
            let mut registry = registry;
            registry.collect_from_global_registry();

            tracing::debug!(
                tasks = registry.task_count(),
                workflows = registry.workflow_count(),
                actors = registry.actor_count(),
                "Auto-registered handlers from global registry"
            );
            registry
        };

        Self {
            config,
            registry,
            interceptor_chain: InterceptorChain::new(),
            max_live_runs_set: false,
        }
    }

    /// Sets the server URL. Without one, or with an empty one, the worker
    /// uses the `ORCHER_SERVER_URL` environment variable, else
    /// `http://localhost:50051`.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// let builder = WorkerBuilder::new()
    ///     .server_url("http://localhost:50051");
    /// ```
    pub fn server_url(mut self, url: impl Into<String>) -> Self {
        self.config.server_url = url.into();
        self
    }

    /// Sets the namespace. Without one, or with an empty one, the worker
    /// uses the `ORCHER_NAMESPACE` environment variable, else `"default"`.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// let builder = WorkerBuilder::new()
    ///     .namespace("production");
    /// ```
    pub fn namespace(mut self, namespace: impl Into<String>) -> Self {
        self.config.namespace = namespace.into();
        self
    }

    /// Sets the task queue to poll.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// let builder = WorkerBuilder::new()
    ///     .task_queue("orders");
    /// ```
    pub fn task_queue(mut self, queue: impl Into<String>) -> Self {
        self.config.task_queue = queue.into();
        self
    }

    /// Sets the identity reported to the server, for observability.
    ///
    /// Defaults to `orcher-rust-` followed by a random UUID.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// let builder = WorkerBuilder::new()
    ///     .identity("order-service-1");
    /// ```
    pub fn identity(mut self, identity: impl Into<String>) -> Self {
        self.config.identity = identity.into();
        self
    }

    /// Sets how often the worker tells the server it is alive (default: 10 seconds).
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// # use std::time::Duration;
    /// let builder = WorkerBuilder::new()
    ///     .heartbeat_interval(Duration::from_secs(5));
    /// ```
    pub fn heartbeat_interval(mut self, interval: Duration) -> Self {
        self.config.heartbeat_interval = interval;
        self
    }

    /// Sets the maximum number of concurrent workflow executions (default: 100).
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// let builder = WorkerBuilder::new()
    ///     .max_concurrent_workflows(50);
    /// ```
    pub fn max_concurrent_workflows(mut self, max: usize) -> Self {
        self.config.max_concurrent_workflows = max;
        self
    }

    /// Sets the maximum number of concurrent task executions (default: 200).
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// let builder = WorkerBuilder::new()
    ///     .max_concurrent_tasks(100);
    /// ```
    pub fn max_concurrent_tasks(mut self, max: usize) -> Self {
        self.config.max_concurrent_tasks = max;
        self
    }

    /// Has no effect: the worker holds long polls open, so there is no
    /// interval between them. Kept so existing code builds.
    #[deprecated(since = "0.19.0", note = "has no effect: workers hold long polls open")]
    #[allow(deprecated)]
    pub fn poll_interval(mut self, interval: Duration) -> Self {
        self.config.poll_interval = interval;
        self
    }

    /// Sets the number of concurrent workflow pollers (default: 4, minimum: 1).
    ///
    /// Each poller holds its own long-poll request, so more pollers raise
    /// throughput when many workflows run at once.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// let builder = WorkerBuilder::new()
    ///     .workflow_poller_count(8);
    /// ```
    pub fn workflow_poller_count(mut self, count: usize) -> Self {
        self.config.workflow_poller_count = count.max(1);
        self
    }

    /// Sets the number of concurrent task pollers (default: 4, minimum: 1).
    ///
    /// Each poller holds its own long-poll request, so more pollers raise
    /// throughput when many tasks run at once.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// let builder = WorkerBuilder::new()
    ///     .task_poller_count(8);
    /// ```
    pub fn task_poller_count(mut self, count: usize) -> Self {
        self.config.task_poller_count = count.max(1);
        self
    }

    /// Sets the number of concurrent actor operation pollers (default: 4, minimum: 1).
    ///
    /// Used only when actors are registered.
    pub fn actor_poller_count(mut self, count: usize) -> Self {
        self.config.actor_poller_count = count.max(1);
        self
    }

    /// Sets the maximum number of concurrent actor operations (default: 100).
    pub fn max_concurrent_actor_operations(mut self, max: usize) -> Self {
        self.config.max_concurrent_actor_operations = max;
        self
    }

    /// Sets the maximum number of concurrent worker sessions (default: 10).
    ///
    /// Sessions pin a series of tasks to a single worker. Each session
    /// occupies one slot. When all slots are in use, the worker that picked up
    /// a `create_session()` waits for one of its own slots to be released, up
    /// to the session's creation timeout; it does not pass the creation on to
    /// another worker. If none frees in time, `create_session()` returns
    /// `TaskFailed`.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// let builder = WorkerBuilder::new()
    ///     .max_sessions(20);
    /// ```
    pub fn max_sessions(mut self, max: usize) -> Self {
        self.config.max_sessions = max;
        self
    }

    /// How long a stopping worker lets the work it is running finish before
    /// handing what is left back to the engine for another worker (default:
    /// 30 seconds, as in every SDK). Tasks still running then are asked to
    /// cancel.
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// # use std::time::Duration;
    /// let builder = WorkerBuilder::new().shutdown_grace_time(Duration::from_secs(60));
    /// ```
    pub fn shutdown_grace_time(mut self, grace: Duration) -> Self {
        self.config.shutdown_grace_time = grace;
        self
    }

    /// Sets how many runs' workflow code the worker keeps suspended between
    /// activations; see [`WorkerConfig::max_live_runs`]. 0 keeps none.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// let builder = WorkerBuilder::new()
    ///     .max_live_runs(500);
    /// ```
    pub fn max_live_runs(mut self, max: usize) -> Self {
        self.config.max_live_runs = max;
        self.max_live_runs_set = true;
        self
    }

    /// Stops claiming new work while the worker is over one of `limits`; see
    /// [`WorkerConfig::pressure_limits`]. None is set by default.
    ///
    /// ```rust
    /// use std::time::Duration;
    /// use orcher_sdk::worker::{PressureLimits, WorkerBuilder};
    ///
    /// let builder = WorkerBuilder::new().pressure_limits(
    ///     PressureLimits::new()
    ///         .with_max_loop_delay(Duration::from_millis(200))
    ///         .with_max_cpu(0.9),
    /// );
    /// ```
    pub fn pressure_limits(mut self, limits: super::PressureLimits) -> Self {
        self.config.pressure_limits = limits;
        self
    }

    /// Sets how the worker receives its work.
    ///
    /// [`Transport::Poll`](super::Transport::Poll), the default, long-polls
    /// the engine for workflow activations, tasks and actor operations.
    /// [`Transport::Stream`](super::Transport::Stream) opens one stream per
    /// worker process on which the engine pushes work, no more than the
    /// worker has room for, and on which the worker reports results and
    /// heartbeats; a cancelled task hears of it at once. The worker polls
    /// instead when the engine does not serve streams, and polling stays
    /// supported either way.
    ///
    /// # Example
    ///
    /// ```rust
    /// use orcher_sdk::worker::{Transport, WorkerBuilder};
    ///
    /// let builder = WorkerBuilder::new().transport(Transport::Stream);
    /// ```
    pub fn transport(mut self, transport: super::Transport) -> Self {
        self.config.transport = transport;
        self
    }

    /// Sets the organization to act for.
    ///
    /// Requests carry it in the `X-Organization-Id` header, which the server
    /// uses for organization-level quotas and billing attribution.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// let builder = WorkerBuilder::new()
    ///     .organization_id("org_abc123");
    /// ```
    pub fn organization_id(mut self, org_id: impl Into<String>) -> Self {
        self.config.organization_id = Some(org_id.into());
        self
    }

    /// Sets the API key that authenticates the worker with the server.
    /// Without one, or with an empty one, the worker uses the
    /// `ORCHER_API_KEY` environment variable.
    pub fn api_key(mut self, key: impl Into<String>) -> Self {
        let key = key.into();
        if !key.trim().is_empty() {
            self.config.no_api_key = false;
        }
        self.config.api_key = Some(key);
        self
    }

    /// Sends no API key on any call the worker makes, also when
    /// `ORCHER_API_KEY` is set: for a worker of a second engine that must not
    /// get the first one's key. A later [`api_key`](Self::api_key) with a key
    /// replaces it; an empty one does not bring the variable back.
    pub fn no_api_key(mut self) -> Self {
        self.config.api_key = None;
        self.config.no_api_key = true;
        self
    }

    /// Sets the TLS settings for every connection the worker opens.
    ///
    /// An `https://` server URL needs none of this: it connects over TLS
    /// verified against the system trust store by default. Supply settings to
    /// trust a private CA, present a client certificate (mTLS) or override the
    /// server name. They take the same [`ClientTlsConfig`] as the client.
    /// TLS is only negotiated for `https://` addresses.
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use orcher_sdk::prelude::*;
    /// # use orcher_sdk::client::ClientTlsConfig;
    /// # async fn example() -> std::result::Result<(), Box<dyn std::error::Error>> {
    /// let worker = WorkerBuilder::new()
    ///     .server_url("https://orcher.internal:443")
    ///     .task_queue("orders")
    ///     .tls(
    ///         ClientTlsConfig::new()
    ///             .with_ca_cert_file("ca.pem")?
    ///             .with_client_identity_files("client.pem", "client-key.pem")?,
    ///     )
    ///     .build()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// [`ClientTlsConfig`]: crate::client::ClientTlsConfig
    pub fn tls(mut self, tls: crate::client::ClientTlsConfig) -> Self {
        self.config.tls = Some(tls);
        self
    }

    /// Declares the code release this worker is running.
    ///
    /// An opaque label, such as a git SHA, an image digest or a release tag. The
    /// server records it on a workflow execution the first time a worker claims
    /// it, so that the execution keeps running against the code it started on.
    /// The label is never parsed or ordered. A blank value clears it.
    ///
    /// Defaults to the `ORCHER_VERSION_ID` environment variable, since the value
    /// usually comes from the build. Leaving it unset declares nothing and
    /// changes no behavior.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// let builder = WorkerBuilder::new()
    ///     .version_id("v1.2.3-abc123");
    /// ```
    pub fn version_id(mut self, id: impl Into<String>) -> Self {
        let v = id.into();
        self.config.version_id = if v.trim().is_empty() { None } else { Some(v) };
        self
    }

    /// Adds an interceptor that runs around every workflow and task execution.
    ///
    /// Interceptors are called in the order they are added. Use the built-in
    /// ones or implement [`InterceptorHook`].
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// # use orcher_sdk::interceptor::{LoggingInterceptor, MetricsInterceptor};
    /// let builder = WorkerBuilder::new()
    ///     .interceptor(LoggingInterceptor::new())
    ///     .interceptor(MetricsInterceptor::new());
    /// ```
    pub fn interceptor(mut self, interceptor: impl InterceptorHook + 'static) -> Self {
        self.interceptor_chain.add(interceptor);
        self
    }

    /// Adds an interceptor the program keeps a handle to, in the same place
    /// in the order as [`interceptor`](Self::interceptor) would.
    ///
    /// # Example
    ///
    /// ```rust
    /// # use orcher_sdk::prelude::*;
    /// # use orcher_sdk::interceptor::MetricsInterceptor;
    /// # use std::sync::Arc;
    /// let metrics = Arc::new(MetricsInterceptor::new());
    /// let builder = WorkerBuilder::new().shared_interceptor(metrics.clone());
    ///
    /// // Later, read what the worker counted.
    /// println!("workflow runs started: {}", metrics.snapshot().workflows.started);
    /// ```
    pub fn shared_interceptor<I: InterceptorHook + 'static>(
        mut self,
        interceptor: std::sync::Arc<I>,
    ) -> Self {
        self.interceptor_chain.add_kept(interceptor);
        self
    }

    /// Encrypts every payload this worker sends with AES-256-GCM and
    /// decrypts every payload it receives, with the key the clients use
    /// ([`ClientConfig::encryption`](crate::client::ClientConfig::encryption)).
    /// A payload that cannot be decrypted fails the workflow step or task it
    /// belongs to. Replaces a chain set with [`WorkerBuilder::with_codec_chain`].
    pub fn encryption(mut self, encryption: crate::Encryption) -> Self {
        self.config.encryption = Some(encryption);
        self.config.codec_chain = crate::encryption::codec_chain(
            self.config.encryption.as_ref(),
            self.config.compression,
        );
        self
    }

    /// Compresses every payload this worker sends and decompresses every
    /// payload it receives, as the clients do. With encryption too, payloads
    /// are compressed first. Replaces a chain set with
    /// [`WorkerBuilder::with_codec_chain`].
    pub fn compression(mut self, compression: crate::Compression) -> Self {
        self.config.compression = Some(compression);
        self.config.codec_chain = crate::encryption::codec_chain(
            self.config.encryption.as_ref(),
            self.config.compression,
        );
        self
    }

    /// Encrypts every payload this worker sends with AES-256-GCM and
    /// decrypts every payload it receives: workflow and task inputs and
    /// results, event payloads, query and update arguments and answers,
    /// recorded step values, heartbeat details, actor operations and state.
    ///
    /// The engine never holds the key and stores only ciphertext. The key
    /// must be the one the clients that start and call these workflows use
    /// ([`Client::with_encryption`]). A payload that cannot be decrypted
    /// fails the workflow step or task it belongs to; it never reaches a
    /// handler undecrypted. A payload stored before encryption was turned on
    /// is read as it is.
    ///
    /// Replaces any codec chain already configured.
    ///
    /// [`Client::with_encryption`]: crate::client::Client::with_encryption
    #[deprecated(since = "0.19.0", note = "use `.encryption(Encryption::new(key))`")]
    pub fn with_encryption(self, key: &[u8; 32]) -> Self {
        use crate::payload::codec::{CodecChain, EncryptionPayloadCodec};
        self.with_codec_chain(Arc::new(
            CodecChain::new().with_codec(EncryptionPayloadCodec::new(key)),
        ))
    }

    /// Compresses every payload this worker sends with gzip and
    /// decompresses every payload it receives.
    ///
    /// Replaces any codec chain already configured.
    #[deprecated(since = "0.19.0", note = "use `.compression(Compression::Gzip)`")]
    pub fn with_gzip_compression(self) -> Self {
        use crate::payload::codec::{CodecChain, GzipPayloadCodec};
        self.with_codec_chain(Arc::new(
            CodecChain::new().with_codec(GzipPayloadCodec::default()),
        ))
    }

    /// Applies `chain` to every payload this worker sends and removes it
    /// from every payload it receives. It must be the chain its clients use.
    pub fn with_codec_chain(mut self, chain: Arc<crate::payload::codec::CodecChain>) -> Self {
        self.config.codec_chain = Some(chain);
        self
    }

    /// With encryption or a codec chain set, this worker refuses every payload it receives that the codec chain did not
    /// produce (an empty one excepted), rather than reading it as it is.
    ///
    /// Without it, a payload that is not encrypted is read as it is, which
    /// keeps runs started before encryption was turned on readable, but also
    /// lets whoever can write to the engine's storage replace an encrypted
    /// value with a plain one unnoticed. Turn it on once every run and every
    /// client and worker that writes payloads encrypts with the same chain.
    /// Under it, a payload without every layer of the chain is refused, so
    /// with a chain that only compresses, an uncompressed payload is too.
    ///
    /// A refused payload fails the workflow step or task it belongs to,
    /// as one that cannot be decrypted does. [`build`](Self::build) fails
    /// if neither encryption nor a codec chain is set.
    pub fn reject_unencrypted(mut self) -> Self {
        self.config.reject_unencrypted = true;
        self
    }

    /// Builds the [`Worker`].
    ///
    /// When actor handlers are registered, they are registered with the server
    /// here; nothing else contacts the server until [`Worker::run`].
    ///
    /// # Errors
    ///
    /// Returns [`WorkerError::InvalidConfiguration`] if the server URL or task
    /// queue is empty. Fails if actor handlers are registered and their
    /// registration with the server fails.
    ///
    /// [`WorkerError::InvalidConfiguration`]: crate::error::WorkerError::InvalidConfiguration
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use orcher_sdk::prelude::*;
    /// # async fn example() -> Result<()> {
    /// let service = WorkerBuilder::new()
    ///     .server_url("http://localhost:50051")
    ///     .task_queue("orders")
    ///     .build()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn build(mut self) -> Result<Worker> {
        // An empty value in code counts as not given.
        self.config.server_url = crate::environment::server_url(&self.config.server_url);
        self.config.namespace = crate::environment::namespace(&self.config.namespace);
        let api_key = if self.config.no_api_key {
            None
        } else {
            self.config.api_key.as_deref()
        };
        self.config.api_key = crate::environment::api_key(api_key, self.config.no_api_key)
            .map_err(|reason| {
                Error::Worker(crate::error::WorkerError::InvalidConfiguration(reason))
            })?;
        if !self.max_live_runs_set {
            self.config.max_live_runs =
                super::live_runs::max_live_runs_checked().map_err(|reason| {
                    Error::Worker(crate::error::WorkerError::InvalidConfiguration(reason))
                })?;
        }

        if self.config.task_queue.is_empty() {
            return Err(Error::Worker(
                crate::error::WorkerError::InvalidConfiguration(
                    "task_queue cannot be empty".to_string(),
                ),
            ));
        }

        if self.config.reject_unencrypted && self.config.codec_chain.is_none() {
            return Err(Error::Worker(
                crate::error::WorkerError::InvalidConfiguration(
                    "reject_unencrypted needs encryption or a codec chain".to_string(),
                ),
            ));
        }

        // Reject unusable TLS settings now rather than at the first poll:
        // a certificate without its key, or PEM that does not parse.
        if self.config.tls.is_some() {
            crate::tls::check(&self.config.server_url, self.config.tls.as_ref()).map_err(
                |reason| Error::Worker(crate::error::WorkerError::InvalidConfiguration(reason)),
            )?;
        }

        tracing::info!(
            server_url = %LogText(&self.config.server_url),
            namespace = %LogText(&self.config.namespace),
            task_queue = %LogText(&self.config.task_queue),
            identity = %LogText(&self.config.identity),
            tasks = self.registry.task_count(),
            workflows = self.registry.workflow_count(),
            actors = {
                #[cfg(feature = "auto-register")]
                { self.registry.actor_count() }
                #[cfg(not(feature = "auto-register"))]
                { 0 }
            },
            "Building ORCHER Worker"
        );

        let runtime_config = RuntimeConfig {
            max_concurrent_workflows: self.config.max_concurrent_workflows,
            max_concurrent_tasks: self.config.max_concurrent_tasks,
            default_task_queue: self.config.task_queue.clone(),
            namespace: self.config.namespace.clone(),
            max_live_runs: self.config.max_live_runs,
        };
        let runtime = Arc::new(ExecutionRuntime::new(runtime_config));

        // The executor that runs actor operations; the worker host registers
        // the handlers with the server when the worker runs.
        //
        // Both the gate and the handler list must come from the handler
        // registry, which the `#[operations]` macro populates
        // (`register_actor_handler_direct`). The definitions registry
        // (`actor_count`/`get_actor`) is filled only by the manual definition
        // APIs; gating on it would leave macro-registered actors unserved.
        #[cfg(feature = "auto-register")]
        let actor_executor = {
            if self.registry.actor_handler_count() > 0 {
                let executor = crate::actor::ActorExecutor::new();

                for (actor_name, operations) in self.registry.actor_handlers() {
                    for (operation_name, handler_registration) in operations {
                        executor.register_handler(
                            actor_name,
                            operation_name,
                            handler_registration.handler.clone(),
                        );
                    }
                }

                tracing::info!(
                    handlers = executor.handler_count(),
                    "Actor executor initialized"
                );

                Some(Arc::new(executor))
            } else {
                None
            }
        };

        tracing::info!(
            identity = %LogText(&self.config.identity),
            "Worker built successfully"
        );

        let (shutdown_tx, _) = tokio::sync::broadcast::channel(1);

        if !self.interceptor_chain.is_empty() {
            tracing::info!(
                interceptors = ?self.interceptor_chain,
                "Interceptor chain configured"
            );
        }

        Ok(Worker {
            config: self.config.clone(),
            runtime,
            registry: Arc::new(RwLock::new(self.registry)),
            #[cfg(feature = "auto-register")]
            actor_executor,
            service_id: self.config.identity.clone(),
            shutdown_tx,
            started_at: std::time::Instant::now(),
            interceptor_chain: Arc::new(self.interceptor_chain),
            host: std::sync::Mutex::new(None),
        })
    }
}

impl Default for WorkerBuilder {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_builder_configuration() {
        let builder = WorkerBuilder::new()
            .server_url("http://test:1234")
            .namespace("test-ns")
            .task_queue("test-queue")
            .identity("test-service")
            .max_concurrent_workflows(50)
            .max_concurrent_tasks(100)
            .shutdown_grace_time(Duration::from_secs(60));

        assert_eq!(builder.config.server_url, "http://test:1234");
        assert_eq!(builder.config.namespace, "test-ns");
        assert_eq!(builder.config.task_queue, "test-queue");
        assert_eq!(builder.config.identity, "test-service");
        assert_eq!(builder.config.max_concurrent_workflows, 50);
        assert_eq!(builder.config.max_concurrent_tasks, 100);
        assert_eq!(builder.config.shutdown_grace_time, Duration::from_secs(60));
        assert_eq!(
            WorkerBuilder::new().config.shutdown_grace_time,
            Duration::from_secs(30)
        );
    }

    #[tokio::test]
    async fn tls_settings_reach_the_driver_configs() {
        let worker = WorkerBuilder::new()
            .server_url("https://10.0.0.1:443")
            .task_queue("q")
            .tls(crate::client::ClientTlsConfig::new().with_domain_name("orcher.internal"))
            .build()
            .await
            .expect("builds");
        let core = worker.core_tls().expect("TLS configured");
        assert_eq!(core.domain_name.as_deref(), Some("orcher.internal"));
    }

    #[tokio::test]
    async fn a_worker_that_never_ran_has_no_measurements() {
        let worker = WorkerBuilder::new()
            .server_url("http://localhost:50051")
            .task_queue("q")
            .build()
            .await
            .expect("builds");
        assert!(worker.wire_metrics().is_none());
    }

    #[tokio::test]
    async fn pem_that_does_not_parse_fails_the_build() {
        let result = WorkerBuilder::new()
            .server_url("https://orcher.example:443")
            .task_queue("q")
            .tls(
                crate::client::ClientTlsConfig::new()
                    .with_client_identity(b"not a cert".to_vec(), b"not a key".to_vec()),
            )
            .build()
            .await;
        assert!(matches!(
            result,
            Err(Error::Worker(
                crate::error::WorkerError::InvalidConfiguration(_)
            ))
        ));
    }

    /// TLS settings given to the worker reach sdk-core as given; an `https`
    /// address without any is left to core, which verifies it against the
    /// system trust store (the `tls` tests check that on the wire).
    #[tokio::test]
    async fn the_tls_settings_given_reach_core_and_none_are_invented() {
        let https = WorkerBuilder::new()
            .server_url("https://orcher.example:443")
            .task_queue("q")
            .build()
            .await
            .unwrap();
        assert!(https.core_tls().is_none());

        let pinned = WorkerBuilder::new()
            .server_url("https://orcher.example:443")
            .task_queue("q")
            .tls(crate::client::ClientTlsConfig::new().with_domain_name("orcher.internal"))
            .build()
            .await
            .unwrap();
        let core = pinned.core_tls().expect("the settings reach core");
        assert_eq!(core.domain_name.as_deref(), Some("orcher.internal"));
    }

    #[tokio::test]
    async fn a_client_certificate_without_a_key_fails_the_build() {
        let mut tls = crate::client::ClientTlsConfig::new();
        tls.client_cert = Some(b"cert".to_vec());
        let result = WorkerBuilder::new()
            .server_url("https://orcher.example:443")
            .task_queue("q")
            .tls(tls)
            .build()
            .await;
        match result {
            Err(Error::Worker(crate::error::WorkerError::InvalidConfiguration(reason))) => {
                assert!(reason.contains("must be set together"), "{reason}")
            }
            Err(other) => panic!("unexpected error: {other}"),
            Ok(_) => panic!("must fail"),
        }
    }

    #[test]
    fn tls_files_that_do_not_exist_name_the_path() {
        let err = crate::client::ClientTlsConfig::new()
            .with_ca_cert_file("/nonexistent/ca.pem")
            .unwrap_err();
        assert!(err.to_string().contains("/nonexistent/ca.pem"), "{err}");
    }

    #[tokio::test]
    async fn an_empty_server_url_counts_as_not_given() {
        let worker = WorkerBuilder::new()
            .server_url("")
            .namespace("")
            .task_queue("test-queue")
            .build()
            .await
            .unwrap();

        // ORCHER_SERVER_URL and ORCHER_NAMESPACE, else the defaults.
        assert_eq!(
            worker.config().server_url,
            crate::environment::server_url("")
        );
        assert_eq!(worker.config().namespace, crate::environment::namespace(""));
    }

    #[tokio::test]
    async fn test_builder_validation_empty_queue() {
        let result = WorkerBuilder::new()
            .server_url("http://localhost:50051")
            .task_queue("")
            .build()
            .await;

        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), Error::Worker(_)));
    }

    #[test]
    fn test_builder_default() {
        let builder = WorkerBuilder::default();
        assert_eq!(builder.config.server_url, "http://localhost:50051");
    }
}
