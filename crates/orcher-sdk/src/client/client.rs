//! High-level client for the ORCHER orchestrator.

use crate::actor::{ActorInvocationClient, ActorRef};
use crate::error::{Error, Result};
use crate::log_text::LogText;
use orcher_sdk_core::client::{
    ActorClient, ConnectOptions, Connection, NamespaceClient, StartWorkflowOpts,
    WorkflowClient as CoreClient,
};
use orcher_sdk_core::payload::converter::{
    BinaryPayloadConverter, DataConverter, JsonPayloadConverter,
};
use serde::{de::DeserializeOwned, Serialize};
use std::sync::Arc;

use super::{ClientConfig, StartWorkflowOptions, WorkflowHandle};
use orcher_sdk_core::NamespaceSettings;

/// The workflow retry policy core sends for an SDK [`RetryPolicy`].
///
/// `max_attempts` is sent as given: the first run included, 0 for unlimited. A
/// policy built from [`RetryPolicy::default`](crate::task::RetryPolicy::default)
/// that leaves it alone sends the default of 3.
///
/// [`RetryPolicy`]: crate::task::RetryPolicy
fn workflow_retry_policy(p: &crate::task::RetryPolicy) -> orcher_sdk_core::WorkflowRetryPolicy {
    orcher_sdk_core::WorkflowRetryPolicy {
        max_attempts: p.max_attempts,
        initial_interval: Some(p.initial_interval),
        max_interval: Some(p.max_interval),
        backoff_coefficient: p.backoff_coefficient,
        non_retryable_errors: p.non_retryable_errors.clone(),
    }
}

/// Core's start options for one workflow of `workflow_type` with `input`, as
/// `options` asks.
fn start_opts(
    workflow_id: String,
    workflow_type: &str,
    input: Vec<u8>,
    options: &StartWorkflowOptions,
) -> StartWorkflowOpts {
    let mut opts = StartWorkflowOpts::new(
        workflow_id,
        workflow_type,
        options.task_queue.clone(),
        input,
    );
    opts.execution_timeout = options.workflow_execution_timeout;
    opts.run_timeout = options.workflow_run_timeout;
    opts.task_timeout = options.workflow_task_timeout;
    opts.retry_policy = options.retry_policy.as_ref().map(workflow_retry_policy);
    opts
}

/// Data converter selected by the client.
///
/// An enum rather than a trait object because `DataConverter` has generic
/// methods and so is not object-safe.
#[derive(Clone)]
pub enum DataConverterType {
    /// Encode values as JSON.
    Json(JsonPayloadConverter),
    /// Encode values in the binary payload format.
    Binary(BinaryPayloadConverter),
}

impl DataConverterType {
    /// Encode `value` with this converter.
    // The error type comes from sdk-core. Boxing it would change a public
    // signature for no benefit on a path that is not hot.
    #[allow(clippy::result_large_err)]
    pub fn to_payload<T: Serialize>(
        &self,
        value: &T,
    ) -> orcher_sdk_core::error::Result<orcher_sdk_core::payload::Payload> {
        match self {
            DataConverterType::Json(converter) => converter.to_payload(value),
            DataConverterType::Binary(converter) => converter.to_payload(value),
        }
    }

    /// Name of the encoding this converter produces, such as `json`.
    pub fn encoding(&self) -> &str {
        match self {
            DataConverterType::Json(converter) => converter.encoding(),
            DataConverterType::Binary(converter) => converter.encoding(),
        }
    }
}

impl Default for DataConverterType {
    fn default() -> Self {
        DataConverterType::Json(JsonPayloadConverter)
    }
}

/// Connection to the ORCHER orchestrator for starting and managing workflows.
///
/// Cloning is cheap: clones share the underlying gRPC channel.
///
/// ## Example
///
/// ```rust,no_run
/// # use orcher_sdk::prelude::*;
/// # async fn example() -> Result<()> {
/// let client = Client::connect("http://localhost:50051").await?;
/// let handle = client.start_workflow("MyWorkflow", "input-data").await?;
/// let result: String = handle.result().await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct Client {
    pub(crate) core_client: Arc<CoreClient>,
    pub(crate) actor_client: Arc<ActorClient>,
    pub(crate) namespace_client: Arc<NamespaceClient>,
    pub(crate) config: ClientConfig,
    pub(crate) data_converter: DataConverterType,
    /// The connection the clients above share.
    pub(crate) connection: Connection,
}

impl Client {
    /// Connects to the ORCHER server at `url` with the default configuration.
    ///
    /// The URL looks like `http://localhost:50051`. An `https://` URL connects
    /// over TLS verified against the system trust store; for a private CA or
    /// mTLS, use [`Client::with_config`] with [`ClientConfig::with_tls`]. The
    /// channel connects lazily, so an unreachable server surfaces on the first
    /// call, not here.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::ConnectionFailed`] if the URL is invalid.
    ///
    /// [`ClientError::ConnectionFailed`]: crate::error::ClientError::ConnectionFailed
    pub async fn connect(url: impl Into<String>) -> Result<Self> {
        let url = url.into();
        let config = ClientConfig {
            server_url: url.clone(),
            ..Default::default()
        };

        Self::with_config(config).await
    }

    /// Creates a client from a full [`ClientConfig`].
    ///
    /// The API key and organization ID are bound to every gRPC client here.
    /// TLS follows the URL scheme (`https://` enables it) unless
    /// [`ClientConfig::tls`] is set, which is how a private CA or a client
    /// certificate is supplied.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::ConnectionFailed`] if the URL is invalid or the TLS
    /// settings are rejected.
    ///
    /// [`ClientError::ConnectionFailed`]: crate::error::ClientError::ConnectionFailed
    pub async fn with_config(mut config: ClientConfig) -> Result<Self> {
        // An empty value in code counts as not given.
        config.server_url = crate::environment::server_url(&config.server_url);
        config.namespace = crate::environment::namespace(&config.namespace);
        config.api_key = crate::environment::api_key(config.api_key.as_deref(), config.no_api_key)
            .map_err(Error::Configuration)?;
        tracing::info!(
            server_url = %LogText(&config.server_url),
            namespace = %LogText(&config.namespace),
            tls = config.tls.is_some() || crate::tls::is_https(&config.server_url),
            "Connecting to ORCHER server via gRPC"
        );

        crate::tls::validate(&config.server_url, config.tls.as_ref()).map_err(|reason| {
            Error::Client(crate::error::ClientError::ConnectionFailed {
                url: config.server_url.clone(),
                reason,
            })
        })?;
        Self::from_config(config)
    }

    /// Builds the clients on one lazy connection made as `config` says: its
    /// address, namespace, credentials and TLS. Every client shares the
    /// connection, so none can go out without the credentials the others
    /// carry.
    fn from_config(config: ClientConfig) -> Result<Self> {
        if config.reject_unencrypted && config.codec_chain.is_none() {
            return Err(Error::Configuration(
                "reject_unencrypted needs encryption or a codec chain".to_string(),
            ));
        }
        let connection = Connection::lazy(connect_options(&config)).map_err(|e| {
            Error::Client(crate::error::ClientError::ConnectionFailed {
                url: config.server_url.clone(),
                reason: e.to_string(),
            })
        })?;
        let core_client = connection.workflow_client().with_timeout(config.timeout);
        let data_converter = config.data_converter.clone().unwrap_or_default();
        Ok(Self {
            core_client: Arc::new(core_client),
            actor_client: Arc::new(connection.actor_client()),
            namespace_client: Arc::new(connection.namespace_client()),
            config,
            data_converter,
            connection,
        })
    }

    // ============================================================================
    // Configuration
    // ============================================================================

    /// Encrypts every payload this client sends and decrypts every payload
    /// it receives, as [`ClientConfig::encryption`] does.
    ///
    /// [`ClientConfig::encryption`]: crate::client::ClientConfig::encryption
    pub fn encryption(mut self, encryption: crate::Encryption) -> Self {
        self.config = self.config.encryption(encryption);
        self.rebuilt()
    }

    /// Compresses every payload this client sends and decompresses every
    /// payload it receives, as [`ClientConfig::compression`] does.
    ///
    /// [`ClientConfig::compression`]: crate::client::ClientConfig::compression
    pub fn compression(mut self, compression: crate::Compression) -> Self {
        self.config = self.config.compression(compression);
        self.rebuilt()
    }

    /// Compresses every payload this client sends with gzip, and
    /// decompresses every payload it receives.
    ///
    /// Replaces any codec chain already configured. Workers must be given
    /// the same setting ([`WorkerBuilder::with_gzip_compression`]).
    ///
    /// [`WorkerBuilder::with_gzip_compression`]: crate::worker::WorkerBuilder::with_gzip_compression
    #[deprecated(since = "0.19.0", note = "use `.compression(Compression::Gzip)`")]
    pub fn with_gzip_compression(self) -> Self {
        use crate::payload::codec::{CodecChain, GzipPayloadCodec};

        self.with_codec_chain(Arc::new(
            CodecChain::new().with_codec(GzipPayloadCodec::default()),
        ))
    }

    /// Encrypts every payload this client sends with AES-256-GCM, and
    /// decrypts every payload it receives: workflow inputs and results,
    /// event payloads, query and update arguments and answers, actor
    /// operations.
    ///
    /// The engine never holds the key. It stores the ciphertext and returns
    /// it unchanged, so the values cannot be read in its database or its
    /// dashboard, or searched. Workers must be given the same key
    /// ([`WorkerBuilder::with_encryption`]); a worker without it cannot run
    /// what this client starts.
    ///
    /// Names, ids, task queues, labels, annotations and error messages are
    /// not payloads and are not encrypted.
    ///
    /// Replaces any codec chain already configured. To name the key, or to
    /// keep reading with a key that has been rotated out, build an
    /// [`EncryptionPayloadCodec`] and pass it in a chain to
    /// [`Client::with_codec_chain`].
    ///
    /// [`WorkerBuilder::with_encryption`]: crate::worker::WorkerBuilder::with_encryption
    /// [`EncryptionPayloadCodec`]: crate::payload::codec::EncryptionPayloadCodec
    #[deprecated(since = "0.19.0", note = "use `.encryption(Encryption::new(key))`")]
    pub fn with_encryption(self, key: &[u8; 32]) -> Self {
        use crate::payload::codec::{CodecChain, EncryptionPayloadCodec};

        self.with_codec_chain(Arc::new(
            CodecChain::new().with_codec(EncryptionPayloadCodec::new(key)),
        ))
    }

    /// Applies `chain` to every payload this client sends and removes it
    /// from every payload it receives. Workers must be given the same chain.
    ///
    /// The clients are rebuilt on a new lazy connection that carries the
    /// chain, so it applies from the next call on. Clones taken before this
    /// call keep the chain they had.
    pub fn with_codec_chain(mut self, chain: Arc<crate::payload::codec::CodecChain>) -> Self {
        self.config.codec_chain = Some(chain);
        self.rebuilt()
    }

    /// With encryption or a codec chain set, refuses every payload it receives that the codec chain did not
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
    /// It takes effect with [`Client::encryption`] or
    /// [`Client::with_codec_chain`], called before or after it, and applies
    /// from the next call on, on a new connection.
    pub fn reject_unencrypted(mut self) -> Self {
        self.config.reject_unencrypted = true;
        self.rebuilt()
    }

    /// This client on a new connection made as its configuration now says.
    fn rebuilt(self) -> Self {
        let data_converter = self.data_converter.clone();
        // The address and TLS settings were accepted when this client was
        // made, so the same connection can be made again.
        let mut rebuilt = match Self::from_config(self.config.clone()) {
            Ok(rebuilt) => rebuilt,
            Err(_) => return self,
        };
        // Keep a converter chosen after connecting (use_binary_serialization).
        rebuilt.data_converter = data_converter;
        rebuilt
    }

    /// Has no effect: TLS belongs to the connection, which is already built.
    ///
    /// Set TLS with [`ClientConfig::with_tls`] before
    /// [`Client::with_config`]. An `https://` URL needs no TLS settings at all.
    #[deprecated(
        note = "has no effect on a connected client; set TLS with ClientConfig::with_tls before Client::with_config (https:// URLs use TLS automatically)"
    )]
    pub fn with_tls(mut self, tls: super::ClientTlsConfig) -> Self {
        self.config.tls = Some(tls);
        self
    }

    /// Authenticates every later call with this API key.
    ///
    /// The workflow, actor and namespace clients are rebuilt on a new lazy
    /// connection carrying the key, so it is sent from the next call on.
    /// Clones taken before this call keep their old credentials.
    pub fn with_api_key(mut self, key: impl Into<String>) -> Self {
        self.config.api_key = Some(key.into());
        self.config.no_api_key = false;
        self.rebuilt()
    }

    /// The calls this client has made so far, by method: its workflow,
    /// actor and namespace calls alike.
    pub fn wire_metrics(&self) -> orcher_sdk_core::observability::WireMetricsSnapshot {
        self.connection.wire_metrics()
    }

    /// Serializes values in the binary format instead of JSON.
    ///
    /// Binary is more compact but not human-readable.
    pub fn use_binary_serialization(mut self) -> Self {
        self.data_converter = DataConverterType::Binary(BinaryPayloadConverter);
        self
    }

    // ============================================================================
    // Starting Workflows
    // ============================================================================

    /// Starts a workflow with a generated ID on the `default` task queue.
    ///
    /// # Errors
    ///
    /// Fails if the input cannot be serialized or the server rejects the start.
    pub async fn start_workflow<I>(
        &self,
        workflow_type: impl Into<String>,
        input: I,
    ) -> Result<WorkflowHandle>
    where
        I: Serialize,
    {
        let workflow_id = uuid::Uuid::new_v4().to_string();
        let options = StartWorkflowOptions {
            workflow_id: Some(workflow_id.clone()),
            task_queue: "default".to_string(),
            ..Default::default()
        };

        self.start_workflow_with_options(workflow_type, input, options)
            .await
    }

    /// Starts a workflow with explicit options.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::WorkflowAlreadyExists`] if the workflow ID is held
    /// by an open run and the reuse policy does not allow replacing it. Fails
    /// with [`Error::Serialization`] if the input cannot be serialized, and
    /// otherwise with sdk-core's code and retry hint, such as
    /// [`ClientError::Failed`] for a start the engine refused.
    ///
    /// [`ClientError::WorkflowAlreadyExists`]: crate::error::ClientError::WorkflowAlreadyExists
    /// [`ClientError::Failed`]: crate::error::ClientError::Failed
    /// [`Error::Serialization`]: crate::error::Error::Serialization
    pub async fn start_workflow_with_options<I>(
        &self,
        workflow_type: impl Into<String>,
        input: I,
        options: StartWorkflowOptions,
    ) -> Result<WorkflowHandle>
    where
        I: Serialize,
    {
        let workflow_type = workflow_type.into();
        let workflow_id = options
            .workflow_id
            .clone()
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());

        let namespace = options
            .namespace
            .as_ref()
            .unwrap_or(&self.config.namespace)
            .clone();

        tracing::info!(
            workflow_type = %LogText(&workflow_type),
            workflow_id = %LogText(&workflow_id),
            task_queue = %LogText(&options.task_queue),
            namespace = %LogText(&namespace),
            "Starting workflow"
        );

        let client = self.core_client.as_ref().clone().with_namespace(&namespace);

        let input_data = if self.config.use_payload_format {
            let payload = self.data_converter.to_payload(&input).map_err(|e| {
                Error::Serialization(format!("Failed to serialize input to Payload: {e}"))
            })?;

            if self.config.codec_chain.is_some() && payload.is_json() {
                // The chain is applied as the call goes out, and what it
                // produces says what it is. The engine does not unwrap that,
                // so the JSON goes in as the worker is to read it.
                payload.data
            } else {
                serde_json::to_vec(&payload).map_err(|e| {
                    Error::Serialization(format!("Failed to serialize Payload envelope: {e}"))
                })?
            }
        } else {
            // Plain JSON, without an envelope.
            serde_json::to_vec(&input)
                .map_err(|e| Error::Serialization(format!("Failed to serialize input: {e}")))?
        };

        // Every option (retry policy, timeouts, reuse policy) reaches the
        // server through core's start options.
        let mut opts = start_opts(workflow_id.clone(), &workflow_type, input_data, &options);
        opts.cron_schedule = options.cron_schedule.clone();
        opts.id_reuse_policy = options.id_reuse_policy.map(|policy| policy.to_core());
        let handle = client
            .start_workflow_with_options(opts)
            .await
            // An id conflict stays its own error, naming the open run; every
            // other failure keeps sdk-core's code and retry hint.
            .map_err(|e| Error::from(e).with_call_context("Failed to start workflow"))?;

        tracing::debug!(
            workflow_id = %LogText(&handle.workflow_id()),
            run_id = %LogText(&handle.run_id()),
            "Workflow started successfully"
        );

        // Keep the namespace on the handle so later calls target the same one.
        Ok(WorkflowHandle::new_with_namespace(
            Arc::clone(&self.core_client),
            handle.workflow_id().to_string(),
            Some(handle.run_id().to_string()),
            Some(namespace),
        ))
    }

    /// Starts several workflows of one type in a single batch request.
    ///
    /// Much faster than calling [`Client::start_workflow`] once per input.
    /// The server generates each workflow ID. Inputs are sent as plain JSON,
    /// without the Payload envelope or codec chain, and the options'
    /// `workflow_id`, `cron_schedule` and `id_reuse_policy` are not applied.
    ///
    /// # Errors
    ///
    /// Fails if an input cannot be serialized or the server rejects the batch.
    pub async fn batch_start_workflows<I: Serialize>(
        &self,
        workflow_type: impl Into<String>,
        inputs: Vec<I>,
        options: StartWorkflowOptions,
    ) -> Result<Vec<WorkflowHandle>> {
        let workflow_type = workflow_type.into();
        let namespace = options
            .namespace
            .as_ref()
            .unwrap_or(&self.config.namespace)
            .clone();

        let mut requests = Vec::with_capacity(inputs.len());
        for input in &inputs {
            let input_bytes = serde_json::to_vec(input)
                .map_err(|e| Error::Serialization(format!("Failed to serialize input: {e}")))?;

            // The server generates each workflow id.
            requests.push(start_opts(
                String::new(),
                &workflow_type,
                input_bytes,
                &options,
            ));
        }

        let client = self.core_client.as_ref().clone().with_namespace(&namespace);
        let core_handles = client
            .batch_start_workflows(requests)
            .await
            .map_err(|e| Error::from(e).with_call_context("Failed to batch start workflows"))?;

        let handles = core_handles
            .into_iter()
            .map(|h| {
                WorkflowHandle::new_with_namespace(
                    Arc::clone(&self.core_client),
                    h.workflow_id().to_string(),
                    Some(h.run_id().to_string()),
                    Some(namespace.clone()),
                )
            })
            .collect();

        Ok(handles)
    }

    // ============================================================================
    // Getting Workflow Handles
    // ============================================================================

    /// Returns a handle to the latest run of an existing workflow.
    ///
    /// No request is made; an unknown ID surfaces on the first call through
    /// the handle.
    pub async fn get_workflow_handle(
        &self,
        workflow_id: impl Into<String>,
    ) -> Result<WorkflowHandle> {
        #[allow(deprecated)]
        self.get_workflow_handle_with_run_id(workflow_id, None)
            .await
    }

    /// Returns a handle to a specific run, or to the latest run if `run_id` is `None`.
    ///
    /// No request is made; the workflow is checked on the first call through
    /// the handle. The handle uses the client's default namespace.
    #[deprecated(
        since = "0.19.0",
        note = "use `get_workflow_handle(id).await?.for_run(run_id)`, as every SDK does"
    )]
    pub async fn get_workflow_handle_with_run_id(
        &self,
        workflow_id: impl Into<String>,
        run_id: Option<String>,
    ) -> Result<WorkflowHandle> {
        let workflow_id = workflow_id.into();

        tracing::debug!(
            workflow_id = %LogText(&workflow_id),
            run_id = ?run_id,
            "Getting workflow handle"
        );

        Ok(WorkflowHandle::new_with_namespace(
            Arc::clone(&self.core_client),
            workflow_id,
            run_id,
            None,
        ))
    }

    // ============================================================================
    // Direct Operations
    // ============================================================================

    /// Queries a workflow without first getting a handle.
    pub async fn query_workflow<Q, R>(
        &self,
        workflow_id: impl Into<String>,
        query: impl Into<String>,
        args: Q,
    ) -> Result<R>
    where
        Q: Serialize,
        R: serde::de::DeserializeOwned,
    {
        let handle = self.get_workflow_handle(workflow_id).await?;
        handle.query(query, args).await
    }

    // ============================================================================
    // Actor Operations
    // ============================================================================

    /// Returns a typed client for the actor instance identified by `key`.
    pub fn actor<A: ActorRef>(&self, key: impl Into<String>) -> A::Client {
        let handle = ActorInvocationClient::new(
            self.actor_client.clone(),
            A::actor_name().to_string(),
            key.into(),
        );
        A::client(handle)
    }

    /// Invokes an actor operation by name and waits for its result.
    ///
    /// This is the untyped form; prefer [`Client::actor`] when a typed actor
    /// is available. `input` is the operation's one argument value, sent as it
    /// is; an operation that wants several values takes one struct or tuple.
    pub async fn invoke_actor<I, O>(
        &self,
        actor_name: impl Into<String>,
        key: impl Into<String>,
        operation: impl Into<String>,
        input: I,
    ) -> Result<O>
    where
        I: Serialize,
        O: DeserializeOwned,
    {
        let handle =
            ActorInvocationClient::new(self.actor_client.clone(), actor_name.into(), key.into());
        handle.invoke(&operation.into(), &input, None).await
    }

    /// Sends an actor operation without waiting for it to run.
    ///
    /// The server still executes the operation; only the caller does not wait.
    /// `input` is the operation's one argument value, sent as it is.
    pub async fn send_actor<I>(
        &self,
        actor_name: impl Into<String>,
        key: impl Into<String>,
        operation: impl Into<String>,
        input: I,
    ) -> Result<()>
    where
        I: Serialize,
    {
        let handle =
            ActorInvocationClient::new(self.actor_client.clone(), actor_name.into(), key.into());
        handle.send(&operation.into(), &input, None).await
    }

    // ============================================================================
    // Listing & Searching Workflows
    // ============================================================================

    /// Lists workflow executions, one page at a time, with optional filters.
    pub async fn list_workflows(
        &self,
        options: orcher_sdk_core::ListWorkflowsOptions,
    ) -> Result<orcher_sdk_core::WorkflowListPage> {
        let client = self.core_client.as_ref().clone();
        client
            .list_workflows(options)
            .await
            .map_err(|e| Error::from(e).with_call_context("Failed to list workflows"))
    }

    /// Searches workflow executions with an SQL-like query.
    pub async fn search_workflows(
        &self,
        query: impl Into<String>,
        options: orcher_sdk_core::SearchWorkflowsOptions,
    ) -> Result<orcher_sdk_core::WorkflowListPage> {
        let client = self.core_client.as_ref().clone();
        client
            .search_workflows(query, options)
            .await
            .map_err(|e| Error::from(e).with_call_context("Failed to search workflows"))
    }

    // ============================================================================
    // Namespace Management
    // ============================================================================

    /// Creates a namespace.
    ///
    /// A namespace must exist before workflows can be started in it.
    pub async fn create_namespace(
        &self,
        name: impl Into<String>,
        retention_days: i32,
    ) -> Result<orcher_sdk_core::Namespace> {
        self.namespace_client
            .create_namespace(name, retention_days)
            .await
            .map_err(|e| Error::from(e).with_call_context("Failed to create namespace"))
    }

    /// Creates a namespace with what `settings` sets: a description, an owner
    /// and a retention period. What it leaves out takes the engine's default.
    ///
    /// ```rust,no_run
    /// # use orcher_sdk::prelude::*;
    /// # use orcher_sdk::NamespaceSettings;
    /// # async fn f(client: &orcher_sdk::Client) -> Result<()> {
    /// client
    ///     .create_namespace_with(
    ///         "billing",
    ///         NamespaceSettings::new()
    ///             .with_description("Invoices and payment runs")
    ///             .with_retention_days(30),
    ///     )
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn create_namespace_with(
        &self,
        name: impl Into<String>,
        settings: NamespaceSettings,
    ) -> Result<orcher_sdk_core::Namespace> {
        self.namespace_client
            .create_namespace_with(name, settings)
            .await
            .map_err(|e| Error::from(e).with_call_context("Failed to create namespace"))
    }

    /// Fetches a namespace by name.
    pub async fn get_namespace(
        &self,
        name: impl Into<String>,
    ) -> Result<orcher_sdk_core::Namespace> {
        self.namespace_client
            .get_namespace(name)
            .await
            .map_err(|e| Error::from(e).with_call_context("Failed to get namespace"))
    }

    /// Lists namespaces, returning at most the first 100.
    pub async fn list_namespaces(&self) -> Result<Vec<orcher_sdk_core::Namespace>> {
        let (namespaces, _total) = self
            .namespace_client
            .list_namespaces(100, 0)
            .await
            .map_err(|e| Error::from(e).with_call_context("Failed to list namespaces"))?;
        Ok(namespaces)
    }

    /// Updates a namespace's description.
    ///
    /// The request sends the owner as empty and the retention period as zero.
    pub async fn update_namespace(
        &self,
        name: impl Into<String>,
        description: impl Into<String>,
    ) -> Result<orcher_sdk_core::Namespace> {
        self.namespace_client
            .update_namespace(name, description, "", 0)
            .await
            .map_err(|e| Error::from(e).with_call_context("Failed to update namespace"))
    }

    /// Changes what `settings` sets on a namespace: its description, owner or
    /// retention period. What it leaves out stays as it is; a retention period
    /// of 0 makes the namespace follow the engine's period again.
    pub async fn update_namespace_with(
        &self,
        name: impl Into<String>,
        settings: NamespaceSettings,
    ) -> Result<orcher_sdk_core::Namespace> {
        self.namespace_client
            .update_namespace_with(name, settings)
            .await
            .map_err(|e| Error::from(e).with_call_context("Failed to update namespace"))
    }

    /// Deprecates a namespace, so no new workflows can be started in it.
    pub async fn deprecate_namespace(&self, name: impl Into<String>) -> Result<()> {
        self.namespace_client
            .deprecate_namespace(name)
            .await
            .map(|_| ())
            .map_err(|e| Error::from(e).with_call_context("Failed to deprecate namespace"))
    }

    /// Soft-deletes a namespace.
    pub async fn delete_namespace(&self, name: impl Into<String>) -> Result<()> {
        self.namespace_client
            .delete_namespace(name)
            .await
            .map_err(|e| Error::from(e).with_call_context("Failed to delete namespace"))
    }

    /// The configuration this client was built with.
    pub fn config(&self) -> &ClientConfig {
        &self.config
    }

    /// The underlying sdk-core gRPC client.
    pub fn core_client(&self) -> &CoreClient {
        &self.core_client
    }

    /// The converter that encodes workflow inputs.
    pub fn data_converter(&self) -> &DataConverterType {
        &self.data_converter
    }

    /// Name of the encoding this client's converter produces.
    pub fn encoding(&self) -> &str {
        self.data_converter.encoding()
    }
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("server_url", &self.config.server_url)
            .field("namespace", &self.config.namespace)
            .field("timeout", &self.config.timeout)
            .field("use_payload_format", &self.config.use_payload_format)
            .finish()
    }
}

/// Core's connection options for `config`.
fn connect_options(config: &ClientConfig) -> ConnectOptions {
    let mut options = ConnectOptions::new(&config.server_url).with_namespace(&config.namespace);
    if let Some(ref key) = config.api_key {
        options = options.with_api_key(key);
    }
    if let Some(ref organization_id) = config.organization_id {
        options = options.with_organization_id(organization_id);
    }
    if let Some(ref tls) = config.tls {
        options = options.with_tls(crate::tls::to_core(tls));
    }
    if let Some(ref chain) = config.codec_chain {
        let seal = orcher_sdk_core::payload::PayloadSeal::from(chain.clone());
        options = options.with_payload_seal(if config.reject_unencrypted {
            seal.sealed_only()
        } else {
            seal
        });
    }
    options
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn a_workflow_retry_policy_left_at_its_count_sends_the_default() {
        let policy =
            crate::task::RetryPolicy::default().with_initial_interval(Duration::from_secs(2));
        assert_eq!(workflow_retry_policy(&policy).max_attempts, 3);
    }

    #[test]
    fn a_workflow_retry_policy_sends_zero_as_unlimited() {
        let policy = crate::task::RetryPolicy::default().with_max_attempts(0);
        assert_eq!(workflow_retry_policy(&policy).max_attempts, 0);
    }

    #[test]
    fn a_workflow_retry_policy_sends_its_count_as_given() {
        let policy = crate::task::RetryPolicy::default().with_max_attempts(5);
        assert_eq!(workflow_retry_policy(&policy).max_attempts, 5);
    }

    #[test]
    fn a_workflow_retry_policy_sends_its_non_retryable_errors() {
        let policy = crate::task::RetryPolicy::default()
            .with_non_retryable_errors(["InvalidInput", "Fraud"]);
        assert_eq!(
            workflow_retry_policy(&policy).non_retryable_errors,
            vec!["InvalidInput".to_string(), "Fraud".to_string()]
        );
    }

    fn seal_of(config: &ClientConfig) -> Option<orcher_sdk_core::payload::PayloadSeal> {
        connect_options(config).payload_seal
    }

    #[test]
    fn rejecting_unencrypted_payloads_refuses_what_the_chain_did_not_seal() {
        let chain = Arc::new(
            crate::payload::codec::CodecChain::new()
                .with_codec(crate::payload::codec::EncryptionPayloadCodec::new(&[7; 32])),
        );
        let config = ClientConfig::new("http://localhost:50051").with_codec_chain(chain);
        assert!(!seal_of(&config).expect("sealed").is_sealed_only());
        let config = config.reject_unencrypted();
        assert!(seal_of(&config).expect("sealed").is_sealed_only());
    }

    #[test]
    fn rejecting_unencrypted_payloads_without_a_chain_is_refused() {
        let config = ClientConfig::new("http://localhost:50051").reject_unencrypted();
        let Err(refused) = Client::from_config(config) else {
            panic!("a client rejecting unencrypted payloads was made without a chain");
        };
        assert!(
            refused.to_string().contains("reject_unencrypted"),
            "{refused}"
        );
    }

    #[test]
    fn test_client_debug() {
        let config = ClientConfig::default();
        // A real client needs a server, so this checks the config it would use.
        assert_eq!(config.server_url, "http://localhost:50051");
        assert_eq!(config.namespace, "default");
    }

    #[test]
    fn test_client_config_access() {
        let config = ClientConfig {
            server_url: "http://test:1234".to_string(),
            namespace: "test-ns".to_string(),
            timeout: Duration::from_secs(10),
            identity: "test-client".to_string(),
            use_payload_format: true,
            data_converter: None,
            codec_chain: None,
            reject_unencrypted: false,
            encryption: None,
            compression: None,
            api_key: None,
            no_api_key: false,
            organization_id: None,
            tls: None,
        };

        assert_eq!(config.server_url, "http://test:1234");
        assert_eq!(config.namespace, "test-ns");
        assert_eq!(config.timeout, Duration::from_secs(10));
        assert_eq!(config.identity, "test-client");
        assert!(config.use_payload_format);
    }

    #[tokio::test]
    async fn with_api_key_after_connecting_changes_the_credentials_sent() {
        let client = Client::connect("http://127.0.0.1:1").await.unwrap();
        assert_eq!(client.connection.options().api_key, None);

        let client = client.use_binary_serialization().with_api_key("key-123");

        assert_eq!(
            client.connection.options().api_key.as_deref(),
            Some("key-123")
        );
        // The binary converter chosen before survives the rebuild.
        assert_eq!(client.data_converter.encoding(), "binary");
    }

    #[tokio::test]
    async fn an_unusable_client_certificate_is_rejected_at_connect() {
        let mut tls = crate::client::ClientTlsConfig::new();
        tls.client_key = Some(b"key".to_vec());
        let config = ClientConfig::new("https://orcher.example").with_tls(tls);
        let Err(err) = Client::with_config(config).await else {
            panic!("must fail");
        };
        assert!(err.to_string().contains("must be set together"), "{err}");
    }

    #[test]
    fn test_data_converter_type_default() {
        let converter = DataConverterType::default();
        assert_eq!(converter.encoding(), "json");
    }

    #[test]
    fn test_data_converter_type_json() {
        let converter = DataConverterType::Json(JsonPayloadConverter);
        let payload = converter.to_payload(&42).unwrap();
        assert!(payload.is_json());
        assert_eq!(converter.encoding(), "json");
    }

    #[test]
    fn test_data_converter_type_binary() {
        let converter = DataConverterType::Binary(BinaryPayloadConverter);
        assert_eq!(converter.encoding(), "binary");
    }

    #[test]
    fn test_client_config_with_custom_converter() {
        let config = ClientConfig {
            data_converter: Some(DataConverterType::Binary(BinaryPayloadConverter)),
            ..Default::default()
        };
        assert!(config.data_converter.is_some());
    }

    #[test]
    fn test_client_config_payload_format_enabled_by_default() {
        let config = ClientConfig::default();
        assert!(config.use_payload_format);
    }
}
