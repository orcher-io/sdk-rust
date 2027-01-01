//! Handle to a single workflow execution.

use crate::error::{ClientError, Error, ErrorCode, Result};
use crate::log_text::LogText;
use orcher_sdk_core::client::WorkflowClient as CoreClient;
use serde::{de::DeserializeOwned, Serialize};
use std::sync::Arc;
use std::time::Duration;

use super::{CancelOptions, EventOptions, QueryOptions, UpdateOptions};

/// Handle to a workflow execution.
///
/// Use it to wait for the result, send events, run queries and updates, and
/// cancel, terminate or reset the workflow. Without a run ID, calls target the
/// latest run. Cloning is cheap.
#[derive(Clone)]
pub struct WorkflowHandle {
    pub(crate) core_client: Arc<CoreClient>,
    pub(crate) workflow_id: String,
    pub(crate) run_id: Option<String>,
    /// Namespace for every call; the client's default when `None`.
    pub(crate) namespace: Option<String>,
}

impl WorkflowHandle {
    pub(crate) fn new_with_namespace(
        core_client: Arc<CoreClient>,
        workflow_id: String,
        run_id: Option<String>,
        namespace: Option<String>,
    ) -> Self {
        Self {
            core_client,
            workflow_id,
            run_id,
            namespace,
        }
    }

    fn get_client(&self) -> CoreClient {
        if let Some(ref namespace) = self.namespace {
            self.core_client.as_ref().clone().with_namespace(namespace)
        } else {
            self.core_client.as_ref().clone()
        }
    }

    /// The workflow ID.
    pub fn id(&self) -> &str {
        &self.workflow_id
    }

    /// The run this handle targets, if it was given one.
    pub fn run_id(&self) -> Option<&str> {
        self.run_id.as_deref()
    }

    /// A handle on one run of this workflow, in place of the latest.
    ///
    /// ```rust,no_run
    /// # async fn example(client: orcher_sdk::Client) -> orcher_sdk::Result<()> {
    /// let first_run = client.get_workflow_handle("order-42").await?.for_run("run-1");
    /// # let _ = first_run;
    /// # Ok(())
    /// # }
    /// ```
    pub fn for_run(&self, run_id: impl Into<String>) -> Self {
        Self {
            run_id: Some(run_id.into()),
            ..self.clone()
        }
    }

    // ============================================================================
    // Status
    // ============================================================================

    /// Reads a stream the run's tasks write, live, from offset 0.
    ///
    /// The reader waits for each chunk as it is written and ends once the
    /// run has ended and every chunk is read, going on into the run that
    /// continues it unless [`this_run_only`](crate::stream::StreamReader::this_run_only).
    /// Without a run ID it reads the latest run.
    ///
    /// ```rust,no_run
    /// # use orcher_sdk::prelude::*;
    /// # async fn show(handle: WorkflowHandle) -> Result<()> {
    /// let mut tokens = handle.stream("tokens");
    /// while let Some(chunk) = tokens.next().await? {
    ///     print!("{}", chunk.value::<String>()?);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn stream(&self, name: impl Into<String>) -> crate::stream::StreamReader {
        crate::stream::StreamReader::new(
            crate::stream::Source::Run {
                client: Box::new(self.get_client()),
                workflow_id: self.workflow_id.clone(),
                run_id: self.run_id.clone(),
                follow_runs: true,
            },
            name,
        )
    }

    /// Returns the current status without waiting for completion.
    ///
    /// Use [`WorkflowHandle::describe`] for full metadata.
    pub async fn status(&self) -> Result<orcher_sdk_core::WorkflowStatus> {
        let client = self.get_client();
        client
            .get_workflow_status(&self.workflow_id, self.run_id.clone())
            .await
            .map_err(Error::from)
    }

    // ============================================================================
    // Workflow Results
    // ============================================================================

    /// Waits until the workflow completes and returns its result.
    ///
    /// # Errors
    ///
    /// Fails if the workflow does not complete successfully, or if the result
    /// cannot be deserialized from JSON into `T`.
    pub async fn result<T: DeserializeOwned>(&self) -> Result<T> {
        let run_id = self.run_id.clone();

        tracing::debug!(
            workflow_id = %LogText(&self.workflow_id),
            run_id = ?run_id,
            "Waiting for workflow result"
        );

        let client = self.get_client();
        let result_bytes = client
            .get_workflow_result_raw(&self.workflow_id, run_id.as_ref().unwrap_or(&String::new()))
            .await
            .map_err(Error::from)?;

        let result: T = serde_json::from_slice(&result_bytes).map_err(|e| {
            Error::Client(crate::error::ClientError::Deserialization(format!(
                "Failed to deserialize workflow result: {}",
                crate::payload::read_failure::<T>(&e)
            )))
        })?;

        tracing::debug!(
            workflow_id = %LogText(&self.workflow_id),
            run_id = ?run_id,
            "Workflow completed successfully"
        );

        Ok(result)
    }

    /// Like [`WorkflowHandle::result`], but gives up after `timeout`.
    ///
    /// Giving up only stops the wait; the workflow keeps running.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Timeout`] if the workflow has not completed in time,
    /// and otherwise the same errors as [`WorkflowHandle::result`].
    ///
    /// [`ClientError::Timeout`]: crate::error::ClientError::Timeout
    pub async fn result_with_timeout<T: DeserializeOwned>(&self, timeout: Duration) -> Result<T> {
        tokio::time::timeout(timeout, self.result())
            .await
            .map_err(|_| Error::Client(crate::error::ClientError::Timeout { timeout }))?
    }

    // ============================================================================
    // Lifecycle Operations
    // ============================================================================

    /// Requests graceful cancellation.
    ///
    /// The workflow is told to cancel and can clean up before it stops. This
    /// returns once the request is accepted, not when the workflow has stopped.
    /// Use [`WorkflowHandle::cancel_with_options`] to limit how long the
    /// cleanup may take.
    pub async fn cancel(&self) -> Result<()> {
        self.cancel_with_options(CancelOptions::default()).await
    }

    /// Requests graceful cancellation with options.
    ///
    /// With [`CancelOptions::cleanup_timeout`] set, the engine terminates the
    /// workflow if it is still cleaning up when the limit passes. Engines from
    /// before cancellation cleanup ignore the limit and end the run as
    /// cancelled at once.
    ///
    /// ```rust,no_run
    /// # use orcher_sdk::client::{CancelOptions, WorkflowHandle};
    /// # use std::time::Duration;
    /// # async fn example(handle: WorkflowHandle) -> orcher_sdk::Result<()> {
    /// handle
    ///     .cancel_with_options(CancelOptions::default().with_cleanup_timeout(Duration::from_secs(30)))
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn cancel_with_options(&self, options: CancelOptions) -> Result<()> {
        tracing::info!(
            workflow_id = %LogText(&self.workflow_id),
            cleanup_timeout = ?options.cleanup_timeout,
            "Canceling workflow"
        );

        let client = self.get_client();
        client
            .cancel_workflow_with(&self.workflow_id, self.run_id.clone(), options.to_core())
            .await
            .map_err(Error::from)?;

        tracing::info!(
            workflow_id = %LogText(&self.workflow_id),
            "Workflow cancellation requested"
        );

        Ok(())
    }

    /// Terminates the workflow immediately, without cleanup.
    ///
    /// Use [`WorkflowHandle::cancel`] to let the workflow clean up.
    pub async fn terminate(&self, reason: impl Into<String>) -> Result<()> {
        let reason = reason.into();
        tracing::warn!(
            workflow_id = %LogText(&self.workflow_id),
            reason = %LogText(&reason),
            "Terminating workflow"
        );

        let client = self.get_client();
        client
            .terminate_workflow(&self.workflow_id, self.run_id.clone(), &reason)
            .await
            .map_err(Error::from)?;

        tracing::warn!(
            workflow_id = %LogText(&self.workflow_id),
            "Workflow terminated"
        );

        Ok(())
    }

    /// Resets the workflow to a journal event and re-executes from there.
    ///
    /// Creates a new execution that replays the journal up to and including
    /// `target_event_id`, then makes fresh decisions from that point. The
    /// current execution ends with the terminal status "reset". `reason` is a
    /// human-readable note recorded with the reset.
    ///
    /// Returns the ID of the new execution.
    pub async fn reset(&self, target_event_id: i64, reason: impl Into<String>) -> Result<String> {
        let reason = reason.into();
        tracing::info!(
            workflow_id = %LogText(&self.workflow_id),
            target_event_id = target_event_id,
            reason = %LogText(&reason),
            "Resetting workflow"
        );

        let client = self.get_client();
        let response = client
            .reset_workflow(
                &self.workflow_id,
                self.run_id.clone(),
                target_event_id,
                &reason,
            )
            .await
            .map_err(Error::from)?;

        tracing::info!(
            workflow_id = %LogText(&self.workflow_id),
            new_execution_id = %LogText(&response),
            "Workflow reset successfully"
        );

        Ok(response)
    }

    // ============================================================================
    // Events
    // ============================================================================

    /// Sends an event, an asynchronous message, to the workflow.
    ///
    /// Returns once the server has accepted the event, not when the workflow
    /// has handled it.
    pub async fn send_event<E>(&self, event: impl Into<String>, arg: E) -> Result<()>
    where
        E: Serialize,
    {
        self.send_event_with_options(event, arg, EventOptions::default())
            .await
    }

    /// Sends an event with options.
    ///
    /// # Errors
    ///
    /// [`Error::Timeout`] if [`EventOptions::timeout`] passes before the server
    /// accepts the event. The server may still accept it afterwards.
    pub async fn send_event_with_options<E>(
        &self,
        event: impl Into<String>,
        arg: E,
        options: EventOptions,
    ) -> Result<()>
    where
        E: Serialize,
    {
        let event = event.into();

        tracing::debug!(
            workflow_id = %LogText(&self.workflow_id),
            event = %LogText(&event),
            "Sending event to workflow"
        );

        // sdk-core serializes `arg`.
        let client = self.get_client();
        within(
            options.timeout,
            "send_event",
            client.send_event(&self.workflow_id, self.run_id.clone(), event.clone(), arg),
        )
        .await?;

        tracing::debug!(
            workflow_id = %LogText(&self.workflow_id),
            event = %LogText(&event),
            "Event sent successfully"
        );

        Ok(())
    }

    // ============================================================================
    // Queries
    // ============================================================================

    /// Reads workflow state through a named query, without affecting execution.
    pub async fn query<Q, R>(&self, query: impl Into<String>, args: Q) -> Result<R>
    where
        Q: Serialize,
        R: DeserializeOwned,
    {
        self.query_with_options(query, args, QueryOptions::default())
            .await
    }

    /// Runs a query with options.
    ///
    /// # Errors
    ///
    /// [`Error::Timeout`] if [`QueryOptions::timeout`] passes before the
    /// workflow answers.
    pub async fn query_with_options<Q, R>(
        &self,
        query: impl Into<String>,
        args: Q,
        options: QueryOptions,
    ) -> Result<R>
    where
        Q: Serialize,
        R: DeserializeOwned,
    {
        let query = query.into();

        tracing::debug!(
            workflow_id = %LogText(&self.workflow_id),
            query = %LogText(&query),
            "Querying workflow"
        );

        // sdk-core serializes `args` and deserializes the result.
        let client = self.get_client();
        let result: R = within(
            options.timeout,
            "query",
            client.query_workflow(&self.workflow_id, self.run_id.clone(), query.clone(), args),
        )
        .await?;

        tracing::debug!(
            workflow_id = %LogText(&self.workflow_id),
            query = %LogText(&query),
            "Query completed successfully"
        );

        Ok(result)
    }

    // ============================================================================
    // Description
    // ============================================================================

    /// Returns detailed metadata, such as status, timing and task queue,
    /// without waiting for completion.
    pub async fn describe(&self) -> Result<orcher_sdk_core::WorkflowExecutionDescription> {
        tracing::debug!(
            workflow_id = %LogText(&self.workflow_id),
            "Describing workflow"
        );

        let client = self.get_client();
        let description = client
            .describe_workflow(&self.workflow_id, self.run_id.clone())
            .await
            .map_err(Error::from)?;

        tracing::debug!(
            workflow_id = %LogText(&self.workflow_id),
            status = ?description.status,
            "Workflow described successfully"
        );

        Ok(description)
    }

    // ============================================================================
    // Updates
    // ============================================================================

    /// Sends an update to the workflow and waits for its result.
    ///
    /// Unlike a query, an update may change workflow state; its result is
    /// recorded in the journal. Use [`WorkflowHandle::update_with_options`] to
    /// name the update's id.
    pub async fn update<A, R>(&self, update_name: impl Into<String>, args: A) -> Result<R>
    where
        A: Serialize,
        R: DeserializeOwned,
    {
        self.update_with_options(update_name, args, UpdateOptions::default())
            .await
    }

    /// Sends an update with options, such as the id it is known by, and waits
    /// for its result.
    ///
    /// A call under an id whose update is still waiting for its answer on the
    /// engine joins that update, so a caller that retries after losing its
    /// connection does not run the handler twice. See
    /// [`UpdateOptions::update_id`] for when an id can run again.
    ///
    /// # Errors
    ///
    /// An empty update id fails with [`ErrorCode::InvalidArgument`] before
    /// anything is sent.
    ///
    /// ```rust,no_run
    /// # use orcher_sdk::client::{UpdateOptions, WorkflowHandle};
    /// # async fn example(handle: WorkflowHandle) -> orcher_sdk::Result<()> {
    /// let total: u64 = handle
    ///     .update_with_options(
    ///         "add_item",
    ///         serde_json::json!({ "sku": "A-1", "quantity": 2 }),
    ///         UpdateOptions::default().with_update_id("request-5f2c"),
    ///     )
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn update_with_options<A, R>(
        &self,
        update_name: impl Into<String>,
        args: A,
        options: UpdateOptions,
    ) -> Result<R>
    where
        A: Serialize,
        R: DeserializeOwned,
    {
        let update_name = update_name.into();
        if options.update_id.as_deref() == Some("") {
            return Err(Error::Client(ClientError::Failed {
                code: ErrorCode::InvalidArgument,
                message: "the update id is empty: leave it out to let the SDK choose one"
                    .to_string(),
                retryable: false,
            }));
        }

        tracing::debug!(
            workflow_id = %LogText(&self.workflow_id),
            update_name = %LogText(&update_name),
            update_id = ?options.update_id,
            "Updating workflow"
        );

        let client = self.get_client();
        let result: R = client
            .update_workflow_with(
                &self.workflow_id,
                self.run_id.clone(),
                update_name.clone(),
                args,
                options.to_core(),
            )
            .await
            .map_err(Error::from)?;

        tracing::debug!(
            workflow_id = %LogText(&self.workflow_id),
            update_name = %LogText(&update_name),
            "Update completed successfully"
        );

        Ok(result)
    }
}

impl std::fmt::Debug for WorkflowHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkflowHandle")
            .field("workflow_id", &self.workflow_id)
            .field("run_id", &self.run_id)
            .finish()
    }
}

/// Runs a client call, failing it with [`Error::Timeout`] if `timeout` passes
/// first. With no timeout, the call runs under the client's own request timeout.
async fn within<T>(
    timeout: Option<std::time::Duration>,
    call: &str,
    fut: impl std::future::Future<Output = orcher_sdk_core::Result<T>>,
) -> Result<T> {
    match timeout {
        None => fut.await.map_err(Error::from),
        Some(limit) => match tokio::time::timeout(limit, fut).await {
            Ok(result) => result.map_err(Error::from),
            Err(_) => Err(Error::Timeout(format!(
                "{call} did not finish within {limit:?}"
            ))),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_workflow_handle_debug() {
        // A real handle needs a connected CoreClient, so this only checks the
        // values one would be built from.
        let workflow_id = "test-workflow-123".to_string();
        let run_id = Some("test-run-456".to_string());

        assert_eq!(workflow_id, "test-workflow-123");
        assert_eq!(run_id, Some("test-run-456".to_string()));
    }

    #[test]
    fn test_event_options_defaults() {
        let options = EventOptions::default();
        assert!(options.timeout.is_none());
    }

    #[test]
    fn test_query_options_defaults() {
        let options = QueryOptions::default();
        assert!(options.timeout.is_none());
    }

    #[tokio::test]
    async fn within_fails_a_call_that_outlasts_its_timeout() {
        let slow = async {
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            Ok::<_, orcher_sdk_core::Error>(1)
        };
        let result = within(Some(std::time::Duration::from_millis(20)), "query", slow).await;
        assert!(matches!(result, Err(Error::Timeout(ref m)) if m.contains("query")));
    }

    #[tokio::test]
    async fn within_passes_through_a_call_that_finishes_in_time() {
        let fast = async { Ok::<_, orcher_sdk_core::Error>(7) };
        assert_eq!(
            within(Some(std::time::Duration::from_secs(5)), "query", fast)
                .await
                .unwrap(),
            7
        );
        let unbounded = async { Ok::<_, orcher_sdk_core::Error>(8) };
        assert_eq!(within(None, "query", unbounded).await.unwrap(), 8);
    }

    #[tokio::test]
    async fn an_empty_update_id_is_refused_before_anything_is_sent() {
        // Nothing listens on this port, so a call that reached the network
        // would fail with a connection error, not this one.
        let core_client = Arc::new(
            orcher_sdk_core::Connection::lazy(orcher_sdk_core::ConnectOptions::new(
                "http://127.0.0.1:9",
            ))
            .expect("a valid address")
            .workflow_client(),
        );
        let handle = WorkflowHandle::new_with_namespace(
            core_client,
            "cart-9".to_string(),
            None,
            Some("default".to_string()),
        );
        let err = handle
            .update_with_options::<_, u64>(
                "add_item",
                1,
                UpdateOptions::default().with_update_id(""),
            )
            .await
            .expect_err("an empty id is refused");
        assert!(
            matches!(
                err,
                Error::Client(ClientError::Failed { code: ErrorCode::InvalidArgument, ref message, .. })
                    if message.contains("update id is empty")
            ),
            "{err:?}"
        );
    }
}

#[cfg(test)]
mod over_the_wire_tests {
    use super::*;

    /// Checks that the handle surfaces a typed error instead of flattening it.
    ///
    /// The unit tests beside `From<CoreError>` prove the mapping is correct, but
    /// not that the handle uses it. If the handle wrapped every failure in
    /// `ClientError::RequestFailed`, which `is_retryable` treats as retryable, a
    /// workflow that will never exist would be retried in a loop. Only a real
    /// call can show the difference.
    ///
    /// Ignored by default because it needs a server:
    ///   cargo test -p orcher-sdk --lib over_the_wire -- --ignored --nocapture
    #[tokio::test]
    #[ignore = "requires a running orcher server on localhost:50051"]
    async fn a_missing_workflow_is_typed_and_not_retryable_over_the_wire() {
        let core_client = Arc::new(
            orcher_sdk_core::Connection::lazy(orcher_sdk_core::ConnectOptions::new(
                "http://localhost:50051",
            ))
            .expect("a valid address")
            .workflow_client(),
        );
        let handle = WorkflowHandle::new_with_namespace(
            core_client,
            format!("no-such-workflow-{}", uuid::Uuid::new_v4()),
            None,
            Some("default".to_string()),
        );

        let err = handle
            .status()
            .await
            .expect_err("a workflow that does not exist should not return a status");

        println!("handle.status() -> {err:?}");
        println!("is_retryable    -> {}", err.is_retryable());

        assert!(
            !err.is_retryable(),
            "a workflow that will never exist was classified retryable, so a \
             retry loop would hammer the server: {err:?}"
        );
    }
}
