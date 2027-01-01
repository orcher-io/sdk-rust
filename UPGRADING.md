# Upgrading

This file lists what changes for your code from one release to the next, and
what to use in place of anything deprecated.

## How deprecation works

- A deprecated item is marked `#[deprecated]` with the release it was
  deprecated in and what to use instead, so the compiler warns where you use it.
  It is listed here and in the changelog.
- It keeps working for at least two minor releases and six months, whichever is
  longer.
- It is removed only in a major release. Before 1.0 that means a release that
  says so here; nothing deprecated is removed in 0.x without one.

## Unreleased

With engine 0.9.0 and later, a workflow id starts only once. This
comes with the engine, not with this SDK: a start that sets no
`id_reuse_policy` and uses an id an earlier run carried is refused with
`ClientError::WorkflowAlreadyExists`, naming the earlier run, however that run
ended. Before, a closed id started again and ran the whole workflow a second
time. To go on with the earlier run, take a handle on the id. To run an id
again, say so on the start:
`.with_id_reuse_policy(WorkflowIdReusePolicy::AllowDuplicate)`, or
`AllowDuplicateFailedOnly` to start again only if the earlier run did not
complete, or `TerminateIfRunning` to end an open run and start. Older engines
know all these policies, so you can set them before you upgrade the engine.
Starts without a workflow id, schedules and child workflows are not affected.

The workflow clock now works in the language's own types, as Go, Python and
TypeScript do. `ctx.time().now()` and `ctx.time().started_at()` return a
`std::time::SystemTime`, to the millisecond, instead of whole seconds as an
`i64`, and `WorkflowTime::new` takes a `SystemTime`. `elapsed_secs()` and
`elapsed_millis()` are removed: use `elapsed()`, a `Duration`, with
`.as_secs()` or `.as_millis()`. The test `MockClock::elapsed_ms()` is removed
too: use `elapsed()`.

A client or worker given no server URL, namespace or API key now reads
`ORCHER_SERVER_URL`, `ORCHER_NAMESPACE` and `ORCHER_API_KEY`, before falling
back to `http://localhost:50051`, `"default"` and no key. A value set in code
always wins, and an empty one counts as not set, so `.server_url("")` no
longer fails to build: it means the variable or the default. To send no key
while `ORCHER_API_KEY` is set, for example to a second engine, call
`.no_api_key()` on the worker builder or the `ClientConfig`, or set
`ClientConfig::no_api_key`; a `ClientConfig` with both a key and
`no_api_key` fails to connect. On the builder the last call wins, and an
empty key after `.no_api_key()` does not bring the variable back. If your
deployment sets these variables for something else, set the values in code.

A key is never sent in plaintext to another machine. So a worker or client
on an `http://` address of another machine, such as `http://engine:50051`,
that ran without a key before now refuses to connect when `ORCHER_API_KEY` is
set. Use `https://`, call `.no_api_key()`, or set
`ORCHER_ALLOW_PLAINTEXT_CREDENTIALS=true` on a network you trust.

A worker whose code does not set `max_live_runs` now refuses to build when
`ORCHER_MAX_LIVE_RUNS` is not a whole number of at least 0, naming the
variable. Before, such a value meant 0 without a word.

The `TracingInterceptor`'s spans now have the names and attributes of the
other SDKs, so dashboards and queries built on the old ones need updating. A
task attempt's span is now exported as `task.<name>` (was the task's name
alone), and its attributes are `orcher.task.name` (was `name`), `orcher.task.id` (was
`id`), `orcher.task.attempt` (was `attempt`), `orcher.workflow.id` and
`orcher.workflow.run_id`; `operation`, `task_queue` and `namespace` are gone.
An actor operation's span is `actor.<name>`, with `orcher.actor.name` and
`orcher.actor.key`. A workflow activation no longer gets a span, as in Go and
TypeScript: the run keeps its one `workflow.<type>` span. Spans opened in
workflow code still join the run's trace, now directly under
`workflow.<type>`, and `tracing` events in workflow code are no longer inside
an `orcher.execution` span, so a log line from workflow code no longer shows
the span's fields. The span is still called `orcher.execution` in `tracing`.

## 0.21.1 and 0.22.0

This release builds on sdk-core 0.30.1. A crate that also depends on
`orcher-sdk-core` must move to 0.30 with it, because this SDK re-exports its
types. sdk-core now refuses a workflow answer in which two calls share a step,
and waits a little before handing back an activation it could not process, in
place of handing it back at once. Workflows written with this SDK never do the
first, so there is nothing to change in your code. With 0.30.1, a worker logs
one start line at info and nothing per poller or activation. A worker that
fell back to polling goes back to the stream once the stream opens again,
trying after 30 seconds and then less often, up to every 5 minutes. A query or
update that a stopping engine took back is sent again, and a missed actor
heartbeat is sent again after a second.

`SessionOptions::max_concurrent_tasks` and `heartbeat_interval`, with
`with_max_concurrent_tasks()` and `with_heartbeat_interval()`, are removed.
Nothing ever read them: a worker's sessions share one session queue, so a
per-session limit can't be kept, and sessions send no heartbeats. Delete the
calls. How many sessions a worker hosts is the worker's `max_sessions`.

The built-in interceptors now work the same way in every Orcher SDK:

- A workflow run reaches the interceptors once when it starts and once when it
  ends, not once per activation. `before_execution` runs on the activation
  that starts the run (not on one that replays it), and `after_execution` or
  `on_error` on the one that ends it. The duration counts from when the run
  started. A run that is cancelled or restarted fresh goes to
  `after_execution` with `outcome` set to `cancelled` or `restarted_fresh` in
  the context's metadata; a completed one has `completed`. The metadata also
  carries `run_id`, and a task's carries its run's `run_id` and
  `workflow_id`. Your own `InterceptorHook` sees the same calls.
- `MetricsSnapshot` changes shape: `workflows` and `tasks` are
  `ExecutionStats` with `started`, `completed`, `failed`, `cancelled`,
  `restarted_fresh`, `retries` and `seconds`, and `by_workflow_type` and
  `by_task_name` hold the same per name. `snap.workflow_started` becomes
  `snap.workflows.started`, and `workflow_total_ms` becomes
  `workflows.seconds`, in seconds. A cancelled or restarted run is not
  counted as failed. `interceptor::metric_names` has the names to export them
  under, `orcher.worker.workflow.duration` and so on, labelled
  `orcher.workflow.type`, `orcher.task.name` and `orcher.outcome`.
- `LoggingInterceptor` logs a run's start and end once, with `run`, the
  outcome, and `duration` in seconds in place of `duration_ms`.
- The new `opentelemetry` feature makes each workflow run one OpenTelemetry
  trace, whose IDs come from the run ID as in every Orcher SDK
  (`interceptor::run_trace_ids`). With `TracingInterceptor` in the chain and a
  `tracing-opentelemetry` layer, the spans of a run's activations and tasks
  join that trace, and a `workflow.<type>` span from the run's start to its
  end is sent through `opentelemetry::global` when the run ends. Install
  `interceptor::otel::RunIdGenerator` on the tracer provider so that span has
  the ID the other spans name as their parent.

A failure now reads once. `Error`'s `Workflow`, `Task`, `Client` and
`Worker` variants show the error they hold, without "Workflow error: " or
"Task error: " in front of it, so a run whose task failed for good ends with
`Workflow failed: Task 'ship' failed after 3 attempts: the carrier doesn't
answer`, where it said `Workflow error: Workflow failed: Workflow error: Task
'ship' failed after 3 attempts: …`. Code that matched on the old words should
match on the variants instead.
The same four variants now also pass `source()` through: it returns the
held error's own source, not the held error. Code that walks `source()` to
find a `TaskError` or `WorkflowError` should match on the variant instead.

Runs already open replay safely across this change. Replay compares which
steps a run takes (task types and step ids), never their inputs or results,
so a workflow that puts an error's text into a later task's input or a
recorded value replays as before: a step already in the journal keeps what it
recorded, and only new steps see the new text. One case needs care. A
workflow that chooses its next step by matching on that text, for example
`if e.to_string().starts_with("Workflow error")`, takes another path, and its
open runs are held as non-deterministic until code that replays them is
deployed. Match on the error's variant instead.

A failed task attempt is now logged as a warning (`task failed`, with the
task, its attempt and the error), as in Go, unless a `LoggingInterceptor`
already logs it. A cancelled task is not logged. The warning carries the
task's error message, so keep personal data out of error messages, or turn
the `orcher_sdk::worker::runtime` target down to `error` in your tracing
filter. `TaskError` is now in the prelude.

## 0.21.0

`WorkflowStatus` comes from sdk-core 0.29.0, and gains `Reset` (terminal),
`Pending` and `Unknown` (neither terminal nor running). It is now
`#[non_exhaustive]`, so a status added later is not a breaking change: a
`match` on it needs a wildcard arm.

```rust
match handle.status().await? {
    WorkflowStatus::Running | WorkflowStatus::Pending => { /* still going */ }
    WorkflowStatus::Completed => { /* done */ }
    _ => { /* ended another way, or a status this version doesn't know */ }
}
```

A status this version does not know used to read as `Running`; it now reads
as `Unknown`, so code waiting for a run to leave `Running` is not kept waiting
on a run that ended.

## 0.20.0

`WorkflowContext::version()` is removed, along with the built-in `version`
query and the `version` field of the built-in `workflow_info` query. The value
was a label that always read "1.0.0", whatever the workflow declared, and it
played no part in replay. The other Orcher SDKs have no such value.

- To name the code release a worker runs, set `WorkerBuilder::version_id`.
- To change a workflow's code safely while runs are open, use `ctx.patched`.
- `WorkflowContext::new` no longer takes a version: call
  `WorkflowContext::new(execution, replaying)`.

### Parallel branches

Branches that run at the same time (`join!`, `join_all`, `select!`) now keep
the same step ids on every replay, however their results come back. Before,
a branch whose result was already in the history ran on to its next step
before the other branches had reached their first, so the steps were numbered
differently from the first run. With two or more steps in each branch, the run
stopped making progress.

The worker now hands the workflow the history's results one at a time, in the
order the engine recorded them, and lets the code run as far as it can before
handing it the next, as the Go and Java SDKs do. Nothing changes in your code.

A run started before this release with two or more steps in each of several
branches at once may not replay under it, if its results came back in another
order from the calls. Such a run was already affected by the bug above.

## 0.19.0

The Rust SDK now uses the names the other Orcher SDKs use. Each old name still
works and gives a deprecation warning.

| Deprecated | Use instead |
|---|---|
| `ctx.rand()` | `ctx.random()` |
| `Client::with_encryption(&key)` and `WorkerBuilder::with_encryption(&key)` | `.encryption(Encryption::new(key))`. Add older keys with `.decryption_key(id, key)`, and create a key with `Encryption::generate_key()`. |
| `Client::with_gzip_compression()` and `WorkerBuilder::with_gzip_compression()` | `.compression(Compression::Gzip)` |
| `ctx.execute_child_workflow_with_options(wf, input, options)` | `ctx.execute_child_workflow(wf, input).options(options)`, or chain single options such as `.workflow_id(..)`, `.task_queue(..)` and `.execution_timeout(..)` |
| `ctx.start_child_workflow_with_options(wf, input, options)` | `ctx.start_child_workflow(wf, input).options(options)`, with the same chained options |
| `client.get_workflow_handle_with_run_id(id, run_id)` | `client.get_workflow_handle(id).await?.for_run(run_id)` |
| `WorkerBuilder::poll_interval(..)` and `WorkerConfig::poll_interval` | Nothing: it never had an effect, since workers hold long polls open. Remove the call. |

New:

- `WorkerBuilder::shutdown_grace_time(duration)`: how long a stopping worker
  lets the work it is running finish before handing the rest back to the engine
  (default 30 seconds, as in every SDK).

Your code still builds as it is: `execute_child_workflow` and
`start_child_workflow` now return a call that you can chain options onto, and
awaiting it gives the same result as before.

```rust
// Before
let receipt: Receipt = ctx
    .execute_child_workflow_with_options(charge, order, ChildWorkflowOptions {
        workflow_id: Some(format!("charge-{id}")),
        ..Default::default()
    })
    .await?;

// Now
let receipt: Receipt = ctx
    .execute_child_workflow(charge, order)
    .workflow_id(format!("charge-{id}"))
    .await?;
```

### Error codes

Client errors now carry the same codes as the Go and Java SDKs, taken from
sdk-core, and say whether trying again could help in the same way.

| Before | Now |
|---|---|
| A cancelled run's `handle.result()`: `WorkflowError::Panic`, code `WORKFLOW_FAILED` | `WorkflowError::Canceled`, code `WORKFLOW_CANCELED` |
| A terminated run: `WorkflowError::Panic` | `WorkflowError::Terminated`, code `WORKFLOW_TERMINATED` |
| A run that timed out: `WorkflowError::Panic` | `WorkflowError::TimedOut`, code `WORKFLOW_TIMEOUT` |
| A failed run: `WorkflowError::Panic`, code `WORKFLOW_FAILED` | `WorkflowError::ExecutionFailed`, code `WORKFLOW_EXECUTION_FAILED` |
| A call the engine refused: `ClientError::RequestFailed` or `ClientError::ServerError`, code `SERVER_ERROR`, always retryable | `ClientError::Failed { code, message, retryable }`, with codes such as `UNAUTHENTICATED`, `PERMISSION_DENIED`, `INVALID_ARGUMENT`, `NOT_FOUND` and `UNAVAILABLE` |
| An engine that can't be reached on start: `ClientError::RequestFailed` | `ClientError::Failed`, code `UNAVAILABLE`, retryable, as in Go and Java |
| `ClientError::AuthenticationFailed` and `AuthorizationFailed`: codes `AUTHENTICATION_FAILED` and `AUTHORIZATION_FAILED` | The same variants, codes `UNAUTHENTICATED` and `PERMISSION_DENIED` |
| `ClientError::Timeout`: code `REQUEST_TIMEOUT` | Code `TIMEOUT` |
| Input that can't be serialized: `ClientError::RequestFailed`, retryable | `Error::Serialization`, not retryable |
| An sdk-core error with added context: `Error::Other` | The error it wraps, with the context in its message |

If you match on these variants or codes, update the match. `is_retryable()`
is now false for refused keys, missing scopes, invalid arguments, taken ids and
runs that ended, and true for an unreachable or unavailable engine.
