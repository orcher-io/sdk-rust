//! Contract suite driver: a Rust worker, checked by orcher-verify.
//!
//! Starts a worker that serves the shared contract catalog, then has
//! orcher-verify (sdk-core's `verify/`) run the shared contract scenarios
//! against it: the catalog and the judgement are sdk-core's, the same for
//! every SDK. What orcher-verify cannot judge from a client, because it needs
//! workers of this harness's own, is run here: the scenarios in
//! `harness-scenarios.json`, and the worker's own wire metrics.
//!
//! Usage, against an engine already listening on :50051:
//!   ./contract/run.sh
//!
//! Exits non-zero if any scenario fails.

mod catalog;

use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use clap::Parser;
use orcher_sdk::client::{ClientConfig, StartWorkflowOptions};
use orcher_sdk::prelude::*;
use serde::Deserialize;
use serde_json::Value;

#[derive(Parser, Debug, Clone)]
#[command(about = "ORCHER contract harness (Rust worker, judged by orcher-verify)")]
struct Args {
    /// Engine gRPC endpoint.
    #[arg(
        long,
        env = "ORCHER_SERVER_URL",
        default_value = "http://localhost:50051"
    )]
    server_url: String,

    /// Namespace to run in.
    ///
    /// A real namespace, not `default`. A child workflow created in `default`
    /// instead of its parent's namespace is stranded where no worker claims
    /// it, but in `default` itself the wrong namespace and the right one are
    /// the same string, so the child-workflow scenarios could not tell them
    /// apart.
    ///
    /// Created on start when it does not exist yet.
    #[arg(long, env = "ORCHER_NAMESPACE", default_value = "contract")]
    namespace: String,

    /// Task queue the worker serves and scenarios start on.
    #[arg(long, default_value = "contract")]
    task_queue: String,

    /// The scenarios this harness runs itself: those orcher-verify skips.
    #[arg(long, default_value = "contract/harness-scenarios.json")]
    scenarios: String,

    /// The orcher-verify binary that runs the shared scenarios.
    #[arg(long, env = "ORCHER_VERIFY", default_value = "orcher-verify")]
    verify: String,

    /// Seconds to wait for a workflow to reach a terminal state.
    #[arg(long, default_value_t = 30)]
    result_timeout_secs: u64,

    /// Run only a worker on `--task-queue`, and no scenarios. The harness
    /// starts itself this way for `kind: "worker_crash"`, whose task takes its
    /// worker process down.
    #[arg(long)]
    worker_only: bool,

    /// API key every client and worker of the harness sends, for an engine
    /// that authenticates callers. Unset, they send none.
    #[arg(long, env = "ORCHER_API_KEY")]
    api_key: Option<String>,

    /// How the harness's workers receive their work: `poll`, or `stream` for
    /// the worker session, which needs an engine that serves it
    /// (`ORCHER_WORKER_SESSIONS_ENABLED`). CI runs the suite on each.
    #[arg(long, env = "ORCHER_CONTRACT_TRANSPORT", value_enum, default_value_t = TransportArg::Poll)]
    transport: TransportArg,
}

/// The transports the harness can run on.
#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
enum TransportArg {
    Poll,
    Stream,
}

impl TransportArg {
    fn transport(self) -> orcher_sdk::worker::Transport {
        match self {
            Self::Poll => orcher_sdk::worker::Transport::Poll,
            Self::Stream => orcher_sdk::worker::Transport::Stream,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Poll => "poll",
            Self::Stream => "stream",
        }
    }
}

impl Args {
    /// A client configuration for the engine, carrying the API key if set.
    fn client_config(&self) -> ClientConfig {
        let config = ClientConfig::new(self.server_url.clone());
        match &self.api_key {
            Some(key) => config.with_api_key(key.clone()),
            None => config,
        }
    }

    /// A worker builder for the engine on `task_queue`, carrying the API key
    /// if set.
    fn worker(&self, task_queue: &str) -> orcher_sdk::WorkerBuilder {
        let builder = Worker::builder()
            .server_url(&self.server_url)
            .task_queue(task_queue)
            .namespace(&self.namespace)
            .transport(self.transport.transport());
        match &self.api_key {
            Some(key) => builder.api_key(key.clone()),
            None => builder,
        }
    }
}

#[derive(Deserialize)]
struct Spec {
    scenarios: Vec<Scenario>,
}

/// A scenario this harness runs itself, in the shape of sdk-core's
/// `verify/scenarios.json`.
#[derive(Deserialize, Clone)]
struct Scenario {
    id: String,
    /// "cancel_queued_task" cancels a workflow parked on a task no worker
    /// could start yet and asserts what the worker observed; "worker_crash"
    /// runs a task that kills its worker process and expects it retried on
    /// another.
    #[serde(default)]
    kind: Option<String>,
    #[serde(default)]
    workflow: Option<String>,
    #[serde(default)]
    input: Value,
    #[serde(default)]
    expect: Option<Expect>,
}

#[derive(Deserialize, Clone, Default)]
struct Expect {
    /// Expected returned result for a completed workflow.
    #[serde(default)]
    result: Value,
    /// What the worker observed in-process, for `kind: "cancel_queued_task"`,
    /// whose workflow ends cancelled and so returns no result.
    #[serde(default)]
    observed: Value,
}

async fn ensure_namespace(args: &Args, name: &str) -> Result<()> {
    let client = Client::with_config(args.client_config())
        .await
        .context("connecting client to create the namespace")?;
    match client.create_namespace(name, 7).await {
        Ok(_) => Ok(()),
        Err(e) if e.to_string().contains("already exists") => Ok(()),
        Err(e) => Err(e).with_context(|| format!("creating namespace '{name}'")),
    }
}

/// Runs orcher-verify's scenarios against the worker on `args.task_queue`,
/// its report going to this process's output. Returns whether every one
/// passed.
fn run_verify(args: &Args) -> Result<bool> {
    let mut command = std::process::Command::new(&args.verify);
    command.args([
        "scenarios",
        "--server-url",
        &args.server_url,
        "--namespace",
        &args.namespace,
        "--task-queue",
        &args.task_queue,
        "--sdk",
        "rust",
        "--result-timeout",
        &args.result_timeout_secs.to_string(),
    ]);
    // Through the environment, not the command line, where other processes
    // could read it.
    match &args.api_key {
        Some(key) => command.env("ORCHER_API_KEY", key),
        None => command.env_remove("ORCHER_API_KEY"),
    };
    let status = command.status().with_context(|| {
        format!(
            "starting {} (install it with contract/run.sh, or name it with ORCHER_VERIFY)",
            args.verify
        )
    })?;
    Ok(status.success())
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()),
        )
        .init();

    let args = Args::parse();

    // Before the worker starts polling it, and with nothing outside the
    // harness: the suite used to need the CLI just for this.
    ensure_namespace(&args, &args.namespace).await?;

    if args.worker_only {
        let worker = args.worker(&args.task_queue).build().await?;
        return Ok(worker.run().await?);
    }

    let spec: Spec = {
        let raw = std::fs::read_to_string(&args.scenarios)
            .with_context(|| format!("reading scenarios from {}", args.scenarios))?;
        serde_json::from_str(&raw).context("parsing the harness scenarios")?
    };

    println!(
        "ORCHER contract — Rust worker | server {} | transport {}",
        args.server_url,
        args.transport.name()
    );

    // Start the worker in the background. The catalog registers itself through
    // the macros' auto-registration.
    let worker = std::sync::Arc::new(args.worker(&args.task_queue).build().await?);
    let worker_handle = tokio::spawn({
        let worker = std::sync::Arc::clone(&worker);
        async move { worker.run().await }
    });

    // Give the worker a moment to register and start polling.
    tokio::time::sleep(Duration::from_secs(2)).await;

    // The shared scenarios, judged by orcher-verify against this worker. It
    // blocks until they have all run; the worker runs on this runtime's other
    // threads meanwhile.
    println!("\norcher-verify: the shared contract scenarios");
    let verify_args = args.clone();
    let verified = tokio::task::spawn_blocking(move || run_verify(&verify_args))
        .await
        .context("running orcher-verify")??;

    let client = Client::with_config(
        args.client_config()
            .with_namespace(args.namespace.clone())
            .with_timeout(Duration::from_secs(args.result_timeout_secs + 10)),
    )
    .await
    .context("connecting client")?;

    println!(
        "\nThis harness: {} scenarios orcher-verify skips",
        spec.scenarios.len()
    );
    let mut passed = 0usize;
    let mut failed = 0usize;
    for scenario in &spec.scenarios {
        let label = scenario.workflow.clone().unwrap_or_default();
        let outcome = match scenario.kind.as_deref() {
            Some("cancel_queued_task") => {
                run_cancel_queued_task_scenario(&client, &args, scenario).await
            }
            Some("worker_crash") => run_worker_crash_scenario(&client, &args, scenario).await,
            other => Err(anyhow!(
                "kind {other:?} is orcher-verify's to judge, not this harness's"
            )),
        };
        match outcome {
            Ok(()) => {
                println!("  PASS  {} ({label})", scenario.id);
                passed += 1;
            }
            Err(e) => {
                println!("  FAIL  {} ({label}): {e:#}", scenario.id);
                failed += 1;
            }
        }
    }

    // The worker measured its own calls to the engine and the work it ran.
    match wire_metrics_check(&worker, args.transport) {
        Ok(()) => println!("  PASS  wire metrics"),
        Err(why) => {
            println!("  FAIL  wire metrics: {why}");
            failed += 1;
        }
    }

    worker_handle.abort();

    println!("\n{passed} passed, {failed} failed");
    if !verified {
        println!("orcher-verify: some shared scenarios failed (above)");
    }
    if failed > 0 || !verified {
        std::process::exit(1);
    }
    Ok(())
}

/// Wait until the catalog reports the keyed workflow parked, or give up. The
/// worker runs in this process, so "parked" is observed directly rather than
/// inferred from a status the engine reports as RUNNING either way.
async fn wait_until_parked(key: &str, deadline: Duration) -> bool {
    let until = std::time::Instant::now() + deadline;
    while std::time::Instant::now() < until {
        if catalog::PARKED_WORKFLOWS.lock().unwrap().contains(key) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
}

fn fresh_key(prefix: &str) -> String {
    format!(
        "{prefix}-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    )
}

/// Start a worker in this process serving `task_queue` alone. With
/// `run_tasks` unset it runs workflows and no tasks: with no task registered
/// it does not poll for tasks, so a task scheduled on its queue waits.
async fn start_local_worker(
    args: &Args,
    task_queue: &str,
    run_tasks: bool,
) -> Result<(std::sync::Arc<Worker>, tokio::task::JoinHandle<()>)> {
    let worker = args
        .worker(task_queue)
        .build()
        .await
        .context("building a worker")?;
    if !run_tasks {
        worker.registry().write().await.tasks.clear();
    }
    let worker = std::sync::Arc::new(worker);
    let running = std::sync::Arc::clone(&worker);
    let handle = tokio::spawn(async move {
        if let Err(e) = running.run().await {
            eprintln!("contract: a scenario's worker stopped: {e}");
        }
    });
    Ok((worker, handle))
}

/// Run one queued-task cancellation scenario.
///
/// The workflow starts on a queue of its own, served by a worker that runs
/// workflows and no tasks, so the task it schedules and parks on waits for a
/// worker. Once it has parked it is cancelled, and only then is a worker that
/// runs tasks started on the queue: a queued task the cancellation failed to
/// end would start there. The workflow's cleanup runs on it too. The run must
/// end cancelled, and what the worker observed must match `expect.observed`.
async fn run_cancel_queued_task_scenario(
    client: &Client,
    args: &Args,
    scenario: &Scenario,
) -> Result<()> {
    let workflow = scenario
        .workflow
        .as_deref()
        .ok_or_else(|| anyhow!("cancel_queued_task scenario missing `workflow`"))?;
    let expect = scenario
        .expect
        .as_ref()
        .ok_or_else(|| anyhow!("cancel_queued_task scenario missing `expect`"))?;

    let key = fresh_key("conf");
    let task_queue = fresh_key("contract-queued");
    let mut input = scenario.input.clone();
    if !input.is_object() {
        input = serde_json::json!({});
    }
    input["key"] = Value::String(key.clone());

    let mut workers = vec![start_local_worker(args, &task_queue, false).await?];
    let outcome = async {
        let options =
            StartWorkflowOptions::new(task_queue.clone()).with_namespace(args.namespace.clone());
        let handle = client
            .start_workflow_with_options(workflow, input, options)
            .await
            .with_context(|| format!("starting workflow {workflow}"))?;

        let deadline = Duration::from_secs(args.result_timeout_secs);
        if !wait_until_parked(&key, deadline).await {
            let _ = handle.cancel().await;
            return Err(anyhow!("the workflow never parked"));
        }
        // Let the engine record the activation that scheduled the task, so
        // the request comes after it, as it does for a task queued for real.
        tokio::time::sleep(Duration::from_millis(500)).await;
        handle.cancel().await.context("cancelling the workflow")?;
        workers.push(start_local_worker(args, &task_queue, true).await?);

        let until = std::time::Instant::now() + deadline;
        loop {
            match handle.status().await.context("reading the status")? {
                WorkflowStatus::Cancelled => break,
                WorkflowStatus::Running if std::time::Instant::now() < until => {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                other => return Err(anyhow!("expected the workflow cancelled, it is {other:?}")),
            }
        }
        // A queued task the cancellation missed would be claimed by now;
        // give its handler a moment to be seen running.
        tokio::time::sleep(Duration::from_secs(1)).await;

        let observed = serde_json::json!({
            "queued_task_ran": catalog::QUEUED_TASK_RAN.lock().unwrap().contains(&key),
            "queued_task_wait": catalog::QUEUED_TASK_WAIT.lock().unwrap().get(&key).cloned(),
            "cleanup_ran": catalog::CLEANUP_RAN.lock().unwrap().contains(&key),
        });
        if json_matches(&expect.observed, &observed) {
            Ok(())
        } else {
            Err(anyhow!(
                "observed mismatch\n    expected: {}\n    actual:   {}",
                expect.observed,
                observed
            ))
        }
    }
    .await;

    for (worker, handle) in workers {
        worker.shutdown();
        let _ = handle.await;
    }
    outcome
}

/// Spawn a worker process of this harness that serves `task_queue` alone.
/// When `doomed`, the crash scenario's task takes the process down.
fn spawn_worker(args: &Args, task_queue: &str, doomed: bool) -> Result<std::process::Child> {
    let mut command =
        std::process::Command::new(std::env::current_exe().context("finding this binary")?);
    if doomed {
        command.env("ORCHER_CONTRACT_DOOMED_WORKER", "1");
    } else {
        command.env_remove("ORCHER_CONTRACT_DOOMED_WORKER");
    }
    // Through the environment, not the command line, where other processes
    // could read it.
    match &args.api_key {
        Some(key) => command.env("ORCHER_API_KEY", key),
        None => command.env_remove("ORCHER_API_KEY"),
    };
    command
        .args([
            "--worker-only",
            "--server-url",
            &args.server_url,
            "--namespace",
            &args.namespace,
            "--task-queue",
            task_queue,
            "--transport",
            args.transport.name(),
        ])
        .stdin(std::process::Stdio::null())
        .spawn()
        .context("starting a worker process")
}

/// Run one worker-crash scenario: start the workflow on a queue of its own,
/// served by a worker process its task kills; once that process is gone,
/// start another, and assert the workflow completes on it with `expect`.
///
/// The task sets no timeouts, so only the engine's default heartbeat timeout
/// (which applies because the worker heartbeats every running task) recovers
/// the attempt that died with its worker. The wait allows for an engine at its defaults: a
/// minute's timeout and a thirty-second sweep.
async fn run_worker_crash_scenario(
    client: &Client,
    args: &Args,
    scenario: &Scenario,
) -> Result<()> {
    let workflow = scenario
        .workflow
        .as_deref()
        .ok_or_else(|| anyhow!("worker_crash scenario missing `workflow`"))?;
    let expect = scenario
        .expect
        .as_ref()
        .ok_or_else(|| anyhow!("worker_crash scenario missing `expect`"))?;
    let task_queue = fresh_key("contract-crash");

    let mut doomed = spawn_worker(args, &task_queue, true)?;
    let options =
        StartWorkflowOptions::new(task_queue.clone()).with_namespace(args.namespace.clone());
    let handle = client
        .start_workflow_with_options(workflow, scenario.input.clone(), options)
        .await
        .with_context(|| format!("starting workflow {workflow}"))?;

    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let status = loop {
        if let Some(status) = doomed.try_wait().context("waiting on the worker")? {
            break status;
        }
        if std::time::Instant::now() > deadline {
            let _ = doomed.kill();
            return Err(anyhow!("the task never took its worker down"));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    if status.success() {
        return Err(anyhow!(
            "the first worker exited cleanly ({status}), not mid-task"
        ));
    }

    let mut survivor = spawn_worker(args, &task_queue, false)?;
    let outcome = handle
        .result_with_timeout::<Value>(Duration::from_secs(args.result_timeout_secs + 120))
        .await;
    let _ = survivor.kill();
    let _ = survivor.wait();

    let result = outcome.context("the task was never retried after its worker died")?;
    if json_matches(&expect.result, &result) {
        Ok(())
    } else {
        Err(anyhow!(
            "result mismatch\n    expected: {}\n    actual:   {}",
            expect.result,
            result
        ))
    }
}

/// Structural match: every field in `expected` must be present and deep-equal in
/// `actual`. Extra fields in `actual` are allowed, so a scenario asserts only the
/// fields it cares about.
fn json_matches(expected: &Value, actual: &Value) -> bool {
    match (expected, actual) {
        (Value::Object(exp), Value::Object(act)) => exp
            .iter()
            .all(|(k, v)| act.get(k).is_some_and(|av| json_matches(v, av))),
        (Value::Array(exp), Value::Array(act)) => {
            exp.len() == act.len() && exp.iter().zip(act).all(|(e, a)| json_matches(e, a))
        }
        _ => expected == actual,
    }
}

/// The worker session's stream, as wire metrics name it.
const SESSION_OPEN: &str = "/orcher.v1.WorkerSession/Open";

/// The calls a polling worker gets its work with.
const POLLS: [&str; 4] = [
    "/orcher.v1.ExecutionService/PollWorkflowExecution",
    "/orcher.v1.ExecutionService/PollWorkflowExecutions",
    "/orcher.v1.ExecutionService/PollTaskExecution",
    "/orcher.v1.ExecutionService/PollTaskExecutions",
];

/// What the suite's worker should have measured once the scenarios ran: on
/// polls, polls and completions on the wire; on the stream, the session and no
/// polls; and either way the activations and tasks it handled.
fn wire_metrics_check(worker: &Worker, transport: TransportArg) -> std::result::Result<(), String> {
    let wire = worker
        .wire_metrics()
        .ok_or("no measurements: the worker never started")?;
    let calls = |method: &str| wire.methods.get(method).map_or(0, |stats| stats.calls);
    if transport == TransportArg::Stream {
        // On the stream the work is pushed and the results go back on it, so
        // the session was opened and nothing was polled: a poll would mean the
        // worker fell back to polling, and the suite ran on the wrong path.
        if calls(SESSION_OPEN) == 0 {
            return Err(format!("no calls of {SESSION_OPEN}"));
        }
        for method in POLLS {
            if calls(method) > 0 {
                return Err(format!(
                    "{method} called {} times: the worker fell back to polling",
                    calls(method)
                ));
            }
        }
        if wire.work.activations == 0 || wire.work.tasks == 0 {
            return Err(format!("no work counted: {:?}", wire.work));
        }
        return Ok(());
    }
    // An engine that hands out several items per poll is polled with the
    // batch calls; an older one, one item at a time.
    for (one, several) in [
        (
            "/orcher.v1.ExecutionService/PollWorkflowExecution",
            "/orcher.v1.ExecutionService/PollWorkflowExecutions",
        ),
        (
            "/orcher.v1.ExecutionService/PollTaskExecution",
            "/orcher.v1.ExecutionService/PollTaskExecutions",
        ),
    ] {
        if calls(one) + calls(several) == 0 {
            return Err(format!("no calls of {one} or {several}"));
        }
    }
    for method in [
        "/orcher.v1.ExecutionService/CompleteWorkflowExecution",
        "/orcher.v1.ExecutionService/CompleteTaskExecution",
    ] {
        if calls(method) == 0 {
            return Err(format!("no calls of {method}"));
        }
    }
    if wire.work.activations == 0 || wire.work.tasks == 0 {
        return Err(format!("no work counted: {:?}", wire.work));
    }
    Ok(())
}
