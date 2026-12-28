//! The Rust contract worker: serves the shared contract catalog for
//! orcher-verify (sdk-core's `verify/`), which runs and judges the shared
//! contract scenarios. The scenarios and their judgement are sdk-core's, the
//! same for every SDK; CI runs them with sdk-core's contract action.
//!
//! orcher-verify starts this worker itself, once for each queue a scenario
//! needs, and stops it with SIGTERM. What it reads is in sdk-core's
//! verify/README.md, "The worker command":
//!
//! - `ORCHER_SERVER_URL`, `ORCHER_NAMESPACE`, `ORCHER_TASK_QUEUE` and
//!   `ORCHER_API_KEY` (when set);
//! - `ORCHER_CONTRACT_DOOMED_WORKER=1`: the catalog's crash task exits the
//!   process, as a worker dying mid-task would;
//! - `ORCHER_CONTRACT_NO_TASKS=1`: serve workflows and actors, run no tasks.
//!
//! With `ORCHER_CONTRACT_WIRE_REPORT` naming a directory, a worker that runs
//! tasks and is not doomed writes there, when stopped, whether its own wire
//! measurements add up (contract/check-wire-reports.sh reads them).
//!
//! Usage, against an engine already listening on :50051:
//!   ./contract/run.sh

mod catalog;

use anyhow::{Context, Result};
use clap::Parser;
use orcher_sdk::client::ClientConfig;
use orcher_sdk::prelude::*;

#[derive(Parser, Debug, Clone)]
#[command(about = "ORCHER contract worker (Rust), run and judged by orcher-verify")]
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

    /// Task queue the worker serves the catalog on.
    #[arg(long, env = "ORCHER_TASK_QUEUE", default_value = "contract")]
    task_queue: String,

    /// Serve workflows and actors, and run no tasks: a task scheduled on the
    /// queue then waits for another worker.
    #[arg(
        long,
        env = "ORCHER_CONTRACT_NO_TASKS",
        value_parser = clap::builder::FalseyValueParser::new()
    )]
    no_tasks: bool,

    /// A directory to write, when stopped, whether this worker's wire
    /// measurements add up.
    #[arg(long, env = "ORCHER_CONTRACT_WIRE_REPORT")]
    wire_report: Option<std::path::PathBuf>,

    /// API key the worker and its namespace check send, for an engine
    /// that authenticates callers. Unset, they send none.
    #[arg(long, env = "ORCHER_API_KEY")]
    api_key: Option<String>,

    /// How the worker receives its work: `poll`, or `stream` for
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

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()),
        )
        .init();

    let args = Args::parse();

    // orcher-verify creates the namespace too; this keeps the worker usable
    // against an engine on its own.
    ensure_namespace(&args, &args.namespace).await?;

    // The catalog registers itself through the macros' auto-registration.
    let worker = args.worker(&args.task_queue).build().await?;
    if args.no_tasks {
        // With no task registered the worker does not poll for tasks.
        worker.registry().write().await.tasks.clear();
    }
    let worker = std::sync::Arc::new(worker);

    // Stopped with SIGTERM: shut down gracefully, as a deployment would.
    let stopping = std::sync::Arc::clone(&worker);
    tokio::spawn(async move {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("listening for SIGTERM");
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
        stopping.shutdown();
    });

    worker.run().await?;

    let doomed = std::env::var_os("ORCHER_CONTRACT_DOOMED_WORKER").is_some();
    if let Some(dir) = &args.wire_report {
        if !args.no_tasks && !doomed {
            let line = match wire_metrics_check(&worker, args.transport) {
                Ok(()) => "PASS".to_string(),
                Err(why) => format!("FAIL {why}"),
            };
            std::fs::create_dir_all(dir)?;
            std::fs::write(dir.join(format!("{}.txt", args.task_queue)), line + "\n")?;
        }
    }
    Ok(())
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
