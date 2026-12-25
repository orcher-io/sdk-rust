//! Dispatch stress check.
//!
//! Drives many workflows concurrently through a live engine and asserts the core
//! dispatch invariants that unit tests can't see:
//!   - **exactly-once execution**: each task's body runs exactly once (no
//!     duplicate dispatch), and
//!   - **no stranded tasks**: every scheduled task runs.
//!
//! Each stress task records every execution of its body in an in-process ledger
//! keyed by a unique per-workflow id. A correct dispatcher yields exactly one
//! execution per key; a duplicate shows count > 1, a stranded task shows a missing
//! key. It also reports throughput (tasks/sec).
//!
//! With `--actors N` it drives N exclusive actor operations instead, spread
//! over `--actor-keys` actor instances, and asserts:
//!   - **exactly-once execution**: each operation runs once, or twice at most
//!     when its invoke was retried after an error (the first answer may have
//!     been lost with the engine that held it); a second run of an operation
//!     whose invoke was never retried is a duplicate;
//!   - **every invoke answered**: an invoke that fails is retried with the
//!     same operation id until it succeeds or the deadline passes, and one
//!     that never succeeds fails the run;
//!   - **one operation per instance at a time**: two operations of one
//!     instance running at once fail the run, unless `--allow-overlap` is
//!     given for a run that moves instances between engines on purpose.
//!
//! Usage (against a running engine): cargo run -p orcher-contract --bin stress -- --count 500
//! or: cargo run -p orcher-contract --bin stress -- --actors 500

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

use anyhow::Context;
use clap::Parser;
use orcher_sdk::client::{ClientConfig, StartWorkflowOptions};
// The prelude brings `orcher_sdk::Result`, which the #[task]/#[workflow] macros
// require. Keep it after other imports so it shadows any anyhow::Result.
use orcher_sdk::prelude::*;

/// Execution ledger: unique key -> number of times the task body ran.
/// Populated inside the worker process by every `stress_task` execution.
static LEDGER: LazyLock<Mutex<HashMap<String, u32>>> = LazyLock::new(|| Mutex::new(HashMap::new()));

#[derive(serde::Serialize, serde::Deserialize)]
struct StressInput {
    key: String,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct StressOutput {
    pub ok: bool,
}

/// A trivial task that records that its body ran, keyed by the workflow's unique
/// id. Recording is deliberately not idempotent, so a task that runs more than
/// once shows as a count > 1.
#[task(name = "stress_task")]
async fn stress_task(_ctx: TaskContext, input: StressInput) -> Result<StressOutput> {
    *LEDGER.lock().unwrap().entry(input.key).or_insert(0) += 1;
    Ok(StressOutput { ok: true })
}

#[workflow(name = "stress_workflow")]
async fn stress_workflow(ctx: WorkflowContext, input: StressInput) -> Result<StressOutput> {
    ctx.execute_task(stress_task, input).await
}

#[derive(serde::Serialize, serde::Deserialize)]
struct FanOutInput {
    key: String,
    children: usize,
}

/// Starts `children` children at once, then waits for every one.
///
/// Siblings finishing together append their outcomes to one parent journal at
/// the same moment, which is where a lost append hides: the parent never sees
/// that child finish and never completes, so it shows up here as a workflow
/// that did not complete.
#[workflow(name = "stress_fan_out")]
async fn stress_fan_out(ctx: WorkflowContext, input: FanOutInput) -> Result<StressOutput> {
    let mut children = Vec::with_capacity(input.children);
    for j in 0..input.children {
        let key = format!("{}-{j}", input.key);
        children.push(
            ctx.start_child_workflow("stress_workflow", StressInput { key })
                .await?,
        );
    }
    for child in children {
        let _: StressOutput = child.result().await?;
    }
    Ok(StressOutput { ok: true })
}

/// Actor ledger: operation id -> number of times the operation ran.
static ACTOR_LEDGER: LazyLock<Mutex<HashMap<String, u32>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Operations running now, per actor instance.
static RUNNING: LazyLock<Mutex<HashMap<String, u32>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Times an operation started while another of its instance was running.
static OVERLAPS: AtomicU64 = AtomicU64::new(0);

/// How long each operation holds its instance, in milliseconds.
static HOLD_MS: AtomicU64 = AtomicU64::new(10);

#[derive(serde::Serialize, serde::Deserialize)]
pub struct PostInput {
    pub id: String,
}

/// An actor whose one exclusive operation records that it ran, and whether
/// another operation of the same instance was running at the time.
#[actor(name = "stress_ledger")]
pub struct StressLedger;

#[operations]
impl StressLedger {
    #[operation(exclusive)]
    pub async fn post(ctx: ActorContext, input: PostInput) -> Result<StressOutput> {
        let key = ctx.key().to_string();
        {
            let mut running = RUNNING.lock().unwrap();
            let now = running.entry(key.clone()).or_insert(0);
            *now += 1;
            if *now > 1 {
                OVERLAPS.fetch_add(1, Ordering::SeqCst);
            }
        }
        *ACTOR_LEDGER.lock().unwrap().entry(input.id).or_insert(0) += 1;
        tokio::time::sleep(Duration::from_millis(HOLD_MS.load(Ordering::SeqCst))).await;
        if let Some(now) = RUNNING.lock().unwrap().get_mut(&key) {
            *now -= 1;
        }
        Ok(StressOutput { ok: true })
    }
}

#[derive(Parser, Debug, Clone)]
#[command(about = "ORCHER dispatch stress harness — exactly-once under concurrency")]
struct Args {
    #[arg(
        long,
        env = "ORCHER_SERVER_URL",
        default_value = "http://localhost:50051"
    )]
    server_url: String,
    /// API key sent with every call, for an engine that authenticates.
    #[arg(long, env = "ORCHER_API_KEY")]
    api_key: Option<String>,
    #[arg(long, default_value = "default")]
    namespace: String,
    #[arg(long, default_value = "dispatch-stress")]
    task_queue: String,
    /// Number of concurrent workflows (each runs one stress task).
    #[arg(long, default_value_t = 200)]
    count: usize,
    /// Children per workflow. With 0 each workflow runs the stress task
    /// itself; with N it starts N child workflows at once, each running one.
    #[arg(long, default_value_t = 0)]
    fan_out: usize,
    /// Seconds to wait for all workflows to reach a terminal state.
    #[arg(long, default_value_t = 60)]
    deadline_secs: u64,
    /// Worker workflow-poller count (drains start + resume activations).
    #[arg(long, default_value_t = 8)]
    workflow_pollers: usize,
    /// Worker task-poller count (drains scheduled tasks).
    #[arg(long, default_value_t = 8)]
    task_pollers: usize,
    /// Drive this many exclusive actor operations instead of workflows.
    #[arg(long, default_value_t = 0)]
    actors: usize,
    /// Actor instances the operations are spread over.
    #[arg(long, default_value_t = 50)]
    actor_keys: usize,
    /// How long each actor operation holds its instance, in milliseconds.
    #[arg(long, default_value_t = 10)]
    actor_hold_ms: u64,
    /// Worker actor-poller count.
    #[arg(long, default_value_t = 8)]
    actor_pollers: usize,
    /// Report, rather than fail on, two operations of one instance running at
    /// once: for a run that moves instances between engines on purpose.
    #[arg(long)]
    allow_overlap: bool,
}

impl Args {
    /// A client configuration for the engine, carrying the API key if set.
    fn client_config(&self) -> ClientConfig {
        let config = ClientConfig::new(self.server_url.clone())
            .with_namespace(self.namespace.clone())
            .with_timeout(Duration::from_secs(self.deadline_secs + 10));
        match &self.api_key {
            Some(key) => config.with_api_key(key.clone()),
            None => config,
        }
    }

    /// A worker builder for the engine, carrying the API key if set.
    fn worker(&self) -> orcher_sdk::WorkerBuilder {
        let builder = Worker::builder()
            .server_url(&self.server_url)
            .task_queue(&self.task_queue)
            .namespace(&self.namespace);
        match &self.api_key {
            Some(key) => builder.api_key(key.clone()),
            None => builder,
        }
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()),
        )
        .init();
    let args = Args::parse();

    if args.actors > 0 {
        return run_actors(args).await;
    }

    // One stress task runs per workflow, or per child when fanning out.
    let expected_tasks = args.count * args.fan_out.max(1);
    println!(
        "ORCHER dispatch stress | {} concurrent workflows | {} | server {}",
        args.count,
        if args.fan_out == 0 {
            "no children".to_string()
        } else {
            format!("{} children each", args.fan_out)
        },
        args.server_url
    );

    // Run the worker in the background; the catalog registers itself.
    let wa = args.clone();
    let worker = tokio::spawn(async move {
        let worker = wa
            .worker()
            .workflow_poller_count(wa.workflow_pollers)
            .task_poller_count(wa.task_pollers)
            .actor_poller_count(wa.actor_pollers)
            .build()
            .await?;
        worker.run().await
    });
    tokio::time::sleep(Duration::from_secs(2)).await;

    let client = Client::with_config(args.client_config())
        .await
        .context("connecting client")?;

    // Fire all workflows concurrently, each with a unique key, and await results.
    let started = Instant::now();
    let mut handles = Vec::with_capacity(args.count);
    for i in 0..args.count {
        let client = client.clone();
        let opts = StartWorkflowOptions::new(args.task_queue.clone())
            .with_namespace(args.namespace.clone());
        let key = format!("stress-{i}");
        let fan_out = args.fan_out;
        let deadline = Duration::from_secs(args.deadline_secs);
        handles.push(tokio::spawn(async move {
            let handle = if fan_out == 0 {
                client
                    .start_workflow_with_options("stress_workflow", StressInput { key }, opts)
                    .await?
            } else {
                client
                    .start_workflow_with_options(
                        "stress_fan_out",
                        FanOutInput {
                            key,
                            children: fan_out,
                        },
                        opts,
                    )
                    .await?
            };
            handle.result_with_timeout::<StressOutput>(deadline).await
        }));
    }

    let mut completed = 0usize;
    let mut errors = 0usize;
    for h in handles {
        match h.await {
            Ok(Ok(_)) => completed += 1,
            _ => errors += 1,
        }
    }
    let elapsed = started.elapsed();
    worker.abort();

    // ---- Assert dispatch invariants against the ledger ----
    let ledger = LEDGER.lock().unwrap();
    let duplicates: Vec<(&String, &u32)> = ledger.iter().filter(|(_, &c)| c > 1).collect();
    let ran = ledger.len();
    let total_executions: u32 = ledger.values().sum();
    let stranded = expected_tasks.saturating_sub(ran);

    let tps = args.count as f64 / elapsed.as_secs_f64();
    println!(
        "\n  workflows completed : {completed}/{} (errors {errors})",
        args.count
    );
    println!("  distinct tasks ran  : {ran}/{expected_tasks}");
    println!("  total task executions: {total_executions} (exactly-once => {expected_tasks})");
    println!("  duplicate executions : {}", duplicates.len());
    println!("  stranded (never ran) : {stranded}");
    println!(
        "  wall clock          : {:.2}s  (~{:.0} workflows/sec)",
        elapsed.as_secs_f64(),
        tps
    );

    let mut failed = false;
    if completed != args.count {
        println!(
            "  FAIL: {} workflow(s) did not complete",
            args.count - completed
        );
        failed = true;
    }
    if !duplicates.is_empty() {
        let sample: Vec<String> = duplicates
            .iter()
            .take(5)
            .map(|(k, c)| format!("{k}={c}"))
            .collect();
        println!("  FAIL: duplicate task execution (dispatch not exactly-once): {sample:?}");
        failed = true;
    }
    if stranded > 0 {
        println!("  FAIL: {stranded} task(s) never executed (stranded)");
        failed = true;
    }

    if failed {
        println!("\nDISPATCH STRESS: FAIL");
        std::process::exit(1);
    }
    println!(
        "\nDISPATCH STRESS: PASS — exactly-once under {} concurrent workflows",
        args.count
    );
    Ok(())
}

/// Drive `args.actors` exclusive operations over `args.actor_keys` instances
/// and assert they ran once each, one per instance at a time.
async fn run_actors(args: Args) -> anyhow::Result<()> {
    anyhow::ensure!(args.actor_keys > 0, "--actor-keys must be at least 1");
    HOLD_MS.store(args.actor_hold_ms, Ordering::SeqCst);
    println!(
        "ORCHER actor stress | {} operations over {} instances | hold {}ms | server {}",
        args.actors, args.actor_keys, args.actor_hold_ms, args.server_url
    );

    let wa = args.clone();
    let worker = tokio::spawn(async move {
        let worker = wa
            .worker()
            .actor_poller_count(wa.actor_pollers)
            .build()
            .await?;
        worker.run().await
    });
    tokio::time::sleep(Duration::from_secs(2)).await;

    let client = Client::with_config(args.client_config())
        .await
        .context("connecting client")?;

    // Fire every invoke at once. One that fails is retried with the same
    // operation id until it succeeds or the deadline passes.
    let started = Instant::now();
    let deadline = started + Duration::from_secs(args.deadline_secs);
    let mut handles = Vec::with_capacity(args.actors);
    for i in 0..args.actors {
        let client = client.clone();
        let id = format!("op-{i}");
        let key = format!("account-{}", i % args.actor_keys);
        handles.push(tokio::spawn(async move {
            let mut attempts = 0u32;
            let mut errors: Vec<String> = Vec::new();
            loop {
                attempts += 1;
                match client
                    .invoke_actor::<PostInput, StressOutput>(
                        "stress_ledger",
                        key.as_str(),
                        "post",
                        PostInput { id: id.clone() },
                    )
                    .await
                {
                    Ok(_) => return (id, attempts, None, errors),
                    Err(e) if Instant::now() >= deadline => {
                        return (id, attempts, Some(e.to_string()), errors);
                    }
                    Err(e) => errors.push(e.to_string()),
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }));
    }

    let mut answered = 0usize;
    let mut unanswered: Vec<(String, String)> = Vec::new();
    let mut attempts_of: HashMap<String, u32> = HashMap::new();
    // Why invokes were retried, by message: what a disruption cost callers.
    let mut retry_errors: HashMap<String, usize> = HashMap::new();
    for h in handles {
        let (id, attempts, error, errors) = h.await.context("invoke task")?;
        for e in errors {
            let reason: String = e.chars().take(120).collect();
            *retry_errors.entry(reason).or_insert(0) += 1;
        }
        match error {
            None => answered += 1,
            Some(error) => unanswered.push((id.clone(), error)),
        }
        attempts_of.insert(id, attempts);
    }
    let elapsed = started.elapsed();
    worker.abort();

    // ---- Assert against the ledger ----
    let ledger = ACTOR_LEDGER.lock().unwrap();
    let retried = attempts_of.values().filter(|&&a| a > 1).count();
    let mut duplicates = Vec::new();
    let mut rerun_after_retry = 0usize;
    let mut answered_never_ran = 0usize;
    for (id, &attempts) in &attempts_of {
        let runs = ledger.get(id).copied().unwrap_or(0);
        if runs > attempts {
            // More runs than invokes: something ran it twice on its own.
            duplicates.push(format!("{id}={runs} runs/{attempts} invokes"));
        } else if runs > 1 {
            rerun_after_retry += 1;
        }
        let succeeded = !unanswered.iter().any(|(u, _)| u == id);
        if succeeded && runs == 0 {
            answered_never_ran += 1;
        }
    }
    let overlaps = OVERLAPS.load(Ordering::SeqCst);

    println!(
        "\n  operations answered  : {answered}/{} (retried {retried})",
        args.actors
    );
    println!("  operations ran       : {}/{}", ledger.len(), args.actors);
    println!("  duplicate runs       : {}", duplicates.len());
    println!("  re-run after a retry : {rerun_after_retry}");
    println!("  overlapping runs     : {overlaps}");
    let mut reasons: Vec<(&String, &usize)> = retry_errors.iter().collect();
    reasons.sort_by(|a, b| b.1.cmp(a.1));
    for (reason, n) in reasons.iter().take(3) {
        println!("  retried because      : {n} x {reason}");
    }
    println!(
        "  wall clock           : {:.2}s  (~{:.0} operations/sec)",
        elapsed.as_secs_f64(),
        args.actors as f64 / elapsed.as_secs_f64()
    );

    let mut failed = false;
    if !unanswered.is_empty() {
        let sample: Vec<String> = unanswered
            .iter()
            .take(3)
            .map(|(id, e)| format!("{id}: {e}"))
            .collect();
        println!(
            "  FAIL: {} operation(s) never answered: {sample:?}",
            unanswered.len()
        );
        failed = true;
    }
    if !duplicates.is_empty() {
        let sample: Vec<&String> = duplicates.iter().take(5).collect();
        println!("  FAIL: operations ran more often than invoked: {sample:?}");
        failed = true;
    }
    if answered_never_ran > 0 {
        println!("  FAIL: {answered_never_ran} operation(s) answered without running");
        failed = true;
    }
    if overlaps > 0 {
        if args.allow_overlap {
            println!("  NOTE: {overlaps} run(s) overlapped another of their instance (allowed)");
        } else {
            println!("  FAIL: {overlaps} run(s) overlapped another of their instance");
            failed = true;
        }
    }

    if failed {
        println!("\nACTOR STRESS: FAIL");
        std::process::exit(1);
    }
    if overlaps > 0 {
        println!(
            "\nACTOR STRESS: PASS — {} operations ran once each ({overlaps} overlapped, allowed)",
            args.actors
        );
    } else {
        println!(
            "\nACTOR STRESS: PASS — {} operations ran once each, one per instance at a time",
            args.actors
        );
    }
    Ok(())
}
