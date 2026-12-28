# Contract suite

A live check that a worker built with this SDK produces correct durable
behavior against a real Orcher engine. It catches the class of bug that unit
tests, type checks and builds cannot: a worker that silently does not run a
workflow, reports a task failure wrongly, or ignores an option.

The assertions are purely client-observable (a workflow's terminal status and
the JSON it returns), and the workflow catalog has the same names in every
Orcher SDK, so the same `scenarios.json` drives the Rust, Python and TypeScript
workers unchanged, and one judge, orcher-verify, checks them all.

## Layout

The scenarios and their judgement are sdk-core's: `verify/scenarios.json` in
sdk-core holds every scenario, and orcher-verify (sdk-core's `verify/`) runs
them against this SDK's worker. This directory holds what is this SDK's own:

- `src/catalog.rs`: the workflows and tasks this worker serves, by the names
  `verify/scenarios.json` uses. Each workflow returns a JSON result
  describing the durable behavior it observed.
- `src/main.rs`: the contract worker (the `orcher-contract` binary).
  orcher-verify starts it itself, once for each queue a scenario needs, as
  sdk-core's verify/README.md describes under "The worker command", and stops
  it with SIGTERM. It serves the catalog on `ORCHER_TASK_QUEUE`, runs no tasks
  with `ORCHER_CONTRACT_NO_TASKS=1`, and with `ORCHER_CONTRACT_WIRE_REPORT`
  writes, when stopped, whether its own wire measurements add up.
- `run.sh`: runs every scenario against this worker, then checks the wire
  reports (`check-wire-reports.sh`). It exits non-zero on any failure.
- `orcher-verify.rev`: the sdk-core commit orcher-verify is installed from.
  CI runs sdk-core's contract action at the same commit, and checks the two
  agree.
- `src/bin/`: standalone checks that do not fit the scenario format
  (`long_wait`, `stress`, `tenancy`).

## Running

The suite runs in a namespace called `contract`, not `default`, and creates it
on start if the engine does not have it yet.

Using a namespace other than `default` makes namespace mistakes visible: a
child workflow created in `default` instead of its parent's namespace is
stranded where no worker claims it, but in `default` itself the right namespace
and the wrong one are the same string, so the child-workflow scenarios would
pass either way. Set `ORCHER_NAMESPACE` to use a different namespace.

Start an Orcher engine with its gRPC API on port 50051 and durable task
failures enabled (`ORCHER_DURABLE_TASK_FAILURE=true`).

The worker-liveness scenarios (`task-outlives-heartbeat-timeout-without-heartbeat-code`,
`task-retried-after-its-worker-dies`, `task-timeout-on-last-attempt-reaches-workflow`)
need the engine to time out a silent task within seconds rather than its default
of a minute. Start the engine with
`ORCHER_DEFAULT_HEARTBEAT_TIMEOUT_SECS=3 ORCHER_TIMEOUT_WATCHER_POLL_INTERVAL_SECS=1
ORCHER_TIMEOUT_WATCHER_GRACE_SECS=1`; with the defaults the first fails and the
others take a couple of minutes.

Then, from the repository root:

```bash
./contract/run.sh
```

`run.sh` installs orcher-verify from sdk-core at the commit
`orcher-verify.rev` names, under `ORCHER_VERIFY_ROOT` (default
`~/.cache/orcher-verify`), the first time it runs; it needs cargo. Set
`ORCHER_VERIFY` to an orcher-verify binary to use that one instead.

The workers poll for their work by default. Set
`ORCHER_CONTRACT_TRANSPORT=stream` to run them
on the worker session's stream instead, against an engine that serves it
(`ORCHER_WORKER_SESSIONS_ENABLED=true`); the wire-metrics check then expects
the session opened and no polls. The engine's CI runs `run.sh` on both.

## Adding a scenario

1. Add it to sdk-core's `verify/scenarios.json`, with orcher-verify's
   judgement if it needs a new kind.
2. Add the workflow (and any tasks) to `src/catalog.rs` here, and to the
   other SDKs' catalogs, with the same names and result shapes.
3. Move `orcher-verify.rev`, and the contract action's commit in
   `.github/workflows/ci.yml`, to the sdk-core commit that has it.

Result matching is structural: a scenario asserts only the fields it lists, and
extra fields in the actual result are ignored. A scenario with `result_exact`
set asserts the whole result instead: equal JSON, with no extra fields.

## Replay check

`replay/<corpus>/` holds workflow runs recorded from this catalog against a
real engine (`ORCHER_RECORD_ACTIVATIONS`), and `expected.json` beside each
corpus what the SDK sent the engine for every activation. `cargo run -p
orcher-contract --bin replay_check` replays every recorded activation through
the SDK, with no engine, and fails on any difference; CI runs it. The
expected results were produced while the SDK still had its journal-reading
path, and both paths agreed on all of them.

A change meant to alter what the SDK sends updates them with `replay_check
--bless`; the diff of `expected.json` then shows exactly what changed. To add
runs, record the contract suite with `ORCHER_RECORD_ACTIVATIONS=<dir>` and
copy the runs in (they hold no host or user names; check before committing).

