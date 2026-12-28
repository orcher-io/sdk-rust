#!/usr/bin/env bash
# Run the shared contract scenarios against the Rust contract worker.
#
# Expects an Orcher engine to be listening already on localhost, at the port
# of ORCHER_SERVER_URL (default http://localhost:50051); it does not start one.
#
# orcher-verify, sdk-core's scenario runner, runs every scenario and starts
# this SDK's worker (the orcher-contract binary) itself, once for each queue a
# scenario needs. It is installed from sdk-core at the commit
# contract/orcher-verify.rev names (the commit CI's contract action runs too),
# on first use, under ORCHER_VERIFY_ROOT (default ~/.cache/orcher-verify). Set
# ORCHER_VERIFY to an orcher-verify binary to use that one instead.
#
# ORCHER_CONTRACT_TRANSPORT=stream runs the workers on the worker session's
# stream, against an engine that serves it. Arguments are passed on to
# orcher-verify scenarios (such as --only <id>).
set -euo pipefail

SERVER_URL="${ORCHER_SERVER_URL:-http://localhost:50051}"
PORT="${SERVER_URL##*:}"
TRANSPORT="${ORCHER_CONTRACT_TRANSPORT:-poll}"

cd "$(dirname "$0")/.."

if ! nc -z localhost "$PORT" 2>/dev/null; then
  echo "error: no engine reachable on localhost:$PORT" >&2
  echo "       start one from the orcher repo: cargo run --release --bin orchestrator" >&2
  exit 2
fi

if [ -z "${ORCHER_VERIFY:-}" ]; then
  REV="$(tr -d '[:space:]' < contract/orcher-verify.rev)"
  ROOT="${ORCHER_VERIFY_ROOT:-$HOME/.cache/orcher-verify}/$REV"
  if [ ! -x "$ROOT/bin/orcher-verify" ]; then
    echo "contract: installing orcher-verify from sdk-core $REV" >&2
    cargo install -q --git https://github.com/orcher-io/sdk-core --rev "$REV" \
      --root "$ROOT" orcher-verify
  fi
  export ORCHER_VERIFY="$ROOT/bin/orcher-verify"
fi

# Name the binary explicitly: the package also ships `long_wait` and `stress`.
cargo build -q -p orcher-contract --bin orcher-contract
WORKER="$(cargo metadata --format-version 1 --no-deps \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')/debug/orcher-contract"

QUEUE="contract-$$"
REPORTS="$(mktemp -d "${TMPDIR:-/tmp}/orcher-contract-wire.XXXXXX")"
trap 'rm -rf "$REPORTS"' EXIT

echo "ORCHER contract — Rust worker | server $SERVER_URL | transport $TRANSPORT"
status=0
ORCHER_CONTRACT_TRANSPORT="$TRANSPORT" ORCHER_CONTRACT_WIRE_REPORT="$REPORTS" \
  "$ORCHER_VERIFY" scenarios \
    --server-url "$SERVER_URL" \
    --namespace "${ORCHER_NAMESPACE:-contract}" \
    --sdk rust \
    --task-queue "$QUEUE" \
    --worker-command "$WORKER" \
    "$@" || status=$?

# The worker that served the suite checked its own wire measurements when stopped.
contract/check-wire-reports.sh "$REPORTS" "$QUEUE" || status=1
exit "$status"
