#!/usr/bin/env bash
# Run the Rust contract worker against a running engine, judged by orcher-verify.
#
# Expects an Orcher engine to be listening already on localhost, at the port
# of ORCHER_SERVER_URL (default http://localhost:50051); it does not start one.
#
# The shared contract scenarios are run by orcher-verify, from sdk-core at the
# commit contract/orcher-verify.rev names; it is installed on first use, under
# ORCHER_VERIFY_ROOT (default ~/.cache/orcher-verify). Set ORCHER_VERIFY to an
# orcher-verify binary to use that one instead.
set -euo pipefail

SERVER_URL="${ORCHER_SERVER_URL:-http://localhost:50051}"
PORT="${SERVER_URL##*:}"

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

# Name the binary explicitly: the package also ships `long_wait` and `stress`,
# and without this `cargo run -p` is ambiguous and refuses to start.
exec cargo run -q -p orcher-contract --bin orcher-contract -- --server-url "$SERVER_URL" "$@"
