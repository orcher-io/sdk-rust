#!/usr/bin/env bash
# Checks the wire report that the worker serving the whole suite wrote when
# stopped (ORCHER_CONTRACT_WIRE_REPORT names the directory): it must be there
# and say PASS. Workers started for a single scenario (a crash, a queued task)
# do too little work to judge and are left out.
set -euo pipefail
dir="${1:?usage: check-wire-reports.sh <dir> <task-queue>}"
queue="${2:?usage: check-wire-reports.sh <dir> <task-queue>}"
report="$dir/$queue.txt"
if [ ! -f "$report" ]; then
  echo "FAIL  wire metrics: the worker on queue $queue wrote no report" >&2
  exit 1
fi
line="$(head -n 1 "$report")"
if [ "$line" != "PASS" ]; then
  echo "FAIL  wire metrics  $queue: ${line#FAIL }" >&2
  exit 1
fi
echo "ok    wire metrics  $queue"
