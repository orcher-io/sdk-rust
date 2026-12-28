#!/usr/bin/env bash
# Checks the wire reports the contract workers wrote when stopped
# (ORCHER_CONTRACT_WIRE_REPORT): at least one, and every one PASS.
set -euo pipefail
dir="${1:?usage: check-wire-reports.sh <dir>}"
shopt -s nullglob
reports=("$dir"/*.txt)
if [ "${#reports[@]}" -eq 0 ]; then
  echo "FAIL  wire metrics: no worker that ran tasks reported" >&2
  exit 1
fi
failed=0
for report in "${reports[@]}"; do
  line="$(head -n 1 "$report")"
  if [ "$line" = "PASS" ]; then
    echo "ok    wire metrics  $(basename "$report" .txt)"
  else
    echo "FAIL  wire metrics  $(basename "$report" .txt): ${line#FAIL }"
    failed=1
  fi
done
exit "$failed"
