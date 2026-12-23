#!/usr/bin/env bash
# Runs a command until it succeeds: registries rate limit CI runners (429), and a download can also hang.
#
#   scripts/retry.sh sbt -batch --server update
#
# Only for commands that download. Retrying a build or a test would hide a real failure.
# RETRY_ATTEMPTS (5), RETRY_DELAY (first pause in seconds, doubled each time: 15), RETRY_TIMEOUT (seconds per attempt:
# 300; needs `timeout`, which macOS lacks)
set -uo pipefail

attempts="${RETRY_ATTEMPTS:-5}"
delay="${RETRY_DELAY:-15}"
limit=()
command -v timeout >/dev/null && limit=(timeout -k 10 "${RETRY_TIMEOUT:-300}")

for ((attempt = 1; ; attempt++)); do
  ${limit[@]+"${limit[@]}"} "$@" && exit 0
  code=$?
  if ((attempt >= attempts)); then
    echo "retry: gave up after $attempt attempts (exit $code): $*" >&2
    exit "$code"
  fi
  echo "retry: attempt $attempt of $attempts failed (exit $code), next in ${delay}s: $*" >&2
  sleep "$delay"
  delay=$((delay * 2))
done
