#!/usr/bin/env bash
# One line a second per app: time, app, OS threads, ZIO blocking-pool threads, virtual-thread carriers, RSS kB, CPU ticks.
# Reads the host's /proc, so sampling costs the containers nothing.
set -u
declare -A pids
for app in mep-gate mep-pipe; do pids[$app]=$(docker inspect -f '{{.State.Pid}}' "$app"); done
while true; do
  for app in "${!pids[@]}"; do
    p=/proc/${pids[$app]}
    names=$(cat "$p"/task/*/comm 2>/dev/null)
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$(date +%s)" "$app" "$(wc -l <<<"$names")" \
      "$(grep -c '^zio-default-blo' <<<"$names")" "$(grep -c '^ForkJoinPool-1' <<<"$names")" \
      "$(awk '/VmRSS/{print $2}' "$p/status")" "$(sed 's/.*) //' "$p/stat" | awk '{print $12+$13}')"
  done
  sleep 1
done
