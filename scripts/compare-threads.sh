#!/usr/bin/env bash
# Experiment (OLE-225): both modes on one machine, in the order A B B A, so a slow runner or a growing table counts
# against both alike. Prints one RESULT line per run.
set -uo pipefail
export MEP_API_KEY; MEP_API_KEY=$(sed -n 's/^MEP_API_KEY=//p' .env)
export LOAD_PROFILE=${LOAD_PROFILE:-stress}
mkdir -p out

prom() { curl -s -G localhost:9090/api/v1/query --data-urlencode "query=$1" | jq -r '.data.result[0].value[1] // "none"'; }
stored() { docker exec mep-postgres psql -U mep -d mapevents -tAc 'select count(*) from map_events'; }
drain() { local a b; a=-1; b=$(stored); while [ "$a" != "$b" ]; do a=$b; sleep 5; b=$(stored); done; }

n=0
for vt in false true true false; do
  n=$((n + 1))
  VIRTUAL_THREADS=$vt docker compose up -d --no-build --force-recreate --no-deps gate pipe >/dev/null 2>&1
  for _ in $(seq 60); do curl -sf localhost:8080/api/v1/health >/dev/null && break; sleep 2; done
  docker logs mep-pipe 2>&1 | grep -o 'Blocking calls on virtual threads: true' | head -1
  # Warm the JVMs, and let the counters be exported once before they are measured
  LOAD_PROFILE=smoke sbt -batch --server load/run >/dev/null 2>&1
  drain; sleep 15

  scripts/sample-threads.sh > "out/threads-$n-$vt.tsv" &
  sampler=$!
  start=$(date +%s); before=$(stored)
  sbt -batch --server load/run > "out/gatling-$n-$vt.log" 2>&1
  kill $sampler
  after=$(stored); drain; sleep 12
  w=$(($(date +%s) - start))s
  q() { prom "histogram_quantile($1, sum by (le) (increase($2_bucket[$w])))"; }
  echo "RESULT run=$n vt=$vt stored_at_end=$((after - before)) stored_total=$(($(stored) - before))" \
    "stored_p50=$(q 0.5 mep_event_ingest_to_stored_ms) stored_p95=$(q 0.95 mep_event_ingest_to_stored_ms)" \
    "processing_mean=$(prom "sum(increase(mep_event_processing_duration_ms_sum[$w])) / sum(increase(mep_event_processing_duration_ms_count[$w]))")" \
    "$(sed 's/\x1b\[[0-9;]*m//g' "out/gatling-$n-$vt.log" | grep -oE 'POST /api/v1/events: p95.*actual [0-9]+' | grep -oE '[0-9]+$' | sed 's/^/post_p95=/')"
  sed 's/\x1b\[[0-9;]*m//g' "out/gatling-$n-$vt.log" | grep -E '^> (response time|request count|GET /api/v1/events/nearby)' || true
  awk -F'\t' -v n="$n" -v vt="$vt" '{ if ($3>t[$2]) t[$2]=$3; if ($4>b[$2]) b[$2]=$4; if ($5>c[$2]) c[$2]=$5; if ($6>r[$2]) r[$2]=$6
      if (!($2 in f)) f[$2]=$7; l[$2]=$7 }
    END { for (a in t) printf "THREADS run=%s vt=%s app=%s os_max=%d blocking_max=%d carriers_max=%d rss_mb=%d cpu_s=%d\n", n, vt, a, t[a], b[a], c[a], r[a]/1024, (l[a]-f[a])/100 }' "out/threads-$n-$vt.tsv"
done
