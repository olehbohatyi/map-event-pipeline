#!/usr/bin/env bash
# Experiment: the stream and a large expiry backlog on one Postgres pool, setups compared in turn on one machine, there
# and back, so a slow runner or a growing table counts against all alike.
#   scripts/compare-pool.sh k1s8p10 k4s8p10     # records in flight per partition, sweep parallelism, pool size
# Per run: the stress profile while the sweep works off overdue events (RESULT), then a raw backlog under the same sweep.
set -uo pipefail
cd "$(dirname "$0")/.."
export MEP_API_KEY; MEP_API_KEY=$(sed -n 's/^MEP_API_KEY=//p' .env)
PROFILE=${LOAD_PROFILE:-stress}
BACKLOG=${BACKLOG:-15000}
OVERDUE=${OVERDUE:-60000}
TOPIC=map.events.raw
mkdir -p out

prom() { curl -s -G localhost:9090/api/v1/query --data-urlencode "query=$1" | jq -r '.data.result[0].value[1] // "none"'; }
psql() { docker exec mep-postgres psql -U mep -d mapevents -tAc "$1"; }
stored() { psql 'select count(*) from map_events'; }
expired() { psql "select count(*) from map_events where status = 'Expired'"; }
overdue() { psql "select count(*) from map_events where status = 'Enriched' and description = 'overdue'"; }
drain() { local a b; a=-1; b=$(stored); while [ "$a" != "$b" ]; do a=$b; sleep 5; b=$(stored); done; }
stat() { awk '/^cpu /{print $2+$3+$4+$5+$6+$7+$8+$9, $6, $9}' /proc/stat; } # total, iowait, steal
lag() { docker exec mep-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe \
  --group mep-pipe 2>/dev/null | awk -v t="$TOPIC" '$2==t {n++; if ($6=="-") u++; else s+=$6} END {printf "%d/%d_parts_unknown=%d", s, n, u}'; }
gatling() { LOAD_PROFILE=$1 LOAD_RESULTS=$2 java --add-opens=java.base/java.lang=ALL-UNNAMED -cp "$CP" com.github.olehbohatyi.mep.load.LoadTest; }

# Tops the overdue events up to $OVERDUE and returns once the sweep is working on them
sweeping() {
  local e
  psql "insert into map_events (id, event_type, severity, status, lat, lon, description, region, occurred_at, created_at)
        select gen_random_uuid(), 'Traffic', 'Low', 'Enriched', 48.5 + random() * 2, 24 + random() * 12, 'overdue', 'Kyiv',
               now() - interval '3 hours', now() - interval '3 hours'
        from generate_series(1, $OVERDUE - $(overdue))" >/dev/null
  psql 'analyze map_events' >/dev/null
  e=$(expired); for _ in $(seq 60); do [ "$(expired)" -gt $((e + 300)) ] && return; sleep 1; done
  echo "the sweep never started"; docker logs --tail 50 mep-pipe; exit 1
}

# New events straight to the raw topic while the pipe is paused; then the time it takes to store 10 % to 90 % of them
backlog() {
  local from lo hi t0='' now n first=0 last=0 at=0 e0=0 e1=0 s0 s1 deadline
  python3 - "$BACKLOG" > out/backlog.txt <<'P'
import json, random, sys, uuid, datetime
now = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
for _ in range(int(sys.argv[1])):
    i = str(uuid.uuid4())
    e = dict(id=i, eventType=random.choice(["Hazard", "Hazard", "Hazard", "Sign", "Traffic", "Traffic"]),
             severity=random.choice(["Low", "Medium", "High"]), status="Raw",
             location=dict(lat=round(random.uniform(48.5, 50.5), 4), lon=round(random.uniform(24, 36), 4)),
             description="backlog", occurredAt=now, createdAt=now)
    print(i + "|" + json.dumps(e))
P
  from=$(stored); lo=$((from + BACKLOG / 10)); hi=$((from + BACKLOG * 9 / 10))
  docker pause mep-pipe >/dev/null
  docker exec -i mep-kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic "$TOPIC" \
    --reader-property parse.key=true --reader-property 'key.separator=|' < out/backlog.txt
  docker unpause mep-pipe >/dev/null
  deadline=$((SECONDS + 400))
  while [ $SECONDS -lt $deadline ]; do
    n=$(stored); now=$(date +%s%N)
    if [ -z "$t0" ] && [ "$n" -ge "$lo" ]; then t0=$now; first=$n; e0=$(expired); s0=$(stat); fi
    if [ "$n" -ge "$hi" ]; then last=$n; at=$now; e1=$(expired); s1=$(stat); break; fi
    sleep 0.5
  done
  local left; left=$(overdue)
  drain; sleep 6
  awk -v n=$((last - first)) -v ns=$((at - ${t0:-0})) -v e=$((e1 - e0)) -v left="$left" -v got=$(($(stored) - from)) \
    -v want="$BACKLOG" -v lag="$(lag)" -v a="$s0" -v b="$s1" 'BEGIN { split(a, x, " "); split(b, y, " "); t = y[1] - x[1]
      printf "backlog_per_s=%.0f backlog_sweep_per_s=%.0f backlog_overdue_left=%d backlog_stored=%d/%d iowait=%.1f%% steal=%.1f%% lag=%s\n",
        n/(ns/1e9), e/(ns/1e9), left, got, want, 100*(y[2]-x[2])/t, 100*(y[3]-x[3])/t, lag }'
}

up() { # mode
  [[ $1 =~ ^k([0-9]+)s([0-9]+)p([0-9]+)$ ]] || { echo "bad mode $1"; exit 1; }
  PIPE_IN_FLIGHT_PER_PARTITION=${BASH_REMATCH[1]} X_SWEEP_PARALLELISM=${BASH_REMATCH[2]} POSTGRES_MAX_POOL=${BASH_REMATCH[3]} \
    docker compose up -d --no-build --force-recreate --no-deps pipe >/dev/null 2>&1
  for _ in $(seq 60); do docker logs mep-pipe 2>&1 | grep -q 'Pipe started' && break; sleep 1; done
}

cache=~/.cache/coursier/v1; [ "$(uname)" = Darwin ] && cache=~/Library/Caches/Coursier/v1
jars=$(sbt -batch --server "print load/Runtime/fullClasspathAsJars" 2>/dev/null | sed -nE 's/^\* Attributed\((.*\.jar).*/\1/p' |
  sed -e "s|\${CSR_CACHE}|$cache|" -e "s|\${OUT}|$PWD/target/out|")
[ -n "$jars" ] || { echo "no classpath from sbt"; exit 1; }
while read -r jar; do [ -f "$jar" ] || { echo "missing on the classpath: $jar"; exit 1; }; done <<<"$jars"
CP=$(paste -sd: - <<<"$jars")

modes=("$@"); for ((i = $# - 1; i >= 0; i--)); do modes+=("${modes[$i]}"); done
n=0
for mode in "${modes[@]}"; do
  n=$((n + 1)); up "$mode"
  gatling smoke out/smoke >/dev/null 2>&1   # warms the JVMs
  drain; sweeping; sleep 12                 # one metrics export before the run
  start=$(date +%s); before=$(stored); e0=$(expired)
  gatling "$PROFILE" "out/gatling-$n-$mode" > "out/gatling-$n-$mode.log" 2>&1
  ran=$(($(date +%s) - start)); swept=$(($(expired) - e0)); left=$(overdue)
  drain; sleep 12
  w=$(($(date +%s) - start))s; total=$(($(stored) - before))
  q() { prom "histogram_quantile($1, sum by (le) (increase($2_bucket[$w])))"; }
  stress="stored=$total sweep_per_s=$((swept / ran)) overdue_left=$left p50=$(q 0.5 mep_event_ingest_to_stored_ms) p95=$(q 0.95 mep_event_ingest_to_stored_ms) p99=$(q 0.99 mep_event_ingest_to_stored_ms) processing_mean=$(prom "sum(increase(mep_event_processing_duration_ms_sum[$w])) / sum(increase(mep_event_processing_duration_ms_count[$w]))") processing_p99=$(q 0.99 mep_event_processing_duration_ms)"
  sweeping
  b=$(backlog)
  docker logs mep-pipe > "out/pipe-$n-$mode.log" 2>&1
  echo "RESULT run=$n mode=$mode $stress $b retries=$(grep -c 'failed, retrying' "out/pipe-$n-$mode.log") sweep_failures=$(grep -c 'expiry sweep failed' "out/pipe-$n-$mode.log")"
  # The table starts every run without the events of the last one's sweep
  docker stop mep-pipe >/dev/null; psql "delete from map_events where description = 'overdue'" >/dev/null; psql 'vacuum analyze map_events' >/dev/null
done
