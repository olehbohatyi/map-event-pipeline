#!/usr/bin/env bash
# Experiment: ways to give the pipe headroom, compared in turn on one machine, there and back (A B C C B A), so a slow
# runner or a growing table counts against all alike.
#   scripts/compare-headroom.sh p3k1 p12k1 p3k4     # raw partitions x records in flight per partition
# Per run: the stress profile (RESULT), then a backlog the warm pipe works off with no other load (its capacity).
set -uo pipefail
cd "$(dirname "$0")/.."
export MEP_API_KEY; MEP_API_KEY=$(sed -n 's/^MEP_API_KEY=//p' .env)
PROFILE=${LOAD_PROFILE:-stress}
BACKLOG=${BACKLOG:-15000}
mkdir -p out

prom() { curl -s -G localhost:9090/api/v1/query --data-urlencode "query=$1" | jq -r '.data.result[0].value[1] // "none"'; }
stored() { docker exec mep-postgres psql -U mep -d mapevents -tAc 'select count(*) from map_events'; }
drain() { local a b; a=-1; b=$(stored); while [ "$a" != "$b" ]; do a=$b; sleep 5; b=$(stored); done; }
cpu() { sed 's/.*) //' "/proc/$(docker inspect -f '{{.State.Pid}}' mep-pipe)/stat" | awk '{print $12+$13}'; }
# Records of the raw topic the group has not committed; the lag of a partition without a commit is "-"
lag() { docker exec mep-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe \
  --group mep-pipe 2>/dev/null | awk -v t="$1" '$2==t {n++; if ($6=="-") u++; else s+=$6} END {printf "%d/%d_parts_unknown=%d", s, n, u}'; }
gatling() { # sbt's start-up once instead of at every run
  LOAD_PROFILE=$1 LOAD_RESULTS=$2 java --add-opens=java.base/java.lang=ALL-UNNAMED -cp "$CP" com.github.olehbohatyi.mep.load.LoadTest; }

# New events straight to the raw topic, while the pipe is paused; then the time it takes to store 10 % to 90 % of them
backlog() {
  local topic=$1 from lo hi t0='' now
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
  docker exec -i mep-kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic "$topic" \
    --reader-property parse.key=true --reader-property 'key.separator=|' < out/backlog.txt
  docker unpause mep-pipe >/dev/null
  if [ -n "${CRASH:-}" ]; then
    while [ "$(stored)" -lt $((from + BACKLOG / 3)) ]; do sleep 0.2; done
    docker kill -s KILL mep-pipe >/dev/null; echo "CRASH killed at $(($(stored) - from)) of $BACKLOG stored, lag=$(lag "$topic")"
    docker start mep-pipe >/dev/null
  fi
  local c0 n0; c0=$(cpu); n0=$(stored); local first=0 last=0 at=0 deadline=$((SECONDS + 400))
  while [ $SECONDS -lt $deadline ]; do
    n=$(stored); now=$(date +%s%N)
    if [ -z "$t0" ] && [ "$n" -ge "$lo" ]; then t0=$now; first=$n; fi
    if [ "$n" -ge "$hi" ]; then last=$n; at=$now; break; fi
    sleep 0.5
  done
  drain; sleep 6
  awk -v n=$((last - first)) -v ns=$((at - ${t0:-0})) -v got=$(($(stored) - from)) -v want="$BACKLOG" \
    -v c=$(($(cpu) - c0)) -v m=$(($(stored) - n0)) -v lag="$(lag "$topic")" \
    'BEGIN { printf "backlog_per_s=%.0f backlog_stored=%d/%d cpu_ms_per_event=%.2f lag=%s\n", n/(ns/1e9), got, want, c*10/m, lag }'
}

up() { # mode
  local p=${1#p}; p=${p%k*}; topic="map.events.raw.p$p"
  KAFKA_TOPIC_RAW=$topic KAFKA_RAW_PARTITIONS=$p PIPE_IN_FLIGHT_PER_PARTITION=${1#*k} \
    docker compose up -d --no-build --force-recreate --no-deps gate pipe >/dev/null 2>&1
  for _ in $(seq 60); do curl -sf localhost:8080/api/v1/health >/dev/null && break; sleep 1; done
}

cache=~/.cache/coursier/v1; [ "$(uname)" = Darwin ] && cache=~/Library/Caches/Coursier/v1
jars=$(sbt -batch --server "print load/Runtime/fullClasspathAsJars" 2>/dev/null | sed -nE 's/^\* Attributed\((.*\.jar).*/\1/p' |
  sed -e "s|\${CSR_CACHE}|$cache|" -e "s|\${OUT}|$PWD/target/out|")
[ -n "$jars" ] || { echo "no classpath from sbt"; exit 1; }
while read -r jar; do [ -f "$jar" ] || { echo "missing on the classpath: $jar"; exit 1; }; done <<<"$jars"
CP=$(paste -sd: - <<<"$jars")
[ -n "${CHECK_ONLY:-}" ] && { LOAD_PROFILE=nope java -cp "$CP" com.github.olehbohatyi.mep.load.StoredLatencyCheck; exit; }

modes=("$@"); for ((i = $# - 1; i >= 0; i--)); do modes+=("${modes[$i]}"); done
[ -n "${CRASH:-}" ] && modes=("$@")
n=0
for mode in "${modes[@]}"; do
  n=$((n + 1)); up "$mode"
  gatling smoke out/smoke >/dev/null 2>&1   # warms the JVMs
  drain
  if [ -n "${CRASH:-}" ]; then echo "CRASHRESULT mode=$mode $(backlog "$topic")"; continue; fi
  sleep 12                                  # one metrics export before the run
  start=$(date +%s); before=$(stored); c0=$(cpu)
  gatling "$PROFILE" "out/gatling-$n-$mode" > "out/gatling-$n-$mode.log" 2>&1
  end=$(stored); drain; sleep 12
  w=$(($(date +%s) - start))s; total=$(($(stored) - before))
  q() { prom "histogram_quantile($1, sum by (le) (increase($2_bucket[$w])))"; }
  echo "RESULT run=$n mode=$mode stored=$total late=$((total - end + before))" \
    "p50=$(q 0.5 mep_event_ingest_to_stored_ms) p95=$(q 0.95 mep_event_ingest_to_stored_ms) p99=$(q 0.99 mep_event_ingest_to_stored_ms)" \
    "processing_mean=$(prom "sum(increase(mep_event_processing_duration_ms_sum[$w])) / sum(increase(mep_event_processing_duration_ms_count[$w]))")" \
    "pipe_cpu_s=$((($(cpu) - c0) / 100))" \
    "$(sed 's/\x1b\[[0-9;]*m//g' "out/gatling-$n-$mode.log" | grep -oE 'POST /api/v1/events: p95.*actual [0-9]+' | grep -oE '[0-9]+$' | sed 's/^/post_p95=/')" \
    "$(backlog "$topic")"
done
