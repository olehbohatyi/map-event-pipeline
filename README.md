# map-event-pipeline

[![CI](https://github.com/olehbohatyi/map-event-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/olehbohatyi/map-event-pipeline/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)
[![Scala 3](https://img.shields.io/badge/Scala-3-DC322F?logo=scala&logoColor=white)](https://www.scala-lang.org)
[![ZIO 2](https://img.shields.io/badge/ZIO-2-red)](https://zio.dev)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-4-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-4-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org)

A road-event pipeline built to show backend work in **Scala 3** and **ZIO 2** end to end: an HTTP API, **Kafka /
Redpanda**, a stream processor, **PostgreSQL/PostGIS**, **Redis**, **Apache Spark** batch and streaming jobs,
**OpenTelemetry**, a load test and a Helm chart. Every part is tested against real infrastructure.

![Live map: road events across Ukraine as they are processed, coloured by severity](docs/images/live-map.jpg)

Clients post events to an HTTP gateway, a stream processor deduplicates, enriches, escalates and routes them,
and Spark jobs aggregate per-region statistics that the gateway serves back: a batch job for the totals and a
Structured Streaming job for hourly counts, kept current from Kafka. Traces, metrics and logs from the gateway and the
processor go to Grafana over OpenTelemetry; one trace follows an event from the HTTP request through Kafka to Postgres.

## At a glance

| | |
|---|---|
| **Stack** | Scala 3, ZIO 2, zio-http, zio-kafka, Magnum, Kafka / Redpanda, PostgreSQL + PostGIS, Redis, Spark 4, OpenTelemetry (Tempo, Prometheus, Loki, Grafana), Gatling, Docker, Helm |
| **Performance** | CI baseline load test: 4,730 requests, 0 failed; `POST /api/v1/events` p95 18 ms; event posted → stored in Postgres p95 294 ms ([load testing](#load-testing-gatling)) |
| **Tests** | 167 tests, 35 of them against real Postgres, Redis and Kafka (Testcontainers), including frozen ones; a golden OpenAPI file; CI builds with sbt and mill, builds the images and installs the Helm chart on kind |
| **Process** | 26 pull requests, each green in CI before merge; every phase began with a spike whose findings are in [docs/decisions.md](docs/decisions.md) |

## Highlights

- **Scala 3 + ZIO 2 throughout**: services as layers, typed errors, `ZStream` processing, fiber-aware tracing,
  compiled with `-Werror -Wunused:all`.
- **Kafka with explicit delivery semantics**: idempotent ingest, offsets committed after handling, a dead-letter
  topic, events processed in parallel but each event's records in order ([delivery guarantees](#delivery-guarantees)).
- **Event lifecycle**: events are resolved by clients or expire per type; the change travels through Kafka like
  every other write, and closing is conditional, so replays and concurrent sweeps close an event once
  ([event lifecycle](#event-lifecycle)).
- **PostGIS**: oblast polygons and great-circle queries in plain SQL through Magnum ([regions](#regions-and-geo-queries)).
- **Spark 4**: a batch job and a Structured Streaming job on Kafka with watermarks, de-duplication and idempotent
  upserts ([hourly trends](#hourly-trends-spark-structured-streaming)).
- **Live map**: server-sent events from Kafka to a Leaflet page ([live map](#live-map)).
- **OpenAPI** generated from the same zio-http endpoints that serve the API, guarded by a golden-file test.
- **API keys** for writes, stored as SHA-256 hashes only; reads, the map and the live stream stay public
  ([API keys](#api-keys)).
- **Rate limiting** per API key in Redis, with one Lua script so a counter always expires, failing open when Redis
  fails or hangs ([delivery guarantees](#delivery-guarantees)).
- **Observability**: one OpenTelemetry trace from the HTTP request through Kafka to Postgres, metrics and trace-linked
  logs in Grafana ([observability](#observability-opentelemetry)).
- **Measured, not guessed**: a Gatling load test found the pipe's bottleneck; the fix took baseline p95 from 12.2 s to
  335 ms on a laptop, and the same profile in CI runs at 17 ms p95 ([load testing](#load-testing-gatling)).
- **Found by running it**: a restart after ten days showed hourly trends missing 23,500 events lost to Kafka
  retention; a backfill job now recounts them from Postgres ([hourly trends](#hourly-trends-spark-structured-streaming)).
- **Deployable**: Docker images, Compose, and a Helm chart that CI installs on kind and smoke-tests.
- **Built with Claude Code**, phase by phase, each starting with a spike — see [docs/decisions.md](docs/decisions.md)
  for what the spikes found.

**Contents:** [Architecture](#architecture) · [Tech stack](#tech-stack) · [Quick start](#quick-start) ·
[API](#api) · [Build and test](#build-and-test) · [Built with Claude Code](#built-with-claude-code) ·
[Project layout](#project-layout) · [Decisions](docs/decisions.md)

## Architecture

```
 clients                        browsers: /map (Leaflet) ◀── server-sent events
    │  POST /api/v1/events, /{id}/resolve   GET /api/v1/events/nearby, /recent, /live, /api/v1/stats
    ▼                                   ▲
┌──────────┐  map.events.raw   ┌──────────┐   map.events.enriched ──┐
│   gate   │ ────────────────▶ │   pipe   │ ─▶ map.events.{hazards,signs,traffic}
│ zio-http │ map.events.status │          │   map.events.closed ────┤
│          │ ────────────────▶ │          │                         │
│          │ ◀─────────────────┼──────────┼─────────────────────────┘ (tailed for the live map)
└──────────┘                   └──────────┘
   │    ▲                         │    │
   │    │ map_events              │    └──────▶ PostgreSQL ◀──────┐
   │    └─────────────────────────┼──────────── map_events        │ map_event_stats
   │                              │                               │
   └── Redis: idempotency keys    └── Redis: dedup, region cache, ┌──────────┐
              region cache                   escalation counters  │   stat   │ batch: map_event_stats
                                                                  │  Spark   │ streaming: map.events.enriched
                                                                  └──────────┘   → map_event_trends (hourly)

 gate, pipe ──OTLP──▶ otel-lgtm (traces, metrics, logs) ──▶ Grafana :3000
```

| Module | Role |
|--------|------|
| `core` | Domain model and JSON codecs, typed config, Postgres/PostGIS stores (Magnum, Flyway), Kafka producer, Redis caches, region resolution |
| `gate` | HTTP API (zio-http): ingest events with optional idempotency, resolve them, query nearby/recent events and region stats, stream finished and closed events to the live map (SSE) |
| `pipe` | Kafka consumer (zio-kafka): dedup → enrich with the oblast → escalate severity → persist → publish to typed topics; closes resolved events and expires old ones |
| `stat` | Spark jobs: a batch job counts stored events (open or closed) per region and type into `map_event_stats`; a Structured Streaming job (`TrendsApp`) keeps hourly counts per region and type in `map_event_trends` from `map.events.enriched` |
| `it`   | Integration tests against real Postgres, Redis and Kafka (Testcontainers) |

### Delivery guarantees

- **Gate.** With an `Idempotency-Key` header, retries of the same request map to the same event id and are
  published once (Redis `SET NX`, 24 h). Without the header every request is a new event. The key is *pending*
  while its event is being published: a retry then gets `409` (retry later), never `200 duplicate`, because the first
  attempt can still fail. Only a published event makes later retries duplicates. A publish waits at most 10 s for the
  broker (`KAFKA_DELIVERY_TIMEOUT`); if it fails the key is released, and if the gate dies mid-publish the pending key
  expires after 50 s instead of blocking the client for a day.
- **Rate limit.** Each client may submit 600 events a minute (`GATE_RATE_LIMIT_REQUESTS`,
  `GATE_RATE_LIMIT_WINDOW_SECONDS`; 0 turns it off). A client is its API key; only when keys are not required, a
  request without one counts against its connection address (behind a proxy, all such clients share the proxy's).
  More get `429` with `Retry-After` before the body is read, so nothing is published. Fixed windows counted in Redis
  (`mep:gate:rate:*`) by one Lua script, so a counter always expires: with `INCR` and `EXPIRE` sent apart, a gate
  stopped in between would block that client for good. If Redis fails or takes over 250 ms to answer, the request goes
  through: a missing limit is better than a gate that accepts nothing.
  `mep_rate_limit_decisions` counts the outcomes.
- **Pipe.** At-least-once. Offsets are committed only after an event is handled. Transient failures are retried
  with backoff; if they persist, the stream stops without committing, so the record is redelivered after a restart.
  Partitions are processed in parallel, and within one up to 4 records at once (`PIPE_IN_FLIGHT_PER_PARTITION`), never
  two with the same key: an event's records run in order, and an offset is committed only once every record before it in
  the partition is done too. A crash therefore redelivers a few more records than one at a time would; they are handled
  as duplicates.
  Every call is bounded, so a dependency that stops answering is a failure, not a hang: a pooled Postgres connection
  within 5 s and a statement within 30 s (`POSTGRES_CONNECT_TIMEOUT`, `POSTGRES_SOCKET_TIMEOUT`), a Redis command
  within 2 s, a publish within 10 s. `OutageSpec` freezes each one (`docker pause`, which hangs connections instead of
  refusing them) and checks that the pipe stops and, after a restart, stores the event once.
  A malformed record is never dropped: it is published as-is to `map.events.dlq` with headers naming the error and
  its source topic, partition and offset, and only then committed. Writes are idempotent (`ON CONFLICT DO NOTHING`),
  and processed ids are remembered for 48 h under their own Redis keyspace.
- **Escalation.** A `Low` event becomes `Medium` once its region sees 5 events of the same type within 5 minutes.

### Event lifecycle

An event is *open* (`Raw` as published, `Enriched` once stored) until it is *closed*: `Resolved` by a client or
`Expired` after its type's lifetime. A closed event never opens again; it leaves `/nearby`, `/recent` and the live map
but keeps counting in the stats, and `GET /api/v1/events/{id}` still returns it with `closedAt`.

- **Resolve.** `POST /api/v1/events/{id}/resolve` answers `404` for an event that is not stored yet and `409` for one
  that is closed already. Otherwise the gate publishes the request to `map.events.status`, keyed by the event id, and
  answers `202`; it never writes Postgres itself. The pipe reads that topic beside `map.events.raw`.
- **Expire.** Every minute the pipe looks for open events received (`createdAt`, the gate's clock, not the client's
  `occurredAt`) more than their lifetime ago: hazards 6 hours, traffic 2 hours, signs 30 days (`EVENT_HAZARD_TTL`,
  `EVENT_TRAFFIC_TTL`, `EVENT_SIGN_TTL`). A pipe that was off works through the backlog 500 at a time, up to 4 events in
  flight, and never takes the last two connections of the Postgres pool it shares with the stream (`POSTGRES_MAX_POOL`,
  10): in CI it expired 530 to 640 events a second while the stream worked off a backlog of its own. Each event goes to the closed topic before it is closed, so a pipe stopped
  in between leaves it open for the next sweep. A failed sweep is logged and the next one tries again; the stream is
  not stopped for it.
- **Once.** Closing is one conditional `UPDATE` (`… WHERE status IN ('Raw', 'Enriched')`), so the first close wins: a
  replayed request, a resolve racing an expiry, or two pipes sweeping at once change an event once, and a closed event
  keeps its first status and time.
- **Live map.** Every event the pipe closes, or finds closed when asked again, is published to `map.events.closed`,
  which the gates tail with `map.events.enriched`. Publishing again is harmless (clients key events by id) and covers
  a pipe that stopped between closing an event and publishing it. If an expired event's publish is lost that way, the
  marker stays on open pages until they reload.
- `mep_events_closed_total{status}` counts the events each pipe closed.

### Topics

Brokers run with topic auto-creation **off**. Both apps run `TopicBootstrap` at startup (zio-kafka `AdminClient`):
it creates any missing topic with the partitions, replication factor and retention from `mep.kafka.topic-settings`
in `application.conf`, and tolerates gate and pipe racing to create the same topic.

| Topic | Written by | Contents | Retention |
|---|---|---|---|
| `map.events.raw` | gate | accepted events, JSON | 7 days |
| `map.events.enriched` | pipe | every processed event | 7 days |
| `map.events.{hazards,signs,traffic}` | pipe | processed events by type | 7 days |
| `map.events.status` | gate | requests to resolve an event: `{id, status, requestedAt}` | 7 days |
| `map.events.closed` | pipe | events as they were resolved or expired | 7 days |
| `map.events.dlq` | pipe | records that could not be decoded, payload unchanged; headers `mep.error`, `mep.source.topic`, `mep.source.partition`, `mep.source.offset`, `mep.failed-at` | 14 days |

All topics are keyed by event id (3 partitions by default; `KAFKA_REPLICATION_FACTOR` overrides the replication
factor for multi-broker clusters).

Existing topics are never altered: changing `topic-settings` only affects topics created afterwards. To change a
live topic, use `kafka-topics.sh --alter` / `kafka-configs.sh` (or `rpk topic alter-config`). Settings the broker can
never accept — `partitions = 0`, or a replication factor above the broker count — fail startup immediately with the
broker's message instead of being retried.

### Regions and geo queries

Events carry the **region** they happened in: the Ukrainian first-level region (oblast) that contains their
coordinates, e.g. `Kyiv City`, `Lviv Oblast`, `Autonomous Republic of Crimea`.

- **Nearby queries** use PostGIS. `map_events.geog` is a `geography` column generated from `lat`/`lon` (writers
  never touch it) with a GiST index, queried with `ST_DWithin` and ordered by `<->`: exact great-circle distance,
  correct near the poles and across the antimeridian, no candidate cap.
- **Enrichment** (`RegionResolver`): Redis cache (coordinates rounded to ~11 m, 6 h, key versioned) → the `regions` table
  (`ST_Covers`) → a 1° grid zone such as `zone_52_21` for points outside every region (other countries, open water,
  bays).
- **Data**: migration `V3__regions_ukraine.sql`, 27 regions, 267 KB. It comes from
  [Natural Earth](https://www.naturalearthdata.com/) 1:10m admin-1 (public domain), generated by
  `scala-cli run scripts/regions/buildSeed.sc`, which refuses to write the file unless the 27 regions are valid and
  their borders still line up after simplification. Natural Earth files Crimea and Sevastopol under another
  country, so regions are selected by ISO 3166-2 code (`UA-*`), not by country. Applied migrations never change;
  new data means a new migration.
- **Operations**: the schema needs the PostGIS extension (`V2` runs `CREATE EXTENSION postgis`), so use a PostGIS
  image (as compose does) or a managed Postgres with PostGIS available.
- **Upgrading** an existing deployment is in place, and was tested on a live stack: switch the image, restart.
  `V2`/`V3` add the column, index and regions; `V4` renames the grid zones (`zone_50_30`) that existing events
  carry to their region and drops the statistics rows that referred to them (re-run the `stat` job). Cached regions
  from the previous release are ignored, because the Redis key carries a version (`GeoCache.KeyVersion`).

## Tech stack

| | Version |
|---|---|
| Scala | 3.10.1 (`stat`: 3.7.4, see below) |
| JDK | 27 (`stat` runs on 21) |
| ZIO / zio-streams / zio-test | 2.1.28 |
| zio-http · zio-kafka · zio-redis | 3.12.1 · 4.2.0 · 1.3.3 |
| zio-json · zio-schema · zio-config · zio-logging | 1.1.3 · 1.9.2 · 4.1.3 · 2.5.5 |
| Iron (refined types) | 3.4.1 |
| Magnum (JDBC/ZIO) · Flyway · HikariCP | 2.0.0 · 13.15.0 · 7.1.0 |
| zio-opentelemetry · OpenTelemetry SDK | 3.2.0 · 1.69.1 |
| grafana/otel-lgtm (collector, Tempo, Prometheus, Loki, Grafana) | 0.38.1, pinned by digest |
| Spark | 4.3.0 |
| Testcontainers | 2.0.5 |
| PostgreSQL + PostGIS · Redis | 18.6 + 3.6.4 (`postgis/postgis:18-3.6-alpine`, pinned by digest) · 8.6.3 |
| Apache Kafka (KRaft) · Redpanda | 4.3.0 · v26.1.9 |
| sbt · mill | 2.1.4 · 1.4.2 |

**Why `stat` is different:** Spark 4.x links against the Scala 2.13 standard library. From Scala 3.8 on, the standard
library is compiled by Scala 3, and Spark's runtime reflection fails on it. Spark also does not run on JDK 24+. So
`stat` is built with Scala 3.7.4, targets Java 21, does not depend on `core`, and uses only the untyped DataFrame API
(Dataset encoders need Scala 2 type tags).

## Quick start

Prerequisites: JDK 27, sbt **or** mill (`./mill` bootstraps itself), Docker with Compose v2.

```bash
cp .env.example .env        # set POSTGRES_PASSWORD; COMPOSE_PROFILES=kafka or redpanda
docker compose up -d --build
export MEP_API_KEY=local-dev-key   # the key .env.example's GATE_API_KEYS knows; for this local stack only
```

Try it:

```bash
curl -i -X POST localhost:8080/api/v1/events -H "Authorization: Bearer $MEP_API_KEY" \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: demo-1' \
  -d '{"eventType":"Hazard","severity":"Low","location":{"lat":50.4501,"lon":30.5234},"description":"pothole"}'

curl 'localhost:8080/api/v1/events/nearby?lat=50.45&lon=30.52&radius=5&limit=20'

# resolve it (the id is in the POST's answer): it leaves /nearby, /recent and the map
curl -i -X POST localhost:8080/api/v1/events/<id>/resolve -H "Authorization: Bearer $MEP_API_KEY"

docker compose run --rm stat              # aggregate into map_event_stats
curl 'localhost:8080/api/v1/stats?region=Kyiv%20City'

COMPOSE_PROFILES=kafka,stat docker compose up -d trends   # streaming job: hourly counts
# recount hourly trends from map_events: every finished hour, or one range (instants or UTC dates)
COMPOSE_PROFILES=kafka,stat docker compose run --rm stat --class com.github.olehbohatyi.mep.stat.TrendsBackfillApp \
  /opt/mep/stat.jar --from 2026-10-28 --to 2026-11-01
curl 'localhost:8080/api/v1/stats/hourly?region=Kyiv%20City&hours=24'
```

`--profile stat` on the command line replaces `COMPOSE_PROFILES` from `.env` instead of adding to it, so the broker
would not start; list both profiles as above.

With the `redpanda` profile, the console is at `localhost:8081`.

Open the live map at `localhost:8080/map`, then feed it:

```bash
scripts/demo.sh             # 50 random events around Ukrainian cities, one every 0.5 s
```

### Observability (OpenTelemetry)

`docker compose up` also starts `grafana/otel-lgtm`: an OpenTelemetry collector with Tempo, Prometheus, Loki and
Grafana. Grafana is at `localhost:3000` with the **Map Event Pipeline** dashboard (traffic, latency, ingest and
processing rates, ingest-to-stored latency, dead letters, live subscribers, rate limit decisions, the trends stream,
recent traces, logs). Prometheus itself is published at `localhost:9090` (`PROMETHEUS_PORT`).

![Grafana dashboard: requests and latency by route, ingest and processing rates, rate limit decisions, recent traces](docs/images/grafana.png)

One `POST /api/v1/events` as a trace in Tempo: the gate's request and Kafka publish, then the pipe's processing steps
for the same event.

![Trace in Tempo: the gate's POST and Kafka publish, then the pipe's dedup, enrich, escalate, store and publish spans](docs/images/trace.png)

- **Traces.** The gate opens a server span per request that continues the caller's `traceparent`; each Kafka record
  carries the producer span's context in its headers, and the pipe continues it, with a span per step (dedup check,
  enrich, escalate, store, publish). So `POST /api/v1/events` and everything the pipe does for that event are one trace
  across both services; `PipelineSpec` checks this against real Kafka.
- **Metrics.** Plain ZIO metrics (`mep_http_server_*`, `mep_events_ingested`, `mep_events_processed`,
  `mep_records_dead_lettered`, `mep_event_processing_duration_ms`, `mep_event_ingest_to_stored_ms`,
  `mep_live_subscribers`), plus ZIO's runtime and
  zio-kafka's own metrics, exported through zio-opentelemetry's bridge. Requests are labelled by route template
  (`/api/v1/events/{id}`) and unknown paths as `unmatched`, so neither ids nor a scanner can create unbounded labels.
- **The Spark streaming job** exports its own metrics through the plain OpenTelemetry SDK (it does not run on ZIO), from
  each micro-batch's progress: records read (`mep_trends_input_records`), events dropped as late and records skipped
  after retention (`mep_trends_late_events`, `mep_trends_skipped_records`), Kafka lag, batch duration, hourly counts
  written and query failures. Spark otherwise reports these only in the Spark UI, which compose does not expose. The
  one-shot jobs (`StatApp`, `TrendsBackfillApp`) export nothing: they exit before a scrape interval passes, and their
  result is in their log line and their table.
- **Logs.** ZIO logs go to Loki with the `trace_id` and `span_id` of the fiber that wrote them (Grafana links log lines
  and traces both ways); the console output stays as it was.
- **No Java agent.** A spike with the OpenTelemetry agent on JDK 27 lost the caller's trace at the HTTP boundary: the
  agent keeps context in a thread-local, and ZIO moves fibers between threads. The SDK with zio-telemetry keeps the
  context in a `FiberRef` instead (400 concurrent requests, all kept their trace), and the few boundaries — HTTP in,
  Kafka out and in — are instrumented by hand.
- The SDK is configured by the standard `OTEL_*` variables (compose points it at `lgtm`). Apps run with sbt export to
  `localhost:4318`; without the container, set `OTEL_SDK_DISABLED=true`.

### Kubernetes (Helm)

`deploy/helm/map-event-pipeline` deploys the gate (Service, readiness and liveness on `/api/v1/health`) and the pipe,
with init containers that wait for Postgres and Kafka. `infra.enabled` (default) adds single-replica Postgres
(PostGIS), Redis and Kafka as StatefulSets for development and CI; turn it off and set `postgres.url`,
`redis.host` and `kafka.bootstrapServers` to use real services. `lgtm.enabled` adds grafana/otel-lgtm (about 1.2 GiB
more); without it the apps run with OpenTelemetry disabled. The Postgres password comes from `postgres.password` or
an existing Secret (`postgres.existingSecret`) — the chart has no default. So do the gate's API key hashes
(`gate.auth.keys`, made with `scripts/api-key.sh`, or `gate.auth.existingSecret`): without them it does not install.

```bash
docker build --target gate -t map-event-gate:latest . && docker build --target pipe -t map-event-pipe:latest .
kind create cluster --name mep
kind load docker-image map-event-gate:latest map-event-pipe:latest --name mep
scripts/api-key.sh smoke          # prints a key and its name:hash entry
helm install mep deploy/helm/map-event-pipeline --set postgres.password=change-me --set gate.auth.keys=smoke:<hash> --wait
MEP_API_KEY=<key> scripts/k8s-smoke.sh mep   # posts an event and waits until the pipe has stored it
```

CI does the same in the `k8s` job on every push. The stack without lgtm used about 2.2 GiB in a kind cluster.

### Load testing (Gatling)

`load` is a Gatling 3.17 simulation, written with Gatling's Java DSL from Scala 3 (its Scala DSL is built for 2.13),
run against a running stack:

```bash
LOAD_PROFILE=baseline MEP_API_KEY=local-dev-key sbt -batch --server load/run   # smoke (default), baseline or stress; GATE_URL to point elsewhere
LOAD_PROFILE=baseline sbt -batch --server "load/runMain com.github.olehbohatyi.mep.load.StoredLatencyCheck"   # then the end-to-end limit; PROMETHEUS_URL, default localhost:9090
```

It mixes clients posting events (about one in ten retries a key, so duplicates take the 200 path), map clients
querying (`nearby`, `recent`, `hourly`) and following `/live` (each must receive an event), and a probe that posts an
event and polls `GET /api/v1/events/{id}` until it is stored — its group's duration is the end-to-end latency, which
the HTML report (in `target/gatling`) shows. The run fails when more than 1% of requests fail or a p95 limit is
exceeded (Gatling SLOs). Open-source Gatling cannot check a group's duration, only its active time (the time in its
requests, the polling pauses left out), so its end-to-end SLO is weaker than the report's figure. The end-to-end limit
proper is `StoredLatencyCheck`'s: the pipe records every event's time from the gate accepting it to its row in Postgres
(`mep_event_ingest_to_stored_ms`, also on the Grafana dashboard), and the check asks Prometheus which share of the events
stored since the run started (`LoadTest` writes that time to `target/gatling/run-start`) made it within the profile's
limit, failing below 95 %. The limits are bucket bounds of that
histogram, so the share is exact, not an interpolated percentile. It counts every event, not only the probe's. The
**Load test** workflow runs a profile on demand in CI and keeps the report. All of its traffic comes from one API key,
so run the stack with `GATE_RATE_LIMIT_REQUESTS=0` for the baseline and stress profiles (the workflow does).

Baseline profile (50 ingests/s, 20 queries/s, 10 live clients, 60 s) in CI, on a GitHub-hosted runner (Load test
workflow, `main` at `e166366`, 2026-11-08):

| | |
|---|---|
| requests | 4,730, none failed |
| all requests p95 / p99 | 17 ms / 34 ms |
| `POST /api/v1/events` p95 / p99 | 18 ms / 34 ms |
| ingest → stored p95 / p99 | 294 ms / 498 ms |

The same profile on a laptop (Docker Desktop, 4 CPUs, 3.8 GiB) is what found the pipe's bottleneck:

| | pipe processing one record at a time | partitions in parallel |
|---|---|---|
| HTTP errors | 0 | 0 |
| all requests p95 / p99 | 12.2 s / 17.1 s | **335 ms / 864 ms** |
| `POST /api/v1/events` p95 | 13.2 s | **546 ms** |
| ingest → stored p95 | 42 s | **5.1 s** |
| probes not stored within 60 s | 34 % | **0 %** |

- The first run (and the traces in Tempo) showed the pipe topping out at about 24 events/s: one sequential stream
  over all partitions, ~30 ms per event. Processing partitions in parallel, each in order, takes it to the ingest rate.
- The first probe polled `/recent?limit=200`; as latency grew, its polling became two thirds of all requests and loaded
  the gate it was measuring. It now looks the event up by id.
- On the laptop the gate's producer also waited longer for Kafka's acknowledgement than the pipe's (p50 59 ms vs
  8 ms), and the baseline's limits (POST p95 < 500 ms, end to end < 3 s) failed. That was the Docker VM (swapping,
  GC pauses of about a second): on a CI runner the same code meets both limits with a wide margin, as above.

Producer tuning (stress profile: 200 ingests/s, 60 queries/s, 25 live clients, 90 s, in CI, 2026-11-22). Every publish
is awaited, so a lone record waits out the producer's linger (`KAFKA_LINGER`, Kafka 4's default of 5 ms): against an
idle broker a publish took about 4 ms with none and 8–12 ms with 5 ms. Under load it is the other way round:

| | `main` (two runs) | linger 0 | linger 5 ms (kept) |
|---|---|---|---|
| `POST /api/v1/events` p95 | 18 / 26 ms | 390 ms | 20 ms |
| ingest → stored p95 | 35 / 117 ms | 1,534 ms | 46 ms |

With no linger every record became a request of its own, and the broker, sharing the runner with the stack, fell
behind. The pipe now sends an event's two records (enriched and its type's topic) at once and waits for one
acknowledgement, not two in a row; at these rates that is within the runs' noise. Compression (lz4) gained nothing on
records of about 350 bytes.

Pipe headroom (stress profile, in CI, 2026-12-28). One record at a time, 3 partitions leave 15 ms per event at 200
events/s; a runner that needs 17 ms falls behind and its queue grows. The pipe now handles up to 4 records of a partition
at once. Setups ran in turn on one runner, there and back; both runs are shown. Capacity is how fast the pipe works off
15,000 waiting events with no other load:

| Runner | | ingest → stored p95 | capacity, events/s |
|---|---|---|---|
| EPYC 7763 | one at a time | 28.2 / 9.4 s | 334 / 332 |
| | 12 partitions, one at a time | 83 / 91 ms | 947 / 937 |
| | **3 partitions, 4 in flight (kept)** | 143 / 84 ms | 906 / 944 |
| EPYC 9V74 | one at a time | 9.9 / 27.8 s | 302 / 225 |
| | 12 partitions, one at a time | 196 / 227 ms | 777 / 857 |
| | **3 partitions, 4 in flight (kept)** | 162 / 208 ms | 441 / 780 |
| EPYC 9V45 | one at a time | 76 / 255 ms | 370 / 399 |
| | 12 partitions, one at a time | 25 / 27 ms | 1,198 / 1,141 |
| | **3 partitions, 4 in flight (kept)** | 24 / 25 ms | 1,187 / 1,071 |

The 441 is one low run without an explanation. Why not 12 partitions, and how the Postgres pool copes, is in
[docs/decisions.md](docs/decisions.md).

### Hourly trends (Spark Structured Streaming)

`TrendsApp` (in `stat`, run by the `trends` compose service) reads `map.events.enriched` and keeps
`map_event_trends` (one row per hour, region and event type) up to date every 30 s; `GET /api/v1/stats/hourly`
serves it.

- Windows are by `createdAt`, the gate's receive time. Spark's watermark follows the newest event time seen, so
  windowing by the client's `occurredAt` would let one wrong clock mark every later event as late.
- Events more than 10 minutes behind the newest one seen are dropped as late (the batch job still counts them); the
  job logs and counts how many each batch dropped, from Spark's progress report (see
  [observability](#observability-opentelemetry)).
- The pipe may publish an event twice after a retry: duplicates are dropped by id within the watermark.
- Each micro-batch carries the full count of every window it changed (update mode) and is upserted, so a batch that
  Spark replays after a crash writes the same values again. Checked: forcing a replay restored a count edited by hand.
- The checkpoint (Kafka offsets and de-duplication state) lives in the `trends_checkpoint` volume. A fresh checkpoint
  starts from the oldest retained record, so the table is filled from the topic's retention (7 days) first. If
  the job was stopped for longer than the retention, it continues from the oldest record left (`failOnDataLoss`
  off) instead of failing on every restart, and logs and counts how many records it skipped.
- Hours the stream could not count in full (records deleted by retention, events dropped as late) are recounted from
  `map_events` by `TrendsBackfillApp`. It writes the same rows the stream does (a test checks both on the same
  events) and only whole hours that ended an hour or more ago, so it can run while the stream does. A new checkpoint
  is the exception: the stream then recounts the topic's retained history and writes its first, partial hour over
  the recount, so run the backfill again after resetting the checkpoint. Found by running
  the job again after ten days off: 23,500 events were missing from the trends.
- Each batch's counts are written in one transaction, so `/stats/hourly` never shows half a batch.
- The Kafka source is not part of the `apache/spark` image, so `stat.jar` bundles it, without the jars the image
  already ships (Hadoop client, compression codecs, slf4j, Scala, `spark-tags`).
- The tests run the same query over text files with an in-memory sink (no Kafka, Postgres or Dataset encoders);
  the compose stack was checked against `map_events` hour by hour, before and after a restart.

### Live map

`/map` is a single page (Leaflet over OpenStreetMap tiles) that loads the latest events from `/api/v1/events/recent`
and then follows `/api/v1/events/live`, a stream of server-sent events. Markers are coloured by severity; the popup
shows type, region, description and time, and a button that resolves the event: its marker goes once the pipe has
closed it, and so do markers of expired events. Resolving needs an API key; a page cannot keep a secret, so it asks
for one on the first click and keeps it in the tab's `sessionStorage` until the tab closes or the gate refuses it.

- Each gate tails `map.events.enriched` (what the pipe publishes after storing an event) and `map.events.closed`
  (events it resolved or expired) with its own consumer group
  from the newest offset, so every gate instance sees every event and nothing is replayed or committed.
- One consumer per gate feeds a sliding `Hub`; each browser has its own subscription. A slow or stalled browser loses
  its oldest events instead of slowing Kafka or the other browsers (measured: five clients that never read, 4M events,
  flat heap). Delivery is best effort and the pipe may publish an event twice, so the page keys markers by id.
- On shutdown the gate ends the live streams before the HTTP server's graceful shutdown, which would otherwise wait
  its full timeout on the endless streams. Browsers reconnect by themselves (`EventSource`).
- Leaflet (pinned, with subresource integrity) and the map tiles load from the internet, like Swagger UI.
- The page reloads `/recent` whenever the stream (re)connects, so events published while the gate was unreachable
  show up after the reconnect.
- The gate does not limit the number of live connections (each holds a subscription with a 1024-event buffer). Put a
  reverse proxy with a connection limit in front of it before exposing it publicly.

### API

| Method | Path | Notes |
|---|---|---|
| `POST` | `/api/v1/events` | Body: `eventType` (`Hazard`/`Sign`/`Traffic`), `severity` (`Low`…`Critical`), `location {lat, lon}`, optional `description`, `occurredAt` (at most 5 minutes in the future: client clocks drift, but a future date would stay first in `/recent`). Optional `Idempotency-Key` header. Needs an API key. `202` accepted, `200` duplicate, `409` a request with the same key is still in progress (retry it), `400` invalid, `401` no or unknown key, `429` over the client's rate limit (with `Retry-After`). |
| `POST` | `/api/v1/events/{id}/resolve` | Asks the pipe to close the event as `Resolved` ([event lifecycle](#event-lifecycle)). Needs an API key. `202` requested, `404` not stored (yet), `409` closed already, `401` no or unknown key, `429` over the client's rate limit (shared with event submissions). |
| `GET` | `/api/v1/events/nearby` | `lat`, `lon` (required), `radius` km (default 5, max 100), `limit` (default 50, max 500). Open events by exact great-circle distance, nearest first, plus the region of the query point. |
| `GET` | `/api/v1/events/{id}` | The event once the pipe has stored it, open or closed (`status`, `closedAt`); `404` before that. |
| `GET` | `/api/v1/events/recent` | `limit` (default 200, max 500). The latest open events by occurrence time, newest first. |
| `GET` | `/api/v1/events/live` | Server-sent events (`event: event`, `id`, `data: <MapEvent JSON>`), one per event the pipe finishes or closes (a closed one arrives again with status `Resolved` or `Expired`), plus a `:heartbeat` comment every 15 s. Optional `bbox=minLon,minLat,maxLon,maxLat`. |
| `GET` | `/api/v1/stats` | Optional `region`. |
| `GET` | `/api/v1/stats/hourly` | Optional `region`, `hours` (default 24, max 168, the current hour included). Hourly counts from the streaming job, oldest first; hours without events are absent. |
| `GET` | `/api/v1/health` | Liveness. |
| `GET` | `/docs/openapi` | Swagger UI over the generated OpenAPI 3.1 document. |
| `GET` | `/map` | The live map. |

#### API keys

Writes (`POST /api/v1/events`, `POST /api/v1/events/{id}/resolve`) need `Authorization: Bearer <key>`; everything
else, the map page and the live stream included, is public. Keys are handed to clients; the gate holds only their
SHA-256 hashes, as comma-separated `name:hash` pairs in `GATE_API_KEYS` (`scripts/api-key.sh <name>` makes a key and
its pair), so a leaked configuration gives no one a key. A request's key is hashed and looked up, which tells a
timing attacker nothing about any key. The name identifies the client for the rate limit, never a metric label
(`mep_auth_decisions` counts granted, open and denied). Without keys and with `GATE_AUTH_REQUIRED=true` (the
default) the gate does not start; `GATE_AUTH_REQUIRED=false` lets writes through without a key, though a key that is
sent is still checked. Refused requests get `401` with `WWW-Authenticate: Bearer` before the rate limit, the body or
Kafka are touched. Rotating a key means adding the new pair, handing out the key, then removing the old pair. The
OpenAPI document declares the scheme on both writes.

Every error body is `{"error": "..."}`, whatever the client's `Accept` header asks for: `400` for invalid input
(including unreadable JSON, an unknown enum value or a malformed query parameter) and `500` `{"error":"internal"}` for
failures on our side. Request bodies are read as JSON whatever `Content-Type` the client sends.

#### OpenAPI

The endpoints are declared once, as zio-http `Endpoint`s in [`GateApi`](gate/src/main/scala/com/github/olehbohatyi/mep/gate/GateApi.scala);
the routes are implemented from them and the OpenAPI document is generated from the same values, so the spec cannot
drift from the code. zio-json still writes the bytes (absent optional fields stay omitted); zio-schema only describes
them. [`OpenApiSpec`](gate/src/test/scala/com/github/olehbohatyi/mep/gate/OpenApiSpec.scala) compares the generated
document with the committed `gate/src/test/resources/openapi.json`, so API changes show up in review. After an intended
change run `UPDATE_OPENAPI=1 sbt -batch --server "gate/testOnly *OpenApiSpec"` and commit the file.

Swagger UI loads its JavaScript and CSS from `unpkg.com`, so the docs page needs internet access in the browser (the API
itself does not).

## Build and test

### sbt

```bash
sbt compile
sbt testFull                # unit tests; no Docker needed (`sbt test` is cached and skips unchanged suites)
sbt itTest                  # integration tests; needs Docker
sbt check                   # formatting + compile + unit tests (what CI runs)
sbt fmt                     # format everything
sbt gate/run                # needs the infrastructure from docker compose
```

The build runs on sbt 2. A plain `sbt` command is handed to a background sbt server, which keeps the environment it
was started with; when an environment variable matters (`SPARK_JAVA_HOME`, `UPDATE_OPENAPI`), run
`sbt -batch --server …` so the build runs in a fresh JVM with your current environment. `scripts/verify.sh` and CI do
that.

`stat`'s tests and `stat/run` fork the JDK at `SPARK_JAVA_HOME` (a Java 21). Without it they use the current JDK,
and Spark fails on 24+:

```bash
export SPARK_JAVA_HOME="$(cs java-home --jvm temurin:21)"
```

### mill

```bash
./mill __.compile
./mill core.test + gate.test + pipe.test + stat.test
./mill it.test              # needs Docker
./mill stat.assembly        # jar for spark-submit
```

mill fetches the Java 21 for `stat` by itself (`jvmId`). Versions live in both `project/Dependencies.scala` and
`build.mill`; CI builds with both.

### Everything CI runs

```bash
scripts/verify.sh           # formatting, compile, unit + integration tests, mill
scripts/verify.sh --quick   # formatting, compile, unit tests
```

### Supply chain

- **Pinned actions**: every GitHub Action runs at a commit SHA (version in a comment), so a moved or hijacked tag
  cannot change what CI runs. Dependabot ([`.github/dependabot.yml`](.github/dependabot.yml)) updates the pins in
  one weekly PR; Scala Steward updates the build's dependencies.
- **Least privilege**: each workflow's token is read-only; only the jobs that post statuses, submit the dependency
  graph or upload scan results ask for more.
- **Dependency graph**: sbt has no manifest GitHub can read, so CI submits the resolved graph of every module
  ([sbt-dependency-submission](https://github.com/scalacenter/sbt-dependency-submission)), which is what Dependabot
  alerts work from.
- **Dependency review**: a change (Steward's included) that adds a dependency with a known high or critical
  vulnerability fails CI.
- **Images**: each image gets a CycloneDX SBOM (kept as a run artifact) and a [grype](https://github.com/anchore/grype)
  scan, reported to code scanning. A critical vulnerability with a fix available fails the gate or pipe image; the
  stat image is Apache's Spark image, so its scan only reports.

## Built with Claude Code

This project is developed together with [Claude Code](https://claude.com/claude-code). The workflow is part of the
repository, so it is reproducible rather than anecdotal:

- **[`CLAUDE.md`](CLAUDE.md)** — the project brief Claude reads at the start of every session: commands, module
  layout, conventions and the non-obvious constraints (Spark's Scala/JDK limits, Redis keyspaces, delivery semantics).
- **`/verify`** ([`.claude/skills/verify`](.claude/skills/verify/SKILL.md)) — runs [`scripts/verify.sh`](scripts/verify.sh),
  the same checks as CI, and reports failures with file:line references. Changes are verified before they are
  committed, not after CI fails.
- **scalafmt hook** ([`.claude/hooks/scalafmt.sh`](.claude/hooks/scalafmt.sh)) — formats every Scala file Claude edits
  and feeds parse errors straight back, so formatting never reaches review.

How the work is organised:

- Each phase starts with a short spike that proves the risky parts (for example, that Spark 4.2 cannot load the
  Scala 3.8+ standard library, which is why `stat` is pinned to Scala 3.7.4) before any code is written.
- Features land as small Conventional Commits; every bug fix carries a regression test.
- Each phase is a pull request with green CI before merge.

## Project layout

```
├── build.sbt, project/       sbt build (versions in project/Dependencies.scala)
├── build.mill, mill          mill build + launcher
├── Dockerfile                deps and build stages + gate / pipe / stat targets
├── docker-compose.yml        infrastructure, apps, `stat` profile (batch `stat`, streaming `trends`)
├── deploy/helm/              Helm chart (gate, pipe, optional in-cluster infra and otel-lgtm)
├── docs/decisions.md         what each phase's spike found, and the decisions that followed
├── observability/            Grafana dashboard and its provisioning (mounted into otel-lgtm)
├── scripts/verify.sh         the checks CI runs
├── scripts/retry.sh          retries CI's downloads (registry rate limits)
├── scripts/regions/          buildSeed.sc: regenerates the region polygons from Natural Earth
├── CLAUDE.md, .claude/       Claude Code brief, /verify skill, scalafmt hook
├── core/src/main
│   ├── resources/            application.conf, logback.xml, db/migration (Flyway)
│   └── scala/…/mep/
│       ├── domain/           MapEvent, GeoPoint, enums
│       ├── config/           AppConfig and per-component configs
│       ├── stores/           Sql (codecs, transactor), EventRepo, RegionRepo, StatsRepo, TrendsRepo, Migrations, DataSource
│       ├── broker/           ProducerService, EventCodec
│       ├── caches/           Redis, IdempotencyCache, GeoCache
│       ├── geo/              RegionResolver
│       └── telemetry/        Telemetry: OpenTelemetry SDK, fiber context, logging bridge
├── gate/                     GateRoutes, IngestionService, QueryService, GateApp
├── pipe/                     StreamProcessor, EventHandler, Dedup/Enrichment/Escalation, PipeApp
├── stat/                     EventAggregator, StatApp (batch); Trends, TrendsApp (streaming); TrendsBackfill
├── load/                     Gatling simulation (Java DSL from Scala 3) and its profiles
└── it/                       Testcontainers specs
```

## License

[MIT](LICENSE)
