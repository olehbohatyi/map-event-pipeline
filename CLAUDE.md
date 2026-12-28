# map-event-pipeline

Road-event pipeline: `gate` (zio-http API) → Kafka/Redpanda → `pipe` (zio-kafka processor) → PostgreSQL, with Redis
for idempotency/dedup/caches and a Spark job (`stat`) aggregating per-region stats. README.md has the architecture,
API and delivery guarantees.

## Commands

```bash
scripts/verify.sh --quick   # what to run while iterating: scalafmt check, compile, unit tests
scripts/verify.sh           # everything CI runs: + Testcontainers integration tests + mill build (/verify)
sbt fmt                     # format everything (never hand-format)
sbt -batch --server "gate/testOnly *GateRoutesSpec"   # one spec
sbt itTest                  # integration tests only; needs Docker
LOAD_PROFILE=smoke sbt -batch --server load/run   # Gatling against a running stack (not in the aggregate)
docker compose up -d --build          # full stack (cp .env.example .env first)
```

## Layout

- `core` — domain, config (HOCON → zio-config), Magnum stores + Flyway migrations (PostGIS), Kafka producer, Redis
  caches, region resolver. Shared test doubles live in `core/src/test/.../testkit` and are reused by gate/pipe tests.
- `gate`, `pipe` — apps; each `*App` wires layers with `.provide(...)`.
- `stat` — Spark job. **Scala 3.7.4, Java 21, does not depend on `core`** (see Gotchas).
- `it` — Testcontainers specs (Postgres, Redis, Kafka); excluded from `sbt test`.

## Conventions

- Scala 3 indentation syntax, ZIO 2 service pattern: `trait X` + `object X { val live: ZLayer[...] }` +
  `final private class XLive`. Typed config objects, no `sys.env` outside `stat`.
- Compiler runs with `-Werror -Wunused:all -Wvalue-discard -Wnonunit-statement`: no unused imports/params,
  discard values explicitly (`.unit`, `: Unit`).
- Every bug fix comes with a regression test; integration behaviour goes in `it/`, logic in unit specs with the
  `testkit` fakes.
- Commits: single-line Conventional Commits (`feat(gate): …`, `fix(pipe): …`), no body, no co-author trailer.
  One branch + PR per phase; CI must be green before merge.
- Versions live in **both** `project/Dependencies.scala` and `build.mill`; change them together.
- Workflows: every action is pinned by commit SHA with its version in a comment (Dependabot updates both, grouped;
  Steward does not touch actions) and every workflow starts with a read-only token, jobs asking for more. CI's
  `dependencies` job submits sbt's graph to GitHub in a job of its own (an sbt 2 server started by an earlier step
  lacks `GITHUB_TOKEN`); `dependency-review` compares the PR's *head* commit (where the submission action files
  the snapshot, not `github.sha`, the merge commit) with its base, or `github.sha` with `main` on a dispatched run; it
  passes without a snapshot, so a step after it fails if there is none. The `docker` job writes a CycloneDX SBOM of each image and
  scans it with grype.
- CI resolves from Google's mirror of Maven Central first, Central second (`project/ci-repositories` for sbt,
  `COURSIER_REPOSITORIES` for mill): Central blocks some runners' addresses for minutes, and no retry from the same
  address gets through. Local builds use Central alone.
- CI downloads go through `scripts/retry.sh` in a step before the build or test (registries answer runners with 429);
  never wrap a build or test in it. The `dist` job builds the apps once, with the Dockerfile's `build` stage, and the
  `docker` and `k8s` jobs put its output in place of that stage (`--build-context build=dist`); do not go back to one
  full build per image. The mill cache is saved from main only (the repository's cache is limited to 10 GB).
- Scala Steward opens its PRs with `GITHUB_TOKEN`, so their `pull_request` CI run waits for approval and never starts;
  its workflow dispatches `ci.yml` on each new head commit instead. A dispatch runs the branch's own `ci.yml`, so
  Steward rebases its PRs whenever main moves (`updatePullRequests = "always"`); a push of ours stops that. A
  dispatched run's checks do not show in the PR's checks, so it posts a `CI (dispatched)` commit status, which does. A Spark bump also needs the Dockerfile's image
  tag, and every bump the README's version table.

## Gotchas

- sbt 2: run it as `sbt -batch --server …` so it uses this shell's environment; plain `sbt` hands the commands to a
  background server that keeps the environment it was started with (a server started without `SPARK_JAVA_HOME` runs
  the Spark tests on JDK 27 and they fail). `test` is cached and skips unchanged suites, so the aliases use
  `testFull`. Several commands go in one `;`-separated argument (`"gate/stage; pipe/stage"`). Output lives under
  `target/out/jvm/scala-<version>/<project>/` (the Dockerfile copies from there). Write settings out per project: a
  shared helper taking parameters is evaluated once, so a second project silently gets the first one's values.

- Spark 4.x links against the Scala 2.13 stdlib and cannot run on Scala ≥ 3.8 or JDK ≥ 24. `stat` stays on
  Scala 3.7.4 (line marked `scala-steward:off`), compiles with `-release 21`, uses only the DataFrame API
  (no `spark.implicits` / encoders), and its tests fork the JDK in `SPARK_JAVA_HOME`
  (`cs java-home --jvm temurin:21`; `scripts/verify.sh` sets it). mill picks Java 21 itself via `jvmId`.
- Streaming (`stat/Trends`, `TrendsApp`): windows by `createdAt` (server time), never `occurredAt` — the watermark
  follows the max event time, so a client clock could make every later event late. The sink upserts absolute counts
  (update mode) so replayed batches are harmless; window starts go into `timestamptz` (a plain `timestamp` column
  would shift by the JVM's zone). The Kafka connector is bundled in `stat.jar` minus what the Spark image ships —
  keep the exclusions in both builds in step. Test streaming via `readStream.text` + `foreachBatch` (the memory sink
  cannot restart from a checkpoint, `MemoryStream` needs encoders); share `TestSpark.layer`, never stop the session. Hours the stream
  missed are recounted by `TrendsBackfillApp` from `map_events` through `Trends.counts` (the stream's own counting);
  it only writes whole hours that ended an hour ago, so it does not race a running stream (after a checkpoint
  reset the stream rewrites its first, partial hour: backfill again).
- Telemetry (`core/telemetry/Telemetry`): no Java agent — trace context lives in a `FiberRef` (zio-telemetry
  `contextZIO`). Apps are `ZIOApp`s whose `bootstrap` builds the SDK, the one context store and the logging bridge;
  build `Telemetry.tracing`/`metrics` on top of that `Env`, never a second `contextZIO` (logs would lose trace ids).
  HTTP in (`GateRoutes.observed`), Kafka out (`ProducerService`) and in (`TraceHeaders.continue`) are instrumented by
  hand. zio-http's server merges the app with `++`, which keeps the *left* not-found handler, so unknown paths get a
  real catch-all route to be traced. Tests use `testkit.TestTelemetry` (`tracing` no-op, `recording` in-memory spans).
  Metric labels must stay low-cardinality. `stat` cannot use any of this (no ZIO, no `core`): `StatTelemetry` builds the
  plain SDK (metrics only, OTLP through the JDK's HTTP client so OkHttp and Kotlin stay out of `stat.jar`) and
  `TrendsApp`'s listener records each batch's progress into `TrendsMetrics`; test with an `InMemoryMetricReader`.
- Load test (`load`): limits are Gatling SLOs (`slos`, not the deprecated `assertions`); open-source Gatling checks a
  group's active time, never its duration, so the end-to-end limit leaves out the polling pauses while the report
  (`useGroupDurationMetric`) shows the duration. The real end-to-end limit is `StoredLatencyCheck` (run after
  `load/run`): the share of `mep_event_ingest_to_stored_ms` (recorded by `EventHandler` on first insert only) within
  the limit, from Prometheus, counted from the start `LoadTest` writes to `run-start` (Gatling's `sys.exit` ends the
  JVM, so nothing runs after it in the same process); profile limits must stay bucket bounds of that histogram
  (`PipeMetrics`). Gatling's Java DSL from Scala 3 — `then` needs backticks, import only `Simulation` from
  `io.gatling.javaapi.core` (its package also has an `exec`), and the forked JVM needs
  `--add-opens=java.base/java.lang=ALL-UNNAMED`. A probe must not add load that grows with latency (it polls the
  event by id). CI runners differ by a factor of two: compare two versions in turn
  on one runner (off, on, on, off), never across runs.
- The pipe processes partitions in parallel and, within one, up to `KafkaConfig.inFlightPerPartition` (4) records with
  different keys (`KeyedParallel`). Keep both of its promises: records with one key run in the stream's order, and an
  offset is emitted, so committed, only after every earlier record of its partition is done. One record at a time left
  15 ms per event at the stress profile's 200/s, and slower runners fell behind.
- Helm chart (`deploy/helm/map-event-pipeline`): Kafka's advertised listener must be its own Service name
  (`<release>-kafka:9092`); apps wait for Postgres/Kafka in init containers; images are loaded into kind
  (`pullPolicy: Never`). The `k8s` CI job installs it on kind and runs `scripts/k8s-smoke.sh`.
- Compose: `--profile stat` replaces `COMPOSE_PROFILES` from `.env` (no broker then); use
  `COMPOSE_PROFILES=kafka,stat docker compose …`.
- Stores use Magnum (`sql"…"` + `TransactorZIO`, layers still take a `DataSource`). Its codecs read columns by
  position: select through `TableInfo` (`${t.all}`), whose order follows the row class, never a hand-written list that
  could drift. Enum codecs live in `stores.Sql` (stored as case names); bind values with `$x`, splice columns and
  fragments the same way (`TableInfo` columns and `Frag`s are inserted as SQL, anything else becomes a parameter).
  A condition that matches a partial index (`idx_map_events_open`) must be written as literals, not parameters: a
  prepared statement's generic plan cannot match it otherwise (`PostgresSpec` checks the expiry query).
- API keys: writes go through `GateRoutes.guarded` (key check, then the rate limit, keyed `key:<name>` or
  `ip:<addr>` when keys are not required). `ApiKeys` holds `name:sha256` pairs from `GATE_API_KEYS`, never keys; the
  gate does not start without keys unless `GATE_AUTH_REQUIRED=false`. Don't use zio-http's `Endpoint.auth`: it
  demands a bearer header even when keys are off; `GateApi.openApi` adds the security scheme to every POST by hand.
  Clients need `MEP_API_KEY` (load test, `k8s-smoke.sh`); compose's local key is in `.env.example`, CI's in `ci.yml`.
  Route tests use `ApiKeys.open`, or `GateRoutesSpec.keys` to test the guard.
- Gate idempotency keys (`mep:gate:idem:*`), rate limit counters (`mep:gate:rate:*`) and pipe processed ids
  (`mep:pipe:processed:*`) must stay in separate Redis keyspaces. The rate limit (`GateRoutes.guarded`, both POSTs on
  one counter per client) counts and sets the expiry in one Lua script and lets requests through if Redis fails; the
  load test turns it off (`GATE_RATE_LIMIT_REQUESTS=0`) because all its traffic comes from one API key.
- The pipe commits Kafka offsets only after an event is handled; persistent failures stop the stream instead of
  skipping, malformed records go to the `map.events.dlq` dead-letter topic (`RecordHandler`) before their offset is
  committed. Keep inserts idempotent (`onConflictIgnore`).
- Every call to Postgres, Redis and Kafka is bounded (`PostgresConfig` connect/socket timeouts,
  `RedisService.CommandTimeout` via `.bounded`, `KafkaConfig.deliveryTimeout`): retries only help if a frozen
  dependency fails the call. New Redis commands go through `.bounded`. Flyway (`Migrations`) opens its own
  connection from `PostgresConfig`, not the pool, so a long migration step is not cut off by the socket timeout. A gate idempotency key holds
  `IngestionService.Pending` until its event is published (`409` to a retry meanwhile, never `200 duplicate`); keys
  from older gates hold `"1"` and count as published. `it/OutageSpec` freezes containers with `docker pause`
  (`Containers.*WithOutage`); stopping them would lose the mapped ports.
- Broker auto-create is off (compose and the Testcontainers Kafka). New topics must be added to `TopicsConfig` so
  `TopicBootstrap` creates them; tests build Kafka config with `testkit.TestKafka.config`.
- PostGIS: `map_events.geog` is a generated column — never write it, and `MapEventRow` deliberately does not map it.
  Spatial predicates are plain SQL in Magnum's `sql"…"` (see `EventRepo.findNearby`, `RegionRepo`). Flyway migrations are immutable: the region
  seed `V3` is generated by `scripts/regions/buildSeed.sc` (Natural Earth, selected by ISO code `UA-*` because it
  files Crimea and Sevastopol under another country); changed data means a new `V<n>`. Postgres in tests and compose
  is the `postgis/postgis:18-3.6-alpine` image, pinned by digest in `docker-compose.yml` and `it/.../Containers.scala`
  (upstream has no patch tag; update both together). Testcontainers needs `asCompatibleSubstituteFor("postgres")`.
- Coordinates are Iron refined types (`Latitude`, `Longitude` in `GeoPoint.scala`): a literal needs
  `import io.github.iltotore.iron.autoRefine`, a computed value `refineEither` (or `refineUnsafe` in tests). They are
  type aliases, so givens for them are not found in companions: the schemas are top-level in `domain`, the Magnum codecs
  in `stores.Sql` (`import Sql.given`). Tightening a refined type that is stored needs a migration first: one row that
  breaks it fails every query that reads it (V7 repaired old rows and added `CHECK` constraints).
- Redis outlives deployments: change how regions are resolved or named and cached values from the old code keep
  being served until their TTL. Bump `GeoCache.KeyVersion` (and add a data migration like `V4` if stored values
  change). Test upgrades with real state — a unit test cannot see a stale Redis or an old schema.
- The gate API is declared as zio-http `Endpoint`s in `GateApi`; routes and the OpenAPI document both come from them.
  zio-json writes the bytes (wire format: enums as plain strings, `None` omitted), zio-schema (`derives Schema`, enums
  need `@simpleEnum`) only feeds the spec. Changing the API means regenerating the golden file:
  `UPDATE_OPENAPI=1 sbt -batch --server "gate/testOnly *OpenApiSpec"`. zio-http's own decode errors are encoded as
  `{"error": ...}` (`GateApi.invalidRequest` replaces its Accept-negotiated HTML/JSON default; every endpoint needs
  `.invalidRequestAsJson`, a test checks it), and request bodies are read as JSON whatever `Content-Type` says
  (`GateRoutes.readBodyAsJson`), as before the Endpoint API.
- Live map: `LiveFeed` tails `map.events.enriched` with a random consumer group per gate instance (newest offset, no
  commits) into a sliding `Hub`; never let a subscriber block the source. `GateApp` calls `feed.close` before the
  server's graceful shutdown, or open SSE streams hold shutdown for its full timeout. zio-http's OpenAPI generator
  omits the `ServerSentEvent` schema it refers to; `GateApi.openApi` adds it and `OpenApiSpec` checks every `$ref`.
  Tests that read an SSE body subscribe first (`feed.subscribers`) and then publish; the map page builds popups with
  `textContent` because `description` is user input.
- Event lifecycle: `EventStatus` is open (`Raw`, `Enriched`) or closed (`Resolved`, `Expired`, `isClosed`); closed
  never reopens. The gate never writes Postgres: `ResolutionService` checks the event is stored and open, then
  publishes a `StatusChange` to the status topic; the pipe's `RecordHandler` sends that topic to `LifecycleService`,
  which also runs the expiry sweep beside the stream (`PipeApp`, `<&`). Closing is the conditional SQL in
  `EventRepo.close`; expiry
  finds due events and closes each through it, so concurrent sweeps close an event once; it publishes an event before
  closing it (closed first, a lost publish is never retried) and runs up to `LifecycleService.Parallelism` (4) at once,
  never the last two connections of the Postgres pool it shares with the stream (`parallelism(maxPool)`). 12 records in
  flight on a pool of 10 is intended: a pool of 20 measured no faster. Every closed event goes to
  the closed topic, which `LiveFeed` tails with enriched. `/nearby` and `/recent` show open events only; the stat jobs
  count closed ones too (`EventAggregator.Counted`). Lifetimes count from `createdAt`, as the streaming job does.
- Inside compose the apps reach Kafka as `broker:9092` (network alias of both broker profiles); from the host it is
  `localhost:${KAFKA_PORT}`.

## Claude Code setup in this repo

- `/verify` (`.claude/skills/verify`) runs `scripts/verify.sh` and reports failures with file:line links.
- A PostToolUse hook (`.claude/hooks/scalafmt.sh`) formats each `.scala`/`.sbt` file after Edit/Write and reports
  parse errors back. It uses the first `scalafmt` on `PATH`, else `cs launch scalafmt`. The JVM CLI (incl.
  `cs install scalafmt`) takes ~4 s per edit; the GraalVM native binary from the scalafmt GitHub release
  (`scalafmt-<arch>-apple-darwin.zip`, or the `linux` assets) is near-instant.
