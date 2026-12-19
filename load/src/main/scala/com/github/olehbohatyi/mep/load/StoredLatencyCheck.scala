package com.github.olehbohatyi.mep.load

import java.net.URI
import java.net.URLEncoder
import java.net.http.{ HttpClient, HttpRequest, HttpResponse }
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.time.{ Duration, Instant }

/** The end-to-end limit that Gatling cannot check: open-source Gatling reads a group's active time, not its duration
  * (LoadSimulation). The pipe records every event's time from the gate accepting it to its row in Postgres
  * (`mep_event_ingest_to_stored_ms`); this asks Prometheus which share of the events stored during the run made it
  * within the profile's limit, and fails below 95 %. The limits are bucket bounds of that histogram, so the share is
  * exact. Run it right after LoadTest, against the same stack:
  *
  * LOAD_PROFILE=baseline PROMETHEUS_URL=http://localhost:9090 sbt -batch --server "load/runMain
  * com.github.olehbohatyi.mep.load.StoredLatencyCheck"
  */
object StoredLatencyCheck:

  private val Metric = "mep_event_ingest_to_stored_ms"
  private val Target = 0.95

  // The pipe exports metrics every 10 s (OTEL_METRIC_EXPORT_INTERVAL in compose): wait for the last batch
  private val ExportDelay = Duration.ofSeconds(15)

  def main(args: Array[String]): Unit =
    val profile    = LoadProfile.fromEnv(sys.env)
    val prometheus = sys.env.getOrElse("PROMETHEUS_URL", "http://localhost:9090")
    val limitMs    = profile.endToEndP95Ms
    val startFile  = LoadTest.runStartFile(sys.env)
    if !Files.exists(startFile) then fail(s"$startFile is missing: run LoadTest first")

    Thread.sleep(ExportDelay.toMillis)
    val window = windowSeconds(Instant.parse(Files.readString(startFile).trim), Instant.now, profile) match
      case Right(seconds) => seconds
      case Left(message)  => fail(message)
    val client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()
    val within = query(client, prometheus, s"""sum(increase(${Metric}_bucket{le=~"$limitMs(\\\\.0)?"}[${window}s]))""")
    val total  = query(client, prometheus, s"sum(increase(${Metric}_count[${window}s]))")
    val p95    =
      query(client, prometheus, s"histogram_quantile(0.95, sum by (le) (increase(${Metric}_bucket[${window}s])))")

    verdict(within, total, limitMs, p95) match
      case Right(message) => println(message)
      case Left(message)  => fail(message)

  private def fail(message: String): Nothing =
    System.err.println(message)
    sys.exit(1)

  /** From the run's start (written by LoadTest) to now, so the share counts this run's events and no others. A start
    * older than the run could have taken is a leftover from an earlier run.
    */
  def windowSeconds(start: Instant, now: Instant, profile: LoadProfile): Either[String, Long] =
    val elapsed = Duration.between(start, now)
    val longest = profile.rampUp.plus(profile.duration).plusMinutes(10)
    if elapsed.isNegative then Left(s"The run started at $start, after now ($now)")
    else if elapsed.compareTo(longest) > 0 then
      Left(
        s"The run start $start is ${elapsed.toMinutes} min old, longer than a ${profile.name} run: run LoadTest again"
      )
    else Right(elapsed.toSeconds + 1)

  /** Why the run passes or fails. `within` is empty when the histogram has no bucket at the limit. */
  def verdict(within: Option[Double], total: Option[Double], limitMs: Int, p95: Option[Double])
      : Either[String, String] =
    val estimate = p95.filterNot(_.isNaN).fold("")(v => f", p95 about ${v}%.0f ms")
    (within, total) match
      case (_, None) | (_, Some(0.0)) => Left(s"No event was stored during the run: is the pipe exporting $Metric?")
      case (None, _)                  => Left(s"$Metric has no bucket at $limitMs ms, so the limit cannot be checked")
      case (Some(w), Some(t))         =>
        val share = w / t
        val line  = f"Ingest to stored within $limitMs ms: ${share * 100}%.1f %% of ${t}%.0f events$estimate"
        if share >= Target then Right(s"[OK] $line") else Left(f"[KO] $line, below ${Target * 100}%.0f %%")

  // The one value of an instant query's vector, or None when it is empty
  private def query(client: HttpClient, prometheus: String, promql: String): Option[Double] =
    val uri      = URI.create(s"$prometheus/api/v1/query?query=${URLEncoder.encode(promql, UTF_8)}")
    val response = client.send(
      HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(10)).build(),
      HttpResponse.BodyHandlers.ofString(),
    )
    if response.statusCode != 200 then
      throw IllegalStateException(s"Prometheus answered ${response.statusCode} to $promql: ${response.body}")
    scalarOf(response.body)

  private val Value = """"value"\s*:\s*\[\s*[0-9.eE+-]+\s*,\s*"([^"]+)"\s*\]""".r

  /** The sample of a single-element vector result; NaN stays NaN (an empty bucket ratio). */
  def scalarOf(json: String): Option[Double] =
    Value.findFirstMatchIn(json).map(_.group(1)).map {
      case "NaN"  => Double.NaN
      case "+Inf" => Double.PositiveInfinity
      case other  => other.toDouble
    }
