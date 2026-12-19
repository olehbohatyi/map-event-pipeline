package com.github.olehbohatyi.mep.pipe

import zio.*
import zio.metrics.{ Metric, MetricKeyType, MetricLabel }

import java.time.Instant

import com.github.olehbohatyi.mep.domain.EventStatus

// ZIO metrics, exported over OTLP by Telemetry.metrics (Prometheus adds `_total` to counters)
object PipeMetrics:

  private val processed    = Metric.counter("mep_events_processed")
  private val deadLettered = Metric.counter("mep_records_dead_lettered")
  private val duration     =
    Metric.histogram("mep_event_processing_duration_ms", MetricKeyType.Histogram.Boundaries.exponential(1, 2, 14))

  // `outcome` is the target topic, or "duplicate"
  def handled(outcome: String, took: Duration): UIO[Unit] =
    processed.tagged(MetricLabel("outcome", outcome)).increment *> duration.update(took.toNanos / 1e6)

  val deadLetter: UIO[Unit] = deadLettered.increment

  // The load test's end-to-end limits (1, 3 and 10 s) are bucket bounds, so the share of events stored within one is
  // exact: Prometheus reads it from that bucket instead of interpolating a percentile
  private[pipe] val ingestToStored =
    Metric.histogram(
      "mep_event_ingest_to_stored_ms",
      MetricKeyType
        .Histogram
        .Boundaries
        .fromChunk(Chunk(10.0, 25, 50, 100, 250, 500, 1000, 2000, 3000, 5000, 10000, 30000, 60000)),
    )

  // From the gate accepting the event (`createdAt`, the gate's clock) to its row in Postgres (now, the pipe's clock).
  // Clock skew between the two cannot make it negative
  def stored(createdAt: Instant): UIO[Unit] =
    Clock
      .instant
      .flatMap(now => ingestToStored.update(java.time.Duration.between(createdAt, now).toMillis.toDouble max 0))

  private val closedEvents = Metric.counter("mep_events_closed")

  // Events this pipe closed, by the status they were closed with (Resolved or Expired)
  def closed(status: EventStatus, n: Int): UIO[Unit] =
    closedEvents.tagged(MetricLabel("status", status.toString)).incrementBy(n.toLong).when(n > 0).unit
