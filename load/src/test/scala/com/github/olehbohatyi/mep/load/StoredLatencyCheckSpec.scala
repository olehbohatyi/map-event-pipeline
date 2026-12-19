package com.github.olehbohatyi.mep.load

import zio.test.*

import java.time.Instant

object StoredLatencyCheckSpec extends ZIOSpecDefault:

  private val start = Instant.parse("2026-12-20T10:00:00Z")

  def spec = suite("StoredLatencyCheck")(
    test("passes when 95 % of the run's events were stored within the limit, and fails below") {
      val pass = StoredLatencyCheck.verdict(Some(95.0), Some(100.0), 3000, Some(2400.0))
      val fail = StoredLatencyCheck.verdict(Some(94.0), Some(100.0), 3000, Some(3600.0))
      assertTrue(
        pass == Right("[OK] Ingest to stored within 3000 ms: 95.0 % of 100 events, p95 about 2400 ms"),
        fail.left.exists(_.startsWith("[KO] Ingest to stored within 3000 ms: 94.0 % of 100 events")),
      )
    },
    test("fails when no event was stored, or the histogram has no bucket at the limit") {
      assertTrue(
        StoredLatencyCheck.verdict(Some(0.0), Some(0.0), 3000, None).left.exists(_.startsWith("No event was stored")),
        StoredLatencyCheck.verdict(None, None, 3000, None).left.exists(_.startsWith("No event was stored")),
        StoredLatencyCheck.verdict(None, Some(10.0), 4000, None).left.exists(_.contains("no bucket at 4000 ms")),
      )
    },
    test("leaves out a p95 that Prometheus could not estimate") {
      assertTrue(StoredLatencyCheck.verdict(Some(10.0), Some(10.0), 3000, Some(Double.NaN)).exists(!_.contains("p95")))
    },
    test("reads the one sample of an instant query, NaN included, and nothing from an empty one") {
      val sample =
        """{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1766224800.123,"3188.5"]}]}}"""
      val nan    =
        """{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1766224800,"NaN"]}]}}"""
      val empty  = """{"status":"success","data":{"resultType":"vector","result":[]}}"""
      assertTrue(
        StoredLatencyCheck.scalarOf(sample).contains(3188.5),
        StoredLatencyCheck.scalarOf(nan).exists(_.isNaN),
        StoredLatencyCheck.scalarOf(empty).isEmpty,
      )
    },
    test("counts from the run's start, and refuses a start left over from an earlier run") {
      val profile = LoadProfile.Baseline // 10 s ramp-up, 60 s steady
      assertTrue(
        StoredLatencyCheck.windowSeconds(start, start.plusSeconds(150), profile) == Right(151L),
        StoredLatencyCheck
          .windowSeconds(start, start.plusSeconds(3600), profile)
          .left
          .exists(_.contains("run LoadTest again")),
        StoredLatencyCheck.windowSeconds(start, start.minusSeconds(5), profile).isLeft,
      )
    },
  )
