package com.github.olehbohatyi.mep.it

import zio.*
import zio.test.*

import javax.sql.DataSource

import io.github.iltotore.iron.{ autoRefine, refineUnsafe }
import com.github.olehbohatyi.mep.domain.*
import com.github.olehbohatyi.mep.stores.*
import com.github.olehbohatyi.mep.testkit.Samples

object PostgresSpec extends ZIOSpecDefault:

  // Point at a given distance (km) due east of center
  private def east(center: GeoPoint, km: Double): GeoPoint =
    GeoPoint(center.lat, (center.lon + km / (111.32 * math.cos(math.toRadians(center.lat)))).refineUnsafe)

  private def exec(sql: String): RIO[DataSource, Unit] =
    ZIO.serviceWithZIO[DataSource](ds =>
      ZIO.attemptBlocking(scala.util.Using.resource(ds.getConnection)(c => c.createStatement().execute(sql): Unit))
    )

  def spec = (suite("Postgres stores")(
    test("findExpired reaches the open-events index with a prepared statement's generic plan") {
      // First in the suite: no other session has used the index yet, so every scan counted comes from this pool.
      // A pool of its own: a server-side prepared statement from the first call, generic plans, sequential scans off.
      // The partial index (V6) only serves a query whose statuses the planner can see when it plans
      val settings = "-c plan_cache_mode=force_generic_plan -c enable_seqscan=off"
      val scans    =
        ZIO.serviceWithZIO[DataSource](ds =>
          ZIO.attemptBlocking(scala.util.Using.resource(ds.getConnection) { c =>
            val rs = c
              .createStatement()
              .executeQuery(
                "SELECT idx_scan FROM pg_stat_user_indexes WHERE indexrelname = 'idx_map_events_open'"
              )
            rs.next()
            rs.getLong(1)
          })
        )
      for
        cfg    <- ZIO.service[com.github.olehbohatyi.mep.config.PostgresConfig]
        url     = cfg.url + (if cfg.url.contains("?") then "&" else "?") +
                    "prepareThreshold=-1&options=" + java.net.URLEncoder.encode(settings, "UTF-8")
        before <- scans
        // Closing the pool ends its sessions, which reports their index use to the statistics
        _      <- ZIO.scoped(
                    (ZLayer.succeed(cfg.copy(url = url)) >>> DataSourceLayer.live >>> EventRepo.live)
                      .build
                      .flatMap(_.get.findExpired(EventType.Sign, java.time.Instant.now, 10))
                  )
        after  <- scans.delay(200.millis).repeatUntil(_ > before).timeout(10.seconds)
      yield assertTrue(after.exists(_ > before))
    },
    test("insert is idempotent by event id") {
      val event = Samples.event(status = EventStatus.Enriched, region = Some("zone_50_30"))
      for
        repo   <- ZIO.service[EventRepo]
        first  <- repo.insert(event)
        second <- repo.insert(event.copy(description = Some("changed")))
        found  <- repo.findById(event.id)
      yield assertTrue(first, !second, found.contains(event))
    },
    test("findNearby filters by true distance and orders nearest first") {
      val center = GeoPoint(60.0, 10.0)
      val near   = Samples.event(location = east(center, 1))
      val mid    = Samples.event(location = east(center, 4))
      val far    = Samples.event(location = east(center, 8))
      // Inside the 5 km bounding box but ~6.4 km away (corner)
      val corner = Samples.event(location = GeoPoint((center.lat + 4.5 / 111.32).refineUnsafe, east(center, 4.5).lon))
      for
        repo    <- ZIO.service[EventRepo]
        _       <- ZIO.foreachDiscard(List(far, corner, mid, near))(repo.insert)
        within  <- repo.findNearby(center, 5, 10)
        nearest <- repo.findNearby(center, 5, 1)
      yield assertTrue(within.map(_.id) == List(near.id, mid.id), nearest.map(_.id) == List(near.id))
    },
    test("findNearby measures across the antimeridian, which a lat/lon box cannot") {
      // ~1.1 km apart on the equator, on opposite sides of the 180° meridian
      val west = Samples.event(location = GeoPoint(0.0, 179.995))
      val east = Samples.event(location = GeoPoint(0.0, -179.995))
      for
        repo   <- ZIO.service[EventRepo]
        _      <- repo.insert(west) *> repo.insert(east)
        nearby <- repo.findNearby(GeoPoint(0.0, 179.999), 2, 10)
      yield assertTrue(nearby.map(_.id).toSet == Set(west.id, east.id))
    },
    test("findRecent returns the latest events by occurrence time, newest first") {
      // Later than anything the other tests store, so these are the newest rows in the shared database
      val at                   = (h: Int) => java.time.Instant.parse(s"2031-01-01T${"%02d".format(h)}:00:00Z")
      val List(old, mid, last) = List(1, 2, 3).map(h => Samples.event().copy(occurredAt = at(h))): @unchecked
      for
        repo  <- ZIO.service[EventRepo]
        _     <- ZIO.foreachDiscard(List(mid, last, old))(repo.insert)
        found <- repo.findRecent(2)
      yield assertTrue(found.map(_.id) == List(last.id, mid.id))
    },
    test("close closes an open event once; a closed event keeps its first status and time") {
      val event  = Samples.event(status = EventStatus.Enriched)
      val first  = java.time.Instant.parse("2026-11-20T10:00:00Z")
      val second = java.time.Instant.parse("2026-11-20T11:00:00Z")
      for
        repo    <- ZIO.service[EventRepo]
        _       <- repo.insert(event)
        closed  <- repo.close(event.id, EventStatus.Expired, first)
        again   <- repo.close(event.id, EventStatus.Resolved, second)
        missing <- repo.close(java.util.UUID.randomUUID(), EventStatus.Resolved, second)
        found   <- repo.findById(event.id)
      yield assertTrue(
        closed,
        !again,
        !missing,
        found.contains(event.copy(status = EventStatus.Expired, closedAt = Some(first))),
      )
    },
    test("findNearby and findRecent leave closed events out; findById still finds them") {
      // Newer than any other test's events, in a spot of its own
      val spot             = GeoPoint(-40.0, -60.0)
      val at               = java.time.Instant.parse("2032-01-01T00:00:00Z")
      val List(open, done) =
        List.fill(2)(Samples.event(location = spot, status = EventStatus.Enriched).copy(occurredAt = at)): @unchecked
      for
        repo   <- ZIO.service[EventRepo]
        _      <- repo.insert(open) *> repo.insert(done)
        _      <- repo.close(done.id, EventStatus.Resolved, at)
        nearby <- repo.findNearby(spot, 1, 10)
        recent <- repo.findRecent(2)
        byId   <- repo.findById(done.id)
      yield assertTrue(
        nearby.map(_.id) == List(open.id),
        recent.map(_.id).contains(open.id),
        !recent.exists(_.id == done.id),
        byId.exists(_.status == EventStatus.Resolved),
      )
    },
    test("findExpired returns open events of one type received before the cutoff, oldest first, at most limit") {
      // Older than any other test's events
      val at                                                                                        = (y: Int) => java.time.Instant.parse(s"${y}-01-01T00:00:00Z")
      def received(y: Int, t: EventType = EventType.Traffic, s: EventStatus = EventStatus.Enriched) =
        Samples.event(eventType = t, status = s).copy(occurredAt = at(y), createdAt = at(y))
      val oldest                                                                                    = received(2001)
      val older                                                                                     = received(2002)
      val old                                                                                       = received(2003)
      val recent                                                                                    = received(2010)
      val hazard                                                                                    = received(2001, t = EventType.Hazard)
      val resolved                                                                                  = received(2001, s = EventStatus.Resolved)
      for
        repo  <- ZIO.service[EventRepo]
        _     <- ZIO.foreachDiscard(List(recent, old, hazard, oldest, resolved, older))(repo.insert)
        found <- repo.findExpired(EventType.Traffic, at(2005), 2)
        all   <- repo.findExpired(EventType.Traffic, at(2005), 10)
      yield assertTrue(found.map(_.id) == List(oldest.id, older.id), all.map(_.id) == List(oldest.id, older.id, old.id))
    },
    test("trends are read from a given hour on, for all regions or one") {
      val rows  =
        """INSERT INTO map_event_trends (window_start, region, event_type, count) VALUES
          |  ('2031-02-01T09:00Z', 'Kyiv City', 'Hazard', 5),
          |  ('2031-02-01T10:00Z', 'Kyiv City', 'Hazard', 2),
          |  ('2031-02-01T10:00Z', 'Kyiv City', 'Sign', 1),
          |  ('2031-02-01T10:00Z', 'Lviv Oblast', 'Traffic', 4)""".stripMargin
      val since = java.time.Instant.parse("2031-02-01T10:00:00Z")
      for
        _    <- exec(rows)
        repo <- ZIO.service[TrendsRepo]
        all  <- repo.findSince(since, None)
        kyiv <- repo.findSince(since, Some("Kyiv City"))
      yield assertTrue(
        all.map(t => (t.region, t.eventType, t.count)) ==
          List(
            ("Kyiv City", EventType.Hazard, 2L),
            ("Kyiv City", EventType.Sign, 1L),
            ("Lviv Oblast", EventType.Traffic, 4L),
          ),
        kyiv.map(_.count) == List(2L, 1L),
        all.forall(_.windowStart == since),
      )
    },
    test("stats are read per region from map_event_stats") {
      for
        _      <- exec(
                    """INSERT INTO map_event_stats (region, event_type, count) VALUES
                      |('zone_1_2', 'Hazard', 3), ('zone_1_2', 'Sign', 1), ('zone_9_9', 'Traffic', 7)""".stripMargin
                  )
        repo   <- ZIO.service[StatsRepo]
        region <- repo.findByRegion("zone_1_2")
        all    <- repo.findAll
      yield assertTrue(
        region.map(s => s.eventType -> s.count) == List(EventType.Hazard -> 3L, EventType.Sign -> 1L),
        all.size == 3,
      )
    },
  ) @@ TestAspect.beforeAll(Migrations.run.orDie) @@ TestAspect.sequential @@ TestAspect.withLiveClock)
    .provideShared(Containers.postgres, DataSourceLayer.live, EventRepo.live, StatsRepo.live, TrendsRepo.live)
