package com.github.olehbohatyi.mep.stores

import zio.*
import zio.json.JsonCodec
import zio.schema.{ derived, Schema }

import java.time.Instant
import javax.sql.DataSource

import com.augustnagro.magnum.{ sql, DbCodec, PostgresDbType, SqlName, SqlNameMapper, Table, TableInfo }
import com.augustnagro.magnum.magzio.TransactorZIO
import com.github.olehbohatyi.mep.domain.EventType
import Sql.given

// Row of map_event_trends, written by the stat module's streaming job (TrendsApp)
@Table(PostgresDbType, SqlNameMapper.CamelToSnakeCase)
@SqlName("map_event_trends")
final case class MapEventTrend(
    windowStart: Instant,
    region: String,
    eventType: EventType,
    count: Long,
    updatedAt: Instant,
  ) derives JsonCodec,
      Schema,
      DbCodec

trait TrendsRepo:
  // Hourly counts whose window starts at or after `since`, oldest first, optionally for one region
  def findSince(since: Instant, region: Option[String]): Task[List[MapEventTrend]]

object TrendsRepo:

  val live: URLayer[DataSource, TrendsRepo] =
    Sql.transactor >>> ZLayer.fromFunction(TrendsRepoLive(_))

  final private class TrendsRepoLive(xa: TransactorZIO) extends TrendsRepo:

    private val t = TableInfo[MapEventTrend, MapEventTrend, Nothing]

    def findSince(since: Instant, region: Option[String]): Task[List[MapEventTrend]] =
      val query = region match
        case None    =>
          sql"""SELECT ${t.all} FROM $t WHERE ${t.windowStart} >= $since
                ORDER BY ${t.windowStart}, ${t.region}, ${t.eventType}"""
        case Some(r) =>
          sql"""SELECT ${t.all} FROM $t WHERE ${t.windowStart} >= $since AND ${t.region} = $r
                ORDER BY ${t.windowStart}, ${t.eventType}"""
      xa.connect(query.query[MapEventTrend].run().toList)
