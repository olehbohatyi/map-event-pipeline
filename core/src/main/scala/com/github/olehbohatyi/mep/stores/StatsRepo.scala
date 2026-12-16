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

// Row of map_event_stats, written by the stat job
@Table(PostgresDbType, SqlNameMapper.CamelToSnakeCase)
@SqlName("map_event_stats")
final case class MapEventStat(
    region: String,
    eventType: EventType,
    count: Long,
    updatedAt: Instant,
  ) derives JsonCodec,
      Schema,
      DbCodec

trait StatsRepo:
  def findAll: Task[List[MapEventStat]]
  def findByRegion(region: String): Task[List[MapEventStat]]

object StatsRepo:

  val live: URLayer[DataSource, StatsRepo] =
    Sql.transactor >>> ZLayer.fromFunction(StatsRepoLive(_))

  final private class StatsRepoLive(xa: TransactorZIO) extends StatsRepo:

    private val s = TableInfo[MapEventStat, MapEventStat, Nothing]

    def findAll: Task[List[MapEventStat]] =
      xa.connect(
        sql"SELECT ${s.all} FROM $s ORDER BY ${s.region}, ${s.eventType}".query[MapEventStat].run().toList
      )

    def findByRegion(region: String): Task[List[MapEventStat]] =
      xa.connect(
        sql"SELECT ${s.all} FROM $s WHERE ${s.region} = $region ORDER BY ${s.eventType}"
          .query[MapEventStat]
          .run()
          .toList
      )
