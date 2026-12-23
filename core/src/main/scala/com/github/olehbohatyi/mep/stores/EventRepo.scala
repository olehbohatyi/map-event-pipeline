package com.github.olehbohatyi.mep.stores

import zio.*

import java.time.Instant
import java.util.UUID
import javax.sql.DataSource

import com.augustnagro.magnum.{ sql, DbCodec, Frag, PostgresDbType, SqlName, SqlNameMapper, Table, TableInfo }
import com.augustnagro.magnum.magzio.TransactorZIO
import com.github.olehbohatyi.mep.domain.*
import Sql.given

// Row representation of the map_events table. Columns are read by position, so every SELECT lists them through
// `TableInfo` in this order; `geog` is generated from lat/lon by the database and deliberately not mapped
@Table(PostgresDbType, SqlNameMapper.CamelToSnakeCase)
@SqlName("map_events")
final case class MapEventRow(
    id: UUID,
    eventType: EventType,
    severity: Severity,
    status: EventStatus,
    lat: Latitude,
    lon: Longitude,
    description: Option[String],
    region: Option[String],
    occurredAt: Instant,
    createdAt: Instant,
    closedAt: Option[Instant],
  ) derives DbCodec

object MapEventRow:

  def from(event: MapEvent): MapEventRow =
    MapEventRow(
      id = event.id,
      eventType = event.eventType,
      severity = event.severity,
      status = event.status,
      lat = event.location.lat,
      lon = event.location.lon,
      description = event.description,
      region = event.region,
      occurredAt = event.occurredAt,
      createdAt = event.createdAt,
      closedAt = event.closedAt,
    )

  def toDomain(row: MapEventRow): MapEvent =
    MapEvent(
      id = row.id,
      eventType = row.eventType,
      severity = row.severity,
      status = row.status,
      location = GeoPoint(row.lat, row.lon),
      description = row.description,
      region = row.region,
      occurredAt = row.occurredAt,
      createdAt = row.createdAt,
      closedAt = row.closedAt,
    )

trait EventRepo:
  // Returns false when an event with the same id is already stored
  def insert(event: MapEvent): Task[Boolean]
  def findById(id: UUID): Task[Option[MapEvent]]
  // Open events within radiusKm of center, nearest first
  def findNearby(center: GeoPoint, radiusKm: Double, limit: Int): Task[List[MapEvent]]
  // The latest open events by occurrence time, newest first
  def findRecent(limit: Int): Task[List[MapEvent]]
  // Closes the event if it is still open; false when it is closed already or not stored
  def close(id: UUID, status: EventStatus, at: Instant): Task[Boolean]
  // Up to `limit` open events of this type received before `cutoff`, oldest first
  def findExpired(eventType: EventType, cutoff: Instant, limit: Int): Task[List[MapEvent]]

object EventRepo:

  val live: URLayer[DataSource, EventRepo] =
    Sql.transactor >>> ZLayer.fromFunction(EventRepoLive(_))

  final private class EventRepoLive(xa: TransactorZIO) extends EventRepo:

    private val e = TableInfo[MapEventRow, MapEventRow, UUID]

    // Raw and Enriched: the statuses `EventStatus.isClosed` is false for. Written as literals, as in the partial index
    // idx_map_events_open (V6): with bound values the planner cannot match that index once a statement is prepared
    private val open = sql"${e.status} IN ('Raw', 'Enriched')"

    def insert(event: MapEvent): Task[Boolean] =
      val row = MapEventRow.from(event)
      xa.connect(sql"INSERT INTO $e ${e.insertColumns} VALUES ($row) ON CONFLICT DO NOTHING".update.run() > 0)

    def findById(id: UUID): Task[Option[MapEvent]] =
      xa.connect(
        sql"SELECT ${e.all} FROM $e WHERE ${e.id} = $id".query[MapEventRow].run().headOption.map(MapEventRow.toDomain)
      )

    // PostGIS answers from the GiST index on the geography column (generated from lat/lon, see V2): exact
    // great-circle distance in metres, nearest first, correct across the poles and the antimeridian
    def findNearby(center: GeoPoint, radiusKm: Double, limit: Int): Task[List[MapEvent]] =
      val point = sql"ST_SetSRID(ST_MakePoint(${center.lon}, ${center.lat}), 4326)::geography"
      select(
        sql"""SELECT ${e.all} FROM $e
              WHERE $open AND ST_DWithin(geog, $point, ${radiusKm * 1000})
              ORDER BY geog <-> $point
              LIMIT $limit"""
      )

    // Served by idx_map_events_occurred (occurred_at DESC, V1)
    def findRecent(limit: Int): Task[List[MapEvent]] =
      select(sql"SELECT ${e.all} FROM $e WHERE $open ORDER BY ${e.occurredAt} DESC LIMIT $limit")

    // Conditional on the event being open, so a closed event keeps its first status and time, and a replayed request
    // changes nothing
    def close(id: UUID, status: EventStatus, at: Instant): Task[Boolean] =
      xa.connect(
        sql"UPDATE $e SET ${e.status} = $status, ${e.closedAt} = $at WHERE ${e.id} = $id AND $open".update.run() > 0
      )

    // Served by idx_map_events_open (V6), oldest first
    def findExpired(eventType: EventType, cutoff: Instant, limit: Int): Task[List[MapEvent]] =
      select(
        sql"""SELECT ${e.all} FROM $e
              WHERE ${e.eventType} = $eventType AND ${e.createdAt} < $cutoff AND $open
              ORDER BY ${e.createdAt}
              LIMIT $limit"""
      )

    private def select(query: Frag): Task[List[MapEvent]] =
      xa.connect(query.query[MapEventRow].run().iterator.map(MapEventRow.toDomain).toList)
