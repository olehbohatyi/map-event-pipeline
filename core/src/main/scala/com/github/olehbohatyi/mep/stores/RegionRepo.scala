package com.github.olehbohatyi.mep.stores

import zio.*

import javax.sql.DataSource

import com.augustnagro.magnum.{ sql, DbCodec }
import com.augustnagro.magnum.magzio.TransactorZIO
import com.github.olehbohatyi.mep.domain.{ GeoPoint, Region }
import Sql.given

trait RegionRepo:
  // The region whose polygon contains the point; None for points outside every known region (e.g. at sea)
  def findContaining(point: GeoPoint): Task[Option[Region]]

object RegionRepo:

  val live: URLayer[DataSource, RegionRepo] =
    Sql.transactor >>> ZLayer.fromFunction(RegionRepoLive(_))

  // Read by position: the SELECT below lists Region's fields in order
  private given DbCodec[Region] = DbCodec.derived

  final private class RegionRepoLive(xa: TransactorZIO) extends RegionRepo:

    // geom is not selected: polygons stay in the database and are only used by the spatial predicate
    def findContaining(point: GeoPoint): Task[Option[Region]] =
      xa.connect(
        sql"""SELECT code, name, country FROM regions
              WHERE ST_Covers(geom, ST_SetSRID(ST_MakePoint(${point.lon}, ${point.lat}), 4326))
              ORDER BY code
              LIMIT 1"""
          // A point exactly on a shared border is covered by both neighbours; ORDER BY picks one deterministically
          .query[Region]
          .run()
          .headOption
      )
