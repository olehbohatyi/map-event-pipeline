package com.github.olehbohatyi.mep.domain

import zio.json.JsonCodec
import zio.schema.{ derived, Schema }

import io.github.iltotore.iron.*
import io.github.iltotore.iron.constraint.any.DescribedAs
import io.github.iltotore.iron.constraint.numeric.Interval
import io.github.iltotore.iron.zioJson.given

// Checked when a literal is compiled and when a value is decoded, so no other code has to check it again
type Latitude  = Double :| DescribedAs[Interval.Closed[-90.0, 90.0], "lat must be within [-90, 90]"]
type Longitude = Double :| DescribedAs[Interval.Closed[-180.0, 180.0], "lon must be within [-180, 180]"]

// At the top level, not in companions: the types are aliases, so the compiler would not look in objects of their names
given latitudeSchema: Schema[Latitude]   = Schema[Double].transformOrFail(_.refineEither, lat => Right(lat))
given longitudeSchema: Schema[Longitude] = Schema[Double].transformOrFail(_.refineEither, lon => Right(lon))

final case class GeoPoint(lat: Latitude, lon: Longitude) derives JsonCodec, Schema

object GeoPoint:

  private val EarthRadiusKm = 6371.0088

  // Great-circle distance (haversine)
  def distanceKm(a: GeoPoint, b: GeoPoint): Double =
    val dLat = math.toRadians(b.lat - a.lat)
    val dLon = math.toRadians(b.lon - a.lon)
    val h    = math.pow(math.sin(dLat / 2), 2) +
      math.cos(math.toRadians(a.lat)) * math.cos(math.toRadians(b.lat)) * math.pow(math.sin(dLon / 2), 2)
    2 * EarthRadiusKm * math.asin(math.min(1.0, math.sqrt(h)))
