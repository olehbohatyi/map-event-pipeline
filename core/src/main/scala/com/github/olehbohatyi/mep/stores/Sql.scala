package com.github.olehbohatyi.mep.stores

import zio.*

import javax.sql.DataSource

import io.github.iltotore.iron.*
import com.augustnagro.magnum.{ DbCodec, SqlLogger }
import com.augustnagro.magnum.magzio.TransactorZIO
import com.github.olehbohatyi.mep.domain.{ EventStatus, EventType, Latitude, Longitude, Severity }

// What every store shares: how enums are stored and how statements reach the pool
object Sql:

  // Runs each call on ZIO's blocking pool with a connection of its own. Magnum's default logger writes statements at
  // DEBUG and their parameter values (user input among them) only at TRACE
  val transactor: URLayer[DataSource, TransactorZIO] = TransactorZIO.layer(SqlLogger.Default)

  // Enums are stored as their case names, as the stat job and the migrations expect
  // A row with an impossible coordinate fails the whole query; the CHECK constraints of V7 keep such rows out
  given DbCodec[Latitude]  = DbCodec[Double].biMap(_.refineUnsafe, identity)
  given DbCodec[Longitude] = DbCodec[Double].biMap(_.refineUnsafe, identity)

  given DbCodec[EventType]   = DbCodec[String].biMap(EventType.valueOf, _.toString)
  given DbCodec[Severity]    = DbCodec[String].biMap(Severity.valueOf, _.toString)
  given DbCodec[EventStatus] = DbCodec[String].biMap(EventStatus.valueOf, _.toString)
