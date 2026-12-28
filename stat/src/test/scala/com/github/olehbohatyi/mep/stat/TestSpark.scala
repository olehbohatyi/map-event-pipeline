package com.github.olehbohatyi.mep.stat

import zio.*

import org.apache.spark.sql.SparkSession

// One local Spark session for every spec in the test JVM. getOrCreate hands all of them the same session, so no
// spec may stop it while another still runs; it ends with the JVM.
object TestSpark:

  private lazy val session: SparkSession =
    SparkSession
      .builder()
      .master("local[2]")
      .appName("stat-test")
      // Spark connects to itself through this address. By default it takes the machine's network address, which may be
      // unreachable even from the machine itself (seen on a phone hotspot with a VPN on): the specs then time out.
      .config("spark.driver.host", "127.0.0.1")
      .config("spark.driver.bindAddress", "127.0.0.1")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

  val layer: TaskLayer[SparkSession] = ZLayer(ZIO.attemptBlocking(session))
