package com.github.olehbohatyi.mep.load

/** Runs LoadSimulation and writes Gatling's HTML report under LOAD_RESULTS (default target/gatling). Gatling exits with
  * a non-zero code when an assertion fails, so CI fails with it.
  *
  * LOAD_PROFILE=baseline sbt -batch --server load/run
  */
object LoadTest:

  /** When the last run started, for StoredLatencyCheck: Gatling ends the JVM when it is done, so nothing runs after it.
    */
  def runStartFile(env: Map[String, String]): java.nio.file.Path =
    java.nio.file.Path.of(env.getOrElse("LOAD_RESULTS", "target/gatling"), "run-start")

  def main(args: Array[String]): Unit =
    val results = sys.env.getOrElse("LOAD_RESULTS", "target/gatling")
    val start   = runStartFile(sys.env)
    java.nio.file.Files.createDirectories(start.getParent)
    java.nio.file.Files.writeString(start, java.time.Instant.now.toString)
    io.gatling.app.Gatling.main(Array("-s", classOf[LoadSimulation].getName, "-rf", results))
