package com.github.olehbohatyi.mep.pipe

import zio.*
import zio.stream.ZStream
import zio.test.*

object KeyedParallelSpec extends ZIOSpecDefault:

  // Offset and key
  private type Rec = (Int, String)

  private def records(keys: String*): ZStream[Any, Nothing, Rec] =
    ZStream.fromIterable(keys.zipWithIndex.map((k, i) => i -> k))

  def spec = suite("KeyedParallel.mapInOrder")(
    test("different keys run at once, up to n") {
      for
        running <- Ref.make(0)
        peak    <- Ref.make(0)
        full    <- Promise.make[Nothing, Unit]
        out     <- KeyedParallel
                     .mapInOrder(records((1 to 20).map(_.toString)*), 4)(_._2) { r =>
                       (running.updateAndGet(_ + 1).tap(c => peak.update(_ max c) *> full.succeed(()).when(c == 4)) *>
                         full.await *> ZIO.yieldNow).ensuring(running.update(_ - 1)).as(r._1)
                     }
                     .runCollect
        max     <- peak.get
      yield assertTrue(max == 4, out == Chunk.fromIterable(0 until 20))
    },
    test("nothing is emitted before every earlier record is done") {
      for
        slow    <- Promise.make[Nothing, Unit]
        left    <- Ref.make(3)
        others  <- Promise.make[Nothing, Unit]
        emitted <- Ref.make(Chunk.empty[Int])
        fiber   <- KeyedParallel
                     .mapInOrder(records("a", "b", "c", "d"), 4)(_._2)(r =>
                       (if r._1 == 0 then slow.await
                        else left.updateAndGet(_ - 1).flatMap(n => others.succeed(()).when(n == 0))).as(r._1)
                     )
                     .runForeach(o => emitted.update(_ :+ o))
                     .fork
        _       <- others.await
        _       <- ZIO.yieldNow.repeatN(1000)
        before  <- emitted.get
        _       <- slow.succeed(())
        _       <- fiber.join
        after   <- emitted.get
      yield assertTrue(before.isEmpty, after == Chunk(0, 1, 2, 3))
    },
    test("records with one key never overlap and keep their order") {
      check(Gen.listOfBounded(1, 60)(Gen.elements("a", "b", "c")), Gen.int(2, 8)) { (keys, n) =>
        for
          active  <- Ref.make(Set.empty[String])
          overlap <- Ref.make(false)
          ran     <- Ref.make(Chunk.empty[Rec])
          out     <- KeyedParallel
                       .mapInOrder(records(keys*), n)(_._2) { r =>
                         active.modify(s => (s(r._2), s + r._2)).flatMap(o => overlap.set(true).when(o)) *>
                           ran.update(_ :+ r) *> ZIO.yieldNow.repeatN((r._1 * 7) % 5) *>
                           active.update(_ - r._2).as(r._1)
                       }
                       .runCollect
          bad     <- overlap.get
          order   <- ran.get
        yield assertTrue(
          !bad,
          out == Chunk.fromIterable(keys.indices),
          order.groupBy(_._2).values.forall(rs => rs.map(_._1) == rs.map(_._1).sorted),
        )
      }
    },
    test("after a failure no later offset is emitted, and later records with that key do not run") {
      for
        ran     <- Ref.make(Set.empty[Int])
        emitted <- Ref.make(Chunk.empty[Int])
        later   <- Promise.make[Nothing, Unit]
        boom     = RuntimeException("boom")
        exit    <- KeyedParallel
                     .mapInOrder(records("a", "b", "c", "b"), 4)(_._2) { r =>
                       ran.update(_ + r._1) *> (r._1 match
                         case 1 => later.await *> ZIO.fail(boom)
                         case 2 => later.succeed(()).as(2)
                         case o => ZIO.succeed(o))
                     }
                     .runForeach(o => emitted.update(_ :+ o))
                     .exit
        started <- ran.get
        out     <- emitted.get
      yield assertTrue(exit == Exit.fail(boom), started(2), !started(3), out.forall(_ == 0))
    } @@ TestAspect.nonFlaky(200),
    test("a failure while an earlier record still runs commits nothing") {
      for
        emitted <- Ref.make(Chunk.empty[Int])
        exit    <- KeyedParallel
                     .mapInOrder(records("a", "b"), 2)(_._2)(r =>
                       if r._1 == 0 then ZIO.never else ZIO.fail(RuntimeException("boom"))
                     )
                     .runForeach(o => emitted.update(_ :+ o))
                     .exit
        out     <- emitted.get
      yield assertTrue(exit.isFailure, out.isEmpty)
    },
  ) @@ TestAspect.withLiveClock @@ TestAspect.timeout(60.seconds)
