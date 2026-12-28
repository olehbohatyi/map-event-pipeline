package com.github.olehbohatyi.mep.pipe

import zio.*
import zio.stream.ZStream

object KeyedParallel:

  /** Runs `f` on up to `n` elements at once, but never on two with the same key: those run one after the other, in the
    * stream's order. Results come out in the stream's order too, so a result is only seen once every earlier element is
    * done, which makes the latest offset seen safe to commit. When `f` fails, the stream fails, nothing after the
    * failed element is emitted, and later elements with its key do not run.
    */
  def mapInOrder[A, K, B](stream: ZStream[Any, Throwable, A], n: Int)(key: A => K)(f: A => Task[B])
      : ZStream[Any, Throwable, B] =
    if n <= 1 then stream.mapZIO(f)
    else
      ZStream.unwrap(
        // The last element of each key that has not finished
        Ref.make(Map.empty[K, Promise[Throwable, Unit]]).map { last =>
          stream
            // One element at a time, so each finds the one before it with its key
            .mapZIO { a =>
              val k = key(a)
              for
                done     <- Promise.make[Throwable, Unit]
                previous <- last.modify(m => (m.get(k), m.updated(k, done)))
              yield (previous.fold(ZIO.unit)(_.await) *> f(a)).onExit { exit =>
                // A failed key stays: a record read before the stream has stopped must not run past the failure
                val forget = last.update(m => if m.get(k).exists(_ eq done) then m - k else m).when(exit.isSuccess)
                forget *> done.done(exit.unitExit)
              }
            }
            // An element waiting for its key holds a permit, but the one it waits for took its own before it
            .mapZIOPar(n)(identity)
        }
      )
