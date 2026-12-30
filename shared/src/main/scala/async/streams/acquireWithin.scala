package gears.async.streams

import gears.async.Async
import gears.async.Future
import gears.async.Semaphore
import gears.async.io.Interface
import gears.async.io.Io

import scala.concurrent.duration.FiniteDuration
import scala.language.experimental.captureChecking
import scala.language.experimental.separationChecking

extension (semaphore: Semaphore)
  /** As `acquire`, if there is a grant within `limit`: else `null`. */
  private[async] def acquireWithin(limit: FiniteDuration)(using
      io: Io[Interface]
  )(using
      Async^
  ): Semaphore.Guard | Null =
    semaphore.poll() match
      case Some(permit) => permit
      case None         =>
        Async.group:
          val late = Future(io.perform(io.ops.timer(limit)))
          try
            Async.either(semaphore, late).awaitResult match
              case Left(permit) => permit
              case Right(_)     => null
          finally late.cancel()
