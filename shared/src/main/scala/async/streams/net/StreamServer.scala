package gears.async.streams.net

import gears.async.streams.Stream

import gears.async.Async
import gears.async.io.Io
import gears.async.io.StreamSockets
import gears.async.streams.Resource
import gears.async.io.Slot
import gears.async.io.BufferPool
import java.nio.ByteBuffer
import java.io.IOException
import scala.concurrent.TimeoutException

sealed trait StreamServer:
  def pool: BufferPool
  /** The connections as they are accepted. A connection is closed when what is downstream is done with it: a stage
    * that works on it in a future of its own (`parEvalMap`, `parJoin`) keeps it open until that work ends.
    */
  def accepts: Stream[Connection]


object StreamServer:
  def resource(using io: Io[StreamSockets])(pool: BufferPool)(listener: Resource[io.ops.Listener]): Resource[StreamServer] =
    listener.map: l =>
      val pool0 = pool
      new StreamServer:
        val pool: BufferPool = pool0
        def accepts: Stream[Connection] =
          Stream.withEmitter[Resource[Connection]] { emit =>
            val accepted = gears.async.io.Slot[Array[io.ops.Connection]]()
            val accept = io.ops.acceptAll(l, accepted, max = 64)
            while true do // cancel will just exit the loop
              println("Waiting for connections...")
              io.perform(accept) // TODO: handle IOException?
              val conns = accepted.clear()
              println(s"accepted ${conns.length} connections...")
              for conn <- conns do
                val sock = Resource.of(conn)(closeGracefully(_, ByteBuffer.allocateDirect(8192)))
                emit(Connection.resource(this, sock))
          }.flatMap(Stream.resource)


  /** How long a graceful close waits for the peer's end, by default. */
  private val Linger: scala.concurrent.duration.FiniteDuration = scala.concurrent.duration.FiniteDuration(2, "s")

  private def shutdownOutput(using io: Io[StreamSockets])(handle: io.ops.Connection)(using Async): Unit =
    io.perform(io.ops.shutdownOutput(handle))

  private def closeGracefully(using
      io: Io[StreamSockets]
  )(handle: io.ops.Connection, scratch: ByteBuffer, timeout: scala.concurrent.duration.FiniteDuration = Linger)(using
      Async
  ): Unit =
    try {
      // The connection's own `endOfOutput` may have done this already, which some backends report as a failure: the
      // peer's end is waited for all the same.
      try shutdownOutput(handle)
      catch case _: IOException => ()
      val read = io.ops.read(handle, scratch)
      val deadline = System.nanoTime() + timeout.toNanos
      var open = true
      while open do {
        val left = deadline - System.nanoTime()
        if left <= 0 then open = false
        else {
          scratch.clear()
          io.perform(read, scala.concurrent.duration.FiniteDuration(left, java.util.concurrent.TimeUnit.NANOSECONDS))
          open = scratch.position() > 0 // a read that adds nothing is the peer's end
        }
      }
    } catch {
      case _: IOException | _: TimeoutException => () // reset, or never ended: closed on all the same
    } finally io.perform(io.ops.close(handle))
