package gears.async.streams.net

import gears.async.streams.Stream

import gears.async.Async
import gears.async.io.Io
import gears.async.io.StreamSockets
import gears.async.streams.Resource
import gears.async.io.Slot
import gears.async.io.BufferPool

sealed trait StreamServer:
  def pool: BufferPool
  def accepts: Stream[Connection]


object StreamServer:
  def resource(using io: Io[StreamSockets])(pool: BufferPool)(listener: Resource[io.ops.Listener]): Resource[StreamServer] =
    listener.loan(l =>
      val pool0 = pool
      new StreamServer:
        val pool: BufferPool = pool0
        def accepts: Stream[Connection] =
          Stream.withEmitter[Resource[Connection]] { ch =>
            val accepted = gears.async.io.Slot[Array[io.ops.Connection]]()
            val accept = io.ops.acceptAll(l, accepted, max = 64)

            while true do // cancel will just exit the loop
              io.perform(accept) // TODO: handle IOException?
              val conns = accepted.clear()
              for conn <- conns do
                ch.send:
                  Connection.resource(this, Resource.of(conn)(c => io.perform(io.ops.close(c))))
          }.flatMap(Stream.resource)
    )
