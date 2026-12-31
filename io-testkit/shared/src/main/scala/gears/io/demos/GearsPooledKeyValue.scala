package gears.io.demos

import gears.async.Async
import gears.async.io.Io
import gears.async.io.IpSocketAddress
import gears.async.io.IpStreams
import gears.async.io.testkit.BufferArena
import gears.async.streams.Pool
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.io.testkit.SimpleIO

import java.io.IOException
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*

import language.experimental.captureChecking
import language.experimental.separationChecking
import DemoIO.{FrameReader, StreamProtocol}

/** Another client of `GearsKeyValue`'s service, which sends each command by itself and waits for its reply, several at
  * once, where `GearsKeyValue.run` sends all of them down one connection. Each command has a connection to itself for
  * as long as that takes, leased from a `Pool`: so there are no more connections than commands under way, however many
  * commands there are.
  */
object GearsPooledKeyValue {

  /** Increments a counter `count` times, up to `parallel` at once, and reads it back: it is `count`, each command
    * having been done once.
    */
  def run(address: IpSocketAddress, count: Int, parallel: Int)(using io: Io[IpStreams], async: Async^): Unit = Scope {
    require(count > 0, "count must be positive")
    val opened = AtomicInteger(0)

    // What is pooled is a command's exchange over a connection of its own, with the buffer that goes with it. The
    // socket is closed, and the buffer freed, when the pool lets go of it.
    val pool = Pool[IpSocketAddress, String => Async ?=> String](idle = 30.seconds, kept = parallel) { address =>
      val buf = BufferArena.open().allocate(8192)
      val socket = Scope.bracket(SimpleIO.connect(address))(socket => io.perform(io.ops.close(socket)))
      val read = io.ops.read(socket, buf)
      val write = io.ops.write(socket, buf)
      opened.incrementAndGet()
      command =>
        StreamProtocol.frame(command, buf)
        while buf.hasRemaining() do io.perform(write)
        val reader = new FrameReader(buf)
        var reply: String | Null = null
        while reply == null do
          val before = buf.position()
          io.perform(read)
          if buf.position() == before then throw new IOException("The server closed the connection before it replied")
          reply = reader.advance()
        reply.nn
    }

    /** Sends one command, and waits for its reply. A connection that fails on the way is not kept. */
    def ask(command: String)(using Async^): String = Scope {
      val lease = pool.lease(address)
      val reply = lease.value(command)
      lease.keep()
      reply
    }

    ask("SET counter 0")
    Stream((1 to count)*).parEvalSink(parallel)(_ => ask("INCR counter"): Unit).foreachDrop
    println(s"Sent $count commands, connections opened: ${opened.get}; the counter is `${ask("GET counter")}`")
  }
}
