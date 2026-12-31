package gears.io.demos

import gears.async.Async
import gears.async.io.Io
import gears.async.io.IpSocketAddress
import gears.async.io.IpStreams
import gears.async.streams.ByteReader
import gears.async.streams.Bytes
import gears.async.streams.Pool
import gears.async.streams.Scope
import gears.async.streams.Stream

import java.io.IOException
import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*

import language.experimental.captureChecking
import language.experimental.separationChecking
import DemoIO.StreamProtocol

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

    val pool = Pool[IpSocketAddress, SocketBytes](idle = 30.seconds, kept = parallel) { address =>
      opened.incrementAndGet()
      SocketBytes.connect(address)
    }

    /** Sends one command, and waits for its reply: each is its length and then its text. A connection that fails on the
      * way is not kept.
      */
    def ask(command: String)(using Async^): String = Scope {
      val lease = pool.lease(address)
      val text = Bytes.encode(command, StandardCharsets.UTF_8)
      lease.value.write(Bytes.fromInt(text.size) ++ text)
      val replies = ByteReader(lease.value)
      def next(count: Int): Bytes =
        if !replies.need(count) then throw new IOException("The server closed the connection before it replied")
        replies.take(count)
      val reply = next(next(StreamProtocol.HeaderLength).intAt(0)).decode(StandardCharsets.UTF_8)
      lease.keep()
      reply
    }

    ask("SET counter 0")
    Stream((1 to count)*).parEvalSink(parallel)(_ => ask("INCR counter"): Unit).foreachDrop
    println(s"Sent $count commands, connections opened: ${opened.get}; the counter is `${ask("GET counter")}`")
  }
}
