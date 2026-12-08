package gears.streams.demos

import gears.async.Async
import gears.async.io.Io
import gears.async.io.IpStreams
import gears.async.io.Resolving
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.Text
import gears.async.streams.net.tcp

import java.nio.charset.StandardCharsets

/** `GearsWhois` with the streams: the query is a stream into the connection, and the reply the connection's bytes as
  * lines of text, until the server closes. The host is connected to by its name: resolved, and its addresses raced
  * (`tcp.connect`).
  */
object GearsStreamWhois {
  def run(host: String, port: Int, query: String)(using
      io: Io[IpStreams & Resolving],
      async: Async,
      support: StreamApp.IoSupport
  ): Unit = {
    import support.console.printLine
    def report(message: String): Stream[Nothing] = Stream.evalSink(printLine(message))
    printLine(s"connecting to $host, port $port")
    Stream
      .resource(tcp.connect(host, port))
      .flatMap { server =>
        val asking = report(s"connected; sending query `$query`") ++
          Stream(Text.encode(s"$query\r\n", StandardCharsets.UTF_8)).through(server.writes)
        val answering = Stream.evalSink {
          var received = 0L
          val lines = server.reads
            .map { chunk => received += chunk.size; chunk }
            .through(Text.decoding(StandardCharsets.UTF_8))
            .through(Text.lines)
          for line <- lines do printLine(line)
          printLine(s"--- server closed the connection after $received bytes")
        }
        asking.merge(answering) // the reply is read as the query goes out
      }
      .foreachDrop
  }

  /** Resolves a host and prints every address: one lookup (`eval`), and its addresses as the elements. */
  def resolve(host: String)(using io: Io[Resolving], async: Async, support: StreamApp.IoSupport): Unit = {
    import support.console.printLine
    var count = 0
    Stream
      .eval(tcp.resolve(host)) // a failed lookup fails the stream
      .flatMap(addresses => Stream(addresses*))
      .evalSink { address =>
        count += 1
        printLine(s"${address.protocol} $address")
      }
      .foreachDrop
    printLine(s"resolved $host to $count addresses")
  }
}
