package gears.io.demos

import gears.async.Async
import gears.async.io.Io
import gears.async.io.IpSocketAddress
import gears.async.io.IpStreams
import gears.async.io.Resolving
import gears.async.streams.Bytes
import gears.async.streams.Scope
import gears.async.streams.Text
import gears.io.testkit.SimpleIO

import java.nio.charset.StandardCharsets

import language.experimental.captureChecking
import language.experimental.separationChecking

/** Resolve, connect to port 43, send one query line, print the reply. The reply is read as lines of text, whichever way
  * the network cuts it: a character or a line that comes in two reads is put together.
  */
object GearsWhois {
  def run(host: String, port: Int, query: String)(using io: Io[IpStreams & Resolving], async: Async^): Unit = Scope {
    val resolvedAll = SimpleIO.resolve(host) // a failed lookup throws
    val address = IpSocketAddress(resolvedAll.head, port)
    println(s"resolved $host to $address (${resolvedAll.length} addresses)")
    val server = SocketBytes.connect(address)
    println(s"connected; sending query `$query`")
    server.write(Bytes.encode(s"$query\r\n", StandardCharsets.UTF_8))
    var received = 0
    for line <- server.reads.through(Text.decoding(StandardCharsets.UTF_8)).through(Text.lines) do
      println(line)
      received += 1
    println(s"--- server closed the connection after $received lines")
  }

  /** Resolves a host and prints every address. */
  def resolve(host: String)(using io: Io[Resolving], async: Async): Unit = {
    val resolvedAll = SimpleIO.resolve(host) // a failed lookup throws
    resolvedAll.foreach { a =>
      println(s"${a.protocol} $a")
    }
    println(s"resolved $host to ${resolvedAll.length} addresses")
  }
}
