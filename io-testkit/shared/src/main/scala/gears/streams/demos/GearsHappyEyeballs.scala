package gears.streams.demos

import gears.async.Async
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.io.IpStreams
import gears.async.io.Resolving
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.net.Connection
import gears.async.streams.net.StreamClient
import gears.async.streams.net.tcp
import gears.io.testkit.SimpleIO

import java.io.IOException
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*

import language.experimental.captureChecking
import language.experimental.separationChecking

/** Happy Eyeballs (RFC 8305): a host has several addresses, of both families, and some may not answer, so they are
  * tried one after another without waiting for each to fail. An attempt is begun when the one before it has failed, or
  * has gone `delay` without connecting, whichever is first; the first to connect is the connection, and the others are
  * cancelled.
  *
  * The attempts are a stream of streams, each the address of one connection, held open, or nothing, begun at the pace
  * the rule gives, and the race among them is `raceJoin`: nothing here spawns, cancels or closes. It is
  * `StreamClient.connectFirst`, which is what a program calls (`tcp.connect(host, port)`), written out to say what each
  * attempt does and when.
  */
object GearsHappyEyeballs {

  /** RFC 8305 §5, the Connection Attempt Delay: how long an attempt has before the next is begun alongside it. */
  val AttemptDelay: FiniteDuration = StreamClient.AttemptDelay

  /** Each address as an attempt, a stream of its connection, or of nothing if it fails: begun when the attempt before
    * it has failed, or after `delay`. The pace is one timer with a deadline, set `delay` ahead as an attempt is begun
    * and brought to now by its failure: nothing is raced, and nothing cancelled.
    */
  private def attempts(client: StreamClient[IpSocketAddress]^, addresses: List[IpSocketAddress], delay: FiniteDuration)(
      say: String => Async^ ?=> Unit
  )(using io: Io[IpStreams]): Stream[Stream[IpSocketAddress]^{client, say}]^{client, say} =
    Stream.withEmitter { emit =>
      val pace = io.ops.deadlineTimer(System.nanoTime())
      val latest = AtomicInteger(-1) // the attempt the pace is waiting on
      for (address, index) <- addresses.zipWithIndex do
        say(s"attempting $address")
        // Before the attempt is begun, so that its failure, however soon, comes after.
        latest.set(index)
        pace.moveTo(System.nanoTime() + delay.toNanos)
        emit(
          Stream
            // The connection is open for as long as what is downstream has its address, and closed after. What is
            // done with the connection itself would be done here, in the stream made of it.
            .scoped { client.connect(address); Stream(address) }
            .handleErrorWith {
              case e: IOException =>
                Stream.evalSink {
                  say(s"$address failed: ${e.getMessage}")
                  if latest.get() == index then pace.moveTo(System.nanoTime()) // the next is begun at once
                }
              case e => throw e
            }
        )
        if index < addresses.length - 1 then io.perform(pace) // until `delay` has passed, or the attempt has failed
    }

  /** Connects to `port` at whichever address of `hosts` answers first, and says how it went. Fails with an
    * `IOException` if none does.
    */
  def run(hosts: Seq[String], port: Int, delay: FiniteDuration = AttemptDelay)(using
      io: Io[IpStreams & Resolving],
      async: Async^,
      support: StreamApp.IoSupport
  ): Unit = {
    val start = System.nanoTime()
    def say(what: String)(using Async^): Unit =
      support.console.printLine(f"[${(System.nanoTime() - start) / 1e6}%7.1f ms] $what")
    val addresses = tcp.candidates(hosts.toList.flatMap(SimpleIO.resolve)).map(IpSocketAddress(_, port))
    say(s"resolved ${hosts.mkString(", ")} to ${addresses.mkString(", ")}")
    var connected = false
    Scope {
      val client = tcp.client(connections = addresses.size.max(1))
      attempts(client, addresses, delay)(say)
        .raceJoin(addresses.size.max(1))
        .sink { address =>
          connected = true
          say(s"connected to $address: the other attempts are cancelled")
        }
        .foreachDrop
    }
    if !connected then throw new IOException(s"None of ${addresses.mkString(", ")} connected")
    say("closed")
  }
}
