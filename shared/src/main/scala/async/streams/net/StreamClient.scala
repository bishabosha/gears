package gears.async.streams.net

import gears.async.Async
import gears.async.io.Io
import gears.async.io.IpSocketAddress
import gears.async.io.Resolving
import gears.async.io.Slot
import gears.async.io.StreamSockets
import gears.async.streams.Buffers
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.made
import gears.async.uninterruptible

import java.io.IOException
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration.*

import language.experimental.captureChecking
import language.experimental.separationChecking

/** What an application makes its connections with (`tcp.client`, `unix.client`), to addresses of the kind it is a
  * client of: they share its buffers, as a server's connections share the server's.
  */
sealed trait StreamClient[-Address]:

  /** As `connect`, in any scope: for who has it that the scope ends no later than the client's. */
  private[net] def open(address: Address)(using s: Scope^, a: Async^): Connection^{s, this}

  /** As `connectFirst`, in any scope: as `open` is. */
  private[net] def openFirst(addresses: Seq[Address], attemptDelay: FiniteDuration, timeout: FiniteDuration)(using
      s: Scope^,
      a: Async^
  ): Connection^{s, this}

object StreamClient:

  /** RFC 8305 §5, the Connection Attempt Delay: how long an attempt has before the next is begun alongside it. */
  val AttemptDelay: FiniteDuration = 250.millis

  /** How long `connectFirst` has to connect in, all its attempts together, unless it is told otherwise: less than a
    * system waits for an address that never answers, which is a minute and more.
    */
  val ConnectTimeout: FiniteDuration = 30.seconds

  extension [Address, Y^](client: StreamClient[Address]^{Y})

    /** A connection to `address`. It is closed gracefully when the scope ends: its output is ended, and what the peer
      * still sends is read to its end, so that the peer reads all that was written.
      *
      * The scope is the client's or one within it, and is the one it is called in: the connection reads into the
      * client's buffers, so it is closed before the client is. Where captures are not checked, and it is not, the
      * client closes it as it ends, with a reset, and its own end fails with an `IllegalStateException`. A method that
      * is given both says so:
      * {{{
      * def dial[X^](client: StreamClient[IpSocketAddress]^{X})(using s: Scope.Of[X]^, a: Async^) =
      *   client.connect(address) // a Connection^{s, client}
      * }}}
      */
    def connect[X^ >: Y](address: Address)(using s: (Scope { type C = X })^, a: Async^): Connection^{s, client} =
      client.open(address)

    /** A connection to whichever of `addresses` answers first, as Happy Eyeballs has it (RFC 8305 §5): they are tried
      * in the order given, each begun when the one before it has failed, or has gone `attemptDelay` without connecting,
      * whichever is first, and when one connects the others are cancelled. Only the one that connects takes buffers, so
      * the attempts need no room of the client's.
      *
      * Fails with the last attempt's `IOException` if none connects, the others' suppressed in it. The whole has
      * `timeout` to connect in, from when the first attempt is begun: addresses that neither answer nor refuse are
      * given up on then, the attempts still under way are cancelled, and it fails with an `IOException` that says so,
      * the failures there were suppressed in it.
      */
    def connectFirst[X^ >: Y](
        addresses: Seq[Address],
        attemptDelay: FiniteDuration = AttemptDelay,
        timeout: FiniteDuration = ConnectTimeout
    )(using s: (Scope { type C = X })^, a: Async^): Connection^{s, client} =
      client.openFirst(addresses, attemptDelay, timeout)

    /** For a client of IP addresses, a connection to `port` at `host`, a name or an address: at whichever of its
      * addresses answers first (`connectFirst`), tried in the order `tcp.resolve` gives them. The name is resolved each
      * time, and its failure to resolve is the connection's.
      */
    def connect[X^ >: Y](
        host: String,
        port: Int,
        attemptDelay: FiniteDuration = AttemptDelay,
        timeout: FiniteDuration = ConnectTimeout
    )(using
        io: Io[Resolving],
        s: (Scope { type C = X })^,
        a: Async^,
        ip: IpSocketAddress <:< Address
    ): Connection^{s, client} =
      client.openFirst(tcp.resolve(host, port).map(ip), attemptDelay, timeout)

  /** A client whose connections are opened by the op `connect` makes of an address and the slot the socket is put in:
    * what differs between one kind of stream socket and another.
    */
  private[net] def open[Address](using
      io: Io[StreamSockets],
      support: StreamApp.IoSupport
  )(
      connections: Int,
      bufferSize: Int
  )(open: (Address, Slot[io.ops.Connection]) -> io.Op)(using s: Scope^, a: Async^): StreamClient[Address]^{s} =
    Scope.extend:
      // A connection holds one buffer for each direction.
      val pool = Buffers.open(bufferSize, sets = connections, perSet = 2)(support.buffers())
      def socket(address: Address)(using Async^): io.ops.Connection =
        made[io.ops.Connection](open(address, _))

      /** The socket of the first of `addresses` to connect: the attempts are a stream of streams, each one socket or
        * nothing, begun at the pace the rule gives, and raced.
        */
      def first(addresses: Seq[Address], delay: FiniteDuration, limit: FiniteDuration)(using
          Async^
      ): io.ops.Connection =
        if addresses.isEmpty then throw new IllegalArgumentException("No address to connect to")
        val won = AtomicReference[Option[io.ops.Connection]](None)
        val failures = ConcurrentLinkedQueue[IOException]()
        // The pace is one timer with a deadline, set `delay` ahead as an attempt is begun and brought to now by its
        // failure.
        val pace = io.ops.deadlineTimer(System.nanoTime())
        val latest = AtomicInteger(-1) // the attempt the pace is waiting on
        val attempts = Stream.withEmitter[Stream[io.ops.Connection]] { emit =>
          for (address, index) <- addresses.zipWithIndex do
            // Before the attempt is begun, so that its failure, however soon, comes after.
            latest.set(index)
            pace.moveTo(System.nanoTime() + delay.toNanos)
            emit(
              Stream
                .withEmitter[io.ops.Connection] { emit =>
                  val s = socket(address)
                  // One that connected and still lost is just closed: nothing was said on it. The one that wins is the
                  // caller's: it is not closed here.
                  try emit(s)
                  finally if !won.get().contains(s) then uninterruptible(io.perform(io.ops.close(s)))
                }
                .handleErrorWith {
                  case e: IOException =>
                    Stream.evalSink {
                      failures.add(e)
                      if latest.get() == index then pace.moveTo(System.nanoTime()) // the next is begun at once
                    }
                  case e => throw e
                }
            )
            if index < addresses.length - 1 then io.perform(pace) // until `delay` has passed, or the attempt failed
        }
        // The time the whole has: a timer beside the race, whose passing fails it, and which is stopped when the race
        // is over.
        val expiring = Stream.evalSink {
          io.perform(io.ops.timer(limit))
          val timedOut = new IOException(s"None of ${addresses.mkString(", ")} connected within $limit")
          failures.forEach(timedOut.addSuppressed(_))
          throw timedOut
        }
        val racing = attempts.raceJoin(addresses.length).sink(s => won.compareAndSet(None, Some(s)))
        try racing.concurrently(expiring).foreachDrop
        catch
          case e: Throwable =>
            // Cancelled or out of time, perhaps with the winner in hand and nobody yet to release it.
            for s <- won.get() do
              try uninterruptible(io.perform(io.ops.close(s)))
              catch case closing: Throwable => if closing ne e then e.addSuppressed(closing)
            throw e
        won.get().getOrElse {
          val all = java.util.ArrayList(failures)
          if all.isEmpty then throw new IOException(s"None of ${addresses.mkString(", ")} connected")
          val last = all.remove(all.size - 1)
          all.forEach(last.addSuppressed(_))
          throw last
        }

      new StreamClient[Address]:
        private val buffers: Buffers^{pool} = pool
        private[net] def open(address: Address)(using s: Scope^, a: Async^): Connection^{s, this} =
          Connection.opened(buffers)(socket(address))
        private[net] def openFirst(
            addresses: Seq[Address],
            attemptDelay: FiniteDuration,
            timeout: FiniteDuration
        )(using s: Scope^, a: Async^): Connection^{s, this} =
          Connection.opened(buffers)(first(addresses, attemptDelay, timeout))
