package gears.streams.demos

import gears.async.Async
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpDatagrams
import gears.async.io.IpSocketAddress
import gears.async.streams.Alarm
import gears.async.streams.Binary
import gears.async.streams.Chunk
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.net.ConnectedDatagramSocket
import gears.async.streams.net.Datagram
import gears.async.streams.net.DatagramClient
import gears.async.streams.net.DatagramSocket
import gears.async.streams.net.udp

import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.duration.*

import language.experimental.captureChecking

/** `GearsQuicTimers` with the streams: QUIC's acknowledgement-delay and idle timers, each connection keeping one
  * deadline, the earliest of its timers, moved after every packet.
  *
  * The endpoint is one socket, whose packets are grouped by the connection ID in them (`groupBy`): a connection is a
  * group, run beside the others (`parJoin`). What happens to a connection is one stream of events, its packets merged
  * with the passing of its deadline (`Alarm.expiries`), taken one at a time by its state machine, which ends the stream
  * when the connection has been idle. Nothing is spawned, cancelled or locked here, and no inbox is kept: an expiry is
  * not asked for again until the state machine has taken the last and moved the deadline.
  *
  * A client is the same shape: its events are the acknowledgements it hears, the times to send, and the time it has
  * heard nothing for too long.
  */
object GearsStreamQuicTimers {
  val AckEvery = 4
  val Window = 16
  val MaxAckDelay: FiniteDuration = 25.millis
  val IdleTimeout: FiniteDuration = 200.millis

  /** How long a client hears no acknowledgement before it gives up. */
  private val Silence = 1.second

  /** A packet: the connection ID (8 bytes), then a number (4 bytes): the packet's own, from a client, and the largest
    * acknowledged, from the server.
    */
  private inline val PacketSize = 12

  private def encode(id: Long, number: Int): Chunk[Byte] =
    Binary.encodeInt((id >>> 32).toInt) ++ Binary.encodeInt(id.toInt) ++ Binary.encodeInt(number)

  private def id(packet: Chunk[Byte]): Long =
    (Binary.decodeInt(packet, 0).toLong << 32) | (Binary.decodeInt(packet, 4) & 0xffffffffL)

  private def number(packet: Chunk[Byte]): Int = Binary.decodeInt(packet, 8)

  /** What the server's connections did, all told. */
  final class Counts {
    val packets = AtomicLong()
    val acksAtOnce = AtomicLong()
    val acksOnTimer = AtomicLong()
    val moves = AtomicLong()
    val fires = AtomicLong()
    val closedIdle = AtomicInteger()
  }

  // Server

  /** What happens to a connection. */
  private enum Event {
    case Packet(number: Int, from: IpSocketAddress)
    case Expired
  }

  /** A connection's state machine for the two timers: what it knows, and what it does about each event. */
  private final class Connection(socket: DatagramSocket[IpSocketAddress]^, id: Long, counts: Counts)(using
      io: Io[IpDatagrams]
  ) {
    private val Never = Long.MaxValue
    private var idleAt = System.nanoTime() + IdleTimeout.toNanos
    private var ackAt = Never
    private var unacknowledged = 0
    private var largest = -1
    private var peer: IpSocketAddress | Null = null

    /** The one deadline: the earlier of the two timers. */
    val alarm: Alarm = Alarm(idleAt)

    private def acknowledge(onTimer: Boolean)(using Async^): Unit = {
      socket.send(Datagram(peer.nn, encode(id, largest)))
      (if onTimer then counts.acksOnTimer else counts.acksAtOnce).incrementAndGet()
      unacknowledged = 0
      ackAt = Never
    }

    private def rearm(): Unit = {
      alarm.moveTo(math.min(ackAt, idleAt))
      counts.moves.incrementAndGet()
    }

    /** Takes an event, and says whether the connection is still open. */
    def handle(event: Event)(using Async^): Boolean = {
      val now = System.nanoTime()
      event match {
        case Event.Packet(number, from) =>
          counts.packets.incrementAndGet()
          peer = from
          largest = math.max(largest, number)
          unacknowledged += 1
          idleAt = now + IdleTimeout.toNanos
          if unacknowledged >= AckEvery then acknowledge(onTimer = false)
          else if ackAt == Never then ackAt = now + MaxAckDelay.toNanos
          rearm()
          true
        case Event.Expired =>
          counts.fires.incrementAndGet()
          if now >= ackAt then acknowledge(onTimer = true)
          if now >= idleAt then {
            counts.closedIdle.incrementAndGet()
            false
          } else {
            rearm()
            true
          }
      }
    }
  }

  /** The endpoint: each connection's packets to its state machine, the connections side by side, `limit` of them at
    * once. Its elements are the connections that have closed, each as it does.
    */
  private def serve(socket: DatagramSocket[IpSocketAddress]^, limit: Int, counts: Counts)(using
      io: Io[IpDatagrams]
  ): Stream[Long]^{socket} =
    socket.receives
      // No more connections than can be run: a packet for one beyond that is dropped, as an endpoint refuses it.
      .groupBy(packet => id(packet.bytes), buffer = 2 * Window, maxGroups = limit)
      .map { (id, packets) =>
        // A group is run once, so what is made for it here is that run's own.
        val connection = new Connection(socket, id, counts)
        val arriving = packets.map(packet => Event.Packet(number(packet.bytes), packet.remote))
        val expiring = connection.alarm.expiries.map(_ => Event.Expired)
        Stream
          .merge(arriving, expiring)
          .evalMap(connection.handle)
          .takeWhile(open => open)
          .sink(_ => ()) ++ Stream.of(id) // idle: closed
      }
      .parJoin(limit)

  // Client

  /** What happens to a client. */
  private enum Turn {
    case Acknowledged(largest: Int)
    case Send
    case Silent
  }

  /** A client's state machine: it sends `packets` packets, `interval` apart and at most `Window` unacknowledged, as
    * QUIC's congestion window clocks sending by acknowledgements, until it has heard every one acknowledged.
    */
  private final class Client(
      socket: ConnectedDatagramSocket[IpSocketAddress]^,
      id: Long,
      packets: Int,
      interval: FiniteDuration
  )(using io: Io[IpDatagrams]) {
    private var next = 0
    private var acknowledged = -1
    private var waiting = false // the window is full: the next packet goes when an acknowledgement opens it

    /** When the next packet is to go: now, to begin with. */
    val pace: Alarm = Alarm(System.nanoTime())

    /** When it will have heard nothing for too long: moved later by every acknowledgement. */
    val silence: Alarm = Alarm(System.nanoTime() + Silence.toNanos)

    /** Takes its turn, and says whether there is more to hear. */
    def handle(turn: Turn)(using Async^): Boolean = turn match {
      case Turn.Acknowledged(largest) =>
        acknowledged = math.max(acknowledged, largest)
        silence.moveTo(System.nanoTime() + Silence.toNanos)
        if waiting && next - acknowledged <= Window then { // the window has opened: send now
          waiting = false
          pace.moveTo(System.nanoTime())
        }
        acknowledged < packets - 1
      case Turn.Send =>
        if next < packets && next - acknowledged <= Window then {
          socket.send(encode(id, next))
          next += 1
          pace.moveTo(System.nanoTime() + interval.toNanos)
        } else {
          // All sent, or the window is full: nothing to pace until an acknowledgement says otherwise.
          waiting = next < packets
          pace.moveTo(System.nanoTime() + 1.hour.toNanos)
        }
        true
      case Turn.Silent =>
        throw new IllegalStateException(s"quic-timers: connection $id: no acknowledgement for $Silence")
    }
  }

  private def client(
      clients: DatagramClient[IpSocketAddress]^,
      remote: IpSocketAddress,
      id: Long,
      packets: Int
  )(
      interval: FiniteDuration
  )(using io: Io[IpDatagrams]): Stream[Nothing]^{clients} =
    Stream.scoped {
      val socket = clients.connect(remote)
      val client = new Client(socket, id, packets, interval) // made for this socket: the run's own
      val hearing = socket.receives.map { ack =>
        check(GearsStreamQuicTimers.id(ack) == id, "an acknowledgement for another connection")
        Turn.Acknowledged(number(ack))
      }
      val sending = client.pace.expiries.map(_ => Turn.Send)
      val silent = client.silence.expiries.map(_ => Turn.Silent)
      Stream
        .merge(hearing, sending, silent)
        .evalMap(client.handle)
        .takeWhile(more => more)
        .sink(_ => ())
    }

  private def check(ok: Boolean, what: => String): Unit =
    if !ok then throw new IllegalStateException(s"quic-timers: $what")

  /** Runs the endpoint and `connections` clients of it on the loopback, until every client has heard all its packets
    * acknowledged and the server has closed every connection idle, and says how it went.
    */
  def run(connections: Int, packets: Int, interval: FiniteDuration)(using
      io: Io[IpDatagrams],
      async: Async^,
      support: StreamApp.IoSupport
  ): Unit = {
    require(connections > 0 && packets > 0, "connections and packets are positive")
    import support.console.printLine
    val counts = new Counts
    val start = System.nanoTime()
    val sent = AtomicLong(start)
    // A buffer to send from for each connection: their acknowledgements wait for the socket, not for a buffer.
    Scope {
      val socket = udp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0), maxPacketSize = 64, senders = connections)
      Scope {
        val clients = udp.client(sockets = connections, maxPacketSize = 64)
        val all = (1 to connections).map(c => client(clients, socket.address, c.toLong, packets)(interval))
        val exchanging = Stream(all*).parJoin(connections) ++ Stream.evalSink(sent.set(System.nanoTime()))
        // The run is the server's, until it has closed as many connections as there are; the clients beside it.
        serve(socket, connections, counts).take(connections).concurrently(exchanging).foreachDrop
      }
    }
    val end = System.nanoTime()
    printLine(
      f"quic-timers: $connections connections of $packets packets, ${interval.toMicros} µs apart: every packet " +
        f"acknowledged, every connection closed idle ${(end - sent.get()) / 1e6}%.0f ms after the last sent, in " +
        f"${(end - start) / 1e9}%.3f s"
    )
    printLine(
      s"quic-timers: server: ${counts.packets.get()} packets, " +
        s"${counts.acksAtOnce.get() + counts.acksOnTimer.get()} acknowledgements (${counts.acksOnTimer.get()} on the " +
        s"delay timer), ${counts.moves.get()} deadline moves, ${counts.fires.get()} timer fires, " +
        s"${counts.closedIdle.get()} connections closed idle"
    )
    check(counts.packets.get() == connections.toLong * packets, s"the server heard ${counts.packets.get()} packets")
    check(counts.closedIdle.get() == connections, s"${counts.closedIdle.get()} connections closed idle")
  }
}
