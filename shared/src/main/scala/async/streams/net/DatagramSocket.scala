package gears.async.streams.net

import gears.async.Async
import gears.async.Semaphore
import gears.async.io.Handles
import gears.async.io.Io
import gears.async.io.Slot
import gears.async.streams.Buffers
import gears.async.streams.Bytes
import gears.async.streams.Held
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.Turns

import java.nio.ByteBuffer

import language.experimental.captureChecking

/** One packet, and the other end of it: who sent it, or who it is for. */
final case class Datagram[+Address](remote: Address, bytes: Bytes)

/** A datagram socket bound to an address (`udp.bind`, `unix.bindDatagram`), which receives from anyone and sends to
  * anyone: each packet comes with its sender, and goes to whom it names. A packet is whole or not at all, and nothing
  * says whether one sent has arrived.
  */
trait DatagramSocket[Address]:

  /** The address it is bound to: with the port it got, if it asked for any. */
  def address: Address

  /** The largest packet it sends and receives, in bytes. One sent that is larger is refused; one that arrives larger is
    * cut to this, silently, as the system cuts it.
    */
  def maxPacketSize: Int

  /** The next packet, and its sender, once one has arrived. One receiver at a time: another waits its turn. */
  def receive()(using Async^): Datagram[Address]

  /** Sends the packet to whom it names, returning once the system has it. Fails with an `IllegalArgumentException`,
    * sending nothing, if it is larger than `maxPacketSize`.
    */
  def send(datagram: Datagram[Address])(using Async^): Unit

  /** The packets as they arrive, each received when downstream is done with the one before: a stream that never ends,
    * since there is always another sender.
    */
  def receives: Stream[Datagram[Address]]^{this} = Stream.withEmitter(emit => while true do emit(receive()))

  /** A stream's packets sent, each to whom it names, one after another. */
  def sends(datagrams: Stream[Datagram[Address]]^): Stream[Nothing]^{datagrams, this} = datagrams.sink(send)

/** A datagram socket connected to one peer (`udp.connect`, `unix.connectDatagram`): it sends to that peer and hears
  * only it, so its packets are just their bytes.
  */
trait ConnectedDatagramSocket[Address]:

  /** The address it is bound to: the port connecting gave it, if it asked for none. */
  def address: Address

  /** The peer it is connected to. */
  def peer: Address

  /** As `DatagramSocket.maxPacketSize`. */
  def maxPacketSize: Int

  /** The next packet from the peer, once one has arrived. One receiver at a time: another waits its turn. */
  def receive()(using Async^): Bytes

  /** Sends `bytes` to the peer as one packet, returning once the system has it. Fails with an
    * `IllegalArgumentException`, sending nothing, if they are more than `maxPacketSize`, or none: a connected socket
    * sends no empty packet.
    */
  def send(bytes: Bytes)(using Async^): Unit

  /** The peer's packets as they arrive: a stream that never ends. One that should not wait for ever is given a time
    * (`timeout`), or a number to take.
    */
  def receives: Stream[Bytes]^{this} = Stream.withEmitter(emit => while true do emit(receive()))

  /** A stream's chunks sent to the peer, each one packet. */
  def sends(chunks: Stream[Bytes]^): Stream[Nothing]^{chunks, this} = chunks.sink(send)

/** What an application makes its connected datagram sockets with (`udp.client`, `unix.datagramClient`), to addresses of
  * the kind it is a client of: they share its buffers, as a `StreamClient`'s connections share theirs.
  */
sealed trait DatagramClient[Address]:

  /** The buffers its sockets receive into and send from, each the size of the largest packet. */
  def buffers: Buffers^{this}

  /** How many sockets it has buffers for, and so how many can be open at once: one made beyond that waits for another
    * to be released.
    */
  final def sockets: Int = buffers.count / 2 // one to receive into, and one to send from

  /** A socket connected to `remote`, bound to `local` if given, else as the system chooses. It is closed when the scope
    * ends, and its buffers are another's to use.
    */
  def connect(remote: Address, local: Address | Null = null)(using
      s: Scope^,
      a: Async^
  ): ConnectedDatagramSocket[Address]^{s, this}

private[net] object DatagramSocket:

  /** The most a UDP packet carries, header and all. */
  inline val MaxPacketSize = 65535

  /** A pool for `sockets` sockets at once, made as the platform makes buffers and freed with the scope: for each socket
    * a buffer to receive into, and `senders` to send from, each a packet's size.
    */
  def pool(sockets: Int, maxPacketSize: Int, senders: Int = 1)(using
      support: StreamApp.IoSupport
  )(using s: Scope^, a: Async^): Buffers^{s} =
    require(sockets > 0, s"A pool has room for a socket: $sockets")
    require(senders > 0, s"A socket has room for a sender: $senders")
    Buffers.within(maxPacketSize, sockets * (1 + senders))(support.buffers())

  /** How a client's sockets are made, of its buffers: what differs between one kind of datagram socket and another. */
  trait Connecting[Address]:
    def apply(buffers: Buffers^, remote: Address, local: Address | Null)(using
        s: Scope^,
        a: Async^
    ): ConnectedDatagramSocket[Address]^{s, buffers}

  /** A client whose sockets are made by `connecting`: what differs between one kind of datagram socket and another. */
  def client[Address](sockets: Int, maxPacketSize: Int)(using
      support: StreamApp.IoSupport
  )(
      connecting: Connecting[Address]
  )(using s: Scope^, a: Async^): DatagramClient[Address]^{s} = Scope.extend:
    val shared = pool(sockets, maxPacketSize)
    // A socket holds one buffer, to receive into, and borrows another for each packet it sends. So how many are open is
    // counted: with a buffer for each of the pool's, none would be left that any of them could send from.
    val open = Semaphore(sockets)
    new DatagramClient[Address]:
      val buffers: Buffers^{shared} = shared
      def connect(remote: Address, local: Address | Null)(using
          s: Scope^,
          a: Async^
      ): ConnectedDatagramSocket[Address]^{s, this} =
        Scope.extend:
          Scope.bracket(open.acquire())(_.release()): Unit
          connecting(this.buffers, remote, local)

  /** What both kinds of socket are made of: the socket, opened by `open` and closed by `close`, and one of a pool's
    * buffers, which packets are received into, held for as long as it is open. A packet is sent from another of the
    * pool's, borrowed for that send alone: sends from several futures then take their turns in the backend, which
    * queues a datagram socket's callers, and need none of the socket's own before that.
    */
  private final class Parts[H](val socket: H^, held: Held^, buffers: Buffers^):
    private val turns = Turns() // to receive
    val incoming: ByteBuffer = held.buffers(0)

    /** Does `receive`, which leaves a packet in `incoming`, and gives what `made` makes of it: one receiver at a time.
      */
    inline def receiving[A](inline receive: Unit)(inline made: A)(using Async^): A =
      turns.taking:
        held.use:
          receive
          made

    /** Sends `bytes` as `send` sends a buffer: one of the pool's, holding them, for as long as that takes. */
    inline def sending(bytes: Bytes)(inline send: ByteBuffer^ => Unit)(using Async^): Unit =
      if bytes.size > buffers.bufferSize then
        throw new IllegalArgumentException(s"A packet of ${bytes.size} bytes is more than ${buffers.bufferSize}")
      buffers.lend { outgoing =>
        bytes.copyToBuffer(outgoing)
        outgoing.flip()
        send(outgoing)
      }

    /** What a receive left in `incoming`, copied: the buffer is for the next packet. */
    def received(): Bytes = if incoming.hasRemaining() then Bytes.fromBuffer(incoming) else Bytes.empty

  private def parts[H <: AnyRef](using
      io: Io[Handles]
  )(buffers: Buffers^)(
      open: Slot[H] -> io.Op,
      close: H^ -> io.Op
  )(using s: Scope^, a: Async^): Parts[H]^{s, buffers} =
    // The socket first, so that it is closed after the buffer is given back, whatever becomes of the rest.
    val socket: H^{s} = Scope.bracket {
      val slot = Slot[H]()
      io.perform(open(slot))
      slot.clear()
    }(h => io.perform(close(h)))
    Parts(socket, buffers.hold(), buffers)

  /** A bound socket, of the ops that differ between one kind of datagram socket and another. */
  def bound[Address <: AnyRef, H <: AnyRef](using
      io: Io[Handles]
  )(buffers: Buffers^)(
      open: Slot[H] -> io.Op,
      close: H^ -> io.Op,
      local: H^ -> Address,
      receiveOp: (H^, ByteBuffer^, Slot[Address]) -> io.Op,
      sendOp: (H^, ByteBuffer^, Address) -> io.Op
  )(using s: Scope^, a: Async^): DatagramSocket[Address]^{s, buffers} = Scope.extend:
    val its = parts(buffers)(open, close)
    val sender = Slot[Address]() // each packet's, written alongside the packet
    val receiveNext = receiveOp(its.socket, its.incoming, sender)
    new DatagramSocket[Address]:
      val address: Address = local(its.socket)
      def maxPacketSize: Int = buffers.bufferSize
      def receive()(using Async^): Datagram[Address] =
        its.receiving(io.perform(receiveNext))(Datagram(sender.clear(), its.received()))
      def send(datagram: Datagram[Address])(using Async^): Unit =
        its.sending(datagram.bytes)(buf => io.perform(sendOp(its.socket, buf, datagram.remote))) // an op each

  /** A connected socket, of the ops that differ between one kind of datagram socket and another. */
  def connected[Address, H <: AnyRef](using
      io: Io[Handles]
  )(buffers: Buffers^)(
      open: Slot[H] -> io.Op,
      close: H^ -> io.Op,
      local: H^ -> Address,
      remote: H^ -> Address,
      receiveOp: (H^, ByteBuffer^) -> io.Op,
      sendOp: (H^, ByteBuffer^) -> io.Op
  )(using s: Scope^, a: Async^): ConnectedDatagramSocket[Address]^{s, buffers} = Scope.extend:
    val its = parts(buffers)(open, close)
    val receiveNext = receiveOp(its.socket, its.incoming)
    new ConnectedDatagramSocket[Address]:
      val address: Address = local(its.socket)
      val peer: Address = remote(its.socket)
      def maxPacketSize: Int = buffers.bufferSize
      def receive()(using Async^): Bytes =
        its.receiving(io.perform(receiveNext))(its.received())
      def send(bytes: Bytes)(using Async^): Unit =
        its.sending(bytes)(buf => io.perform(sendOp(its.socket, buf))) // an op for each packet
