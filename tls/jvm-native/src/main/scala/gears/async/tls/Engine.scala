package gears.async.tls

import gears.async.Async
import gears.async.io.Interface
import gears.async.io.Io
import gears.async.streams.Buffers
import gears.async.streams.Scope
import gears.async.streams.Scope.{Opening, Resource}
import gears.async.streams.net.Connection

import java.io.IOException
import java.nio.ByteBuffer

import language.experimental.captureChecking
import caps.unsafe.untrackedCaptures

/** One connection's TLS, as a platform's library does it: bytes in, bytes out, and no I/O of its own. What the peer
  * sent is given to it (`feed`), what it has for the peer is taken from it (`output`), and a call that can't go on
  * without more from the peer says so, to be made again once more has been fed.
  *
  * Bytes go in and out in buffers, each between its position and its limit. Those it hands out are its own, made as the
  * platform makes buffers for its backend (see `Tls`), so that what is read from the connection underneath and what is
  * written to it are copied no more than the library itself copies them.
  *
  * Not for two threads at once: whoever drives it holds its monitor for each call (see `Secured`). It is given back
  * when the scope it is opened in ends, and nothing is asked of it after: what drives it is opened after it, and so is
  * released before it.
  */
private[tls] abstract class Engine(using Opening^) extends Resource:
  @untrackedCaptures private var released = false // under the monitor

  /** Fails with an `IOException` once it has been released: what it was made of is gone, or another's. */
  final def check(): Unit = if released then throw new IOException("The connection has been released")

  final def release()(using Ending^, Async^): Unit = cut()

  /** Releases it, once: as its scope ends, or before, if the buffers it is over end first. */
  final def cut(): Unit = synchronized:
    if !released then
      released = true
      free()

  /** Frees what the library holds for it. */
  protected def free(): Unit

  /** One step of the handshake: whether it is done. If not, it wants more of what the peer sent. Fails with a
    * `TlsException` if the peer is refused, having left what says so in `output`.
    */
  def handshake(): Boolean

  /** Takes in what the peer sent, all of it, in the order it arrived. */
  def feed(bytes: ByteBuffer^): Unit

  /** What it has for the peer, to be sent in the order it is taken, as much as its buffer holds: with nothing remaining
    * if it has nothing. The buffer is the caller's until `output` is next called, whatever else is asked of the engine
    * meanwhile.
    */
  def output(): ByteBuffer

  /** What the peer wrote, as much as is ready, or why there is none. The buffer is the caller's until `read` is next
    * called.
    */
  def read(): ByteBuffer | Engine.Signal

  /** Takes bytes to be sent, from `bytes`' position, which they advance: what encrypts them is then in `output`. It
    * takes what it has room for, which is nothing if it holds too much for the peer already: `output` makes room.
    */
  def write(bytes: ByteBuffer^): Unit

  /** Ends the output: the notice of it is then in `output`. */
  def end(): Unit

  /** The application protocol agreed on, once the handshake is done. */
  def protocol: Option[String]

  def version: String

  def cipher: String

  /** The peer's own certificate, encoded, if it gave one. */
  def peerCertificate: Option[Array[Byte]]

private[tls] object Engine:

  /** Why a read gave nothing. */
  enum Signal:
    /** Nothing is ready: more of what the peer sent is wanted. */
    case WantsInput

    /** The peer has ended its output. */
    case Ended

/** A context whose connections are each an engine's, driven by `Secured`, over buffers of the pool. */
private[tls] abstract class EngineContext(using Opening^) extends Context:

  /** A connection's engine, over `buffers` that are its own for as long as it is used: a client's to the server
    * `serverName`, a server's with none.
    */
  def engine(serverName: String | Null, buffers: Buffers.Set^)(using Opening^): Engine

  final def secure[X^ >: {this}](under: Connection^, serverName: String | Null, pool: Buffers^{X})(using
      io: Io[Interface],
      s: (Scope { type C = X })^,
      a: Async^
  ): SecureConnection^{s, under, pool, this} =
    Secured.opened[X, {this, pool}](under, pool)(engine(serverName, _)(using _))
