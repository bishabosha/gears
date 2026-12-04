package gears.async.tls

import gears.async.streams.Chunk
import gears.async.streams.Resource
import gears.async.streams.net.Connection

/** One connection's TLS, as a platform's library does it: bytes in, bytes out, and no I/O of its own. What the peer
  * sent is given to it (`feed`), what it has for the peer is taken from it (`output`), and a call that can't go on
  * without more from the peer says so, to be made again once more has been fed.
  *
  * Not for two threads at once: whoever drives it holds its monitor for each call (see `Secured`).
  */
private[tls] trait Engine:

  /** One step of the handshake: whether it is done. If not, it wants more of what the peer sent. Fails with a
    * `TlsException` if the peer is refused, having left what says so in `output`.
    */
  def handshake(): Boolean

  /** Takes in what the peer sent, in the order it arrived. */
  def feed(bytes: Chunk[Byte]): Unit

  /** What it has for the peer, all of it, to be sent in the order it is taken: empty if it has nothing. */
  def output(): Chunk[Byte]

  /** What the peer wrote, as much as is ready, or why there is none. */
  def read(): Chunk[Byte] | Engine.Signal

  /** Takes all of `bytes` to be sent: what encrypts them is then in `output`. */
  def write(bytes: Chunk[Byte]): Unit

  /** Ends the output: the notice of it is then in `output`. */
  def end(): Unit

  /** The application protocol agreed on, once the handshake is done. */
  def protocol: Option[String]

  def version: String

  def cipher: String

  /** Gives back what it holds. Nothing is asked of it after. */
  def free(): Unit

private[tls] object Engine:

  /** Why a read gave nothing. */
  enum Signal:
    /** Nothing is ready: more of what the peer sent is wanted. */
    case WantsInput

    /** The peer has ended its output. */
    case Ended

/** A context whose connections are each an engine's, driven by `Secured`. */
private[tls] trait EngineContext extends Context:

  /** A connection's engine: a client's to the server `serverName`, a server's with none. */
  def engine(serverName: String | Null): Engine

  final def secure(under: Connection, serverName: String | Null): Resource[SecureConnection] =
    Secured.resource(engine(serverName), under)
