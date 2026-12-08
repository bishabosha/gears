package gears.async.tls

import gears.async.Async
import gears.async.streams.Buffers
import gears.async.streams.Resource
import gears.async.streams.StreamApp
import gears.async.streams.net.Connection

import java.io.IOException
import java.nio.charset.StandardCharsets

/** What TLS itself refused or could not do: a certificate that is not trusted or not the server's, a peer that speaks
  * something else, a stream cut short. Its message is the TLS library's own account.
  */
final class TlsException(message: String) extends IOException(message)

/** A connection secured with TLS: what is written to it reaches the peer encrypted, over the connection it was made of,
  * and what is read from it is what the peer wrote to its own. It ends as a connection does: the peer's end of output
  * is the end of `reads`, and `endOfOutput` ends its own, both as TLS ends them, which tells an end from a stream that
  * was cut. A stream that is cut short fails the read that meets it, with a `TlsException`.
  *
  * With TLS 1.3 each direction ends on its own: after the peer's end of output this end can go on writing. Before it,
  * with TLS 1.2, an end is of both: the read that meets the peer's end ends this connection's output too, and a write
  * after it fails with an `IOException`.
  *
  * A connection is negotiated once. A peer that asks to negotiate it again, as TLS 1.2 allows and TLS 1.3 does not, is
  * refused. The peer is told no, which the usual libraries end the connection for, and on the JVM, whose library can't
  * say no and go on, the connection fails with a `TlsException`.
  */
trait SecureConnection extends Connection:

  /** The application protocol the two ends agreed on (ALPN), if both named any. */
  def protocol: Option[String]

  /** The version of TLS it speaks, as the library names it: `TLSv1.3`. */
  def version: String

  /** The cipher suite it uses, as the library names it. */
  def cipher: String

/** What an application secures its outgoing connections with: its settings, read once and shared by them all. */
trait TlsClient:

  /** `connection` secured, to the server `serverName`: the name it asks the server for, and which the server's
    * certificate must be of, or the address it must be of if `serverName` is one. The handshake is done as the resource
    * is acquired, which fails with a `TlsException` if the server is not who it should be. Releasing it ends its
    * output, if that was not done, and leaves `connection` to whoever opened it, who must use it for nothing else
    * meanwhile.
    */
  def secure(connection: Connection, serverName: String): Resource[SecureConnection]

/** What an application secures the connections it accepts with. */
trait TlsServer:

  /** `connection` secured, as the server. The handshake is done as the resource is acquired, and fails with a
    * `TlsException` if the client is not speaking TLS, or wants what this server does not offer. Released as a client's
    * is.
    */
  def secure(connection: Connection): Resource[SecureConnection]

/** TLS over the streams' connections. What a client or a server is set up with is a `TlsContext`, which each platform
  * makes its own way, from what its TLS library takes: see `TlsContext` there. `TlsContext.system` is on every one.
  */
object Tls:

  /** A client set up with `context`, by default the platform's own, and offering `protocols` as the application
    * protocols it speaks (ALPN), most preferred first, if any are given. A server's certificate is always checked,
    * against what the context trusts and against the name it was asked for by: there is no setting that leaves that
    * out. A context that says who the client is gives a server that asks for a certificate that one.
    *
    * Its connections encrypt and decrypt in buffers that are the client's, made as the platform makes them for its
    * backend (`support.buffers`, or on the JVM its direct buffers) and freed when it is released: `connections` of them
    * can be secured at once, and one secured beyond that waits for another to be released.
    */
  def client(context: TlsContext = TlsContext.system, protocols: Seq[String] = Nil, connections: Int = 32)(using
      support: StreamApp.IoSupport
  ): Resource[TlsClient] = Resource:
    val made = Platform.clientContext(protocols, context, pool(connections))
    Resource.onRelease(made.free())
    new TlsClient:
      def secure(connection: Connection, serverName: String): Resource[SecureConnection] =
        require(serverName.nonEmpty, "A server has a name, or an address")
        made.secure(connection, serverName)

  /** A server set up with `context`, which says who it is, accepting `protocols` as application protocols (ALPN), most
    * preferred first, if any are given: a client that offers some, and none of these, is refused. Its buffers are as a
    * client's: `connections` of them can be secured at once.
    *
    * Who it is may depend on the name a client asks for, where the context says so: see `TlsContext`. Its settings are
    * read once, so a server whose certificate has been renewed is a new one made with it, for the connections accepted
    * from then on, while this one is kept until those it secured have ended.
    *
    * With `requireClientCertificate` it asks each client for a certificate, and refuses one that gives none, or one
    * that the context does not trust: the handshake fails with a `TlsException`. The client is told by TLS, which with
    * TLS 1.3 is after its own handshake is done: its next read fails.
    */
  def server(
      context: TlsContext,
      protocols: Seq[String] = Nil,
      connections: Int = 32,
      requireClientCertificate: Boolean = false
  )(using support: StreamApp.IoSupport): Resource[TlsServer] = Resource:
    val made = Platform.serverContext(protocols, context, pool(connections), requireClientCertificate)
    Resource.onRelease(made.free())
    new TlsServer:
      def secure(connection: Connection): Resource[SecureConnection] =
        made.secure(connection, null)

  /** The buffers of `connections` connections, as many each and as large as the platform's library wants: none where it
    * keeps its own.
    */
  private def pool(
      connections: Int
  )(using support: StreamApp.IoSupport, owner: Resource.Owner, async: gears.async.Async): Buffers | Null =
    require(connections > 0, s"A client or a server secures connections: $connections")
    if Platform.BuffersEach == 0 then null
    else
      new Buffers(Platform.BufferSize, connections * Platform.BuffersEach)(
        Platform.allocator(support.buffers.acquire())
      )

  /** The TLS library in use, as it describes itself. */
  def library: String = Platform.library

  /** Protocol names as ALPN writes them: each a byte of length, then the name. */
  private[tls] def wire(protocols: Seq[String]): Array[Byte] =
    protocols.toArray.flatMap { protocol =>
      val name = protocol.getBytes(StandardCharsets.US_ASCII)
      require(name.length > 0 && name.length <= 255, s"A protocol's name is of 1 to 255 bytes: `$protocol`")
      name.length.toByte +: name
    }
