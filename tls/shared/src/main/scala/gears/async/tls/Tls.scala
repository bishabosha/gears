package gears.async.tls

import gears.async.Async
import gears.async.io.Interface
import gears.async.io.Io
import gears.async.io.IpStreams
import gears.async.io.Resolving
import gears.async.CompletionGroup
import gears.async.streams.Buffers
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.net.Connection
import gears.async.streams.net.tcp

import java.io.IOException
import java.nio.charset.StandardCharsets

import language.experimental.captureChecking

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

  /** The peer's own certificate, as it is encoded (DER), if it gave one: a server's, to a client, and to a server a
    * client's, which gives one only where the server asks (`TlsContext.requiringClientCertificate`). It has been
    * checked, as the connection was secured, against what this end trusts.
    */
  def peerCertificate: Option[Array[Byte]]

/** What an application secures its outgoing connections with: its settings, read once and shared by them all. */
sealed abstract class TlsClient:
  self: TlsClient^ =>

  private[tls] def securing[X^ >: {this}](connection: Connection^, serverName: String)(using
      s: Scope.Of[X]^{connection, caps.any},
      a: Async^
  ): SecureConnection^{s, connection, this}

object TlsClient:

  // Of a client that captures `Y`, in a scope whose releases may use that, which one that ends after the client's may
  // not: a connection still has its end to send as it is released, from the client's buffers.
  extension [Y^](client: TlsClient^{Y})

    /** `connection` secured, to the server `serverName`: the name it asks the server for, and which the server's
      * certificate must be of, or the address it must be of if `serverName` is one. The handshake is done here, and
      * fails with a `TlsException` if the server is not who it should be. When the scope ends its output is ended, if
      * that was not done, and `connection` is left to the scope it was opened in, which must use it for nothing else
      * meanwhile.
      * {{{
      * Scope:
      *   val connection = client.secure(tcp.connect(address), "example.org")
      *   ...
      * // the secured connection ended, and then the one underneath closed
      * }}}
      * The scope is the client's or one within it, and is the one it is called in. A method that is given both says so:
      * {{{
      * def dial[X^](client: TlsClient^{X})(using s: Scope.Of[X]^, a: Async^): SecureConnection^{s, client} =
      *   client.connect("example.org", 443)
      * }}}
      */
    def secure[X^ >: Y](connection: Connection^, serverName: String)(using
        s: Scope.Of[X]^{connection, caps.any},
        a: Async^
    ): SecureConnection^{s, connection, client} = client.securing[X](connection, serverName)

    /** A connection to `port` at `host`, a name or an address, secured to the server of that name: `tcp.connect`, and
      * `secure` with the host as the server's name. If the handshake fails, the connection is closed at once.
      */
    def connect[X^ >: Y](host: String, port: Int)(using
        io: Io[IpStreams & Resolving],
        support: StreamApp.IoSupport
    )(using s: Scope.Of[X]^, a: Async^): SecureConnection^{s, client} =
      Scope.extending[{client}](client.securing[{X, s}](tcp.connect(host, port), host))

    /** A connection as `connect(host, port)` makes it, whose socket opens with `options`, and which has `timeout` to be
      * made in, connected and secured: a server that takes the connection and then says nothing, or too little at a
      * time, fails it then, with a `TimeoutException`, and it is closed.
      */
    def connect[X^ >: Y](
        host: String,
        port: Int,
        options: gears.async.io.SocketOptions,
        timeout: scala.concurrent.duration.FiniteDuration = gears.async.streams.net.StreamClient.ConnectTimeout
    )(using
        io: Io[IpStreams & Resolving],
        support: StreamApp.IoSupport
    )(using s: Scope.Of[X]^, a: Async^): SecureConnection^{s, client} =
      Scope.extending[{client}]:
        val began = System.nanoTime()
        val plain = tcp.connect(host, port, options, timeout)
        plain.readUntil(began + timeout.toNanos)
        val secured = client.securing[{X, s}](plain, host)
        plain.readWithin(null)
        secured

/** What an application secures the connections it accepts with. */
sealed abstract class TlsServer:
  self: TlsServer^ =>

  private[tls] def securing[X^ >: {this}](
      connection: Connection^
  )(using s: Scope.Of[X]^{connection, caps.any}, a: Async^): SecureConnection^{s, connection, this}

object TlsServer:

  extension [Y^](server: TlsServer^{Y})

    /** `connection` secured, as the server. The handshake is done here, and fails with a `TlsException` if the client
      * is not speaking TLS, or wants what this server does not offer. Ended with the scope as a client's is, which is
      * the server's or one within it. For a server that works on what it accepts in streams:
      * {{{
      * listener.sessions(c => Stream.scoped(serve(server.secure(c)))).parJoin(listener.connections)
      * }}}
      * The connection is accepted and the handshake done where the stream is run, and not where it is made: beside the
      * others', in a stage that runs its streams in parallel, so that a client that is slow about its own keeps no
      * other waiting.
      */
    def secure[X^ >: Y](
        connection: Connection^
    )(using s: Scope.Of[X]^{connection, caps.any}, a: Async^): SecureConnection^{s, connection, server} =
      server.securing[X](connection)

/** TLS over the streams' connections. What a client or a server is set up with is a `TlsContext`, made of PEM text the
  * same way on every platform.
  */
object Tls:

  /** A client set up with `context`, by default the platform's own. A server's certificate is always checked, against
    * what the context trusts and against the name it was asked for by: there is no setting that leaves that out. A
    * context that says who the client is gives a server that asks for a certificate that one.
    *
    * Its connections encrypt and decrypt in buffers that are the client's, made as the platform makes them for its
    * backend (`support.buffers`, or on the JVM its direct buffers) and freed when the scope ends: `connections` of them
    * can be secured at once, and one secured beyond that waits for another to be ended.
    *
    * `io` times how long a connection's scope waits, as it ends, for the peer to take the notice of the end: a peer
    * that takes nothing for so long is not waited for, and its connection is reset.
    */
  def client(context: TlsContext = TlsContext.system, connections: Int = 32)(using
      io: Io[Interface],
      support: StreamApp.IoSupport
  )(using s: Scope^, a: Async^): TlsClient^{s} = Scope.extend:
    val made = Scope.open(Platform.clientContext(context))
    val opened = buffers(connections)
    val lent = Scope.bracket(CompletionGroup())(_.end()) // its connections, ended before what they use
    new TlsClient:
      private val context: Context^{made} = made
      private val pool: (Buffers | Null)^{opened} = opened
      private val connections: CompletionGroup^{lent} = lent
      private[tls] def securing[X^ >: {this}](connection: Connection^, serverName: String)(using
          s: Scope.Of[X]^{connection, caps.any},
          a: Async^
      ): SecureConnection^{s, connection, this} =
        require(serverName.nonEmpty, "A server has a name, or an address")
        Scope.borrowing[{connection, this}](this.connections):
          this.context.secure[{X, s}](connection, serverName, this.pool)

  /** A server set up with `context`, which says who it is. Its buffers are as a client's: `connections` of them can be
    * secured at once.
    *
    * Who it is may depend on the name a client asks for, where the context says so (`identityFor`). Its settings are
    * read once, so a server whose certificate has been renewed is a new one made with it, for the connections accepted
    * from then on, while this one is kept until those it secured have ended.
    */
  def server(context: TlsContext, connections: Int = 32)(using
      io: Io[Interface],
      support: StreamApp.IoSupport
  )(using s: Scope^, a: Async^): TlsServer^{s} = Scope.extend:
    val made = Scope.open(Platform.serverContext(context))
    val opened = buffers(connections)
    val lent = Scope.bracket(CompletionGroup())(_.end()) // its connections, ended before what they use
    new TlsServer:
      private val context: Context^{made} = made
      private val pool: (Buffers | Null)^{opened} = opened
      private val connections: CompletionGroup^{lent} = lent
      private[tls] def securing[X^ >: {this}](connection: Connection^)(using
          s: Scope.Of[X]^{connection, caps.any},
          a: Async^
      ): SecureConnection^{s, connection, this} =
        Scope.borrowing[{connection, this}](this.connections):
          this.context.secure[{X, s}](connection, null, this.pool)

  /** The buffers of `connections` connections, as many each and as large as the platform's library wants: none where it
    * keeps its own. They are opened after the context, and so closed before it is released: a connection that goes on
    * after its client or server uses the context those share as it uses the buffers, and is stopped from using either
    * while both are there.
    */
  private def buffers(
      connections: Int
  )(using support: StreamApp.IoSupport, s: Scope^, a: Async^): (Buffers | Null)^{s} =
    require(connections > 0, s"A client or a server secures connections: $connections")
    if Platform.BuffersEach == 0 then null
    else
      Buffers.open(Platform.BufferSize, sets = connections, perSet = Platform.BuffersEach)(
        Platform.allocator(support.buffers())
      )

  /** Protocol names as ALPN writes them: each a byte of length, then the name. */
  private[tls] def wire(protocols: Seq[String]): Array[Byte] =
    protocols.toArray.flatMap { protocol =>
      val name = protocol.getBytes(StandardCharsets.US_ASCII)
      require(name.length > 0 && name.length <= 255, s"A protocol's name is of 1 to 255 bytes: `$protocol`")
      name.length.toByte +: name
    }
