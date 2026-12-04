package gears.async.tls

import gears.async.Async
import gears.async.streams.Resource
import gears.async.streams.net.Connection

import java.io.IOException
import java.nio.charset.StandardCharsets

/** What TLS itself refused or could not do: a certificate that is not trusted or not the server's, a peer that speaks
  * something else, a stream cut short. Its message is the TLS library's own account.
  */
final class TlsException(message: String) extends IOException(message)

/** Which certificates a client checks its servers' against. */
enum Trust:

  /** Those the platform's TLS library trusts by default. On Scala Native that is OpenSSL's: the file and directory it
    * was built to look in, or those `SSL_CERT_FILE` and `SSL_CERT_DIR` name. That is the system's own on a Linux
    * distribution, and on macOS a file kept by whoever installed OpenSSL, not the keychains.
    */
  case Default

  /** The certificates in PEM text, and no others: a bundle of authorities, or one server's own certificate. */
  case Certificates(pem: String)

/** Who a server is: its certificate, followed by the chain from it to a root, and the certificate's private key, each
  * as PEM text.
  */
final case class Identity(certificateChain: String, privateKey: String):
  override def toString: String = "Identity(...)" // the key is not for a log

/** A connection secured with TLS: what is written to it reaches the peer encrypted, over the connection it was made of,
  * and what is read from it is what the peer wrote to its own. It ends as a connection does: the peer's end of output
  * is the end of `reads`, and `endOfOutput` ends its own, both as TLS ends them, which tells an end from a stream that
  * was cut. A stream that is cut short fails the read that meets it, with a `TlsException`.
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

object Tls:

  /** A client: its servers checked against `trust`, and offered `protocols` as the application protocols it speaks
    * (ALPN), most preferred first, if any are given. A server's certificate is always checked, against the name it was
    * asked for by: there is no setting that leaves that out.
    */
  def client(protocols: Seq[String] = Nil, trust: Trust = Trust.Default): Resource[TlsClient] = Resource:
    val context = Platform.clientContext(wire(protocols), trust)
    Resource.onRelease(context.free())
    new TlsClient:
      def secure(connection: Connection, serverName: String): Resource[SecureConnection] =
        require(serverName.nonEmpty, "A server has a name, or an address")
        Secured.resource(context.engine(serverName), connection)

  /** A server that is `identity`, accepting `protocols` as application protocols (ALPN), most preferred first, if any
    * are given: a client that offers some, and none of these, is refused. Fails with a `TlsException` if the
    * certificate and key are not ones of each other.
    */
  def server(identity: Identity, protocols: Seq[String] = Nil): Resource[TlsServer] = Resource:
    val context = Platform.serverContext(wire(protocols), identity)
    Resource.onRelease(context.free())
    new TlsServer:
      def secure(connection: Connection): Resource[SecureConnection] =
        Secured.resource(context.engine(null), connection)

  /** The TLS library in use, as it describes itself. */
  def library: String = Platform.library

  /** Protocol names as ALPN writes them: each a byte of length, then the name. */
  private def wire(protocols: Seq[String]): Array[Byte] =
    protocols.toArray.flatMap { protocol =>
      val name = protocol.getBytes(StandardCharsets.US_ASCII)
      require(name.length > 0 && name.length <= 255, s"A protocol's name is of 1 to 255 bytes: `$protocol`")
      name.length.toByte +: name
    }
