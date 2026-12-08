package gears.async.tls

/** What a TLS client or server is set up with: which certificates it trusts, and who it is. On Scala Native that is PEM
  * text, as OpenSSL reads it.
  */
final class TlsContext private (
    private[tls] val trusted: Option[String],
    private[tls] val identity: Option[(String, String)],
    private[tls] val named: Map[String, (String, String)] = Map.empty,
    private[tls] val older: Boolean = false
):
  // The key is not for a log.
  override def toString: String =
    s"TlsContext(${if trusted.isEmpty then "system" else "certificates"}${
        if identity.isEmpty then "" else ", identity"
      })"

  /** This context, trusting the certificates in `pem`, and no others: of its servers if it is a client's, and of its
    * clients if it is a server's that asks for them.
    */
  def trusting(pem: String): TlsContext = new TlsContext(Some(pem), identity, named, older)

  /** This context, as `certificateChain`, with its key, as `TlsContext.identity` takes them: who a server is, and the
    * certificate a client gives a server that asks for one.
    */
  def identity(certificateChain: String, privateKey: String): TlsContext =
    new TlsContext(trusted, Some((certificateChain, privateKey)), named, older)

  /** This context, of a server that to a client asking for the server `serverName` is `certificateChain` instead, with
    * its key: the name as the client writes it, whatever its case, and no pattern. A client that asks for no name, or
    * for one that none was given for, is answered as the context itself.
    */
  def identityFor(serverName: String, certificateChain: String, privateKey: String): TlsContext =
    require(serverName.nonEmpty, "A server's name is not empty")
    new TlsContext(trusted, identity, named.updated(serverName.toLowerCase, (certificateChain, privateKey)), older)

  /** This context, speaking TLS 1.2 and nothing later: for the tests of what differs there. */
  private[tls] def olderOnly: TlsContext = new TlsContext(trusted, identity, named, older = true)

object TlsContext:

  /** OpenSSL's default: a client that trusts the certificates in the file and directory OpenSSL was built to look in,
    * or those `SSL_CERT_FILE` and `SSL_CERT_DIR` name. That is the system's own on a Linux distribution, and on macOS a
    * file kept by whoever installed OpenSSL, not the keychains.
    */
  val system: TlsContext = new TlsContext(None, None)

  /** A client that trusts the certificates in `pem`, and no others: a bundle of authorities, or one server's own. */
  def trusting(pem: String): TlsContext = new TlsContext(Some(pem), None)

  /** A server that is `certificateChain`, its certificate followed by the chain from it to a root, with the
    * certificate's unencrypted private key, each as PEM text.
    */
  def identity(certificateChain: String, privateKey: String): TlsContext =
    new TlsContext(None, Some((certificateChain, privateKey)))
