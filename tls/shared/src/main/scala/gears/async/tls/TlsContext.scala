package gears.async.tls

/** What a TLS client or server is set up with: which certificates it trusts, who it is, and what it asks of its peers.
  * It is made of PEM text, the same on every platform, and each setting gives another context, with this one as it was:
  * {{{
  * val server = TlsContext.identity(chain, key).protocols("h2", "http/1.1")
  * val client = TlsContext.trusting(authorities)
  * }}}
  * A platform's own kind of context is taken too, where it has one: see `TlsContext.apply` there.
  */
final class TlsContext private[tls] (
    private[tls] val own: Platform.Own | Null,
    private[tls] val trusted: Option[String],
    private[tls] val identified: Option[TlsContext.Identity],
    private[tls] val named: Map[String, TlsContext.Identity],
    private[tls] val offered: Seq[String],
    private[tls] val certified: Boolean,
    private[tls] val older: Boolean
):
  // The key is not for a log.
  override def toString: String =
    val parts = List(
      if own != null then "the platform's own" else if trusted.isEmpty then "system" else "certificates",
      if identified.isEmpty then "" else "identity",
      if offered.isEmpty then "" else offered.mkString("protocols ", " ", "")
    )
    parts.filter(_.nonEmpty).mkString("TlsContext(", ", ", ")")

  private def copy(
      trusted: Option[String] = trusted,
      identified: Option[TlsContext.Identity] = identified,
      named: Map[String, TlsContext.Identity] = named,
      offered: Seq[String] = offered,
      certified: Boolean = certified,
      older: Boolean = older
  ): TlsContext = new TlsContext(own, trusted, identified, named, offered, certified, older)

  /** A context of the platform's own was told what it trusts, and who it is, as it was made. */
  private def settable(): Unit =
    if own != null then
      throw new IllegalStateException(
        "A context of the platform's own is given what it trusts, and who it is, as it is made"
      )

  /** This context, trusting the certificates in `pem`, and no others: of its servers if it is a client's, and of its
    * clients if it is a server's that asks for them.
    */
  def trusting(pem: String): TlsContext =
    settable()
    copy(trusted = Some(pem))

  /** This context, as `certificateChain`, with its key, as `TlsContext.identity` takes them: who a server is, and the
    * certificate a client gives a server that asks for one.
    */
  def identity(certificateChain: String, privateKey: String): TlsContext =
    settable()
    copy(identified = Some((certificateChain, privateKey)))

  /** This context, of a server that to a client asking for the server `serverName` is `certificateChain` instead, with
    * its key: the name as the client writes it, whatever its case, and no pattern. A client that asks for no name, or
    * for one that none was given for, is answered as the context itself.
    */
  def identityFor(serverName: String, certificateChain: String, privateKey: String): TlsContext =
    settable()
    require(serverName.nonEmpty, "A server's name is not empty")
    copy(named = named.updated(serverName.toLowerCase, (certificateChain, privateKey)))

  /** This context, with `names` as the application protocols it speaks (ALPN), most preferred first: what a client
    * offers, and what a server accepts, refusing a client that offers some and none of these. With no names it offers
    * none, and accepts whatever a client does.
    */
  def protocols(names: String*): TlsContext =
    Tls.wire(names) // which says if a name is not one
    copy(offered = names)

  /** This context, of a server that asks each client for a certificate, and refuses one that gives none, or one that
    * the context does not trust: its handshake fails with a `TlsException`. The client is told by TLS, which with TLS
    * 1.3 is after its own handshake is done: its next read fails.
    */
  def requiringClientCertificate: TlsContext = copy(certified = true)

  /** This context, speaking TLS 1.2 and nothing later: for the tests of what differs there. */
  private[tls] def olderOnly: TlsContext = copy(older = true)

object TlsContext extends TlsContextPlatform:

  /** A certificate chain and its private key, each as PEM text. */
  private[tls] type Identity = (String, String)

  private[tls] def of(own: Platform.Own | Null): TlsContext =
    new TlsContext(own, None, None, Map.empty, Nil, certified = false, older = false)

  /** The platform's default: a client that trusts what its TLS library does. On the JVM that is the JDK's `cacerts`, or
    * what `javax.net.ssl.trustStore` names. On Node.js, the authorities Node is built with, or what its own settings
    * name instead (`NODE_EXTRA_CA_CERTS`, `--use-system-ca`). On Scala Native, the file and directory OpenSSL was built
    * to look in, or those `SSL_CERT_FILE` and `SSL_CERT_DIR` name: the system's own on a Linux distribution, and on
    * macOS a file kept by whoever installed OpenSSL, not the keychains.
    */
  val system: TlsContext = of(null)

  /** A client that trusts the certificates in `pem`, and no others: a bundle of authorities, or one server's own. */
  def trusting(pem: String): TlsContext = system.trusting(pem)

  /** A server that is `certificateChain`, its certificate followed by the chain from it to a root, with the
    * certificate's unencrypted private key, each as PEM text. The key is as PKCS #8 writes one (`BEGIN PRIVATE KEY`),
    * which every platform reads.
    */
  def identity(certificateChain: String, privateKey: String): TlsContext =
    system.identity(certificateChain, privateKey)
