package gears.async.tls

import scala.scalajs.js

/** What a TLS client or server is set up with: which certificates it trusts, and who it is. On Node.js that is one of
  * its secure contexts, what `tls.createSecureContext` makes, or none, for Node's defaults.
  */
final class TlsContext private (
    private[tls] val secure: js.UndefOr[js.Object],
    trusted: Option[String],
    identified: Option[(String, String)],
    named: Map[String, (String, String)],
    own: Boolean,
    older: Boolean = false
):
  /** Who a server is by the name a client asks for, where it is another by one: a secure context each. */
  private[tls] val byName: Map[String, js.Object] =
    named.map((name, identity) => name -> TlsContext.secureContext(trusted, Some(identity), older))

  /** Whether it says who its holder is, as a server must: one of the application's own may, for all that is known. */
  private[tls] def hasIdentity: Boolean = own || identified.nonEmpty

  override def toString: String = if secure.isEmpty then "TlsContext(system)" else "TlsContext(secure context)"

  private def made(): Unit =
    if own then
      throw new IllegalStateException(
        "A secure context of the application's own is given what it trusts, and who it is, as it is made"
      )

  /** This context, trusting the certificates in `pem`, and no others: of its servers if it is a client's, and of its
    * clients if it is a server's that asks for them.
    */
  def trusting(pem: String): TlsContext =
    made()
    TlsContext.of(Some(pem), identified, named, older)

  /** This context, as `certificateChain`, with its key, as `TlsContext.identity` takes them: who a server is, and the
    * certificate a client gives a server that asks for one.
    */
  def identity(certificateChain: String, privateKey: String): TlsContext =
    made()
    TlsContext.of(trusted, Some((certificateChain, privateKey)), named, older)

  /** This context, of a server that to a client asking for the server `serverName` is `certificateChain` instead, with
    * its key: the name as the client writes it, whatever its case, and no pattern. A client that asks for no name, or
    * for one that none was given for, is answered as the context itself.
    */
  def identityFor(serverName: String, certificateChain: String, privateKey: String): TlsContext =
    made()
    require(serverName.nonEmpty, "A server's name is not empty")
    TlsContext.of(trusted, identified, named.updated(serverName.toLowerCase, (certificateChain, privateKey)), older)

  /** This context, speaking TLS 1.2 and nothing later: for the tests of what differs there. */
  private[tls] def olderOnly: TlsContext =
    made()
    TlsContext.of(trusted, identified, named, older = true)

object TlsContext:

  /** Node's default: a client that trusts the authorities Node is built with, or what its own settings name instead
    * (`NODE_EXTRA_CA_CERTS`, `--use-system-ca`).
    */
  val system: TlsContext = new TlsContext(js.undefined, None, None, Map.empty, own = false)

  /** A secure context of the application's own, as `tls.createSecureContext` made it. Whether a peer may ask to
    * negotiate a connection of its again is then the application's to say, as it is made: the contexts made here refuse
    * (`secureOptions`, with OpenSSL's `SSL_OP_NO_RENEGOTIATION`).
    */
  def apply(secureContext: js.Object): TlsContext = new TlsContext(secureContext, None, None, Map.empty, own = true)

  /** A client that trusts the certificates in `pem`, and no others: a bundle of authorities, or one server's own. */
  def trusting(pem: String): TlsContext = of(Some(pem), None, Map.empty)

  /** A server that is `certificateChain`, its certificate followed by the chain from it to a root, with the
    * certificate's unencrypted private key, each as PEM text.
    */
  def identity(certificateChain: String, privateKey: String): TlsContext =
    of(None, Some((certificateChain, privateKey)), Map.empty)

  private def of(
      trusted: Option[String],
      identified: Option[(String, String)],
      named: Map[String, (String, String)],
      older: Boolean = false
  ): TlsContext =
    new TlsContext(secureContext(trusted, identified, older), trusted, identified, named, own = false, older)

  /** A secure context of Node's that trusts `trusted`, or what Node does, and is `identified`, if anyone. */
  private def secureContext(
      trusted: Option[String],
      identified: Option[(String, String)],
      older: Boolean
  ): js.Object =
    val options = js.Dynamic.literal()
    options.secureOptions = Platform.negotiatedOnce
    if older then options.maxVersion = "TLSv1.2"
    trusted.foreach { pem =>
      // Node takes text with no certificate in it as no authority at all, and says nothing.
      if !pem.contains("-----BEGIN CERTIFICATE-----") then
        throw new TlsException("No certificate to trust was read from the PEM text")
      options.ca = pem
    }
    identified.foreach { (certificateChain, privateKey) =>
      options.cert = certificateChain
      options.key = privateKey
    }
    try NodeTls.createSecureContext(options)
    catch
      case js.JavaScriptException(error) =>
        throw new TlsException(
          s"The certificates were not accepted: ${Platform.describe(error.asInstanceOf[js.Dynamic])}"
        )
