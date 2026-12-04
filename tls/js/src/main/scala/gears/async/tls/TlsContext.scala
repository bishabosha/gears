package gears.async.tls

import scala.scalajs.js

/** What a TLS client or server is set up with: which certificates it trusts, and who it is. On Node.js that is one of
  * its secure contexts, what `tls.createSecureContext` makes, or none, for Node's defaults.
  */
final class TlsContext private (private[tls] val secure: js.UndefOr[js.Object]):
  override def toString: String = if secure.isEmpty then "TlsContext(system)" else "TlsContext(secure context)"

object TlsContext:

  /** Node's default: a client that trusts the authorities Node is built with, or what its own settings name instead
    * (`NODE_EXTRA_CA_CERTS`, `--use-system-ca`).
    */
  val system: TlsContext = new TlsContext(js.undefined)

  /** A secure context of the application's own, as `tls.createSecureContext` made it. */
  def apply(secureContext: js.Object): TlsContext = new TlsContext(secureContext)

  /** A client that trusts the certificates in `pem`, and no others: a bundle of authorities, or one server's own. */
  def trusting(pem: String): TlsContext =
    // Node takes text with no certificate in it as no authority at all, and says nothing.
    if !pem.contains("-----BEGIN CERTIFICATE-----") then
      throw new TlsException("No certificate to trust was read from the PEM text")
    made(js.Dynamic.literal(ca = pem))

  /** A server that is `certificateChain`, its certificate followed by the chain from it to a root, with the
    * certificate's unencrypted private key, each as PEM text.
    */
  def identity(certificateChain: String, privateKey: String): TlsContext =
    made(js.Dynamic.literal(cert = certificateChain, key = privateKey))

  private def made(options: js.Object): TlsContext =
    try new TlsContext(NodeTls.createSecureContext(options))
    catch
      case js.JavaScriptException(error) =>
        throw new TlsException(
          s"The certificates were not accepted: ${Platform.describe(error.asInstanceOf[js.Dynamic])}"
        )
