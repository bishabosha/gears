package gears.async.tls

import scala.scalajs.js
import scala.scalajs.js.annotation.JSImport

@js.native
@JSImport("node:tls", JSImport.Namespace)
private object NodeTls extends js.Object:

  /** The certificates of a kind (`bundled`, `system`, `extra`), each as PEM text. Not in every Node. */
  val getCACertificates: js.UndefOr[js.Function1[String, js.Array[String]]] = js.native

  /** The certificates built into Node, each as PEM text. */
  val rootCertificates: js.Array[String] = js.native

/** Node's trusted certificates: those built into it, with the system's and those of `NODE_EXTRA_CA_CERTS` where this
  * Node can say what they are.
  */
private[tls] object PlatformTrust:

  /** Each certificate as it is encoded. */
  def load(): Seq[Array[Byte]] =
    val texts = NodeTls.getCACertificates.toOption match
      case Some(certificatesOf) => Seq("bundled", "system", "extra").flatMap(kind => certificatesOf(kind).toSeq)
      case None                 => NodeTls.rootCertificates.toSeq
    texts.flatMap(Pem.certificates)
