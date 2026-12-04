package gears.async.tls

import java.io.ByteArrayInputStream
import java.nio.charset.StandardCharsets
import java.security.KeyFactory
import java.security.KeyStore
import java.security.cert.Certificate
import java.security.cert.CertificateFactory
import java.security.spec.PKCS8EncodedKeySpec
import java.util.Base64
import javax.net.ssl.KeyManagerFactory
import javax.net.ssl.SSLContext
import javax.net.ssl.TrustManagerFactory

/** The tests' contexts, from their PEM text, made into `SSLContext`s as an application would make its own. */
object TlsFixtures:
  import TlsPems.*

  private def certificate(pem: String): Certificate =
    CertificateFactory
      .getInstance("X.509")
      .generateCertificate(new ByteArrayInputStream(pem.trim.getBytes(StandardCharsets.US_ASCII)))

  private def trustingOnly(pem: String): TlsContext =
    val store = KeyStore.getInstance(KeyStore.getDefaultType)
    store.load(null, null)
    store.setCertificateEntry("trusted", certificate(pem))
    val trusted = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm)
    trusted.init(store)
    val ssl = SSLContext.getInstance("TLS")
    ssl.init(null, trusted.getTrustManagers, null)
    TlsContext(ssl)

  /** A server that is `localhost`. */
  val localhost: TlsContext =
    val encoded = Base64.getMimeDecoder.decode(localhostKey.linesIterator.filterNot(_.startsWith("-----")).mkString)
    val key = KeyFactory.getInstance("EC").generatePrivate(new PKCS8EncodedKeySpec(encoded))
    val password = new Array[Char](0)
    val store = KeyStore.getInstance("PKCS12")
    store.load(null, null)
    store.setKeyEntry("identity", key, password, Array(certificate(localhostCertificate)))
    val keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm)
    keys.init(store, password)
    val ssl = SSLContext.getInstance("TLS")
    ssl.init(keys.getKeyManagers, null, null)
    TlsContext(ssl)

  /** A client that trusts `localhost`'s certificate. */
  val trusting: TlsContext = trustingOnly(localhostCertificate)

  /** A client that trusts another certificate, and not `localhost`'s. */
  val trustingAnother: TlsContext = trustingOnly(otherCertificate)
