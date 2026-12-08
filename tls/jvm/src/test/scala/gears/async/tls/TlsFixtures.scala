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

  private def trustManagers(pem: String) =
    val store = KeyStore.getInstance(KeyStore.getDefaultType)
    store.load(null, null)
    store.setCertificateEntry("trusted", certificate(pem))
    val trusted = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm)
    trusted.init(store)
    trusted.getTrustManagers

  /** `localhost`'s certificate and key, as who a context is. */
  private def keyManagers =
    val encoded = Base64.getMimeDecoder.decode(localhostKey.linesIterator.filterNot(_.startsWith("-----")).mkString)
    val key = KeyFactory.getInstance("EC").generatePrivate(new PKCS8EncodedKeySpec(encoded))
    val password = new Array[Char](0)
    val store = KeyStore.getInstance("PKCS12")
    store.load(null, null)
    store.setKeyEntry("identity", key, password, Array(certificate(localhostCertificate)))
    val keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm)
    keys.init(store, password)
    keys.getKeyManagers

  /** A context that is `localhost` if `identified`, and trusts the certificate `trusted`, or the JDK's if none. */
  private def context(identified: Boolean, trusted: Option[String]): TlsContext =
    val ssl = SSLContext.getInstance("TLS")
    ssl.init(if identified then keyManagers else null, trusted.map(trustManagers).orNull, null)
    TlsContext(ssl)

  /** A server that is `localhost`. */
  val localhost: TlsContext = context(identified = true, trusted = None)

  /** A client that trusts `localhost`'s certificate. */
  val trusting: TlsContext = context(identified = false, Some(localhostCertificate))

  /** A client that trusts another certificate, and not `localhost`'s. */
  val trustingAnother: TlsContext = context(identified = false, Some(otherCertificate))

  /** A client that trusts `localhost`'s certificate, and has that certificate as its own. */
  val clientWithCertificate: TlsContext = context(identified = true, Some(localhostCertificate))

  /** A server that is `localhost`, and trusts that certificate of its clients. */
  val serverTrustingClients: TlsContext = context(identified = true, Some(localhostCertificate))

  /** A server that is `localhost`, and trusts another certificate of its clients. */
  val serverTrustingOtherClients: TlsContext = context(identified = true, Some(otherCertificate))
