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

  private def privateKey(pem: String) =
    val encoded = Base64.getMimeDecoder.decode(pem.linesIterator.filterNot(_.startsWith("-----")).mkString)
    KeyFactory.getInstance("EC").generatePrivate(new PKCS8EncodedKeySpec(encoded))

  /** The certificates and keys `identities`, as who a context is, chosen among as key managers of `algorithm` do. */
  private def keyManagers(algorithm: String, identities: (String, String)*): Array[javax.net.ssl.KeyManager] =
    val password = new Array[Char](0)
    val store = KeyStore.getInstance("PKCS12")
    store.load(null, null)
    for ((certificatePem, keyPem), index) <- identities.zipWithIndex do
      store.setKeyEntry(s"identity$index", privateKey(keyPem), password, Array(certificate(certificatePem)))
    val keys = KeyManagerFactory.getInstance(algorithm)
    keys.init(store, password)
    keys.getKeyManagers

  /** `localhost`'s certificate and key, as who a context is. */
  private def keyManagers: Array[javax.net.ssl.KeyManager] =
    keyManagers(KeyManagerFactory.getDefaultAlgorithm, (localhostCertificate, localhostKey))

  /** A context that is `localhost` if `identified`, and trusts the certificate `trusted`, or the JDK's if none. */
  private def context(identified: Boolean, trusted: Option[String], versions: String = "TLS"): TlsContext =
    val ssl = SSLContext.getInstance(versions)
    ssl.init(if identified then keyManagers else null, trusted.map(trustManagers).orNull, null)
    TlsContext(ssl)

  /** A server that is `localhost`. */
  val localhost: TlsContext = context(identified = true, trusted = None)

  /** A client that trusts `localhost`'s certificate. */
  val trusting: TlsContext = context(identified = false, Some(localhostCertificate))

  /** A client that trusts `localhost`'s certificate, and speaks TLS 1.2 and nothing later: a context of that version
    * has its clients do so.
    */
  val trustingOlder: TlsContext = context(identified = false, Some(localhostCertificate), versions = "TLSv1.2")

  /** A client that trusts another certificate, and not `localhost`'s. */
  val trustingAnother: TlsContext = context(identified = false, Some(otherCertificate))

  /** A client that trusts `localhost`'s certificate, and has that certificate as its own. */
  val clientWithCertificate: TlsContext = context(identified = true, Some(localhostCertificate))

  /** A server that is `localhost`, and trusts that certificate of its clients. */
  val serverTrustingClients: TlsContext = context(identified = true, Some(localhostCertificate))

  /** A server that is `localhost`, and trusts another certificate of its clients. */
  val serverTrustingOtherClients: TlsContext = context(identified = true, Some(otherCertificate))

  /** A server that is `localhost`, and `other.test` to a client that asks for that: both in one key store, with the
    * JDK's key managers that choose among their certificates by the name a client asks for (`NewSunX509`).
    */
  val localhostAndOther: TlsContext =
    val ssl = SSLContext.getInstance("TLS")
    ssl.init(
      keyManagers("NewSunX509", (localhostCertificate, localhostKey), (otherCertificate, otherKey)),
      null,
      null
    )
    TlsContext(ssl)
