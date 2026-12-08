package gears.async.tls

import java.io.ByteArrayInputStream
import java.net.Socket
import java.nio.charset.StandardCharsets
import java.security.KeyFactory
import java.security.KeyStore
import java.security.Principal
import java.security.PrivateKey
import java.security.Signature
import java.security.cert.Certificate
import java.security.cert.CertificateFactory
import java.security.cert.X509Certificate
import java.security.spec.PKCS8EncodedKeySpec
import java.util.Base64
import javax.net.ssl.ExtendedSSLSession
import javax.net.ssl.KeyManager
import javax.net.ssl.KeyManagerFactory
import javax.net.ssl.SNIHostName
import javax.net.ssl.SSLContext
import javax.net.ssl.SSLEngine
import javax.net.ssl.TrustManager
import javax.net.ssl.TrustManagerFactory
import javax.net.ssl.X509ExtendedKeyManager
import scala.jdk.CollectionConverters.*

/** An `SSLContext` of a context's PEM text: the JDK reads the certificates and keys, and they are put to it in key
  * stores that are kept in memory, as it takes them.
  */
private[tls] object Pem:

  /** The entry of who the context is, and what begins the entry of who it is by a name. */
  private inline val Identity = "identity"
  private inline val Named = "named:"

  private def certificates(pem: String, what: String): Array[Certificate] =
    val read =
      try
        CertificateFactory
          .getInstance("X.509")
          .generateCertificates(new ByteArrayInputStream(pem.trim.getBytes(StandardCharsets.US_ASCII)))
          .asScala
          .toArray[Certificate]
      catch case e: java.security.cert.CertificateException => Array.empty[Certificate]
    if read.isEmpty then throw new TlsException(s"No certificate $what was read from the PEM text")
    read

  /** The key in `pem`, which is of `certificate`: the JDK reads a key as PKCS #8 writes it, told what kind it is of,
    * which the certificate says.
    */
  private def privateKey(pem: String, certificate: Certificate): PrivateKey =
    val lines = pem.linesIterator.map(_.trim).toList
    val body = lines.dropWhile(_ != "-----BEGIN PRIVATE KEY-----").drop(1).takeWhile(_ != "-----END PRIVATE KEY-----")
    if body.isEmpty then
      throw new TlsException("No private key was read from the PEM text: it is to be PKCS #8 (`BEGIN PRIVATE KEY`)")
    val key =
      try
        KeyFactory
          .getInstance(certificate.getPublicKey.getAlgorithm)
          .generatePrivate(new PKCS8EncodedKeySpec(Base64.getDecoder.decode(body.mkString)))
      catch
        case e: (java.security.GeneralSecurityException | IllegalArgumentException) =>
          throw new TlsException(s"The certificate and its key were not accepted: ${e.getMessage}")
    if !paired(key, certificate) then
      throw new TlsException("The certificate and its key were not accepted: the key is not the certificate's")
    key

  /** Whether `key` is `certificate`'s: what one signs the other verifies. Of a kind of key not known here, yes, and a
    * handshake finds out.
    */
  private def paired(key: PrivateKey, certificate: Certificate): Boolean =
    val algorithm = key.getAlgorithm match
      case "EC"                          => "SHA256withECDSA"
      case "RSA"                         => "SHA256withRSA"
      case "EdDSA" | "Ed25519" | "Ed448" => key.getAlgorithm
      case _                             => null
    algorithm == null || {
      val signed = "gears".getBytes(StandardCharsets.US_ASCII)
      try
        val signing = Signature.getInstance(algorithm)
        signing.initSign(key)
        signing.update(signed)
        val signature = signing.sign()
        val verifying = Signature.getInstance(algorithm)
        verifying.initVerify(certificate.getPublicKey)
        verifying.update(signed)
        verifying.verify(signature)
      catch case e: java.security.GeneralSecurityException => false
    }

  private def trustManagers(pem: String): Array[TrustManager] =
    val store = KeyStore.getInstance(KeyStore.getDefaultType)
    store.load(null, null)
    for (certificate, index) <- certificates(pem, "to trust").zipWithIndex do
      store.setCertificateEntry(s"trusted$index", certificate)
    val trusted = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm)
    trusted.init(store)
    trusted.getTrustManagers

  private def keyManagers(
      identified: TlsContext.Identity,
      named: Map[String, TlsContext.Identity]
  ): Array[KeyManager] =
    val password = new Array[Char](0)
    val store = KeyStore.getInstance("PKCS12")
    store.load(null, null)
    def entry(alias: String, identity: TlsContext.Identity, whose: String): Unit =
      val chain =
        try certificates(identity(0), "of its own")
        catch case e: TlsException => throw new TlsException(s"The certificate and its key$whose were not accepted")
      store.setKeyEntry(alias, privateKey(identity(1), chain(0)), password, chain)
    entry(Identity, identified, "")
    for (name, identity) <- named do entry(Named + name, identity, s" for `$name`")
    val keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm)
    keys.init(store, password)
    if named.isEmpty then keys.getKeyManagers
    else
      keys.getKeyManagers.map:
        case manager: X509ExtendedKeyManager => new ByName(manager, named.keySet)
        case manager                         => manager

  /** Key managers that answer a client as who the server is by the name it asks for, where it is another by that one,
    * and else as the context itself: the name whole, whatever its case, as on every platform. The JDK's own that choose
    * by name (`NewSunX509`) go by the names in the certificates instead.
    */
  private final class ByName(under: X509ExtendedKeyManager, names: Set[String]) extends X509ExtendedKeyManager:
    override def chooseEngineServerAlias(
        keyType: String,
        issuers: Array[Principal] | Null,
        engine: SSLEngine | Null
    ): String | Null =
      val asked = engine.nn.getHandshakeSession match
        case session: ExtendedSSLSession =>
          session.getRequestedServerNames.asScala.collectFirst { case name: SNIHostName =>
            name.getAsciiName.toLowerCase
          }
        case _ => None
      val alias = asked.filter(names).fold(Identity)(Named + _)
      // Asked once for each kind of key the client takes: the one that this certificate's is.
      val kind = under.getPrivateKey(alias).getAlgorithm
      val same = kind == keyType || (keyType == "EdDSA" && (kind == "Ed25519" || kind == "Ed448"))
      if same then alias else null

    def getClientAliases(keyType: String, issuers: Array[Principal] | Null): Array[String] | Null =
      under.getClientAliases(keyType, issuers)
    def chooseClientAlias(keyTypes: Array[String], issuers: Array[Principal] | Null, socket: Socket | Null): String |
      Null = under.chooseClientAlias(keyTypes, issuers, socket)
    override def chooseEngineClientAlias(
        keyTypes: Array[String],
        issuers: Array[Principal] | Null,
        engine: SSLEngine | Null
    ): String | Null = under.chooseEngineClientAlias(keyTypes, issuers, engine)
    def getServerAliases(keyType: String, issuers: Array[Principal] | Null): Array[String] | Null =
      under.getServerAliases(keyType, issuers)
    def chooseServerAlias(keyType: String, issuers: Array[Principal] | Null, socket: Socket | Null): String | Null =
      under.chooseServerAlias(keyType, issuers, socket)
    def getCertificateChain(alias: String): Array[X509Certificate] | Null = under.getCertificateChain(alias)
    def getPrivateKey(alias: String): PrivateKey | Null = under.getPrivateKey(alias)

  /** An `SSLContext` that trusts what `settings` says to, or what the JDK does, and is who it says, if anyone. */
  def context(settings: TlsContext): SSLContext =
    val ssl = SSLContext.getInstance("TLS")
    ssl.init(
      settings.identified.map(keyManagers(_, settings.named)).orNull,
      settings.trusted.map(trustManagers).orNull,
      null
    )
    ssl
