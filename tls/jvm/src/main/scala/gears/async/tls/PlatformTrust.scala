package gears.async.tls

import java.io.IOException
import java.security.GeneralSecurityException
import java.security.KeyStore
import javax.net.ssl.TrustManagerFactory
import javax.net.ssl.X509TrustManager

/** The JVM's trusted certificates: what its default trust managers accept as issuers. */
private[tls] object PlatformTrust:

  /** Each certificate as it is encoded. */
  def load(): Seq[Array[Byte]] =
    try
      val factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm())
      factory.init(null: KeyStore | Null) // the default store
      factory
        .getTrustManagers()
        .toSeq
        .collect { case manager: X509TrustManager => manager.getAcceptedIssuers().toSeq }
        .flatten
        .map(_.getEncoded())
    catch
      case failure: GeneralSecurityException => throw new IOException("The JVM's trust store can't be read", failure)
