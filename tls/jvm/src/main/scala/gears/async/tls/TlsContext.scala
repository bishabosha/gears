package gears.async.tls

import javax.net.ssl.SSLContext

/** What a TLS client or server is set up with: which certificates it trusts, and who it is. On the JVM that is an
  * `SSLContext`, made as the JDK makes them: from trust managers for a client, and key managers for a server, and from
  * both for a client that has a certificate of its own, or a server that asks its clients for theirs. A server that is
  * another by the name a client asks for has key managers that choose so, as the JDK's `NewSunX509` do among the
  * certificates of one key store.
  */
final class TlsContext private (private[tls] val ssl: SSLContext):
  override def toString: String = s"TlsContext(${ssl.getProvider.getName})"

object TlsContext:

  /** The JDK's default: a client that trusts what the JDK does (`cacerts`, or what `javax.net.ssl.trustStore` names).
    */
  def system: TlsContext = new TlsContext(SSLContext.getDefault)

  /** An `SSLContext` of the application's own, already initialised. */
  def apply(ssl: SSLContext): TlsContext = new TlsContext(ssl)
