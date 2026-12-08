package gears.async.tls

import javax.net.ssl.SSLContext

/** What only this platform makes a `TlsContext` of: on the JVM an `SSLContext`. */
private[tls] trait TlsContextPlatform:

  /** An `SSLContext` of the application's own, already initialised, in place of PEM text: made as the JDK makes them,
    * from trust managers for a client and key managers for a server, for what PEM text does not say, as a key in a
    * store or a hardware module. It says what it trusts and who it is, and the context made of it takes neither again.
    */
  def apply(ssl: SSLContext): TlsContext = TlsContext.of(ssl)
