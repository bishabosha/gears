package gears.async.tls

/** The tests' contexts, from their PEM text. */
object TlsFixtures:
  import TlsPems.*

  /** A server that is `localhost`. */
  val localhost: TlsContext = TlsContext.identity(localhostCertificate, localhostKey)

  /** A client that trusts `localhost`'s certificate. */
  val trusting: TlsContext = TlsContext.trusting(localhostCertificate)

  /** A client that trusts another certificate, and not `localhost`'s. */
  val trustingAnother: TlsContext = TlsContext.trusting(otherCertificate)
