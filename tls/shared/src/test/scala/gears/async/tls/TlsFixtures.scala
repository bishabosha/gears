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

  /** A client that trusts `localhost`'s certificate, and speaks TLS 1.2 and nothing later. */
  val trustingOlder: TlsContext = trusting.olderOnly

  /** A server that is `localhost`, and `other.test` to a client that asks for that. */
  val localhostAndOther: TlsContext = localhost.identityFor("other.test", otherCertificate, otherKey)

  /** A client that trusts `localhost`'s certificate, and has that certificate as its own. */
  val clientWithCertificate: TlsContext = trusting.identity(localhostCertificate, localhostKey)

  /** A server that is `localhost`, and trusts that certificate of its clients. */
  val serverTrustingClients: TlsContext = localhost.trusting(localhostCertificate)

  /** A server that is `localhost`, and trusts another certificate of its clients. */
  val serverTrustingOtherClients: TlsContext = localhost.trusting(otherCertificate)
