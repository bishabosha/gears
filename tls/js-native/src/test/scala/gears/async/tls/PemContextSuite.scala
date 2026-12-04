package gears.async.tls

import gears.async.Async
import gears.async.default.given

/** Contexts made of PEM text, where the platform's library takes that. */
class PemContextSuite extends munit.FunSuite with TlsTestSupport:

  test("a certificate and a key that are not of each other make no server, and nor does text that is not PEM") {
    Async.fromSync:
      intercept[TlsException]:
        Tls.server(TlsContext.identity(TlsPems.otherCertificate, TlsPems.localhostKey)).use(_ => ())
      intercept[TlsException](Tls.server(TlsContext.identity("not PEM", "not PEM")).use(_ => ()))
      intercept[TlsException](Tls.server(TlsContext.system).use(_ => ()))
      intercept[TlsException](Tls.client(TlsContext.trusting("not PEM")).use(_ => ()))
  }
