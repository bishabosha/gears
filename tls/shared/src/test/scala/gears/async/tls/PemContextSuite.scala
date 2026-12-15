package gears.async.tls

import gears.async.Async
import gears.async.default.given
import gears.async.streams.Scope

/** Contexts made of PEM text that is not what it should be. */
class PemContextSuite extends munit.FunSuite with TlsTestSupport:

  test("a certificate and a key that are not of each other make no server, and nor does text that is not PEM") {
    Async.fromSync:
      intercept[TlsException]:
        Scope { Tls.server(TlsContext.identity(TlsPems.otherCertificate, TlsPems.localhostKey)); () }
      intercept[TlsException](Scope { Tls.server(TlsContext.identity("not PEM", "not PEM")); () })
      intercept[TlsException](Scope { Tls.server(TlsContext.system); () })
      intercept[TlsException]:
        val another = TlsFixtures.localhost.identityFor("other.test", TlsPems.otherCertificate, TlsPems.localhostKey)
        Scope { Tls.server(another); () }
      intercept[TlsException](Scope { Tls.client(TlsContext.trusting("not PEM")); () })
  }
