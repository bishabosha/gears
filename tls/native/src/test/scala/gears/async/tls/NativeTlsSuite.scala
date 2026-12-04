package gears.async.tls

import gears.async.io.eventpolling.EventPollingBackend

/** Over the system's event poller. */
class EventPollingTlsSuite extends TlsOverTcpSuite(EventPollingBackend)

class OpenSslSuite extends munit.FunSuite:

  test("the library is OpenSSL 3 or later") {
    assert(Tls.library.startsWith("OpenSSL "), Tls.library)
    assert(Tls.library.drop(8).takeWhile(_ != '.').toInt >= 3, Tls.library)
  }

  test("a certificate and a key that are not of each other make no server, and nor does text that is not PEM") {
    import gears.async.Async
    import gears.async.default.given
    Async.fromSync:
      val mismatched = TlsContext.identity(TlsPems.otherCertificate, TlsPems.localhostKey)
      intercept[TlsException](Tls.server(mismatched).use(_ => ()))
      intercept[TlsException](Tls.server(TlsContext.identity("not PEM", "not PEM")).use(_ => ()))
      intercept[TlsException](Tls.server(TlsContext.system).use(_ => ()))
      intercept[TlsException](Tls.client(TlsContext.trusting("not PEM")).use(_ => ()))
  }
