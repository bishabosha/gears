package gears.async.tls

import gears.async.io.eventpolling.EventPollingBackend

/** Over the system's event poller. */
class EventPollingTlsSuite extends TlsOverTcpSuite(EventPollingBackend)

class OpenSslSuite extends munit.FunSuite:

  test("the library is OpenSSL 3 or later") {
    assert(Tls.library.startsWith("OpenSSL "), Tls.library)
    assert(Tls.library.drop(8).takeWhile(_ != '.').toInt >= 3, Tls.library)
  }
