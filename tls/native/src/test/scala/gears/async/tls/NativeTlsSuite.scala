package gears.async.tls

import gears.async.io.eventpolling.EventPollingBackend

/** Over the system's event poller. */
class EventPollingTlsSuite extends TlsOverTcpSuite(EventPollingBackend)

class OpenSslSuite extends munit.FunSuite:

  test("the library is OpenSSL 3 or 4") {
    println(s"gears-tls runs with ${Tls.library}") // which of them a run was of, for whoever reads its output
    assert(Tls.library.startsWith("OpenSSL "), Tls.library)
    val major = Tls.library.drop(8).takeWhile(_ != '.').toInt
    assert(major == 3 || major == 4, Tls.library)
  }
