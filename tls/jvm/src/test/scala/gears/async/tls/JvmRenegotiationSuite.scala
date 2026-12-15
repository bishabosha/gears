package gears.async.tls

import gears.async.Async
import gears.async.Future
import gears.async.default.given
import gears.async.streams.Scope

/** A peer that asks to negotiate a TLS 1.2 connection again, which the JDK's engine would do: the connection fails. */
class JvmRenegotiationSuite extends munit.FunSuite with TlsTestSupport:
  import TlsFixtures.*

  /** Has the engine of `connection` ask its peer to negotiate again, as nothing of a connection's does. */
  private def ask(connection: SecureConnection)(using Async): Unit =
    connection.asInstanceOf[Secured].asked(_.asInstanceOf[Platform.JsseEngine].renegotiate())

  private def refused(clientAsks: Boolean)(using Async.Spawn): Unit =
    val (near, far) = pair()
    Scope {
      val server = Tls.server(localhost)
      Scope {
        val client = Tls.client(trustingOlder)
        def asking(connection: SecureConnection): Unit =
          assertEquals(connection.version, "TLSv1.2")
          ask(connection)
          // What the other answers with is its end, or a failure of its own: no connection negotiated again.
          val answer = scala.util.Try(connection.readOrNull())
          assert(answer.isFailure || answer.get == null, answer)
        def asked(connection: SecureConnection): Unit =
          val refusal = intercept[TlsException](connection.readOrNull())
          assert(refusal.getMessage.contains("negotiate the connection again"), refusal.getMessage)
          // And it stays refused.
          intercept[TlsException](connection.readOrNull())
        val serving = Future(Scope { val c = server.secure(far); (if clientAsks then asked else asking) (c) })
        Scope { val c = client.secure(near, "localhost"); (if clientAsks then asking else asked) (c) }
        serving.await
      }
    }

  test("a client that asks to negotiate a TLS 1.2 connection again is refused") {
    Async.fromSync:
      refused(clientAsks = true)
  }

  test("a server that asks to negotiate a TLS 1.2 connection again is refused") {
    Async.fromSync:
      refused(clientAsks = false)
  }
