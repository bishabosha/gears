package gears.async.tls

import gears.async.Async
import gears.async.Future
import gears.async.io.Interface
import gears.async.io.Io
import gears.async.streams.Scope

import scala.scalajs.js

/** A peer that asks to negotiate a TLS 1.2 connection again, which Node would do: it is told no. The peer that asks is
  * a connection of a secure context of the suite's own, which does not refuse to, as those made by `TlsContext` do.
  */
class NodeRenegotiationSuite extends OverBackend with TlsTestSupport:
  import TlsPems.*

  private def own(options: js.Dynamic): TlsContext =
    options.maxVersion = "TLSv1.2"
    TlsContext(NodeTls.createSecureContext(options.asInstanceOf[js.Object]))

  private def refused(clientAsks: Boolean)(using Io[Interface], Async.Spawn): Unit =
    val (near, far) = pair()
    val serverContext =
      if clientAsks then TlsFixtures.localhost
      else own(js.Dynamic.literal(cert = localhostCertificate, key = localhostKey))
    val clientContext =
      if clientAsks then own(js.Dynamic.literal(ca = localhostCertificate)) else TlsFixtures.trusting
    Scope {
      val server = Tls.server(serverContext)
      Scope {
        val client = Tls.client(clientContext)
        // Each ends what is underneath as it is done, as one that closes does: the other is not left waiting.
        def asking(connection: SecureConnection, under: MemoryConnection)(using Async): Unit =
          assertEquals(connection.version, "TLSv1.2")
          try intercept[TlsException](connection.asInstanceOf[NodeSecured].renegotiate())
          finally under.endOfOutput()
        def asked(connection: SecureConnection, under: MemoryConnection)(using Async): Unit =
          // The end, or a failure, as the peer takes the refusal: no connection negotiated again.
          try
            val answer = scala.util.Try(connection.readOrNull())
            assert(answer.isFailure || answer.get == null, answer)
          finally under.endOfOutput()
        val serving = Future(Scope { val c = server.secure(far); if clientAsks then asked(c, far) else asking(c, far) })
        Scope { val c = client.secure(near, "localhost"); if clientAsks then asking(c, near) else asked(c, near) }
        serving.await
      }
    }

  test("a client that asks to negotiate a TLS 1.2 connection again is refused") {
    Io.run(using backend):
      refused(clientAsks = true)
  }

  test("a server that asks to negotiate a TLS 1.2 connection again is refused") {
    Io.run(using backend):
      refused(clientAsks = false)
  }
