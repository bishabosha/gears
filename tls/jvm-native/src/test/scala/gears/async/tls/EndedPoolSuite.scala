package gears.async.tls

import gears.async.Future
import gears.async.io.Io
import gears.async.io.testkit.BufferArena
import gears.async.io.testkit.MarkedBuffers
import gears.async.streams.Chunk
import gears.async.streams.Scope

import java.io.IOException

import TlsFixtures.*

/** Connections that go on after the client or the server that secured them, where those have an engine for each, over
  * buffers and a context that are freed with them.
  */
class EndedPoolSuite extends OverBackend with TlsTestSupport:

  test("a secured connection that outlives its server uses nothing that was the server's") {
    Io.run(using backend):
      val (near, far) = pair()
      Scope:
        val marked = new MarkedBuffers(BufferArena.open().allocate)
        val client = Tls.client(trusting)
        Scope { (outer: Scope) ?=>
          val (there, here) = Scope:
            val server = Tls.server(localhost)(using summon, marked)
            val there = Future(client.secure(near, "localhost")(using outer))
            val here = server.secure(far)(using outer)
            (there.await, here)
          val sent = far.written
          intercept[IOException](here.write(Chunk(1.toByte)))
          there.write(Chunk(2.toByte))
          intercept[IOException](here.readOrNull())
          assertEquals(far.written, sent)
          assertEquals(marked.writtenSince, 0)
        }
        // Nor was it as the connection was released.
        assertEquals(marked.writtenSince, 0)
  }
