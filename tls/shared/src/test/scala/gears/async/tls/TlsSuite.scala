package gears.async.tls

import gears.async.Async
import gears.async.Future
import gears.async.UnboundedChannel
import gears.async.default.given
import gears.async.streams.ByteChunk
import gears.async.streams.Chunk
import gears.async.streams.net.Connection

import java.io.IOException
import java.nio.charset.StandardCharsets

/** TLS between a client and a server joined in memory: no socket, and so no backend. */
class TlsSuite extends munit.FunSuite:

  import TlsFixtures.*

  /** One end of a connection in memory: what it writes the other reads, in order, and an empty chunk is the end. */
  private final class MemoryConnection(in: UnboundedChannel[Chunk[Byte]], out: UnboundedChannel[Chunk[Byte]])
      extends Connection:
    private var ended = false
    @volatile var written = 0L
    def readOrNull()(using Async): Chunk[Byte] | Null =
      if ended then null
      else
        val chunk = in.read().toOption.get
        if chunk.isEmpty then
          ended = true
          null
        else chunk
    def write(bytes: Chunk[Byte])(using Async): Unit =
      written += bytes.size
      if bytes.nonEmpty then out.sendImmediately(bytes)
    def endOfOutput()(using Async): Unit = out.sendImmediately(Chunk.empty)

  private def pair(): (MemoryConnection, MemoryConnection) =
    val one = UnboundedChannel[Chunk[Byte]]()
    val other = UnboundedChannel[Chunk[Byte]]()
    (MemoryConnection(one, other), MemoryConnection(other, one))

  private def text(value: String): Chunk[Byte] = ByteChunk.wrap(value.getBytes(StandardCharsets.UTF_8))

  private def string(bytes: Chunk[Byte] | Null): String =
    new String(bytes.nn.toArray, StandardCharsets.UTF_8)

  /** Everything a connection gives until its end. */
  private def all(connection: Connection)(using Async): Array[Byte] =
    val out = new java.io.ByteArrayOutputStream
    var chunk = connection.readOrNull()
    while chunk != null do
      out.write(chunk.toArray)
      chunk = connection.readOrNull()
    out.toByteArray

  test("the library is OpenSSL 3 or later") {
    assert(Tls.library.startsWith("OpenSSL "), Tls.library)
    assert(Tls.library.drop(8).takeWhile(_ != '.').toInt >= 3, Tls.library)
  }

  test("a client and a server shake hands, agree on a protocol, and exchange bytes both ways") {
    Async.fromSync:
      val (near, far) = pair()
      Tls.server(localhost, protocols = Seq("h2", "http/1.1")).use { server =>
        Tls.client(protocols = Seq("http/1.1", "h2"), trust = trusting).use { client =>
          val serving = Future {
            server.secure(far).use { connection =>
              val heard = string(connection.readOrNull())
              connection.write(text(heard.reverse))
              (heard, connection.protocol, connection.version)
            }
          }
          val (answer, protocol, version, cipher) = client.secure(near, "localhost").use { connection =>
            connection.write(text("hello"))
            (string(connection.readOrNull()), connection.protocol, connection.version, connection.cipher)
          }
          assertEquals(answer, "olleh")
          assertEquals(serving.await, ("hello", Some("h2"), "TLSv1.3")) // the server's preference decides
          assertEquals(protocol, Some("h2"))
          assertEquals(version, "TLSv1.3")
          assert(cipher.nonEmpty)
        }
      }
  }

  test("what is written is encrypted, and what is read is what was written, however much") {
    Async.fromSync:
      val (near, far) = pair()
      val message = Array.tabulate[Byte](300_000)(i => (i * 31 + i / 1000).toByte)
      Tls.server(localhost).use { server =>
        Tls.client(trust = trusting).use { client =>
          val serving = Future(server.secure(far).use(all(_)))
          client.secure(near, "localhost").use { connection =>
            assertEquals(connection.protocol, None) // neither named any
            connection.write(ByteChunk.wrap(message))
            connection.endOfOutput()
            assertEquals(connection.readOrNull(), null) // the server ends its own as it is released
          }
          assert(java.util.Arrays.equals(serving.await, message))
          // More went underneath than was written, and not the bytes themselves.
          assert(near.written > message.length, near.written)
        }
      }
  }

  test("an end of output is the end of the peer's reads, and the other direction goes on") {
    Async.fromSync:
      val (near, far) = pair()
      Tls.server(localhost).use { server =>
        Tls.client(trust = trusting).use { client =>
          val serving = Future {
            server.secure(far).use { connection =>
              val heard = new String(all(connection), StandardCharsets.UTF_8)
              connection.write(text(s"heard $heard"))
              connection.endOfOutput()
              connection.endOfOutput() // once, however often
              intercept[IOException](connection.write(text("more")))
              heard
            }
          }
          client.secure(near, "localhost").use { connection =>
            connection.write(text("one "))
            connection.write(text("two"))
            connection.endOfOutput()
            assertEquals(new String(all(connection), StandardCharsets.UTF_8), "heard one two")
            assertEquals(connection.readOrNull(), null) // and again
          }
          assertEquals(serving.await, "one two")
        }
      }
  }

  test("chunks written at once from several futures each arrive whole") {
    Async.fromSync:
      val (near, far) = pair()
      val writers = 8
      val size = 40_000 // more than a record each
      Tls.server(localhost).use { server =>
        Tls.client(trust = trusting).use { client =>
          val serving = Future(server.secure(far).use(all(_)))
          client.secure(near, "localhost").use { connection =>
            val writing = (1 to writers).map { w =>
              Future(connection.write(ByteChunk.wrap(Array.fill[Byte](size)(w.toByte))))
            }
            writing.foreach(_.await)
            connection.endOfOutput()
          }
          val received = serving.await
          assertEquals(received.length, writers * size)
          // Each writer's bytes are one run, of the whole of its chunk.
          val runs = received.grouped(size).map(_.distinct.toList).toList
          assert(runs.forall(_.length == 1), runs)
          assertEquals(runs.flatten.map(_.toInt).sorted, (1 to writers).toList)
        }
      }
  }

  test("a server whose certificate is not trusted is refused") {
    Async.fromSync:
      val (near, far) = pair()
      Tls.server(localhost).use { server =>
        Tls.client(trust = Trust.Certificates(otherCertificate)).use { client =>
          val serving = Future(server.secure(far).use(_ => ()))
          val refused = intercept[TlsException](client.secure(near, "localhost").use(_ => ()))
          assert(refused.getMessage.contains("certificate"), refused.getMessage)
          near.endOfOutput()
          // The server is told why, by the alert the client left it.
          val told = serving.awaitResult
          assert(told.isFailure, told)
          assert(told.failed.get.isInstanceOf[TlsException], told)
        }
      }
  }

  test("a server that is not the one asked for is refused") {
    Async.fromSync:
      val (near, far) = pair()
      Tls.server(localhost).use { server =>
        Tls.client(trust = trusting).use { client =>
          val serving = Future(server.secure(far).use(_ => ()))
          val refused = intercept[TlsException](client.secure(near, "example.org").use(_ => ()))
          assert(refused.getMessage.contains("certificate"), refused.getMessage)
          near.endOfOutput()
          assert(serving.awaitResult.isFailure)
        }
      }
  }

  test("a client that speaks none of a server's protocols is refused") {
    Async.fromSync:
      val (near, far) = pair()
      Tls.server(localhost, protocols = Seq("h2")).use { server =>
        Tls.client(protocols = Seq("spdy/3"), trust = trusting).use { client =>
          val serving = Future(server.secure(far).use(_ => ()))
          intercept[TlsException](client.secure(near, "localhost").use(_ => ()))
          val refused = serving.awaitResult
          assert(refused.failed.get.isInstanceOf[TlsException], refused)
        }
      }
  }

  test("a connection closed underneath, without TLS's notice, fails the read") {
    Async.fromSync:
      val (near, far) = pair()
      Tls.server(localhost).use { server =>
        Tls.client(trust = trusting).use { client =>
          val serving = Future {
            server.secure(far).use { connection =>
              connection.write(text("part"))
              far.endOfOutput() // the transport's end, with nothing of TLS's before it
              connection.readOrNull() // until the client has gone
            }
          }
          client.secure(near, "localhost").use { connection =>
            assertEquals(string(connection.readOrNull()), "part")
            val cut = intercept[TlsException](connection.readOrNull())
            assert(cut.getMessage.contains("cut short"), cut.getMessage)
          }
          serving.awaitResult
        }
      }
  }

  test("a peer that does not speak TLS is refused") {
    Async.fromSync:
      val (near, far) = pair()
      Tls.client(trust = trusting).use { client =>
        far.write(text("HTTP/1.1 400 Bad Request\r\n\r\n"))
        intercept[TlsException](client.secure(near, "localhost").use(_ => ()))
      }
  }

  test("a certificate and a key that are not of each other make no server") {
    Async.fromSync:
      val mismatched = Identity(otherCertificate, localhost.privateKey)
      intercept[TlsException](Tls.server(mismatched).use(_ => ()))
      intercept[TlsException](Tls.server(Identity("not PEM", "not PEM")).use(_ => ()))
      intercept[TlsException](Tls.client(trust = Trust.Certificates("not PEM")).use(_ => ()))
  }
