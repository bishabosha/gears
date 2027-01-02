package gears.async.tls

import gears.async.Async
import gears.async.Future
import gears.async.UnboundedChannel
import gears.async.io.Interface
import gears.async.io.Io
import gears.async.streams.Bytes
import gears.async.streams.Scope
import gears.async.streams.net.Connection

import java.io.IOException
import java.nio.charset.StandardCharsets
import scala.concurrent.duration.*

/** TLS between a client and a server joined in memory, with no socket: a backend times what is timed. */
class TlsSuite extends OverBackend with TlsTestSupport:

  import TlsFixtures.*

  private def text(value: String): Bytes = Bytes.wrap(value.getBytes(StandardCharsets.UTF_8))

  private def string(bytes: Bytes | Null): String =
    new String(bytes.nn.toArray, StandardCharsets.UTF_8)

  /** Everything a connection gives until its end. */
  private def all(connection: Connection)(using Async): Array[Byte] =
    val out = new java.io.ByteArrayOutputStream
    var chunk = connection.readOrNull()
    while chunk != null do
      out.write(chunk.toArray)
      chunk = connection.readOrNull()
    out.toByteArray

  test("the library says what it is") {
    assert(Platform.library.nonEmpty)
  }

  /** `under`, whose next write waits where it begins once `hold` is called, until whoever waits is cancelled. */
  private final class Held(under: Connection) extends Connection:
    @volatile private var holding: Future.Promise[Unit] | Null = null
    val reached = Future.Promise[Unit]()
    def hold(): Unit = holding = Future.Promise[Unit]()
    def readOrNull()(using Async): Bytes | Null = under.readOrNull()
    def write(bytes: Bytes)(using Async): Unit =
      val gate = holding
      if gate != null then
        holding = null
        reached.complete(scala.util.Success(()))
        gate.asFuture.await
      under.write(bytes)
    def endOfOutput()(using Async): Unit = under.endOfOutput()
    def abandon(): Unit = under.abandon()
    def reset(): Unit = under.reset()
    def localAddress: gears.async.io.IpSocketAddress | gears.async.io.UnixAddress = under.localAddress
    def peerAddress: gears.async.io.IpSocketAddress | gears.async.io.UnixAddress = under.peerAddress
    def readWithin(limit: scala.concurrent.duration.FiniteDuration | Null): Unit = ()
    def readUntil(nanoTime: Long): Unit = ()
    def writeWithin(limit: scala.concurrent.duration.FiniteDuration | Null): Unit = ()

  test("a write that is cancelled before it is sent is not lost to those that follow it") {
    Io.run(using backend):
      val (near, far) = pair()
      Scope {
        val server = Tls.server(localhost)
        Scope {
          val client = Tls.client(trusting)
          val held = new Held(near)
          val serving = Future {
            Scope {
              val connection = server.secure(far)
              val heard = new StringBuilder
              while heard.length < "first, second".length do heard ++= string(connection.readOrNull())
              heard.toString
            }
          }
          Scope {
            val connection = client.secure(held, "localhost")
            // Encrypted, and cancelled where it would be sent.
            held.hold()
            val first = Future(connection.write(text("first, ")))
            held.reached.asFuture.await
            first.cancel()
            first.awaitResult
            connection.write(text("second"))
            val heard = serving.awaitResult
            assertEquals(heard, scala.util.Success("first, second"))
          }
        }
      }
  }

  /** `under`, whose peer takes a write after 3 s once it is `slow`, where the write is given that long: which nothing
    * waits for.
    */
  private final class Slow(under: Connection) extends Connection:
    @volatile var slow = false
    @volatile var cut = false
    @volatile private var limit: FiniteDuration | Null = null
    def readOrNull()(using Async): Bytes | Null = under.readOrNull()
    def write(bytes: Bytes)(using Async): Unit =
      val allowed = limit
      if slow && allowed != null && allowed < 3.seconds then
        throw new java.util.concurrent.TimeoutException(s"nothing taken within $allowed")
      under.write(bytes)
    def endOfOutput()(using Async): Unit = under.endOfOutput()
    def abandon(): Unit = ()
    def reset(): Unit = cut = true
    def localAddress: gears.async.io.IpSocketAddress | gears.async.io.UnixAddress = under.localAddress
    def peerAddress: gears.async.io.IpSocketAddress | gears.async.io.UnixAddress = under.peerAddress
    def readWithin(limit: FiniteDuration | Null): Unit = ()
    def readUntil(nanoTime: Long): Unit = ()
    def writeWithin(limit: FiniteDuration | Null): Unit = this.limit = limit
    override private[async] def writeLimit: FiniteDuration | Null = limit

  test(
    "a connection that is released gives its peer the time writes have to take TLS's end, and 2 s where they have none"
  ) {
    Io.run(using backend):
      for (limit, whole) <- List[(FiniteDuration | Null, Boolean)]((30.seconds, true), (null, false)) do
        val (near, far) = pair()
        Scope:
          val server = Tls.server(localhost)
          val client = Tls.client(trusting)
          val serving = Future(Scope(string(Bytes.wrap(all(server.secure(far))))))
          val slow = new Slow(near)
          Scope:
            val connection = client.secure(slow, "localhost")
            connection.writeWithin(limit)
            connection.write(text("all of it"))
            slow.slow = true
          near.endOfOutput() // the connection's own, which TLS's is not
          val heard = serving.awaitResult
          assertEquals(slow.cut, !whole, s"given $limit")
          if whole then assertEquals(heard, scala.util.Success("all of it"))
          else assert(heard.isFailure, s"what was cut short was read as whole: $heard")
  }

  test("a client and a server shake hands, agree on a protocol, and exchange bytes both ways") {
    Io.run(using backend):
      val (near, far) = pair()
      Scope {
        val server = Tls.server(localhost.protocols("h2", "http/1.1"))
        Scope {
          val client = Tls.client(trusting.protocols("http/1.1", "h2"))
          val serving = Future {
            Scope {
              val connection = server.secure(far)
              val heard = string(connection.readOrNull())
              connection.write(text(heard.reverse))
              (heard, connection.protocol, connection.version)
            }
          }
          val (answer, protocol, version, cipher) = Scope {
            val connection = client.secure(near, "localhost")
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
    Io.run(using backend):
      val (near, far) = pair()
      val message = Array.tabulate[Byte](300_000)(i => (i * 31 + i / 1000).toByte)
      Scope {
        val server = Tls.server(localhost)
        Scope {
          val client = Tls.client(trusting)
          val serving = Future(Scope(all(server.secure(far))))
          Scope {
            val connection = client.secure(near, "localhost")
            assertEquals(connection.protocol, None) // neither named any
            connection.write(Bytes.wrap(message))
            connection.endOfOutput()
            assertEquals(connection.readOrNull(), null) // the server ends its own as it is released
          }
          val heard = serving.await
          assert(java.util.Arrays.equals(heard, message))
          // More went underneath than was written, and not the bytes themselves.
          assert(near.written > message.length, near.written)
        }
      }
  }

  test("an end of output is the end of the peer's reads, and the other direction goes on") {
    Io.run(using backend):
      val (near, far) = pair()
      Scope {
        val server = Tls.server(localhost)
        Scope {
          val client = Tls.client(trusting)
          val serving = Future {
            Scope {
              val connection = server.secure(far)
              val heard = new String(all(connection), StandardCharsets.UTF_8)
              connection.write(text(s"heard $heard"))
              connection.endOfOutput()
              connection.endOfOutput() // once, however often
              intercept[IOException](connection.write(text("more")))
              heard
            }
          }
          Scope {
            val connection = client.secure(near, "localhost")
            connection.write(text("one "))
            connection.write(text("two"))
            connection.endOfOutput()
            assertEquals(new String(all(connection), StandardCharsets.UTF_8), "heard one two")
            assertEquals(connection.readOrNull(), null) // and again
            // What the handshake settled is still said once both ends have ended.
            assertEquals(connection.version, "TLSv1.3")
            assert(connection.cipher.nonEmpty)
            assertEquals(connection.protocol, None)
          }
          assertEquals(serving.await, "one two")
        }
      }
  }

  test("chunks written at once from several futures each arrive whole") {
    Io.run(using backend):
      val (near, far) = pair()
      val writers = 8
      val size = 40_000 // more than a record each
      Scope {
        val server = Tls.server(localhost)
        Scope {
          val client = Tls.client(trusting)
          val serving = Future(Scope(all(server.secure(far))))
          Scope {
            val connection = client.secure(near, "localhost")
            val writing = (1 to writers).map { w =>
              Future(connection.write(Bytes.wrap(Array.fill[Byte](size)(w.toByte))))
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
    Io.run(using backend):
      val (near, far) = pair()
      Scope {
        val server = Tls.server(localhost)
        Scope {
          val client = Tls.client(trustingAnother)
          val serving = Future(Scope { server.secure(far); () })
          val refused = intercept[TlsException](Scope { client.secure(near, "localhost"); () })
          assert(refused.getMessage.contains("certificate"), refused.getMessage)
          near.endOfOutput()
          // The server is told: why, where the client's library leaves an alert, and else by the end.
          val told = serving.awaitResult
          assert(told.isFailure, told)
          assert(told.failed.get.isInstanceOf[TlsException], told)
        }
      }
  }

  test("a server that is not the one asked for is refused") {
    Io.run(using backend):
      val (near, far) = pair()
      Scope {
        val server = Tls.server(localhost)
        Scope {
          val client = Tls.client(trusting)
          val serving = Future(Scope { server.secure(far); () })
          val refused = intercept[TlsException](Scope { client.secure(near, "example.org"); () })
          assert(refused.getMessage.contains("certificate"), refused.getMessage)
          near.endOfOutput()
          val served = serving.awaitResult
          assert(served.isFailure)
        }
      }
  }

  test("a server that requires a certificate of its clients takes a client whose certificate it trusts") {
    Io.run(using backend):
      val (near, far) = pair()
      Scope {
        val server = Tls.server(serverTrustingClients.requiringClientCertificate)
        Scope {
          val client = Tls.client(clientWithCertificate)
          val serving = Future {
            Scope {
              val connection = server.secure(far)
              val heard = string(connection.readOrNull())
              connection.write(text(heard.reverse))
              (heard, connection.peerCertificate.map(_.toSeq))
            }
          }
          val servers = Scope {
            val connection = client.secure(near, "localhost")
            connection.write(text("hello"))
            assertEquals(string(connection.readOrNull()), "olleh")
            connection.peerCertificate.map(_.toSeq)
          }
          val (heard, clients) = serving.await
          assertEquals(heard, "hello")
          // Each end has the other's certificate, as it is encoded: here they are the one certificate.
          assertEquals(clients, Some(encoded(TlsPems.localhostCertificate)))
          assertEquals(servers, Some(encoded(TlsPems.localhostCertificate)))
        }
      }
  }

  test("a client that was asked for no certificate has given none") {
    Io.run(using backend):
      val (near, far) = pair()
      Scope {
        val server = Tls.server(localhost)
        Scope {
          val client = Tls.client(clientWithCertificate)
          val serving = Future {
            Scope {
              val connection = server.secure(far)
              connection.write(text(string(connection.readOrNull())))
              connection.peerCertificate.map(_.toSeq)
            }
          }
          Scope {
            val connection = client.secure(near, "localhost")
            connection.write(text("hello"))
            assertEquals(string(connection.readOrNull()), "hello")
          }
          assertEquals(serving.await, None)
        }
      }
  }

  /** The first certificate of `pem`, as it is encoded. */
  private def encoded(pem: String): Seq[Byte] =
    val lines = pem.linesIterator.map(_.trim).dropWhile(!_.startsWith("-----BEGIN")).drop(1)
    java.util.Base64.getDecoder.decode(lines.takeWhile(!_.startsWith("-----END")).mkString).toSeq

  /** What a client is told by a server that refused its certificate, or its lack of one: its handshake fails, or, as
    * with TLS 1.3, its next read does.
    */
  private def refusedByServer(serverContext: TlsContext, clientContext: TlsContext)(using
      Io[Interface],
      Async.Spawn
  ): Unit =
    val (near, far) = pair()
    Scope {
      val server = Tls.server(serverContext.requiringClientCertificate)
      Scope {
        val client = Tls.client(clientContext)
        val serving = Future(Scope { server.secure(far); () })
        val told = intercept[TlsException]:
          Scope {
            val connection = client.secure(near, "localhost")
            val refused = serving.awaitResult
            assert(refused.isFailure, refused)
            assert(refused.failed.get.isInstanceOf[TlsException], refused)
            assert(refused.failed.get.getMessage.toLowerCase.contains("certificate"), refused)
            // The end underneath, as of a server that closes what it refused: for a library that sent no alert.
            far.endOfOutput()
            connection.readOrNull()
          }
        assert(told.getMessage.nonEmpty)
      }
    }

  // The helper is called within the test's own `Io.run`, whose result is the test's: on Scala.js that is what
  // the suite waits for, and a failure in one that was dropped would not be seen.
  test("a server that requires a certificate of its clients refuses a client that has none") {
    Io.run(using backend):
      refusedByServer(serverTrustingClients, trusting)
  }

  test("a server that requires a certificate of its clients refuses a client whose certificate it does not trust") {
    Io.run(using backend):
      refusedByServer(serverTrustingOtherClients, clientWithCertificate)
  }

  test("a server that does not require a certificate takes a client that has one") {
    Io.run(using backend):
      val (near, far) = pair()
      Scope {
        val server = Tls.server(localhost)
        Scope {
          val client = Tls.client(clientWithCertificate)
          val serving = Future(Scope { val connection = server.secure(far); string(connection.readOrNull()) })
          Scope(client.secure(near, "localhost").write(text("hello")))
          assertEquals(serving.await, "hello")
        }
      }
  }

  test("with TLS 1.3 the end that hears the other's end of output goes on writing, whichever it is") {
    Io.run(using backend):
      val (near, far) = pair()
      Scope {
        val server = Tls.server(localhost)
        Scope {
          val client = Tls.client(trusting)
          val serving = Future {
            Scope {
              val connection = server.secure(far)
              connection.write(text("first"))
              connection.endOfOutput()
              new String(all(connection), StandardCharsets.UTF_8)
            }
          }
          Scope {
            val connection = client.secure(near, "localhost")
            assertEquals(new String(all(connection), StandardCharsets.UTF_8), "first")
            connection.write(text("after the end"))
            connection.endOfOutput()
          }
          assertEquals(serving.await, "after the end")
        }
      }
  }

  /** With TLS 1.2, what the end that hears the other's end of output can do: read to it, and write no more. `first` is
    * the end that ends its output, of the two a server and a client that speaks nothing later make.
    */
  private def endedTogether(firstIsClient: Boolean)(using Io[Interface], Async.Spawn): Unit =
    val (near, far) = pair()
    Scope {
      val server = Tls.server(localhost)
      Scope {
        val client = Tls.client(trustingOlder)
        def first(connection: SecureConnection)(using Async): Unit =
          assertEquals(connection.version, "TLSv1.2")
          connection.write(text("first"))
          connection.endOfOutput()
          // The other's end answers, with nothing before it.
          assertEquals(connection.readOrNull(), null)
        def second(connection: SecureConnection)(using Async): Unit =
          assertEquals(connection.version, "TLSv1.2")
          assertEquals(new String(all(connection), StandardCharsets.UTF_8), "first")
          val refused = intercept[IOException](connection.write(text("after the end")))
          assert(refused.getMessage.contains("TLS 1.2"), refused.getMessage)
          connection.endOfOutput() // which is no failure, and ends what is underneath
        val serving = Future(Scope { val c = server.secure(far); if firstIsClient then second(c) else first(c) })
        Scope { val c = client.secure(near, "localhost"); if firstIsClient then first(c) else second(c) }
        serving.await
      }
    }

  test("with TLS 1.2 a client's end of output ends the server's too") {
    Io.run(using backend):
      endedTogether(firstIsClient = true)
  }

  test("with TLS 1.2 a server's end of output ends the client's too") {
    Io.run(using backend):
      endedTogether(firstIsClient = false)
  }

  test("a server of several names is to each client the one it asks for") {
    Io.run(using backend):
      Scope {
        val server = Tls.server(localhostAndOther)
        val asked = List("localhost" -> trusting, "other.test" -> trustingAnother, "OTHER.test" -> trustingAnother)
        for (name, trusted) <- asked do
          val (near, far) = pair()
          Scope {
            val client = Tls.client(trusted)
            val serving = Future(Scope { val connection = server.secure(far); string(connection.readOrNull()) })
            Scope(client.secure(near, name).write(text(name)))
            assertEquals(serving.await, name)
          }
        // And not another: a client that asks for one is not given the other's certificate.
        val (near, far) = pair()
        Scope {
          val client = Tls.client(trustingAnother)
          val serving = Future(Scope { server.secure(far); () })
          intercept[TlsException](Scope { client.secure(near, "localhost"); () })
          near.endOfOutput()
          val told = serving.awaitResult
          assert(told.isFailure, told)
        }
      }
  }

  test("a client that speaks none of a server's protocols is refused") {
    Io.run(using backend):
      val (near, far) = pair()
      Scope {
        val server = Tls.server(localhost.protocols("h2"))
        Scope {
          val client = Tls.client(trusting.protocols("spdy/3"))
          val serving = Future(Scope { server.secure(far); () })
          intercept[TlsException](Scope { client.secure(near, "localhost"); () })
          val refused = serving.awaitResult
          assert(refused.failed.get.isInstanceOf[TlsException], refused)
        }
      }
  }

  test("a connection closed underneath, without TLS's notice, fails the read") {
    Io.run(using backend):
      val (near, far) = pair()
      Scope {
        val server = Tls.server(localhost)
        Scope {
          val client = Tls.client(trusting)
          val serving = Future {
            Scope {
              val connection = server.secure(far)
              connection.write(text("part"))
              far.endOfOutput() // the transport's end, with nothing of TLS's before it
              connection.readOrNull() // until the client has gone
            }
          }
          Scope {
            val connection = client.secure(near, "localhost")
            assertEquals(string(connection.readOrNull()), "part")
            val cut = intercept[TlsException](connection.readOrNull())
            assert(cut.getMessage.contains("cut short"), cut.getMessage)
          }
          serving.awaitResult
        }
      }
  }

  test("a peer that does not speak TLS is refused") {
    Io.run(using backend):
      val (near, far) = pair()
      Scope {
        val client = Tls.client(trusting)
        far.write(text("HTTP/1.1 400 Bad Request\r\n\r\n"))
        intercept[TlsException](Scope { client.secure(near, "localhost"); () })
      }
  }

  test(
    "bytes written from a buffer and read as they are lent are what was written, over a connection that has no buffers"
  ) {
    Io.run(using backend):
      val (near, far) = pair()
      val message = Array.tabulate[Byte](100_000)(i => (i * 7 + i / 300).toByte)
      Scope {
        val server = Tls.server(localhost)
        Scope {
          val client = Tls.client(trusting)
          val serving = Future {
            Scope {
              val connection = server.secure(far)
              val out = new java.io.ByteArrayOutputStream
              val keeping: java.nio.ByteBuffer => Unit = lent =>
                val bytes = new Array[Byte](lent.remaining)
                lent.get(bytes)
                out.write(bytes)
              while connection.readBuffer(keeping) do ()
              out.toByteArray
            }
          }
          Scope {
            val connection = client.secure(near, "localhost")
            val src =
              java.nio.ByteBuffer.wrap(message, 10, message.length - 10) // from a position that is not its start
            connection.writeBuffer(src)
            assertEquals(src.remaining, 0)
            connection.endOfOutput()
          }
          val heard = serving.await
          assert(java.util.Arrays.equals(heard, message.drop(10)))
        }
      }
  }

  private def fails(connection: Connection)(using Async): Unit =
    val read = scala.util.Try(connection.readOrNull())
    assert(read.failed.toOption.exists(_.isInstanceOf[IOException]), s"read: $read")
    val written = scala.util.Try(connection.write(text("late")))
    assert(written.failed.toOption.exists(_.isInstanceOf[IOException]), s"written: $written")

  test("a client that ends with a connection of its own open in a scope that ends later ends it, and says so") {
    Io.run(using backend):
      val io = summon[Io[Interface]]
      val (near, far) = pair()
      Scope: (_, going) ?=>
        val server = Tls.server(localhost)
        val serving = Future(scala.util.Try(Scope(string(Bytes.wrap(all(server.secure(far)))))))
        val ended = Scope: (longer, _) ?=>
          var stray: Connection | Null = null
          val ending = Future(Scope {
            val connection = Tls.client(trusting).secure(near, "localhost")(using longer)
            connection.write(text("early"))
            stray = connection
          })(using going, going)
          val until = System.nanoTime() + 5_000_000_000L
          while ending.poll().isEmpty && System.nanoTime() < until do io.sleep(10)
          val ended = ending.poll()
          if ended.isDefined then fails(stray.nn)
          ended
        assert(
          ended.exists(_.failed.toOption.exists(_.isInstanceOf[IllegalStateException])),
          s"the client's end: $ended"
        )
        val heard = serving.await
        assertEquals(heard, scala.util.Success("early")) // its peer was told the end
  }

  test("a connection whose scope has ended fails whoever still uses it") {
    Io.run(using backend):
      val (near, far) = pair()
      Scope:
        val server = Tls.server(localhost)
        val client = Tls.client(trusting)
        val serving = Future(Scope(server.secure(far).readOrNull()))
        val connection = Scope(client.secure(near, "localhost"))
        val heard = serving.awaitResult
        assertEquals(heard, scala.util.Success(null))
        fails(connection)
  }
