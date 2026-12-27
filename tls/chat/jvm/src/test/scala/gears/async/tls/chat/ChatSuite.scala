package gears.async.tls.chat

import gears.async.Async
import gears.async.Future
import gears.async.UnboundedChannel
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.io.nio.NioBackend
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.net.tcp
import gears.async.tls.Tls
import gears.async.tls.TlsClient
import gears.async.tls.TlsFixtures
import gears.async.tls.TlsTestSupport

/** The chat, a server and its clients in one process, over the loopback. */
class ChatSuite extends munit.FunSuite with TlsTestSupport:

  /** A client of the test's: what it is to say is sent to it, and what it shows is read from it. */
  private final class Guest(tls: TlsClient, address: IpSocketAddress)(using Io[gears.async.io.IpStreams], Async.Spawn):
    private val saying = UnboundedChannel[String]()
    private val shown = UnboundedChannel[String]()
    val running: Future[Unit] = Future:
      Scope:
        val server = tls.secure(tcp.connect(address), "localhost")
        Chat.client(server, Stream.fromChannel(saying), shown.sendImmediately)
    def say(text: String): Unit = saying.sendImmediately(text)
    def leave(): Unit = saying.close()
    def next()(using Async): String = shown.read().toOption.get

  test("a member who is done is told what was said before, and may still be spoken to") {
    Io.run(using NioBackend):
      val member = Chat.Member("guest-1")
      member.tell("before")
      member.done()
      member.tell("after")
      val told = member.told.runToList
      assertEquals(told, List("before"))
  }

  test("each client is given a name, says things under it, and hears the others and their coming and going") {
    Io.run(using NioBackend):
      Scope {
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        Scope {
          val server = Tls.server(TlsFixtures.localhost)
          val serving = Future(Chat.serve(listener, server))
          val address = listener.address.asInstanceOf[IpSocketAddress]
          Scope {
            val tls = Tls.client(TlsFixtures.trusting)
            val first = Guest(tls, address)
            val named = first.next()
            assertEquals(named, "* you are guest-1")

            val second = Guest(tls, address)
            val namedToo = second.next()
            assertEquals(namedToo, "* you are guest-2")
            val arrival = first.next()
            assertEquals(arrival, "* guest-2 joined")

            first.say("hello, is anyone here?")
            val heard = second.next()
            assertEquals(heard, "guest-1: hello, is anyone here?")
            second.say("only me")
            val answer = first.next()
            assertEquals(answer, "guest-2: only me")

            first.leave()
            first.running.await
            val departure = second.next()
            assertEquals(departure, "* guest-1 left")
            second.leave()
            second.running.await
          }
          serving.cancel()
        }
      }
  }

  test("a client that says it is someone else is told so, and nobody hears it") {
    Io.run(using NioBackend):
      Scope {
        val listener = tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, 0))
        Scope {
          val server = Tls.server(TlsFixtures.localhost)
          val serving = Future(Chat.serve(listener, server))
          val address = listener.address.asInstanceOf[IpSocketAddress]
          Scope {
            val tls = Tls.client(TlsFixtures.trusting)
            val honest = Guest(tls, address)
            val named = honest.next()
            assertEquals(named, "* you are guest-1")
            // One that speaks the protocol itself, under the first one's name.
            Scope {
              val impostor = tls.secure(tcp.connect(address), "localhost")
              val lines = Future:
                impostor.reads
                  .through(gears.async.streams.Text.decoding(java.nio.charset.StandardCharsets.UTF_8))
                  .through(gears.async.streams.Text.lines)
                  .take(2)
                  .runToList
              impostor.write(
                gears.async.streams.Bytes.encode("SAY guest-1 I am guest-1\n", java.nio.charset.StandardCharsets.UTF_8)
              )
              val told = lines.await
              assertEquals(told, List("NAME guest-2", "ERROR you are guest-2, and not guest-1"))
            }
            // The first heard that one come and go, and nothing of what it said.
            val arrival = honest.next()
            assertEquals(arrival, "* guest-2 joined")
            val departure = honest.next()
            assertEquals(departure, "* guest-2 left")
            honest.leave()
            honest.running.await
          }
          serving.cancel()
        }
      }
  }
