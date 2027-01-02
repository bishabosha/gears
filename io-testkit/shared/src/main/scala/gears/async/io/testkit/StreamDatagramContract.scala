package gears.async.io
package testkit

import gears.async.Async
import gears.async.Future
import gears.async.streams.Alarm
import gears.async.streams.Bytes
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.net.Datagram
import gears.async.streams.net.udp
import gears.async.withTimeout
import gears.async.withTimeoutOption

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.util.concurrent.TimeoutException
import scala.concurrent.duration.*
import scala.util.Failure
import scala.util.Success

/** The streams' datagram sockets (`gears.async.streams.net.udp`) over a backend with IP datagram sockets, on the
  * loopback, where a packet sent is a packet received.
  */
trait StreamDatagramContract extends ContractSuite {
  val backend: Backend { type Interface <: IpDatagrams }

  /** How long anything here waits for a packet that should come. */
  private val Limit = 5.seconds

  private given StreamApp.IoSupport:
    object console extends Console:
      def printLine(msg: String)(using Async): Unit = ()
      def input: gears.async.streams.Stream[gears.async.streams.Bytes] = gears.async.streams.Stream.empty
      def charset: java.nio.charset.Charset = java.nio.charset.StandardCharsets.UTF_8
    def buffers()(using Scope, Async): Int => ByteBuffer =
      BufferArena.open().allocate

  private val loopback = IpSocketAddress(IpAddress.IPv4Loopback, 0)

  private def packet(text: String): Bytes = Bytes.encode(text, StandardCharsets.UTF_8)
  private def message(bytes: Bytes): String = bytes.decode(StandardCharsets.UTF_8)

  /** Runs an echo server, each packet through the socket's own pipe back to its sender, for `body`, which is given its
    * address.
    */
  private def echoing[T](io: Io[backend.Interface])(body: IpSocketAddress => T)(using Async.Spawn): T = {
    val bound = Future.Promise[IpSocketAddress]()
    val server = Future {
      try
        Scope {
          val socket = udp.bind(loopback)(using io)
          bound.complete(Success(socket.address))
          socket.receives.through(socket.sends).foreachDrop
        }
      catch
        case e: Throwable =>
          bound.complete(Failure(e)) // if it never bound; ignored if it had
          throw e
    }
    try body(bound.asFuture.await)
    finally {
      server.cancel()
      server.awaitResult
    }
  }

  test("a bound socket's packets are a stream put through its own pipe: each goes back to whoever sent it") {
    running { io ?=>
      echoing(io) { address =>
        assert(address.port != 0, "the socket does not know the port it got")
        def exchange(messages: List[String])(using Async): List[String] =
          Scope {
            val socket = udp.connect(address)(using io)
            assertEquals(socket.peer, address)
            val sending = Stream(messages.map(packet)*).through(socket.sends)
            socket.receives.take(messages.length).map(message).concurrently(sending).timeout(Limit)(using io).runToList
          }
        val one = Future(exchange(List("a1", "a2", "a3")))
        val other = Future(exchange(List("b1", "b2", "b3")))
        // Each client hears its own packets alone, as many as it sent.
        assertEquals(one.await.sorted, List("a1", "a2", "a3"))
        assertEquals(other.await.sorted, List("b1", "b2", "b3"))
      }
    }
  }

  test("a packet comes whole and with its sender, an empty one too, and one beyond the socket's size is not sent") {
    running { io ?=>
      Scope {
        val a = udp.bind(loopback, maxPacketSize = 1024)(using io)
        Scope {
          val b = udp.bind(loopback, maxPacketSize = 1024)(using io)
          assertEquals(a.maxPacketSize, 1024)
          withTimeout(Limit) {
            val full = "x" * 1024
            a.send(Datagram(b.address, packet(full)))
            val first = b.receive()
            assertEquals(first.remote, a.address)
            assertEquals(message(first.bytes), full)
            a.send(Datagram(b.address, Bytes.empty))
            val second = b.receive()
            assertEquals(second.remote, a.address)
            assertEquals(second.bytes.size, 0)
            // Refused before anything is sent: what follows is the next packet, not a part of this one.
            val refused = intercept[IllegalArgumentException](a.send(Datagram(b.address, packet("x" * 1025))))
            assert(refused.getMessage.contains("1025"), refused.getMessage)
            b.send(Datagram(a.address, packet("back")))
            val third = a.receive()
            assertEquals(third.remote, b.address)
            assertEquals(message(third.bytes), "back")
          }(using io)
        }
      }
    }
  }

  test("a client's sockets share its buffers: as many at once as it has them for, the next when one is released") {
    running { io ?=>
      echoing(io) { address =>
        def exchange(socket: gears.async.streams.net.ConnectedDatagramSocket[IpSocketAddress], text: String)(using
            Async
        ): String =
          withTimeout(Limit) {
            socket.send(packet(text))
            message(socket.receive())
          }(using io)
        Scope {
          val client = udp.client(sockets = 1, maxPacketSize = 512)(using io)
          val release = Future.Promise[Unit]()
          val first = Future(Scope {
            val socket = client.connect(address)
            assertEquals(socket.maxPacketSize, 512)
            val reply = exchange(socket, "first")
            release.asFuture.await
            reply
          })
          settle(io)
          val second = Future(Scope(exchange(client.connect(address), "second")))
          settle(io)
          assert(second.poll().isEmpty, "a second socket of one was open at once")
          release.complete(Success(()))
          assertEquals(List(first, second).map(_.await), List("first", "second"))
          // One after another, the same buffers again.
          for i <- 1 to 5 do assertEquals(Scope(exchange(client.connect(address), s"again $i")), s"again $i")
        }
      }
    }
  }

  test("a client's socket has a buffer to send from, whatever others are asked for") {
    running { io ?=>
      echoing(io) { address =>
        Scope {
          val client = udp.client(sockets = 1, maxPacketSize = 512)(using io)
          val release = Future.Promise[Unit]()
          val opened = Future.Promise[Unit]()
          val first = Future(Scope {
            val socket = client.connect(address)
            opened.complete(Success(()))
            release.asFuture.await
            withTimeout(Limit) {
              socket.send(packet("first"))
              message(socket.receive())
            }(using io)
          })
          opened.asFuture.await
          // Asked for before the first has sent anything.
          val second = Future(Scope(client.connect(address).maxPacketSize))
          settle(io)
          val early = second.poll().isDefined
          release.complete(Success(()))
          assertEquals(first.await, "first")
          assertEquals(second.await, 512)
          assert(!early, "a second socket of one was open at once")
        }
      }
    }
  }

  test("a socket that hears nothing is stopped by its time, and closed: its address can be bound again") {
    running { io ?=>
      Scope {
        val silent = udp.bind(loopback)(using io)
        var local: IpSocketAddress | Null = null
        val outcome =
          try
            Scope {
              val socket = udp.connect(silent.address)(using io)
              local = socket.address
              socket.receives.timeout(200.millis)(using io).runToList
            }
            "ended"
          catch case _: TimeoutException => "timed out"
        assertEquals(outcome, "timed out")
        // The socket was released as its use failed: nothing holds its port.
        val again = Scope(udp.bind(local.nn)(using io).address)
        assertEquals(again, local.nn)
      }
    }
  }

  test("an alarm's expiries follow its deadline as it is moved, by whoever takes them and from elsewhere") {
    running { io ?=>
      val start = System.nanoTime()
      val alarm = Alarm(start + 50.millis.toNanos)(using io)
      // Each expiry moves the deadline on as it is taken: the next is waited for at the new one.
      val at = withTimeout(Limit) {
        alarm.expiries
          .map { _ =>
            val now = System.nanoTime()
            alarm.moveTo(now + 50.millis.toNanos)
            (now - start) / 1_000_000
          }
          .take(3)
          .runToList
      }(using io)
      assert(at(0) >= 50 && at(1) >= 100 && at(2) >= 150, s"expiries at $at ms")
      // Moved from elsewhere, while it is waited on: far off, then to now.
      alarm.moveTo(System.nanoTime() + 1.minute.toNanos)
      val waiting = Future(withTimeoutOption(Limit)(alarm.expiries.take(1).runToList)(using io))
      settle(io)
      assert(waiting.poll().isEmpty, "it expired a minute early")
      alarm.moveTo(System.nanoTime())
      assertEquals(waiting.await, Some(List(())))
    }
  }

  test("a client that ends with a socket of its own open in a scope that ends later closes it, and says so") {
    running { io ?=>
      Scope { (_, going) ?=>
        val peer = udp.bind(loopback)(using io)
        val (ended, sent) = Scope { (longer, _) ?=>
          var stray: gears.async.streams.net.ConnectedDatagramSocket[IpSocketAddress] | Null = null
          val ending = Future(Scope {
            val socket = udp.client(1).connect(peer.address)(using longer)
            socket.send(packet("early"))
            stray = socket
          })(using going, going)
          val until = System.nanoTime() + 5.seconds.toNanos
          while ending.poll().isEmpty && System.nanoTime() < until do io.sleep(10)
          val ended = ending.poll()
          // Only then: a client that waits for the socket has taken what a send would wait for.
          val sent = if ended.isEmpty then Failure(new AssertionError("not tried"))
          else scala.util.Try(stray.nn.send(packet("late")))
          (ended, sent)
        }
        assert(
          ended.exists(_.failed.toOption.exists(_.isInstanceOf[IllegalStateException])),
          s"the client's end: $ended"
        )
        assert(sent.failed.toOption.exists(_.isInstanceOf[java.io.IOException]), s"sent: $sent")
        val early = peer.receive()
        assertEquals(message(early.bytes), "early")
      }
    }
  }

}
