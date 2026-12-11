package gears.async.tls.chat

import gears.async.Async
import gears.async.Future
import gears.async.UnboundedChannel
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.io.IpStreams
import gears.async.streams.Resource
import gears.async.streams.Stream
import gears.async.streams.Text
import gears.async.streams.net.StreamServer
import gears.async.streams.net.tcp
import gears.async.tls.SecureConnection
import gears.async.tls.Tls
import gears.async.tls.TlsFixtures
import gears.async.tls.TlsServer
import gears.async.tls.TlsTestSupport

import java.io.IOException
import java.nio.charset.StandardCharsets.UTF_8
import scala.util.Success

import language.experimental.captureChecking

/** A chat over TLS: a server that is a room, and clients of it. What goes between them is lines of text.
  *
  * The server gives each client a name as it connects (`NAME guest-1`), and the client says who it is with that name in
  * everything it sends after (`SAY guest-1 hello`). What one says, the others are told (`FROM guest-1 hello`), and they
  * are told who comes and goes (`JOINED guest-2`, `LEFT guest-2`). A client that says it is someone else is told so
  * (`ERROR ...`), and nobody hears it.
  *
  * As a program:
  *   - `server [port]` listens on the loopback, on a port the system picks if none is given, prints `PORT` and the
  *     port, and serves until it is stopped.
  *   - `client <port>` connects there, and says each line of its input until that ends, when it leaves.
  *   - `client <port> <message>...` says those, and leaves.
  *
  * The server is who the tests' certificate says it is, `localhost`, and the client trusts that certificate alone.
  */
object Chat extends TlsTestSupport:

  /** Someone in the room: the name they were given, and what they are to be told, a line at a time. */
  final class Member(val name: String):
    private[Chat] val inbox = UnboundedChannel[String | Stream.End.type]()

    /** Tells them `line`. Nobody waits for them to read it: one who reads slowly has more waiting for them. */
    def tell(line: String): Unit = inbox.sendImmediately(line)

    /** Nothing more is to be told them. */
    def done(): Unit = inbox.sendImmediately(Stream.End)

    /** What they are told, until `done`. */
    def told: Stream[String] = Stream.fromChannel(inbox)

  /** Who is here, and what they hear of each other. */
  final class Room:
    private var members = Map.empty[String, Member] // under this room's lock
    private var joined = 0

    private def tellOthers(line: String, but: Member^): Unit =
      val others = synchronized(members.values.filter(_ ne but).toList)
      others.foreach(_.tell(line))

    /** Being here, as a resource: acquired by coming in, under a name nobody else has had, and released by leaving. The
      * others are told of both.
      */
    val membership: Resource[Member] = Resource:
      val me = synchronized {
        joined += 1
        val member = Member(s"guest-$joined")
        members += member.name -> member
        member
      }
      Resource.onRelease:
        synchronized { members -= me.name }
        tellOthers(s"LEFT ${me.name}", but = me)
      tellOthers(s"JOINED ${me.name}", but = me)
      me

    /** What `from` said, told to everyone else. */
    def say(from: Member^, text: String): Unit = tellOthers(s"FROM ${from.name} $text", but = from)

  /** Each line as the bytes that go out for it. */
  private def encoded(line: String) = Text.encode(line + "\n", UTF_8)

  /** One client, for as long as it is here: it is told its name and then what the others say, while what it says is
    * told to them. It is over when the client ends its output, or the connection fails.
    */
  private def session(client: SecureConnection^, me: Member^, room: Room): Stream[Nothing]^{client, me} =
    val telling = (Stream(s"NAME ${me.name}") ++ me.told).map(encoded).through(client.writes)
    val hearing = client.reads
      .through(Text.decoding(UTF_8))
      .through(Text.lines)
      .evalSink { line =>
        line.split(" ", 3) match
          case Array("SAY", name, text) if name == me.name => room.say(me, text)
          case Array("SAY", name, _)                       => me.tell(s"ERROR you are ${me.name}, and not $name")
          case _                                           => me.tell(s"ERROR not understood: $line")
      }
    // The stream is the telling, which ends once the client has ended what it says and has been told all there was.
    telling.concurrently(hearing ++ Stream.evalSink(me.done()))

  /** Serves the connections `listener` accepts as one room, each secured with `tls` first, as many at once as the
    * listener has buffers for, until it is cancelled or the listener fails.
    */
  def serve(listener: StreamServer^, tls: TlsServer^)(using Async^): Unit =
    val room = Room()
    listener.accepts
      .map { accepting =>
        accepting.stream { accepted =>
          tls
            .secure(accepted)
            .stream(client => room.membership.stream(me => session(client, me, room)))
            // What goes wrong with one client is that client's: a handshake that fails, a connection that drops.
            .handleErrorWith {
              case _: IOException => Stream.empty
              case e              => throw e
            }
        }
      }
      .parJoin(listener.connections)
      .foreachDrop

  /** A client of the room `connecting` connects to: it says each of `input`'s lines, under the name it is given, and
    * shows what it is told with `show`. When `input` ends it ends what it says, and it is over when the server has
    * closed the connection after that.
    */
  def client(connecting: Resource[SecureConnection]^, input: Stream[String]^, show: String => Unit)(using
      Async^
  ): Unit =
    connecting.use { server =>
      val name = Future.Promise[String]() // what the server calls this client, once it has said
      val hearing = server.reads
        .through(Text.decoding(UTF_8))
        .through(Text.lines)
        .evalSink { line =>
          line.split(" ", 3) match
            case Array("NAME", mine) =>
              name.complete(Success(mine))
              show(s"* you are $mine")
            case Array("FROM", who, text) => show(s"$who: $text")
            case Array("JOINED", who)     => show(s"* $who joined")
            case Array("LEFT", who)       => show(s"* $who left")
            case _                        => show(s"? $line")
        }
      val saying = input
        .filter(_.nonEmpty)
        // Under the name it was given, which it waits for before the first thing it says.
        .evalMap(text => encoded(s"SAY ${name.asFuture.await} $text"))
        .through(server.writes) ++ Stream.evalSink(server.endOfOutput())
      hearing.concurrently(saying).foreachDrop
    }

  private def say(line: String): Unit =
    System.out.println(line)
    System.out.flush()

  /** The program: see `Chat`. `input` is the lines a client says when it is given no messages to say. */
  def run(args: Seq[String], input: () => Stream[String])(using Io[IpStreams], Async.Spawn): Unit = args match
    case Seq("server")                => server(0)
    case Seq("server", port)          => server(port.toInt)
    case Seq("client", port)          => connect(port.toInt, input())
    case "client" +: port +: messages => connect(port.toInt, Stream(messages*))
    case _ => throw new IllegalArgumentException(s"server [port], or client <port> [message...]: ${args.mkString(" ")}")

  private def server(port: Int)(using Io[IpStreams], Async.Spawn): Unit =
    tcp.bind(IpSocketAddress(IpAddress.IPv4Loopback, port)).use { listener =>
      Tls.server(TlsFixtures.localhost).use { tls =>
        say(s"PORT ${listener.address.asInstanceOf[IpSocketAddress].port}")
        serve(listener, tls)
      }
    }

  private def connect(port: Int, input: Stream[String]^)(using Io[IpStreams], Async.Spawn): Unit =
    Tls.client(TlsFixtures.trusting).use { tls =>
      client(tls.secure(tcp.connect(IpSocketAddress(IpAddress.IPv4Loopback, port)), "localhost"), input, say)
    }
