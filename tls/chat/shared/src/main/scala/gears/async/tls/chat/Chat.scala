package gears.async.tls.chat

import gears.async.Async
import gears.async.ChannelClosedException
import gears.async.Future
import gears.async.UnboundedChannel
import gears.async.io.Io
import gears.async.io.IpAddress
import gears.async.io.IpSocketAddress
import gears.async.io.IpStreams
import gears.async.io.Resolving
import gears.async.streams.Bytes
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.Text
import gears.async.streams.net.StreamServer
import gears.async.streams.net.tcp
import gears.async.tls.SecureConnection
import gears.async.tls.Tls
import gears.async.tls.TlsFixtures
import gears.async.tls.TlsServer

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
  *   - `server [[host:]port]` listens at that address of this machine, the loopback if no host is given (`0.0.0.0:7000`
  *     is every IPv4 address it has), on a port the system picks if none is given or it is 0, prints `PORT` and the
  *     port, and serves until it is stopped.
  *   - `client [host:]port` connects there, to the loopback if no host is given, and says each line of its input until
  *     that ends, when it leaves.
  *   - `client [host:]port <message>...` says those, and leaves.
  *
  * A host is a name or an address, an IPv6 address in brackets: `[::1]:7000`. The server is who the tests' certificate
  * says it is, `localhost`, at whatever host it is reached, and the client trusts that certificate alone: its key is in
  * this repository, so this is not a server to leave listening where others can reach it.
  */
object Chat:

  /** Someone in the room: the name they were given, and what they are to be told, a line at a time. */
  final class Member(val name: String):
    private[Chat] val inbox = UnboundedChannel[String]()

    /** Tells them `line`. Nobody waits for them to read it: one who reads slowly has more waiting for them. After
      * `done` it goes nowhere: the others may speak until they have left the room.
      */
    def tell(line: String): Unit =
      try inbox.sendImmediately(line)
      catch case _: ChannelClosedException => ()

    /** Nothing more is to be told them. */
    def done(): Unit = inbox.close()

    /** What they are told, until `done`. */
    def told: Stream[String] = Stream.fromChannel(inbox)

  /** Who is here, and what they hear of each other. */
  final class Room:
    private var members = Map.empty[String, Member] // under this room's lock
    private var joined = 0

    private def tellOthers(line: String, but: Member^): Unit =
      val others = synchronized(members.values.filter(_ ne but).toList)
      others.foreach(_.tell(line))

    /** Comes in, under a name nobody else has had, and leaves when the scope ends. The others are told of both. */
    def join()(using s: Scope^, a: Async^): Member^{s} =
      val me = Scope.bracket {
        synchronized {
          joined += 1
          val member = Member(s"guest-$joined")
          members += member.name -> member
          member
        }
      } { me =>
        synchronized { members -= me.name }
        tellOthers(s"LEFT ${me.name}", but = me)
      }
      tellOthers(s"JOINED ${me.name}", but = me)
      me

    /** What `from` said, told to everyone else. */
    def say(from: Member^, text: String): Unit = tellOthers(s"FROM ${from.name} $text", but = from)

  /** Each line as the bytes that go out for it. */
  private def encoded(line: String) = Bytes.encode(line + "\n", UTF_8)

  /** One client, for as long as it is here: it is told its name and then what the others say, while what it says is
    * told to them. It is over when the client ends its output, or the connection fails.
    */
  private def session(client: SecureConnection^, me: Member^, room: Room): Stream[Nothing]^{client, me} =
    val telling = (Stream(s"NAME ${me.name}") ++ me.told).map(encoded).through(client.writes)
    val hearing = client.reads
      .through(Text.decoding(UTF_8))
      .through(Text.lines)
      .sink { line =>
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
    listener
      .sessions { accepted =>
        Stream
          .scoped(session(tls.secure(accepted), room.join(), room))
          // What goes wrong with one client is that client's: a handshake that fails, a connection that drops.
          .handleErrorWith {
            case _: IOException => Stream.empty
            case e              => throw e
          }
      }
      .parJoin(listener.connections)
      .foreachDrop

  /** A client of the room at the other end of `server`: it says each of `input`'s lines, under the name it is given,
    * and shows what it is told with `show`. When `input` ends it ends what it says, and it is over when the server has
    * closed the connection after that.
    */
  def client(server: SecureConnection^, input: Stream[String]^, show: String => Async^ ?=> Unit)(using
      Async^
  ): Unit = {
    val name = Future.Promise[String]() // what the server calls this client, once it has said
    val hearing = server.reads
      .through(Text.decoding(UTF_8))
      .through(Text.lines)
      .sink { line =>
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
      .map(text => encoded(s"SAY ${name.asFuture.await} $text"))
      .through(server.writes) ++ Stream.evalSink(server.endOfOutput())
    hearing.concurrently(saying).foreachDrop
  }

  /** The program: see `Chat`. The lines of the console's input are what a client says when it is given no messages to
    * say.
    */
  def run(args: Seq[String])(using
      io: Io[IpStreams & Resolving],
      support: StreamApp.IoSupport,
      spawn: Async.Spawn
  ): Unit =
    args match
      case Seq("server")     => server("127.0.0.1", 0)
      case Seq("server", at) => server.tupled(endpoint(at))
      case Seq("client", at) =>
        val console = support.console
        connect.tupled(endpoint(at))(console.input.through(Text.decoding(console.charset)).through(Text.lines))
      case "client" +: at +: messages => connect.tupled(endpoint(at))(Stream(messages*))
      case _                          => throw new IllegalArgumentException(s"$Usage: ${args.mkString(" ")}")

  private val Usage = "server [[host:]port], or client [host:]port [message...]"

  /** The host and port of `host:port`, `[host]:port` for an IPv6 address, or a port alone, on the loopback. */
  private[chat] def endpoint(text: String): (String, Int) =
    val colon = text.lastIndexOf(':')
    val host = if colon < 0 then "127.0.0.1" else text.take(colon).stripPrefix("[").stripSuffix("]")
    text.drop(colon + 1).toIntOption match
      case Some(port) if port >= 0 && port <= 65535 && host.nonEmpty => (host, port)
      case _ => throw new IllegalArgumentException(s"$Usage: not a port, or a host and port, $text")

  private def server(host: String, port: Int)(using
      io: Io[IpStreams & Resolving],
      support: StreamApp.IoSupport,
      spawn: Async.Spawn
  ): Unit =
    Scope:
      val listener = tcp.bind(tcp.resolve(host, port).head)
      val tls = Tls.server(TlsFixtures.localhost)
      support.console.printLine(s"PORT ${listener.address.asInstanceOf[IpSocketAddress].port}")
      serve(listener, tls)

  // The server's name is the certificate's, whatever host it was reached at.
  private def connect(host: String, port: Int)(input: Stream[String]^)(using
      io: Io[IpStreams & Resolving],
      support: StreamApp.IoSupport,
      spawn: Async.Spawn
  ): Unit =
    Scope:
      val tls = Tls.client(TlsFixtures.trusting)
      client(tls.secure(tcp.connect(host, port), "localhost"), input, line => support.console.printLine(line))
