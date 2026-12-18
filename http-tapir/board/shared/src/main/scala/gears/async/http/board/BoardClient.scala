package gears.async.http.board

import gears.async.Async
import gears.async.http.ServerSentEvents
import gears.async.http.direct.Direct
import gears.async.http.direct.GearsStreams
import gears.async.http.sttpclient.GearsBackend
import gears.async.streams.Chunk
import gears.async.streams.Stream
import gears.async.streams.Text

import java.nio.charset.StandardCharsets.UTF_8

import sttp.client4.*
import sttp.model.MediaType
import sttp.model.Part
import sttp.model.StatusCode
import sttp.model.Uri
import sttp.tapir.client.sttp4.SttpClientInterpreter
import sttp.tapir.client.sttp4.stream.StreamSttpClientInterpreter
import sttp.ws.WebSocketClosed
import upickle.default.read
import upickle.default.write

/** The server said no: with what status, and why. */
final class BoardRefused(val status: Int, val why: String) extends Exception(s"$status: $why")

/** A client of the board at `base`, over `backend`. Its requests are made of `Api`'s endpoints by tapir, which is what
  * the server's answers are read by too: all but the ones answered with a stream or a web socket, which tapir's client
  * would hand out to be read after the request has returned, and gears' backend gives only for as long as what reads
  * them runs. Those are asked with sttp's own requests, of the same paths.
  *
  * It is whoever it last signed in as (`login`), until it signs out.
  */
final class BoardClient(base: Uri, backend: GearsBackend.Backend):
  private val plain = SttpClientInterpreter()
  private val streamed = StreamSttpClientInterpreter()

  private var session: Option[Session] = None

  /** Who asks: the session's token, said outright, and no cookie. */
  private def who: (Option[String], Option[String]) = (session.map(_.token), None)

  private def answer[O](response: Response[Either[(StatusCode, Refused), O]]): O = response.body match
    case Right(answered)        => answered
    case Left((status, reason)) => throw new BoardRefused(status.code, reason.message)

  /** Sends a request that tapir made of an endpoint, and gives what it was answered with, or fails as it was refused.
    */
  private def ask[O](request: Request[Either[(StatusCode, Refused), O]])(using Async): O =
    val response = request.send(backend)
    answer(response)

  private def refused(response: Response[?], said: String): BoardRefused =
    val why =
      try read[Refused](said).message
      catch case _: Exception => said
    new BoardRefused(response.code.code, why)

  def login(name: String)(using Async): Session =
    val (opened, _) = ask(plain.toRequestThrowDecodeFailures(Api.login, Some(base))(Login(name)))
    session = Some(opened)
    opened

  def logout()(using Async): Unit =
    ask(plain.toSecureRequestThrowDecodeFailures(Api.logout, Some(base))(who)(()))
    session = None

  def me()(using Async): Who = ask(plain.toSecureRequestThrowDecodeFailures(Api.me, Some(base))(who)(()))

  def info()(using Async): Info = ask(plain.toRequestThrowDecodeFailures(Api.info, Some(base))(()))

  def notes(author: Option[String] = None)(using Async): List[Note] =
    ask(plain.toRequestThrowDecodeFailures(Api.notes, Some(base))(author))

  def create(note: NewNote)(using Async): Note =
    ask(plain.toSecureRequestThrowDecodeFailures(Api.create, Some(base))(who)(note))

  def change(id: Long, change: NoteChange)(using Async): Note =
    ask(plain.toSecureRequestThrowDecodeFailures(Api.change, Some(base))(who)((id, change)))

  def remove(id: Long)(using Async): Unit =
    ask(plain.toSecureRequestThrowDecodeFailures(Api.remove, Some(base))(who)(id))

  /** Pins to a note what `bytes` emits, sent as it is emitted. */
  def attach(id: Long, name: String, kind: String, bytes: Stream[Chunk[Byte]])(using Async): Note =
    // The kind of stream is said outright: it is not worked out from the endpoint, which may be asked of less.
    val asking = streamed.toSecureRequestThrowDecodeFailures[
      (Option[String], Option[String]),
      (Long, String, Option[String], Stream[Chunk[Byte]]),
      (StatusCode, Refused),
      Note,
      GearsStreams
    ](Api.attach, Some(base))
    val response = asking(who)((id, name, Some(kind), bytes)).send(backend)
    answer(response)

  /** Pins to a note a file that is at hand, as a form sends one. */
  def attachForm(id: Long, name: String, kind: MediaType, bytes: Array[Byte])(using Async): Note =
    val form = Upload(Part("file", bytes, fileName = Some(name), contentType = Some(kind)))
    ask(plain.toSecureRequestThrowDecodeFailures(Api.attachForm, Some(base))(who)((id, form)))

  /** What is pinned to a note, read as it arrives by `use`, which is told what kind it says it is. */
  def attachment[T](id: Long)(use: (String, Stream[Chunk[Byte]]) => Async ?=> T)(using Async): T =
    val response = basicRequest
      .get(uri"$base/api/notes/$id/attachment")
      .response(
        GearsBackend.asStreamWithMetadata((bytes, said) => use(said.contentType.getOrElse(""), bytes))
      )
      .send(backend)
    response.body.fold(said => throw refused(response, said), identity)

  /** The whole board, read a line at a time as it arrives. */
  def exported()(using Async): List[Note] =
    val response = basicRequest
      .get(uri"$base/api/export")
      .response(GearsBackend.asStream { bytes =>
        bytes.through(Text.decoding(UTF_8)).through(Text.lines).filter(_.nonEmpty).map(read[Note](_)).runToList
      })
      .send(backend)
    response.body.fold(said => throw refused(response, said), identity)

  /** What happens on the board, as the events of a response that stays open, for as long as `use` reads them. */
  def events[T](use: Stream[BoardEvent] => Async ?=> T)(using Async): T =
    val asking = basicRequest.get(uri"$base/api/events")
    val response = session
      .fold(asking)(session => asking.auth.bearer(session.token))
      .response(GearsBackend.asStream { bytes =>
        use(ServerSentEvents.decode(bytes).map(event => read[BoardEvent](event.data)))
      })
      .send(backend)
    response.body.fold(said => throw refused(response, said), identity)

  /** What happens on the board, over a web socket, for as long as `use` runs: which is told whether the socket's
    * messages are compressed.
    */
  def live[T](use: BoardClient.Live => Async ?=> T)(using Async): T =
    val at = base.scheme(if base.scheme.contains("https") then "wss" else "ws")
    val asking = basicRequest.get(uri"$at/api/live")
    val response = session
      .fold(asking)(session => asking.auth.bearer(session.token))
      .response(GearsBackend.asWebSocketWithMetadata { (socket, said) =>
        val compressed = said.header("Sec-WebSocket-Extensions").exists(_.contains("permessage-deflate"))
        try use(new BoardClient.Live(socket, compressed))
        finally socket.close()
      })
      .send(backend)
    response.body.fold(said => throw refused(response, said), identity)

object BoardClient:

  /** A watcher's web socket: what happens on the board, and the saying of what the watcher is doing. */
  final class Live private[BoardClient] (socket: sttp.ws.WebSocket[Direct], val compressed: Boolean):

    /** The next thing that happened, or none once the server has closed the socket. */
    def next()(using Async): Option[BoardEvent] =
      try Some(read[BoardEvent](socket.receiveText()))
      catch case _: WebSocketClosed => None

    /** Says that a note is being dragged about, which the other watchers are told. */
    def moving(id: Long, x: Int, y: Int)(using Async): Unit =
      socket.sendText(write(WatcherSays("moving", Some(id), Some(x), Some(y))))
