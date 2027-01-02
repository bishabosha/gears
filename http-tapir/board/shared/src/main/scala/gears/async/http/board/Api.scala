package gears.async.http.board

import gears.async.http.direct.GearsStreams

import java.nio.charset.StandardCharsets.UTF_8

import sttp.capabilities.WebSockets
import sttp.model.HeaderNames
import sttp.model.StatusCode
import sttp.model.headers.CookieValueWithMeta
import sttp.tapir.*
import sttp.tapir.json.upickle.*

/** The board's endpoints, as tapir describes them: what each is asked with and answers with, and nothing of how. The
  * server gives them their logic (`BoardServer`), and the client makes its requests of the same descriptions
  * (`BoardClient`), so the two cannot disagree on a path, a parameter or a body.
  */
object Api:

  /** The cookie a session's token is kept in by a browser. */
  inline val SessionCookie = "board_session"

  /** Every endpoint is under `/api`, and refuses with a status and a reason. */
  private val api: Endpoint[Unit, Unit, (StatusCode, Refused), Unit, Any] =
    endpoint.in("api").errorOut(statusCode).errorOut(jsonBody[Refused])

  /** Who asks, where they say: by a token of their session (`Authorization: Bearer`), or by its cookie. Whether one of
    * them is needed is the endpoint's logic to say.
    */
  private val asked: Endpoint[(Option[String], Option[String]), Unit, (StatusCode, Refused), Unit, Any] =
    api.securityIn(auth.bearer[Option[String]]()).securityIn(cookie[Option[String]](SessionCookie))

  val login: Endpoint[Unit, Login, (StatusCode, Refused), (Session, CookieValueWithMeta), Any] =
    api.post
      .in("login")
      .in(jsonBody[Login])
      .out(jsonBody[Session])
      .out(setCookie(SessionCookie))
      .description("Lets in whoever gives a name, and says by what token and cookie they are known from then on")

  val logout =
    asked.post.in("logout").out(setCookie(SessionCookie)).description("Ends the session, and takes the cookie back")

  val me = asked.get.in("me").out(jsonBody[Who])

  val info = api.get.in("info").out(jsonBody[Info])

  val notes = api.get.in("notes").in(query[Option[String]]("author")).out(jsonBody[List[Note]])

  val create = asked.post.in("notes").in(jsonBody[NewNote]).out(statusCode(StatusCode.Created)).out(jsonBody[Note])

  val change = asked.patch.in("notes" / path[Long]("id")).in(jsonBody[NoteChange]).out(jsonBody[Note])

  val remove = asked.delete.in("notes" / path[Long]("id")).out(statusCode(StatusCode.NoContent))

  /** A file pinned to a note, sent as it is: a stream, which the server writes to a file as it arrives. */
  val attach =
    asked.put
      .in("notes" / path[Long]("id") / "attachment")
      .in(query[String]("name"))
      .in(query[Option[String]]("type"))
      .in(streamBinaryBody(GearsStreams)(CodecFormat.OctetStream()))
      .out(jsonBody[Note])

  /** A file pinned to a note, sent as a form sends one. */
  val attachForm =
    asked.post.in("notes" / path[Long]("id") / "attachment").in(multipartBody[Upload]).out(jsonBody[Note])

  /** What is pinned to a note, as a stream read from the file it is kept in. */
  val attachment =
    api.get
      .in("notes" / path[Long]("id") / "attachment")
      .out(header[String](HeaderNames.ContentType))
      .out(header[String](HeaderNames.ContentDisposition))
      .out(header[Long](HeaderNames.ContentLength))
      .out(streamBinaryBody(GearsStreams)(CodecFormat.OctetStream()))

  /** The whole board, a note to a line (JSON lines), written as it is read. */
  val exported =
    api.get.in("export").out(streamTextBody(GearsStreams)(CodecFormat.TextPlain(), Some(UTF_8)))

  /** What happens on the board, as events of a response that stays open (`text/event-stream`): each a `BoardEvent` as
    * JSON, for whoever asks, signed in or not.
    */
  val events =
    asked.get.in("events").out(streamTextBody(GearsStreams)(CodecFormat.TextEventStream(), Some(UTF_8)))

  /** What happens on the board, over a web socket, and what its watcher is doing, the other way. */
  val live: Endpoint[
    (Option[String], Option[String]),
    Unit,
    (StatusCode, Refused),
    GearsStreams.Pipe[WatcherSays, BoardEvent],
    GearsStreams & WebSockets
  ] =
    asked.get
      .in("live")
      .out(webSocketBody[WatcherSays, CodecFormat.Json, BoardEvent, CodecFormat.Json](GearsStreams))
