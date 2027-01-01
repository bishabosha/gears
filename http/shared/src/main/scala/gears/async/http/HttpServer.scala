package gears.async.http

import gears.async.Async
import gears.async.CancelSignal
import gears.async.CancelSource
import gears.async.Future
import gears.async.io.Interface
import gears.async.io.Io
import gears.async.streams.Alarm
import gears.async.streams.ByteSource
import gears.async.streams.Bytes
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.net.Connection
import gears.async.streams.net.StreamServer
import gears.async.tls.SecureConnection
import gears.async.tls.TlsServer

import java.io.IOException
import java.util.concurrent.CancellationException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration.*
import scala.util.Failure
import scala.util.Success
import scala.util.control.NonFatal

import language.experimental.captureChecking

/** A server of HTTP over the streams' connections. */
object HttpServer:

  /** What a server asks of its clients, and gives them.
    *
    * @param requestTimeout
    *   how long a client has to send the head of its first request, from when it connected
    * @param idleTimeout
    *   how long a connection is kept with nothing asked over it, after a response, for the head of the next request
    * @param maxHead
    *   the most bytes of a request's head, beyond which it is refused (431)
    * @param maxBody
    *   the most bytes of a request's body, beyond which it is refused (413)
    * @param grace
    *   how long the requests being answered when the server is asked to stop are given to be answered in
    * @param keepAlive
    *   how long a client that speaks HTTP/2 may say nothing, while a request of its is being answered, before it is
    *   asked whether it is there (a ping), and how long it then has to say anything: after which the connection is
    *   given up, and what was being answered over it is stopped. It is how a client that went without a word is found
    *   out while a response goes on, as one of events does. With `null`, which is the default, it is not asked
    * @param writeTimeout
    *   how long a client has to take something of what it is sent, each time it is sent some: not how long a response
    *   may take, which is as long as the client goes on reading it. A connection that takes nothing in that time is
    *   reset, and what was being answered over it stopped; over HTTP/2, a request whose client reads other requests'
    *   responses and not its own is given up alone (`RST_STREAM`). With `null`, a client that stops reading is waited
    *   on
    * @param stopWhenGone
    *   whether a request is given up when its client is found to have gone while it is being answered: what answers it
    *   is cancelled, and nothing is sent. Over HTTP/1.1 a client is found out by its end of the connection, which is
    *   looked for once the request's body has been read, or there is none: so a client that ends what it sends and
    *   waits to read its answer is taken to have gone. If the client disconnects before the server has read the request
    *   body, the server only notices on its next read or write: read the body before doing slow work. To notice, the
    *   server reads the client's next request while it answers the current one, but does not answer it early. It is off
    *   by default because it costs time: each request is answered by a future of its own, which for a request answered
    *   at once takes about 15% longer on the JVM and 8% longer on Scala Native. Over HTTP/2 a client says that it gives
    *   a request up, and that is always heeded
    * @param pipelining
    *   how many requests of one connection that speaks HTTP/1.1 are answered at once, where a client sends one after
    *   another without waiting for the answers: they are written in the order the requests came in, whichever is ready
    *   first. With 1, which is the default, they are answered in turn, and a request is not read before the one before
    *   it is answered (unless `stopWhenGone` is on). A request is never read past the body of the one before it, which
    *   is read first; and one that asks to be told before it sends its body, or for another protocol, is answered
    *   alone. Each request is then answered by a future of its own, which costs time: for a request answered at once,
    *   about 15% more on the JVM and 10% more on Scala Native when the client sends requests in turn, and about 25%
    *   more on both when it sends 16 at once. With it on, `stopWhenGone` costs nothing more. Over HTTP/2 requests are
    *   always answered at once
    * @param http2Limits
    *   how much a client that speaks HTTP/2 may send of what asks for nothing, before its connection is ended
    * @param http2Protocols
    *   whether a client that speaks HTTP/2 is told that it may ask for a stream of its connection as another
    *   protocol's, as a web socket's (RFC 8441). Without it a web socket is asked for over HTTP/1.1, over a connection
    *   of its own
    */
  final case class Settings(
      requestTimeout: FiniteDuration = 30.seconds,
      idleTimeout: FiniteDuration = 60.seconds,
      maxHead: Int = 64 * 1024,
      maxBody: Long = Long.MaxValue,
      grace: FiniteDuration = 30.seconds,
      keepAlive: FiniteDuration | Null = null,
      writeTimeout: FiniteDuration | Null = 60.seconds,
      http2Limits: Http2Limits = Http2Limits(),
      http2Protocols: Boolean = true,
      stopWhenGone: Boolean = false,
      pipelining: Int = 1
  ):
    require(pipelining >= 1, "A connection's requests are answered one at a time at the least")

  /** A connection as the server keeps track of it: the one timer of its waits, and whether it waits for a request. */
  private final class Session(val alarm: Alarm):
    // When the wait it is in is over, on `System.nanoTime`'s clock: the alarm's deadline, but for when the alarm is
    // moved to have the session look at whether the server is stopping.
    @volatile var due = System.nanoTime() + Never
    // Nothing is being answered, nor has any of the next request been taken.
    @volatile var idle = false

    def within(limit: FiniteDuration): Unit =
      due = System.nanoTime() + limit.toNanos
      alarm.moveTo(due)

    def unlimited(): Unit =
      due = System.nanoTime() + Never
      alarm.moveTo(due)

    /** Something of the connection is being answered: it is waited on for as long as that takes. */
    def busy(): Unit =
      idle = false
      unlimited()

    /** Nothing of the connection is under way: it is kept for `limit`, or not at all if the server is stopping. */
    def quiet(limit: FiniteDuration, shutdown: CancelSignal): Unit =
      idle = true
      if shutdown.isCancelled then alarm.moveTo(System.nanoTime()) else within(limit)

    /** Nothing has come of the connection yet: it is waited on for what it was given before, or not at all if the
      * server is stopping.
      */
    def unasked(shutdown: CancelSignal): Unit =
      idle = true
      if shutdown.isCancelled then alarm.moveTo(System.nanoTime())

    /** The stage of a connection's requests, answered one at a time, that says what the connection waits for: idle
      * while the next is waited for, within `limit` of the one before it having been answered, and busy, for as long as
      * it takes, while downstream has one. The first is waited for within what the session was given before. When the
      * stream is over, the session waits for nothing more; where it was cancelled, `idle` still says what it was at.
      */
    def waits[A](limit: FiniteDuration)(upstream: Stream[A]^): Stream[A]^{upstream, this} =
      Stream.withEmitter[A] { emit =>
        idle = true
        try
          upstream.foreach { request =>
            busy()
            emit(request)
            // Said first, and looked at after by what reads the next: so that a server that is stopping finds it.
            idle = true
            within(limit)
          }
        catch
          case cancelled: CancellationException => throw cancelled
          case failure: Throwable               =>
            busy()
            throw failure
        busy()
      }

  /** The requests of one connection that are being answered at once: which of them is the newest, and how many. */
  private final class Pipeline(shutdown: CancelSignal):
    private var newest: Turn | Null = null
    var flying = 0 // guarded by this, as are the next
    var reading = false // the head of the next request is being waited for
    var over = false // no more requests are read

    /** Takes `turn` as the newest, unless the server is stopping, which then takes no more. */
    def take(turn: Turn): Boolean = synchronized {
      if shutdown.isCancelled then false
      else
        newest = turn
        flying += 1
        true
    }

    /** Whether `turn` is the last that a server that is stopping answers over the connection. */
    def last(turn: Turn): Boolean = synchronized(shutdown.isCancelled && (newest eq turn))

  /** A request's place among those answered at once: `before` is whether the connection goes on after the one before
    * it, known once that is written; `read` is completed when its body has been read to its end, and `done` when it is
    * written, with whether the connection goes on.
    */
  private final class Turn(val head: RequestHead, val before: Future[Boolean], val of: Pipeline):
    val read = Future.Promise[Unit]()
    val done = Future.Promise[Boolean]()

  private val Days = Array("Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed") // from the first day there was
  private val Months = Array("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")

  /** A time as a `Date` header has it: `Sun, 06 Nov 1994 08:49:37 GMT`. */
  private[http] def date(millis: Long): String =
    val seconds = Math.floorDiv(millis, 1000L)
    val days = Math.floorDiv(seconds, 86400L)
    val inDay = Math.floorMod(seconds, 86400L).toInt
    // The day of the calendar, from how many days it is since the first of March of the year 0.
    val z = days + 719468
    val era = Math.floorDiv(z, 146097L)
    val dayOfEra = (z - era * 146097).toInt
    val yearOfEra = (dayOfEra - dayOfEra / 1460 + dayOfEra / 36524 - dayOfEra / 146096) / 365
    val dayOfYear = dayOfEra - (365 * yearOfEra + yearOfEra / 4 - yearOfEra / 100)
    val shifted = (5 * dayOfYear + 2) / 153
    val day = dayOfYear - (153 * shifted + 2) / 5 + 1
    val month = if shifted < 10 then shifted + 3 else shifted - 9
    val year = yearOfEra + era * 400 + (if month <= 2 then 1 else 0)
    def two(n: Int): String = if n < 10 then s"0$n" else n.toString
    val name = Days(Math.floorMod(days, 7L).toInt)
    s"$name, ${two(day)} ${Months(month - 1)} $year ${two(inDay / 3600)}:${two(inDay / 60 % 60)}:${two(inDay % 60)} GMT"

  // The last second a date was written of, with what was written: most responses are of the same second as another.
  @volatile private var lastDate: (Long, String) = (Long.MinValue, "")

  /** `headers`, with when the response was made (`Date`), unless they say so themselves, or it is not yet the response
    * itself (1xx).
    */
  private[http] def dated(code: Int, headers: Seq[Header]): Seq[Header] =
    if code < 200 || headers.exists(_.name.equalsIgnoreCase("Date")) then headers
    else
      val now = System.currentTimeMillis()
      val second = Math.floorDiv(now, 1000L)
      var last = lastDate
      if last(0) != second then
        last = (second, date(now))
        lastDate = last
      Header("Date", last(1)) +: headers

  private val Never = 365L * 24 * 3600 * 1_000_000_000L

  /** A connection that waited for a request when the server was asked to stop: its end, and nobody's failure. */
  private final class Stopped extends RuntimeException(null, null, false, false)

  /** Serves the connections that `listener` accepts with `handler`, each beside the others, as many at once as the
    * listener has buffers for, until it is cancelled, the listener fails, or `shutdown` is cancelled. With `tls`, each
    * connection is secured with it first, and a client that fails at that is dropped.
    * {{{
    * Scope(HttpServer.serve(tcp.bind(address), handler))
    * }}}
    * A client that takes too long over the head of a request, or keeps a connection with nothing to ask, is closed on
    * (`settings`): the times are for what the client is waited on for, and not for how long a handler takes or a body
    * is sent for.
    *
    * When `shutdown` is cancelled, no more connections are accepted, those that wait for a request are closed, and
    * those being answered are answered, told that the connection ends there, and closed. The server then returns: when
    * the last of them is done, or when their time is out (`settings.grace`), where those left are stopped. A handler
    * that answers for as long as it is let, as one that sends events does, may look at `shutdown` itself.
    */
  def serve[C^](
      listener: StreamServer^,
      handler: HttpHandlerOf[C]^{C},
      tls: (TlsServer | Null)^ = null,
      settings: Settings = Settings(),
      shutdown: CancelSignal = CancelSignal.never
  )(using io: Io[Interface], async: Async^): Unit =
    val sessions = ConcurrentHashMap[Session, Session]()
    listener
      .sessions(
        { accepted =>
          Stream
            .scoped {
              val session = Scope.bracket {
                val session = new Session(Alarm(System.nanoTime() + Never))
                sessions.put(session, session)
                session
              }(sessions.remove(_))
              session.within(settings.requestTimeout) // which securing the connection is within, too
              val served = Stream.evalSink {
                val connection = if tls == null then accepted else tls.secure(accepted)
                try serveSession(connection, secure = tls != null, handler, settings, shutdown, session)
                catch
                  // Nothing was being said to the client that it has to be given time to hear.
                  case cancelled: CancellationException if session.idle =>
                    accepted.abandon()
                    throw cancelled
              }
              // The session's waits, each over when its time is out, or when the server is stopping.
              val watch = session.alarm.expiries.sink { _ =>
                if shutdown.isCancelled && session.idle then throw new Stopped
                else if System.nanoTime() - session.due >= 0 then
                  throw new TimeoutException("The client was waited on for too long")
                else session.alarm.moveTo(session.due)
              }
              served.concurrently(watch).handleErrorWith {
                // A client that is given up on is not heard to its end.
                case _: TimeoutException | _: Stopped =>
                  accepted.abandon()
                  Stream.empty
                case e => throw e
              }
            }
            // What goes wrong with one connection is that connection's: its session's, so that a listener that fails
            // to accept is still the server's failure.
            .handleErrorWith {
              case _: IOException => Stream.empty
              case e              => throw e
            }
        },
        shutdown
      )
      .parJoin(listener.connections)
      // Asked to stop, each session is woken to look at whether it has anything to finish.
      .concurrently(Stream.evalSink {
        shutdown.join()
        // A client that connects from here is refused, and does not wait for a server that will not take it.
        listener.unlisten()
        sessions.keySet().forEach(session => session.alarm.moveTo(System.nanoTime()))
      })
      .until(shutdown, settings.grace)
      .foreachDrop

  /** Serves `connection` with `handler`, speaking HTTP/1.1: one request after another, until the client ends the
    * connection or one of them says it is the last, and then ends its output. `secure` says whether the connection is a
    * secured one, which a request's scheme is by.
    */
  private[http] def serveConnection[C^](
      connection: Connection^,
      secure: Boolean,
      handler: HttpHandlerOf[C]^{C},
      settings: Settings = Settings()
  )(using Async^): Unit =
    serveSession(connection, secure, handler, settings, CancelSignal.never, null)

  // How long a client has to take the end of a connection whose serving was cut short.
  private val Leaving = 2.seconds

  private def serveSession[C^](
      connection: Connection^,
      secure: Boolean,
      handler: HttpHandlerOf[C]^{C},
      settings: Settings,
      shutdown: CancelSignal,
      session: (Session | Null)^
  )(using Async^): Unit =
    connection.writeWithin(settings.writeTimeout)
    var served = false
    try
      serveSpoken(connection, secure, handler, settings, shutdown, session)
      served = true
    finally
      // Stopped, or failed: the end of a secured connection is written as it is released, which nothing interrupts,
      // and a server that is stopped does not wait `writeTimeout` for a client that takes nothing.
      if !served then
        val limit = settings.writeTimeout
        if limit == null || limit > Leaving then connection.writeWithin(Leaving)

  private def serveSpoken[C^](
      connection: Connection^,
      secure: Boolean,
      handler: HttpHandlerOf[C]^{C},
      settings: Settings,
      shutdown: CancelSignal,
      session: (Session | Null)^
  )(using Async^): Unit =
    // HTTP/2 where the client asked for it: as the protocol agreed on as the connection was secured, or, on one that
    // is not secured, by beginning as HTTP/2 does.
    val agreed = connection match
      case secured: SecureConnection => secured.protocol.contains("h2")
      case _                         => false
    var seen = Bytes.empty
    var matching = !secure && !agreed
    if session != null then session.unasked(shutdown)
    while matching && seen.size < Http2.Preface.length do
      val chunk = connection.readOrNull()
      if session != null then session.idle = false
      if chunk == null then matching = false
      else
        seen = seen ++ chunk
        matching = Http2.prefaced(seen)
    if agreed || (matching && seen.size >= Http2.Preface.length) then
      val http2 = new Http2(connection, client = false, seen, settings.maxHead)
      http2.pinging(settings.keepAlive)
      http2.sendingWithin(settings.writeTimeout)
      http2.limiting(settings.http2Limits)
      http2.tunnelling(settings.http2Protocols)
      if session != null then session.idle = true
      http2.stoppable:
        Async.group:
          // Beside the serving of it: the client is told when the server is stopping, HTTP/2 having a way to say so
          // while the connection is used, and goes on with nothing it began after that.
          Future:
            shutdown.join()
            try http2.goAway()
            catch case _: IOException => ()
          served2(http2)
      connection.endOfOutput()
    else serve1(new Http1(connection, settings.maxHead, seen), secure, handler, settings, shutdown, session, connection)

    def served2(http2: Http2^)(using Async^): Unit =
      http2.serve(
        secure,
        ConnectionInfo.of(connection, "HTTP/2"),
        handler,
        settings.maxBody,
        busy => if session != null then if busy then session.busy() else session.quiet(settings.idleTimeout, shutdown)
      )

  private def serve1[C^](
      http: Http1^,
      secure: Boolean,
      handler: HttpHandlerOf[C]^{C},
      settings: Settings,
      shutdown: CancelSignal,
      session: (Session | Null)^,
      connection: Connection^
  )(using Async^): Unit =
    val info = ConnectionInfo.of(connection, "HTTP/1.1")
    if settings.pipelining > 1 || settings.stopWhenGone then
      return pipelined(http, secure, handler, settings, shutdown, session, connection, info)
    // The requests of the connection, each as its head comes: no more once the client has ended it, or the server is
    // stopping. Waiting for one is where a server that is stopping leaves a connection: said first, and looked at
    // after, so that either this or the session's watch finds the other.
    val heads = Stream.untilNull[RequestHead](if shutdown.isCancelled then null else http.readRequestHead())
    // What the connection waits for, and how long, is the session's to say of them.
    val waited = if session == null then heads else heads.through(session.waits(settings.idleTimeout))
    waited
      .map(head => answer(http, head, secure, handler, settings, shutdown, connection, info, null))
      // Each is answered before the next is read, for as long as an answer keeps the connection.
      .takeWhile(kept => kept)
      .handleErrorWith:
        case refused: HttpException =>
          // What could not be read is answered, and nothing more is read after it.
          Stream.evalSink:
            val response = HttpResponse(refused.status, Nil, HttpBody.text(refused.getMessage))
            try write(http, response, "GET", "HTTP/1.1", kept = false): Unit
            catch case e: IOException => ()
        case e => throw e
      .foreachDrop
    connection.endOfOutput()

  /** Serves the requests of a connection as many at once as the server is told (`Settings.pipelining`): a stream of
    * them as they are read, each as far as its body's end before the next, answered that many at once, each writing its
    * answer when the one before it has been written.
    */
  private def pipelined[C^](
      http: Http1^,
      secure: Boolean,
      handler: HttpHandlerOf[C]^{C},
      settings: Settings,
      shutdown: CancelSignal,
      session: (Session | Null)^,
      connection: Connection^,
      info: ConnectionInfo
  )(using Async^): Unit =
    val pipeline = new Pipeline(shutdown)
    // One at a time, where the server looks for a client that has gone: the next request is read while one is
    // answered, which is how the client's going is seen, and is answered when that one has been.
    val serial = settings.pipelining == 1
    val most = if serial then 2 else settings.pipelining
    // Cancelled when no more requests are to be read: the server is stopping, or an answer ended the connection.
    val stop = CancelSource()
    // Cancelled when the client has ended the connection with requests still being answered: they are given up.
    val gone = CancelSource()
    // Cancelled when no more requests are read and none is being answered: the client's going is looked for no more.
    val quiet = CancelSource()
    val failure = AtomicReference[Throwable | Null](null)

    def refuse(unread: HttpException)(using Async^): Unit =
      val response = HttpResponse(unread.status, Nil, HttpBody.text(unread.getMessage))
      try write(http, response, "GET", "HTTP/1.1", kept = false): Unit
      catch case e: IOException => ()

    // The requests, each with its turn among those being answered, as they are read.
    val requests = Stream.withEmitter[Turn] { emit =>
      var previous: Future[Boolean] = Future.resolved(true)
      var newest: Turn | Null = null
      var reading = true
      while reading do
        // Waiting for a request with none being answered is where a server that is stopping leaves a connection.
        pipeline.synchronized {
          pipeline.reading = true
          if pipeline.flying == 0 && session != null then session.idle = true
        }
        var refused = false
        val head: RequestHead | Null =
          try stop.signal.interrupts(http.readRequestHead()).getOrElse(null)
          catch
            case unread: HttpException =>
              // What could not be read is answered, after what came before it, and nothing more is read.
              refused = true
              if session != null then session.unlimited()
              if previous.awaitResult.getOrElse(false) then refuse(unread)
              null
        val goesOn =
          if !serial || head == null then true
          else
            pipeline.synchronized { pipeline.reading = false }
            previous.awaitResult.getOrElse(false)
        val turn = if head == null || !goesOn then null else new Turn(head, previous, pipeline)
        val taken = pipeline.synchronized {
          pipeline.reading = false
          if turn != null && pipeline.take(turn) then
            if session != null then session.busy()
            true
          else false
        }
        if !taken || head == null || turn == null then
          reading = false
          // The client ended the connection: what is being answered is given up, where the server is told to.
          if head == null && !refused && !stop.signal.isCancelled && http.connectionEnded && settings.stopWhenGone then
            if pipeline.synchronized(pipeline.flying) > 0 then gone.cancel()
        else
          // Answered alone: what may write before its answer, or take the connection for another protocol.
          val alone = head.header("Expect").nonEmpty || head.header("Upgrade").nonEmpty || head.method == "CONNECT"
          if alone then previous.awaitResult: Unit
          emit(turn) // which waits while as many as may be are being answered
          newest = turn
          previous = turn.done.asFuture
          if !Http1.keptAlive(head.version, head.headers) then reading = false
          else
            // Not read past its body, which is read to its end first, or passed over once it is answered.
            Async.either(turn.read.asFuture, turn.done.asFuture).awaitResult: Unit
            if alone then reading = turn.done.asFuture.awaitResult.getOrElse(false)
            else
              turn.done.asFuture.poll() match
                case Some(kept) => reading = kept.getOrElse(false)
                case None       => ()
      // Requests are read no more, as by a server that is stopping: the client's going is still looked for, once
      // the body of the last request has been read, where the server is told to, for as long as one is answered.
      if pipeline.synchronized {
          pipeline.over = true
          pipeline.flying == 0
        }
      then quiet.cancel()
      if settings.stopWhenGone && !gone.signal.isCancelled && !http.connectionEnded then
        val body = newest
        val left = quiet.signal.interrupts:
          if body != null then Async.either(body.read.asFuture, body.done.asFuture).awaitResult: Unit
          try http.gone()
          catch case _: IOException => true
        if left.contains(true) then gone.cancel()
    }

    requests
      // Each is answered beside the others, and given up where the client has gone.
      .parEvalSink(most): turn =>
        var keep = false
        try
          keep = gone.signal
            .interrupts(answer(http, turn.head, secure, handler, settings, shutdown, connection, info, turn))
            .getOrElse(false)
        catch
          case e: CancellationException => throw e
          case unread: HttpException    =>
            // A request refused before it was answered, as one too long: said in its turn, and the last.
            if turn.before.awaitResult.getOrElse(false) then refuse(unread)
          case e: Throwable => failure.compareAndSet(null, e): Unit
        finally
          if !keep then stop.cancel()
          if pipeline.synchronized {
              pipeline.flying -= 1
              if pipeline.flying == 0 && pipeline.reading && session != null then
                session.quiet(settings.idleTimeout, shutdown)
              pipeline.flying == 0 && pipeline.over
            }
          then quiet.cancel()
          turn.done.complete(Success(keep))
      // A server that is stopping reads no more requests.
      .concurrently(Stream.evalSink {
        shutdown.join()
        stop.cancel()
      })
      .foreachDrop
    val failed = failure.get()
    if failed != null then throw failed
    if gone.signal.isCancelled then connection.abandon() else connection.endOfOutput()

  /** Answers the request of `head`, which was just read: whether the connection is kept for another. With `turn`, it is
    * one of those of its connection that are answered at once, and is written when the one before it has been.
    */
  private def answer[C^](
      http: Http1^,
      head: RequestHead,
      secure: Boolean,
      handler: HttpHandlerOf[C]^{C},
      settings: Settings,
      shutdown: CancelSignal,
      connection: Connection^,
      info: ConnectionInfo,
      turn: Turn | Null
  )(using Async^): Boolean =
    if Http1.framed(head.headers) match
        case Http1.Framing.Length(length) => length > settings.maxBody
        case _                            => false
    then throw new HttpException(s"A body of more than ${settings.maxBody} bytes", 413)
    val declared = Http1.framed(head.headers) match
      case Http1.Framing.Length(length) => Some(length)
      case _                            => None
    val whole = http.requestBody(head)
    val limited = if settings.maxBody == Long.MaxValue then null else ReceivedBody.limited(whole, settings.maxBody)
    val framed: ReceivedBody^{whole} = if limited == null then whole else limited
    // A client that waits to be told before it sends its body is told as the body is first read.
    var waiting = head.header("Expect").exists(_.equalsIgnoreCase("100-continue"))
    val body =
      if !waiting then framed
      else
        ReceivedBody(
          new ByteSource:
            def readOrNull()(using Async^): Bytes | Null =
              if waiting then
                waiting = false
                http.writeResponseHead(ResponseHead(100, Nil))
              framed.readOrNull()
          ,
          framed
        )
    // One of a connection's that are read ahead of their answers says when its body has been read to its end, or at
    // once if it has none: the next request is read from there, which is also how a client that has gone is seen.
    var told = turn == null
    def bodyRead(): Unit = if !told then
      told = true
      turn.nn.read.complete(Success(()))
    if !http.bodyUnread then bodyRead()
    val lent =
      if turn == null then body
      else
        // With what trailed the body, which is the body's to say.
        ReceivedBody(
          new ByteSource:
            def readOrNull()(using Async^): Bytes | Null =
              val chunk = body.readOrNull()
              if chunk == null then bodyRead()
              chunk
          ,
          body
        )
    // The request's own scope: its body is of it, and so may its answer be, which is written before it ends.
    Scope:
      val asked = Lent(lent)
      val incoming = Incoming(
        HttpRequest(
          head.method,
          if secure then "https" else "http",
          head.header("Host").getOrElse(""),
          head.target,
          head.headers.filterNot(header => Own.exists(header.name.equalsIgnoreCase)),
          NoBody
        ),
        asked,
        info,
        declared
      )
      def handled()(using Async^) =
        try handler(incoming)
        catch
          case e: CancellationException => throw e
          case e: HttpException         => HttpResponse(e.status, Nil, HttpBody.text(e.getMessage))
          case NonFatal(e)              => HttpResponse(500)
      val response = handled()
      // One of those answered at once is written when the one before it has been, if the connection goes on then.
      if turn != null && !turn.before.awaitResult.getOrElse(false) then
        response.body.written(Failure(new IOException("The connection ended before this was written")))
        false
      else
        // A client that waits to be told, answered that all is well with a body that is made as it is written: the
        // body may be made of the request's, as one that is sent back is, and it is too late to tell the client once
        // the answer's head is written. So it is told now.
        if waiting && response.status / 100 == 2 && response.body.made then
          waiting = false
          http.writeResponseHead(ResponseHead(100, Nil))
        // A server that is stopping answers, and keeps nothing: which is said with the last it answers.
        val stopping = if turn == null then shutdown.isCancelled else turn.of.last(turn)
        // A body that was never asked for is not on its way: the connection is not read further.
        // And neither is one cut off for its length.
        val kept =
          !waiting && (limited == null || !limited.exceeded) && !stopping && Http1.keptAlive(head.version, head.headers)
        try
          // What reads the body still, as a future that goes on after its request may, is reading the connection: where
          // that is to stop, and the next request to begin, is not known, and there is none.
          write(http, response, head.method, head.version, kept) && asked.end()
        catch
          case e: Throwable =>
            // A response that was begun and not finished: the client is told by a reset that this is not all of it,
            // where the connection's end could be read as the response's.
            connection.reset()
            throw e

  /** Writes `response`, to a request of `method` and `version`: whether the connection is kept after it. */
  private def write[C^](
      http: Http1^,
      response: HttpResponse[HttpBody^{C}],
      method: String,
      version: String,
      kept: Boolean
  )(using
      Async^
  ): Boolean =
    val code = response.status
    response.body match
      case HttpBody.Upgrade(_) if method == "CONNECT" =>
        // A protocol is asked for with CONNECT over HTTP/2, where a stream becomes it; here it is asked for with GET.
        val refusal = HttpResponse(400, Nil, HttpBody.text("A change of protocol is not asked for with CONNECT here"))
        return write(http, refusal, method, version, kept)
      case HttpBody.Upgrade(run) if code == 101 =>
        // The connection is the other protocol's from here: its head says so, and nothing of HTTP follows it.
        val headers = response.headers.filterNot(header => Own.exists(header.name.equalsIgnoreCase)) :+
          Header("Connection", "Upgrade")
        http.writeResponseHead(ResponseHead(101, headers))
        run(http.upgraded(), summon[Async])
        return false
      case HttpBody.Upgrade(_) =>
        throw new IllegalStateException(s"A change of protocol is agreed to with 101, and not $code")
      case _ => ()
    if !Http1.writable(response.headers) then
      // What cannot be written as a head, as a header with a line's end in it: the handler's failure, and so answered.
      response.body.written(Failure(new IllegalArgumentException("A header that cannot be written")))
      return write(http, HttpResponse(500), method, version, kept)
    val bodiless = method == "HEAD" || code < 200 || code == 204 || code == 304
    val length = lengthOf(method, response)
    // Without a length a body is in chunks, which HTTP/1.0 does not have: there it ends with the connection.
    val chunked = !bodiless && length.isEmpty && version == "HTTP/1.1"
    val keeping = kept && (bodiless || length.nonEmpty || chunked)
    val framing =
      if code < 200 || code == 204 then Nil
      else if chunked then Seq(Header("Transfer-Encoding", "chunked"))
      else length.map(length => Header("Content-Length", length.toString)).toSeq
    val headers = dated(code, response.headers.filterNot(header => Own.exists(header.name.equalsIgnoreCase))) ++
      framing ++ (if keeping then Nil else Seq(Header("Connection", "close")))
    http.writeResponseHead(ResponseHead(code, headers), held = !bodiless && response.body.atHand != null)
    if bodiless then response.body.written(Success(()))
    else response.body.writeTo(http.bodySink(length, framed = chunked))
    keeping

  /** The length the head of `response` says its body has. A request of HEAD is answered with no body, and with the
    * length the body would have had: which is the handler's to say (`Content-Length`), there being no body to say it.
    */
  private[http] def lengthOf[C^](method: String, response: HttpResponse[HttpBody^{C}]): Option[Long] =
    val said =
      if method != "HEAD" then None
      else response.headers.find(_.name.equalsIgnoreCase("Content-Length")).flatMap(_.value.trim.toLongOption)
    said.filter(_ >= 0).orElse(response.body.length)

  /** The headers that are for whoever speaks HTTP/1.1 to read and write, and not a handler: how a body is framed, what
    * becomes of the connection, and the host, which a request names as its authority.
    */
  private[http] val Own = Seq("Content-Length", "Transfer-Encoding", "Connection", "Host", "Expect")
