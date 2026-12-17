package gears.async.http

import gears.async.Async
import gears.async.Future
import gears.async.Semaphore
import gears.async.io.Interface
import gears.async.io.Io
import gears.async.streams.Alarm
import gears.async.streams.ByteSource
import gears.async.streams.Chunk
import gears.async.streams.Scope
import gears.async.streams.Shutdown
import gears.async.streams.Stream
import gears.async.streams.net.Connection
import gears.async.streams.net.StreamServer
import gears.async.tls.SecureConnection
import gears.async.tls.TlsServer

import java.io.IOException
import java.util.concurrent.CancellationException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration.*
import scala.util.Failure
import scala.util.Success
import scala.util.control.NonFatal

import language.experimental.captureChecking
import caps.unsafe.unsafeAssumePure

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
    *   body, the server only notices on its next read or write: read the body before doing slow work. It is not looked
    *   for unless asked, for what it costs: each request is then answered by a future of its own, beside one that
    *   reads, which took a third as long again for a request answered at once on the JVM, and more than twice as long
    *   on Scala Native. Over HTTP/2 a client says that it gives a request up, and that is always heeded
    * @param pipelining
    *   how many requests of one connection that speaks HTTP/1.1 are answered at once, where a client sends one after
    *   another without waiting for the answers: they are written in the order the requests came in, whichever is ready
    *   first. With 1, which is the default, they are answered in turn, and a request is not read before the one before
    *   it is answered. A request is never read past the body of the one before it, which is read first; and one that
    *   asks to be told before it sends its body, or for another protocol, is answered alone. Each request is then
    *   answered by a future of its own, which costs time: for a request answered at once, about 30% more on the JVM and
    *   15% more on Scala Native when the client sends requests in turn, and about 25% and 30% more when it sends 16 at
    *   once. With it on, `stopWhenGone` costs nothing more. Over HTTP/2 requests are always answered at once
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

    // What tells the client that the server is stopping, where the connection has a way to say so while it is used.
    @volatile var leave: (Async^ -> Unit) | Null = null
    private val left = AtomicBoolean(false)

    def leaving()(using async: Async^): Unit =
      val tell = leave
      if tell != null && left.compareAndSet(false, true) then
        try tell(async)
        catch case _: IOException => ()

  /** The requests of one connection that are being answered at once: which of them is the newest, and how many. */
  private final class Pipeline(shutdown: Shutdown):
    private var newest: Turn | Null = null
    var flying = 0 // guarded by this, as is the next
    var reading = false // the head of the next request is being waited for

    /** Takes `turn` as the newest, unless the server is stopping, which then takes no more. */
    def take(turn: Turn): Boolean = synchronized {
      if shutdown.requested then false
      else
        newest = turn
        flying += 1
        true
    }

    /** Whether `turn` is the last that a server that is stopping answers over the connection. */
    def last(turn: Turn): Boolean = synchronized(shutdown.requested && (newest eq turn))

  /** A request's place among those answered at once: `before` is whether the connection goes on after the one before
    * it, known once that is written; `read` is completed when its body has been read to its end, and `done` when it is
    * written, with whether the connection goes on.
    */
  private final class Turn(val before: Future[Boolean], val of: Pipeline):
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

  /** A request whose client went while it was being answered: its end, and nobody's failure. */
  private final class Gone extends RuntimeException(null, null, false, false)

  /** Serves the connections that `listener` accepts with `handler`, each beside the others, as many at once as the
    * listener has buffers for, until it is cancelled, the listener fails, or `shutdown` is asked for. With `tls`, each
    * connection is secured with it first, and a client that fails at that is dropped.
    * {{{
    * Scope(HttpServer.serve(tcp.bind(address), handler))
    * }}}
    * A client that takes too long over the head of a request, or keeps a connection with nothing to ask, is closed on
    * (`settings`): the times are for what the client is waited on for, and not for how long a handler takes or a body
    * is sent for.
    *
    * When `shutdown` is asked for, no more connections are accepted, those that wait for a request are closed, and
    * those being answered are answered, told that the connection ends there, and closed. The server then returns: when
    * the last of them is done, or when their time is out (`settings.grace`), where those left are stopped. A handler
    * that answers for as long as it is let, as one that sends events does, may look at `shutdown` itself.
    */
  def serve[C^](
      listener: StreamServer^,
      handler: HttpHandlerOf[C]^{C},
      tls: (TlsServer | Null)^ = null,
      settings: Settings = Settings(),
      shutdown: Shutdown = Shutdown()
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
                serveSession(connection, secure = tls != null, handler, settings, shutdown, session)
              }
              // The session's waits, each over when its time is out, or when the server is stopping.
              val watch = session.alarm.expiries.evalSink { _ =>
                if shutdown.requested && session.idle then throw new Stopped
                else if System.nanoTime() - session.due >= 0 then
                  throw new TimeoutException("The client was waited on for too long")
                else
                  if shutdown.requested then session.leaving()
                  session.alarm.moveTo(session.due)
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
  def serveConnection[C^](connection: Connection^, secure: Boolean, handler: HttpHandlerOf[C]^{C})(using Async^): Unit =
    serveSession(connection, secure, handler, Settings(), Shutdown(), null)

  private def serveSession[C^](
      connection: Connection^,
      secure: Boolean,
      handler: HttpHandlerOf[C]^{C},
      settings: Settings,
      shutdown: Shutdown,
      session: (Session | Null)^
  )(using Async^): Unit =
    // HTTP/2 where the client asked for it: as the protocol agreed on as the connection was secured, or, on one that
    // is not secured, by beginning as HTTP/2 does.
    val agreed = connection match
      case secured: SecureConnection => secured.protocol.contains("h2")
      case _                         => false
    connection.writeWithin(settings.writeTimeout)
    var seen = Array.emptyByteArray
    var matching = !secure && !agreed
    while matching && seen.length < Http2.Preface.length do
      val chunk = connection.readOrNull()
      if chunk == null then matching = false
      else
        seen = seen ++ chunk.toArray
        val most = math.min(seen.length, Http2.Preface.length)
        matching = Http2.prefaced(seen, 0, most)
    if agreed || (matching && seen.length >= Http2.Preface.length) then
      val http2 = new Http2(connection, client = false, seen, settings.maxHead)
      http2.pinging(settings.keepAlive)
      http2.sendingWithin(settings.writeTimeout)
      http2.limiting(settings.http2Limits)
      http2.tunnelling(settings.http2Protocols)
      if session != null then
        session.idle = true
        // Trusted: the session is this connection's, and is done with when it is.
        session.leave = unsafeAssumePure((async: Async^) => http2.goAway()(using async))
      http2.serve(
        secure,
        ConnectionInfo.of(connection, "HTTP/2"),
        handler,
        settings.maxBody,
        busy =>
          if session != null then
            if busy then
              session.idle = false
              session.unlimited()
            else
              session.idle = true
              // Nothing under way: the time a connection is kept for, or none of it if the server is stopping.
              if shutdown.requested then session.alarm.moveTo(System.nanoTime())
              else session.within(settings.idleTimeout)
      )
      connection.endOfOutput()
    else serve1(new Http1(connection, settings.maxHead, seen), secure, handler, settings, shutdown, session, connection)

  private def serve1[C^](
      http: Http1^,
      secure: Boolean,
      handler: HttpHandlerOf[C]^{C},
      settings: Settings,
      shutdown: Shutdown,
      session: (Session | Null)^,
      connection: Connection^
  )(using Async^): Unit =
    val info = ConnectionInfo.of(connection, "HTTP/1.1")
    if settings.pipelining > 1 then
      return pipelined(http, secure, handler, settings, shutdown, session, connection, info)
    var more = true
    var gone = false
    while more do
      more =
        try exchange(http, secure, handler, settings, shutdown, session, connection, info)
        catch
          case _: Gone =>
            // Nobody is there to be answered, or to be told the connection's end.
            connection.abandon()
            gone = true
            false
          case refused: HttpException =>
            // What could not be read is answered, and nothing more is read after it.
            if session != null then session.unlimited()
            val response = HttpResponse(refused.status, Nil, HttpBody.text(refused.getMessage))
            try write(http, response, "GET", "HTTP/1.1", kept = false)
            catch case e: IOException => ()
            false
      if more && session != null then session.within(settings.idleTimeout)
    if !gone then connection.endOfOutput()

  /** Serves the requests of a connection as many at once as the server is told (`Settings.pipelining`): this reads
    * them, each as far as its body's end before the next, and each is answered by a future of its own, which writes its
    * answer when the one before it has been written.
    */
  private def pipelined[C^](
      http: Http1^,
      secure: Boolean,
      handler: HttpHandlerOf[C]^{C},
      settings: Settings,
      shutdown: Shutdown,
      session: (Session | Null)^,
      connection: Connection^,
      info: ConnectionInfo
  )(using Async^): Unit =
    val pipeline = new Pipeline(shutdown)
    val permits = Semaphore(settings.pipelining)
    // Asked for when no more requests are to be read: the server is stopping, or an answer ended the connection.
    val stop = Shutdown()
    val failure = AtomicReference[Throwable | Null](null)
    val flights = ConcurrentHashMap[Turn, Future[Unit]]()
    var gone = false
    Async.group:
      Future:
        shutdown.join()
        stop.request()
      var previous: Future[Boolean] = Future.resolved(true)
      var newest: Turn | Null = null
      var reading = true
      while reading do
        val permit = permits.acquire()
        // Waiting for a request with none being answered is where a server that is stopping leaves a connection.
        pipeline.synchronized {
          pipeline.reading = true
          if pipeline.flying == 0 && session != null then session.idle = true
        }
        var refused = false
        val head: RequestHead | Null =
          try stop.interrupts(http.readRequestHead()).getOrElse(null)
          catch
            case unread: HttpException =>
              // What could not be read is answered, after what came before it, and nothing more is read.
              refused = true
              if session != null then session.unlimited()
              if previous.awaitResult.getOrElse(false) then
                val response = HttpResponse(unread.status, Nil, HttpBody.text(unread.getMessage))
                try write(http, response, "GET", "HTTP/1.1", kept = false): Unit
                catch case e: IOException => ()
              null
        val turn = if head == null then null else new Turn(previous, pipeline)
        val taken = pipeline.synchronized {
          pipeline.reading = false
          if turn != null && pipeline.take(turn) then
            if session != null then
              session.idle = false
              session.unlimited()
            true
          else false
        }
        if !taken || head == null || turn == null then
          permit.release()
          reading = false
          // The client ended the connection: what is being answered is given up, where the server is told to.
          if head == null && !refused && !stop.requested && http.connectionEnded && settings.stopWhenGone then
            val flying = pipeline.synchronized(pipeline.flying)
            if flying > 0 then
              gone = true
              flights.values().forEach(flight => flight.cancel())
        else
          // Answered alone: what may write before its answer, or take the connection for another protocol.
          val alone = head.header("Expect").nonEmpty || head.header("Upgrade").nonEmpty || head.method == "CONNECT"
          if alone then previous.awaitResult: Unit
          val flight = Future {
            var keep = false
            try keep = answer(http, head, secure, handler, settings, shutdown, connection, info, turn)
            catch
              case e: CancellationException => throw e
              case unread: HttpException    =>
                // A request refused before it was answered, as one too long: said in its turn, and the last.
                if turn.before.awaitResult.getOrElse(false) then
                  val response = HttpResponse(unread.status, Nil, HttpBody.text(unread.getMessage))
                  try write(http, response, "GET", "HTTP/1.1", kept = false): Unit
                  catch case e: IOException => ()
              case e: Throwable => failure.compareAndSet(null, e): Unit
            finally
              if !keep then stop.request()
              pipeline.synchronized {
                pipeline.flying -= 1
                if pipeline.flying == 0 && pipeline.reading && session != null then
                  session.idle = true
                  // Nothing under way: the time a connection is kept for, or none of it if the server is stopping.
                  if shutdown.requested then session.alarm.moveTo(System.nanoTime())
                  else session.within(settings.idleTimeout)
              }
              flights.remove(turn)
              turn.done.complete(Success(keep))
              permit.release()
          }
          flights.put(turn, flight)
          newest = turn
          if flight.poll().isDefined then flights.remove(turn): Unit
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
      // All that are being answered are answered, or have been stopped, before the connection is ended.
      val finishing = Future:
        var held = 0
        while held < settings.pipelining do
          permits.acquire(): Unit
          held += 1
      // Requests are read no more, as by a server that is stopping: the client's going is still looked for, once
      // the body of the last request has been read, where the server is told to.
      if settings.stopWhenGone && !gone && !http.connectionEnded then
        val body = newest
        val watching = Future:
          if body != null then Async.either(body.read.asFuture, body.done.asFuture).awaitResult: Unit
          try http.gone()
          catch case _: IOException => true
        Async.either(finishing, watching).awaitResult match
          case Right(Success(true)) =>
            gone = true
            flights.values().forEach(flight => flight.cancel())
          case _ => ()
        watching.cancel()
        watching.awaitResult: Unit
      finishing.await
    val failed = failure.get()
    if failed != null then throw failed
    if gone then connection.abandon() else connection.endOfOutput()

  /** One request and its response: whether the connection is kept for another. */
  private def exchange[C^](
      http: Http1^,
      secure: Boolean,
      handler: HttpHandlerOf[C]^{C},
      settings: Settings,
      shutdown: Shutdown,
      session: (Session | Null)^,
      connection: Connection^,
      info: ConnectionInfo
  )(using Async^): Boolean =
    // Waiting for a request is where a server that is stopping leaves a connection: said first, and looked at after,
    // so that either this or the session's watch finds the other.
    if session != null then session.idle = true
    val head = if shutdown.requested then null else http.readRequestHead()
    if session != null then
      session.idle = false
      session.unlimited()
    if head == null then false
    else answer(http, head, secure, handler, settings, shutdown, connection, info, null)

  /** Answers the request of `head`, which was just read: whether the connection is kept for another. With `turn`, it is
    * one of those of its connection that are answered at once, and is written when the one before it has been.
    */
  private def answer[C^](
      http: Http1^,
      head: RequestHead,
      secure: Boolean,
      handler: HttpHandlerOf[C]^{C},
      settings: Settings,
      shutdown: Shutdown,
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
    var exceeded = false
    val framed =
      val whole = http.requestBody(head)
      if settings.maxBody == Long.MaxValue then whole
      else
        new ByteSource:
          private var read = 0L
          def readOrNull()(using Async^): Chunk[Byte] | Null =
            val chunk = whole.readOrNull()
            if chunk != null then
              read += chunk.size
              if read > settings.maxBody then
                exceeded = true
                throw new HttpException(s"A body of more than ${settings.maxBody} bytes", 413)
            chunk
    // A client that waits to be told before it sends its body is told as the body is first read.
    var waiting = head.header("Expect").exists(_.equalsIgnoreCase("100-continue"))
    val body =
      if !waiting then framed
      else
        new ByteSource:
          def readOrNull()(using Async^): Chunk[Byte] | Null =
            if waiting then
              waiting = false
              http.writeResponseHead(ResponseHead(100, Nil))
            framed.readOrNull()
    // Whether the client has gone is looked at while nothing of the request is being read: from when its body has
    // been read to its end, or at once if it has none.
    // Answered at once with others, the client's going is seen by what reads the requests after this one.
    val watched = settings.stopWhenGone && turn == null
    val read = if turn != null then turn.read else Future.Promise[Unit]()
    var told = !watched && turn == null
    def bodyRead(): Unit = if !told then
      told = true
      read.complete(Success(()))
    if !http.bodyUnread then bodyRead()
    val lent =
      if !watched && turn == null then body
      else
        // With what trailed the body, which is the body's to say.
        ReceivedBody(
          new ByteSource:
            def readOrNull()(using Async^): Chunk[Byte] | Null =
              val chunk = body.readOrNull()
              if chunk == null then bodyRead()
              chunk
          ,
          body
        )
    // The request's own scope: its body is of it, and so may its answer be, which is written before it ends.
    Scope:
      val incoming = Incoming(
        HttpRequest(
          head.method,
          if secure then "https" else "http",
          head.header("Host").getOrElse(""),
          head.target,
          head.headers.filterNot(header => Own.exists(header.name.equalsIgnoreCase)),
          NoBody
        ),
        Lent(lent),
        info,
        declared
      )
      def handled()(using Async^) =
        try handler(incoming)
        catch
          case e: CancellationException => throw e
          case e: HttpException         => HttpResponse(e.status, Nil, HttpBody.text(e.getMessage))
          case NonFatal(e)              => HttpResponse(500)
      val response =
        if !watched then handled()
        else
          // Answered by a future of its own, so that it can be stopped, beside one that waits for the client to end
          // the connection or to send more, which is then the next request's and tells nothing more of the client.
          Async.group:
            val handling = Future(handled())
            val watching = Future:
              read.asFuture.await
              try http.gone()
              catch case _: IOException => true
            Async.either(handling, watching).awaitResult match
              case Left(answer) =>
                // No read is left under way for the head of the next request to meet.
                watching.cancel()
                watching.awaitResult: Unit
                answer.get
              case Right(Success(true)) =>
                handling.cancel()
                handling.awaitResult: Unit
                throw new Gone
              case Right(_) => handling.awaitResult.get
      // One of those answered at once is written when the one before it has been, if the connection goes on then.
      if turn != null && !turn.before.awaitResult.getOrElse(false) then
        response.body.written(Failure(new IOException("The connection ended before this was written")))
        false
      else
        // A client that waits to be told, answered that all is well with a body that is made as it is written: the
        // body may be made of the request's, as one that is sent back is, and it is too late to tell the client once
        // the answer's head is written. So it is told now.
        if waiting && response.status / 100 == 2 && made(response.body) then
          waiting = false
          http.writeResponseHead(ResponseHead(100, Nil))
        // A server that is stopping answers, and keeps nothing: which is said with the last it answers.
        val stopping = if turn == null then shutdown.requested else turn.of.last(turn)
        // A body that was never asked for is not on its way: the connection is not read further.
        // And neither is one cut off for its length.
        val kept = !waiting && !exceeded && !stopping && Http1.keptAlive(head.version, head.headers)
        try write(http, response, head.method, head.version, kept)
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
    http.writeResponseHead(ResponseHead(code, headers))
    if bodiless then response.body.written(Success(()))
    else response.body.writeTo(http.bodySink(length, framed = chunked))
    keeping

  /** Whether `body` is made as it is written, and so may yet read the request it answers. */
  private def made(body: HttpBody^): Boolean = body match
    case HttpBody.Source(_, _) | HttpBody.Streamed(_, _) => true
    case HttpBody.Listened(inner, _)                     => made(inner)
    case HttpBody.Trailed(inner, _)                      => made(inner)
    case _                                               => false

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
