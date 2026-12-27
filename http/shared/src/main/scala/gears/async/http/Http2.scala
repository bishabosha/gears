package gears.async.http

import gears.async.Async
import gears.async.CancelSource
import gears.async.Cancellable
import gears.async.CompletionGroup
import gears.async.Future
import gears.async.Semaphore
import gears.async.cancellationScope
import gears.async.streams.Binary
import gears.async.streams.ByteChunk
import gears.async.streams.ByteReader
import gears.async.streams.ByteSource
import gears.async.streams.Chunk
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.net.Connection
import gears.async.uninterruptible

import java.io.IOException
import java.nio.charset.StandardCharsets.ISO_8859_1
import java.util.ArrayDeque
import java.util.HashMap
import java.util.concurrent.CancellationException
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration.*
import scala.util.Success
import scala.util.control.NonFatal

import language.experimental.captureChecking

/** A connection that did not speak HTTP/2 as it is spoken, or was told by its peer that it had not: with the code of
  * the error, as HTTP/2 numbers them. It is the end of the connection.
  */
final class Http2Exception(message: String, val code: Int) extends IOException(message)

/** How much an HTTP/2 peer may send of what costs it nothing and this end something, before the connection is ended for
  * it (`ENHANCE_YOUR_CALM`): what keeps one connection from wearing an end out with frames that ask for nothing. The
  * defaults are far more than a peer has use for, and a client or a server that is stricter, or laxer, says so.
  *
  * @param idleFrames
  *   how many frames a peer may send at once of those that ask something of this end and nothing of it: a ping,
  *   settings, a stream's reset, a priority, or data with nothing in it. They are counted together
  * @param idleFramesPerSecond
  *   how many more of them it may send with each second that passes, up to `idleFrames` again: with 0, none, and
  *   `idleFrames` is all a connection ever has
  * @param windowUpdatesPerFrame
  *   how many window updates a peer may send for each frame of data it was sent and each stream there has been, and as
  *   many besides. An upload has many, and is not sent data: it is why these are counted against what was sent
  */
final case class Http2Limits(idleFrames: Int = 1000, idleFramesPerSecond: Int = 50, windowUpdatesPerFrame: Int = 10):
  require(idleFrames > 0, s"A peer may send some frames that ask for nothing: $idleFrames")
  require(idleFramesPerSecond >= 0, s"A peer is given frames back, or none: $idleFramesPerSecond")
  require(windowUpdatesPerFrame > 0, s"A peer may send some window updates: $windowUpdatesPerFrame")

/** A request that the peer did not take, on a connection that speaks HTTP/2: nothing was made of it, and it may be sent
  * again, over another connection.
  */
final class Http2Refused(message: String) extends IOException(message)

/** One connection speaking HTTP/2 (RFC 9113), as a client or as a server: many requests at once, each a stream of its
  * own, whose frames are told apart by its number, and each held to how much its reader has room for.
  *
  * Nothing reads the connection but whoever waits for something of it. Whoever does reads frames, one at a time, and
  * each is acted on as it is read, whichever stream it is of, until what was waited for is there; anyone who waits
  * meanwhile is told after each frame. So a server's connection is read by the future that serves it, and a client's by
  * whichever of its requests is waiting, and no future has to be kept running for a connection that nobody uses.
  *
  * A frame that has something to answer, as a ping has, is answered by whoever read it, before it reads on. A peer that
  * will not read while it writes can so hold a connection up: nothing here reads and writes at once for one waiter.
  */
private[http] final class Http2(
    connection: Connection^,
    client: Boolean,
    already: Chunk[Byte],
    maxHead: Int,
    inbound: () -> ArrayDeque[Chunk[Byte]] = () => ArrayDeque[Chunk[Byte]]() // what each stream's data is kept in
):
  import Http2.*

  // What was read from the connection and not yet taken: it begins with `already`.
  private val reader = ByteReader(connection, already)

  // Under this object's lock, all that follows.
  private val streams = HashMap[Int, Flow]()
  private val accepted = ArrayDeque[Flow]() // a server's: the streams begun and not yet served
  private var sendWindow = DefaultWindow.toLong // how much the peer has room for, of all streams together
  private var peerWindow = DefaultWindow // how much it has room for of each stream, to begin with
  private var peerFrame = DefaultFrame // the largest frame it takes
  @volatile private var peerStreams = Int.MaxValue // how many streams it takes at once
  private var peerSettled = false // it has said what its settings are
  private var peerTunnels = false // a server's word that a stream may be asked for as another protocol's (RFC 8441)
  private var consumed = 0 // what was taken of all streams together and not yet said to be
  private var nextStream = if client then 1 else 2
  private var lastPeerStream = 0
  private var refusing = false // a server's: no more streams are taken
  private var peerLeft = Int.MaxValue // the last stream the peer will go on with, once it has said it is leaving
  private var failure: IOException | Null = null // what ended the connection
  private var finished = false // read to its end

  private val decoder = new Hpack.Decoder(HeaderTable, maxHead)
  private val encoder = new Hpack.Encoder
  private val writing = Semaphore(1) // one frame at a time, whoever writes it
  private val opening = Semaphore(1) // a client's: one stream at a time is begun
  private val reading = AtomicBoolean(false) // someone is reading frames
  // Those who wait for something that another's read is to bring, in the order they began to: under the lock.
  private val waiters = java.util.LinkedHashSet[Waiter]()

  /** A stream, as this end keeps track of it. */
  private final class Flow(val id: Int, var sendWindow: Long):
    val inbound = Http2.this.inbound()
    var head: Seq[Header] | Null = null
    var trailers = Seq.empty[Header] // what came after the body
    var ended = false // the peer has sent all it will
    var sent = false // and so has this end
    var ahead: Seq[Header] | Null = null // its writer's: its head, held to be written with the first of its data
    var givenUp: CancelSource | Null =
      null // a server's: cancelled when the peer gives the stream up, which stops what answers it
    var reset: IOException | Null = null
    var window = Window // how much more the peer may send
    var consumed = 0 // what was taken and not yet said to be
    var released = false
    var cut = false // released before all of what the peer sent of it was read
    var within: FiniteDuration | Null = null // a protocol's stream: how long each read of it may wait
    var until = Long.MaxValue // and when they are all to have something by
    var dropped = false // let go of from this end, which the peer is to be told whatever it has sent
    var due = Long.MaxValue // a client's: when whoever waits on the stream has waited long enough
    var late = false // it has
    var sendWithin: FiniteDuration | Null = null // a protocol's stream: how long each write of it may wait, if told
    var sendDue = Long.MaxValue // when whoever waits for room to send more of it has waited long enough
    var sendLate = false // it has

  // ---- Waiting, and reading

  /** One who waits until `ready`, which is looked at under the lock, by whoever changed something. */
  private final class Waiter(val ready: () ->{Http2.this} Boolean):
    val woken = Future.Promise[Unit]()

  /** Something changed: those who waited for it are woken, and only those. Where nobody is reading the connection, the
    * first of the others is woken too, to read it: they wait on what only a read can bring.
    */
  private def told(): Unit =
    var first: Waiter | Null = null
    var others: List[Waiter] | Null = null
    synchronized {
      if !waiters.isEmpty then
        val each = waiters.iterator()
        while each.hasNext do
          val waiter = each.next()
          if waiter.ready() then
            each.remove()
            if first == null then first = waiter
            else others = waiter :: (if others == null then Nil else others.nn)
        if first == null && !reading.get() && !waiters.isEmpty then
          val each = waiters.iterator()
          first = each.next()
          each.remove()
    }
    if first != null then first.nn.woken.complete(Success(()))
    if others != null then others.nn.foreach(_.woken.complete(Success(())))

  /** Waits until `ready`, which is looked at under the lock, reading the connection meanwhile if nobody else is. */
  private def await(ready: ->{this} Boolean)(using Async^): Unit =
    var done = false
    while !done do
      if synchronized(ready) then done = true
      else if reading.compareAndSet(false, true) then
        // The connection is this one's to read, a frame at a time, until what it waits for has come: those whom a
        // frame was for are told after each, and whoever is to read on, once this one has what it wanted.
        try
          while !synchronized(ready) do
            if client || pingEvery != null || stallWithin != null || limited then bound()
            step()
            told()
          done = true
        finally
          reading.set(false)
          told()
      else
        val waiter = new Waiter(() => ready)
        // Looked at again as it begins to wait: what changed since, and a reader that left since, are not missed.
        val waits = synchronized {
          if ready || !reading.get() then false
          else
            waiters.add(waiter)
            true
        }
        if waits then
          var woken = false
          try
            waiter.woken.asFuture.awaitResult: Unit
            woken = true
          finally
            if !woken then
              // Stopped as it waited: woken, perhaps, to read, and not going to, so that another is.
              synchronized(waiters.remove(waiter))
              told()

  private def dead: Boolean = failure != null || finished

  // A client's: how long the head of a response is waited for, and each piece of its body.
  @volatile private var headWithin: FiniteDuration | Null = null
  @volatile private var bodyWithin: FiniteDuration | Null = null

  /** Gives each request `head` for the head of its response to come in, and each read of a body `body` to have
    * something in: what has nothing by then fails with a `TimeoutException`, and its request is given up, the
    * connection and the others on it as they were. It is the time of whoever reads the connection, which is one of
    * those who wait on it: a wait that began while another's read was under way is seen to be over when that read is,
    * which is within a quarter of the shorter limit.
    */
  def within(head: FiniteDuration | Null, body: FiniteDuration | Null): Unit =
    headWithin = head
    bodyWithin = body

  // How long the peer may say nothing, while something is under way, before it is asked whether it is there, and how
  // long it has to say so. Under the lock: when it was last heard from, and when it was asked.
  @volatile private var pingEvery: FiniteDuration | Null = null
  private var heard = System.nanoTime()
  private var asked = 0L // or 0, where it has not been since it was heard from

  /** Has a peer that says nothing for `every`, while a request of the connection is under way, asked whether it is
    * there (a ping), and the connection given up, for all who wait on it, if nothing has come from it `every` after
    * that: which is how a peer that went without a word is found out, where nothing else limits the wait. A client asks
    * while it waits for a response, and a server while it answers: a connection with nothing under way is not asked
    * after, by either. With `null`, it is not asked.
    */
  def pinging(every: FiniteDuration | Null): Unit = pingEvery = every

  // How long the peer has to take something of what is written to it, and to make room for more of a stream.
  @volatile private var stallWithin: FiniteDuration | Null = null

  /** Gives the peer `limit` to take something of what is sent it, each time. A connection that takes nothing of a write
    * in that time is given up, for all who wait on it, and reset. A stream the peer makes no room for in that time, by
    * not reading what it was sent of it, or of the connection, has its write fail with a `TimeoutException`, the
    * connection and the streams it does read as they were. With `null`, it is waited on.
    */
  def sendingWithin(limit: FiniteDuration | Null): Unit =
    stallWithin = limit
    connection.writeWithin(limit)

  // Whether a stream that is another protocol's has ever had its reads or its writes given a limit.
  @volatile private var limited = false

  // How long the read that is about to be made may take: until the first of those who wait has waited enough, or the
  // server is to be asked whether it is there.
  private def bound(): Unit =
    val head = headWithin
    val body = bodyWithin
    val ping = pingEvery
    val stall = stallWithin
    if head != null || body != null || ping != null || stall != null || limited then
      val shortest = math.min(
        math.min(
          if head == null then Long.MaxValue else head.toNanos,
          if body == null then Long.MaxValue else body.toNanos
        ),
        if stall == null then Long.MaxValue else stall.toNanos
      )
      val now = System.nanoTime()
      val (due, next) = synchronized {
        var due = Long.MaxValue
        streams.values().forEach { flow =>
          if flow.due < due then due = flow.due
          if flow.sendDue < due then due = flow.sendDue
        }
        val asking = ping != null && (client || !streams.isEmpty)
        (due, if !asking then Long.MaxValue else (if asked != 0L then asked else heard) + ping.nn.toNanos - now)
      }
      val remaining = if due == Long.MaxValue then Long.MaxValue else due - now
      val quarter = if shortest == Long.MaxValue then Long.MaxValue else shortest / 4
      val least = math.min(math.min(remaining, quarter), next)
      connection.readWithin(if least == Long.MaxValue then null else math.max(least, 1000000L).nanos)

  // After a read that had nothing in time: the server is asked whether it is there, if it has been quiet long enough,
  // and given up if it was asked that long ago.
  private def quiet()(using Async^): Unit =
    val ping = pingEvery
    if ping != null then
      val now = System.nanoTime()
      val (ask, gone) = synchronized {
        if !client && streams.isEmpty then
          // Nothing under way: it is not asked after, and is as if just heard from when something next is.
          heard = now
          asked = 0L
          (false, false)
        else if asked != 0L then (false, now - asked >= ping.toNanos)
        else if now - heard >= ping.toNanos then
          asked = now
          (true, false)
        else (false, false)
      }
      if gone then fail(new IOException(s"The peer said nothing for $ping, and nothing to a ping for as long"))
      else if ask then
        try write(Ping, 0, 0, ByteChunk.wrap(new Array[Byte](8)))
        catch case e: IOException => fail(e)

  private def waitingUntil(flow: Flow, limit: FiniteDuration | Null): Unit =
    if limit != null then synchronized { flow.due = System.nanoTime() + limit.toNanos }

  // Under the lock, when a wait is over: whether it was for too long.
  private def overdue(flow: Flow): Boolean =
    flow.due = Long.MaxValue
    val late = flow.late
    flow.late = false
    late

  /** Ends the connection for everyone who waits on it. */
  private def fail(e: IOException): Unit = synchronized {
    if failure == null then failure = e
    streams.values().forEach(flow => if flow.reset == null && !flow.ended then flow.reset = e)
  }

  private def error(message: String, code: Int): Nothing = throw new Http2Exception(message, code)

  // How many more frames the peer may send of those that cost it nothing and this end something, each an answer or a
  // stream undone: it is given them back as time goes by. Whoever reads the connection's.
  // Under the lock: how many window updates the peer has sent, how many frames of data this end has, and how many
  // streams there have been.
  private var updates = 0L
  private var dataSent = 0L
  private var flows = 0L
  private var limits = Http2Limits()
  private var spare = limits.idleFrames
  private var spared = System.nanoTime()

  // A server's: whether a stream may be asked for as another protocol's.
  private var tunnelling = true

  /** A server's: whether its clients may ask for a stream as another protocol's (RFC 8441), which they may unless told.
    * Said before anything is read.
    */
  def tunnelling(allowed: Boolean): Unit = tunnelling = allowed

  /** Has the peer held to `limits`, from here on: said before anything is read. */
  def limiting(limits: Http2Limits): Unit =
    this.limits = limits
    spare = limits.idleFrames

  /** Counts a frame that asks something of this end and nothing of the peer: a ping, settings, a reset, a priority, or
    * data with nothing in it. A peer has use for some, and for a great many at once none but to wear this end out,
    * which is what a connection is ended for (`ENHANCE_YOUR_CALM`).
    */
  private def idle(what: String): Unit =
    val each = limits.idleFramesPerSecond
    if each > 0 then
      val now = System.nanoTime()
      val back = (now - spared) / (1000000000L / each)
      if back > 0 then
        spare = math.min(limits.idleFrames.toLong, spare + back).toInt
        spared += back * (1000000000L / each)
    spare -= 1
    if spare < 0 then error(s"More $what than a peer has any use for", EnhanceYourCalm)

  /** The length a frame says it is of: the frame whose first nine bytes are held, from `at` on. */
  private def lengthAt(at: Int): Int =
    ((reader(at) & 0xff) << 16) | ((reader(at + 1) & 0xff) << 8) | (reader(at + 2) & 0xff)

  /** The stream it says it is of. */
  private def streamAt(at: Int): Int =
    ((reader(at + 5) & 0x7f) << 24) | ((reader(at + 6) & 0xff) << 16) | ((reader(at + 7) & 0xff) << 8) |
      (reader(at + 8) & 0xff)

  private def int(bytes: Chunk[Byte], at: Int): Int = Binary.decodeInt(bytes, at)

  /** Reads what goes on with a block of headers of `stream`, whose first frame is held and ends at `from`: until all of
    * it is held. It goes on in the frames that follow, and in nothing else.
    */
  private def needBlock(stream: Int, from: Int)(using Async^): Unit =
    var end = from
    var size = from - 9
    var whole = false
    while !whole do
      if !reader.need(end + 9) then error("The connection ended in the middle of a block of headers", Protocol)
      val more = lengthAt(end)
      if (reader(end + 3) & 0xff) != Continuation || streamAt(end) != stream then
        error("A block of headers with something else in the middle of it", Protocol)
      if more > DefaultFrame then error(s"A frame of $more bytes", FrameSize)
      size += more
      if size > 4 * maxHead then error("A block of headers that goes on too long", EnhanceYourCalm)
      whole = (reader(end + 4) & EndHeaders) != 0
      end += 9 + more
      if !reader.need(end) then error("The connection ended in the middle of a block of headers", Protocol)

  /** Reads one frame and acts on it. What goes wrong with it ends the connection, the peer told why if it can be.
    *
    * Nothing is taken of what was read until all of the frame is held, and all of its block, where it begins one of
    * headers: whoever reads may be stopped as it waits for the rest, and the next to read begins where the frame does.
    */
  private def step()(using Async^): Unit =
    try
      if !reader.need(9) then
        synchronized { finished = true }
        fail(new IOException("The connection ended"))
      else
        val length = lengthAt(0)
        val kind = reader(3) & 0xff
        val flags = reader(4) & 0xff
        val stream = streamAt(0)
        if length > DefaultFrame then error(s"A frame of $length bytes", FrameSize)
        if !reader.need(9 + length) then
          synchronized { finished = true }
          fail(new IOException("The connection ended in the middle of a frame"))
        else
          if kind == Headers && (flags & EndHeaders) == 0 then needBlock(stream, 9 + length)
          reader.skip(9)
          val payload = reader.take(length)
          if pingEvery != null then
            synchronized {
              heard = System.nanoTime()
              asked = 0L
            }
          frame(kind, flags, stream, payload)
    catch
      case e: CancellationException => throw e
      case e: Http2Exception        =>
        fail(e)
        try goAway(e.code)
        catch case NonFatal(_) => ()
      case e: HpackException =>
        fail(e)
        try goAway(Compression)
        catch case NonFatal(_) => ()
      case e: IOException => fail(e)
      // A read that had nothing in time: those who have waited long enough are told, and the connection is as it was.
      case e: TimeoutException =>
        synchronized {
          val now = System.nanoTime()
          streams.values().forEach { flow =>
            if flow.due <= now then flow.late = true
            if flow.sendDue <= now then flow.sendLate = true
          }
        }
        quiet()

  /** The payload of a frame that may be padded, the padding left out. */
  private def unpadded(flags: Int, payload: Chunk[Byte]): Chunk[Byte] =
    if (flags & Padded) == 0 then payload
    else
      val length = payload.size
      if length < 1 then error("A padded frame with no room for its padding", FrameSize)
      val padding = payload(0) & 0xff
      if padding >= length then error("A frame with more padding than there is of it", Protocol)
      payload.take(length - padding).drop(1)

  private def frame(kind: Int, flags: Int, stream: Int, payload: Chunk[Byte])(using Async^): Unit = kind match
    case Data =>
      if stream == 0 then error("Data that is of no stream", Protocol)
      val length = payload.size
      val data = unpadded(flags, payload)
      val size = data.size
      if size == 0 && (flags & EndStream) == 0 then idle("data with nothing in it")
      // Kept until its stream's reader takes it: a little of it is copied, so that it does not keep all of what it
      // was read with.
      val bytes = if size < Small then ByteChunk.wrap(data.toArray) else data
      // The whole frame counts against what there was room for, its padding too.
      val unknown = synchronized {
        val flow = streams.get(stream)
        if flow == null || flow.released || flow.reset != null then true
        else
          if flow.ended then error("Data after the end of its stream", StreamClosed)
          flow.window -= length
          if flow.window < 0 then error("More data than there was room for", FlowControl)
          if size > 0 then flow.inbound.addLast(bytes)
          // What padding there was is nobody's to take: it is given back at once.
          flow.consumed += length - size
          consumed += length - size
          if (flags & EndStream) != 0 then flow.ended = true
          false
      }
      // Of a stream that is done with here, or never was: nobody will take it, and its room is given back at once.
      if unknown then credit(null, length)
    case Headers =>
      if stream == 0 then error("Headers that are of no stream", Protocol)
      var block = unpadded(flags, payload)
      if (flags & Priority) != 0 then
        if block.size < 5 then error("Headers with no room for their priority", FrameSize)
        block = block.drop(5)
      // What goes on with it is held, and is as it is to be (`needBlock`).
      var whole = (flags & EndHeaders) != 0
      while !whole do
        val more = lengthAt(0)
        whole = (reader(4) & EndHeaders) != 0
        reader.skip(9)
        block = block ++ reader.take(more)
      val headers = decoder.decode(block.toArray)
      val last = (flags & EndStream) != 0
      // Malformed headers end their stream and not the connection: they were decoded, so what follows still is.
      var givenUp: CancelSource | Null = null
      val refused = synchronized {
        val flow = streams.get(stream)
        if flow != null then
          val trailing =
            !(flow.head == null || flow.head.nn.exists(h => h.name == ":status" && h.value.startsWith("1")))
          if trailing && !last then error("Headers in the middle of a stream that are not its last", Protocol)
          if !Http2.wellFormed(
              headers,
              if trailing then Http2.Trailers else if client then Http2.Response else Http2.Request
            )
          then
            if flow.reset == null then
              flow.reset = new Http2Exception("Headers that are malformed", Protocol)
              givenUp = flow.givenUp
              Protocol
            else 0
          else
            if trailing then flow.trailers = plain(headers) // what follows a body
            else flow.head = headers
            if last then flow.ended = true
            0
        else if client || ((stream & 1) == 1 && stream <= lastPeerStream) then 0 // of a stream done with here
        else if (stream & 1) == 0 then error(s"A stream numbered $stream", Protocol)
        else
          lastPeerStream = stream
          if refusing || streams.size >= Streams then RefusedStream
          else if !Http2.wellFormed(headers, Http2.Request) then Protocol
          else
            val flow = new Flow(stream, peerWindow.toLong)
            flows += 1
            flow.head = headers
            flow.ended = last
            streams.put(stream, flow)
            accepted.addLast(flow)
            0
      }
      if givenUp != null then givenUp.nn.cancel()
      if refused != 0 then answer(ResetStream, 0, stream, Binary.encodeInt(refused))
    case PriorityFrame =>
      if payload.size != 5 then error("A priority that is not one", FrameSize)
      idle("priorities")
    case ResetStream =>
      if payload.size != 4 then error("A reset that is not one", FrameSize)
      if stream == 0 then error("A reset of no stream", Protocol)
      idle("resets")
      val code = int(payload, 0)
      val givenUp = synchronized {
        val flow = streams.get(stream)
        if flow != null && flow.reset == null then
          flow.reset =
            if code == RefusedStream then new Http2Refused("The request was not taken")
            else new IOException(s"The peer gave the stream up (${named(code)})")
          flow.givenUp
        else null
      }
      // Nobody is left to answer: what was answering stops, and no longer counts against what the peer may ask.
      if givenUp != null then givenUp.cancel()
    case Settings =>
      if stream != 0 then error("Settings that are of a stream", Protocol)
      if (flags & Ack) != 0 then
        if payload.nonEmpty then error("An acknowledgement with something in it", FrameSize)
      else
        idle("settings")
        val length = payload.size
        if length % 6 != 0 then error("Settings that are not settings", FrameSize)
        synchronized {
          peerSettled = true
          var at = 0
          while at < length do
            val id = ((payload(at) & 0xff) << 8) | (payload(at + 1) & 0xff)
            val value = int(payload, at + 2)
            id match
              case 1 => encoder.resize(if value < 0 then Int.MaxValue else value) // the table headers are written with
              case 3 => peerStreams = if value < 0 then Int.MaxValue else value
              case 4 =>
                if value < 0 then error("A window larger than a window can be", FlowControl)
                val change = value - peerWindow
                peerWindow = value
                streams.values().forEach(flow => flow.sendWindow += change)
              case 5 =>
                if value < DefaultFrame || value > 16777215 then error("A frame size that is not allowed", Protocol)
                peerFrame = value
              case 8 =>
                if value != 0 && value != 1 then error("A setting that is neither on nor off", Protocol)
                // Once given, it is not taken back.
                if peerTunnels && value == 0 then error("Leave to ask for a protocol, taken back", Protocol)
                peerTunnels = value == 1
              case _ => () // what is not known
            at += 6
        }
        answer(Settings, Ack, 0, Chunk.empty)
    case PushPromise => error("A push, which was not asked for", Protocol)
    case Ping        =>
      if payload.size != 8 then error("A ping that is not one", FrameSize)
      if stream != 0 then error("A ping that is of a stream", Protocol)
      if (flags & Ack) == 0 then
        idle("pings")
        answer(Ping, Ack, 0, payload)
    case GoAway =>
      if payload.size < 8 then error("A leave-taking that is not one", FrameSize)
      val last = int(payload, 0) & 0x7fffffff
      val code = int(payload, 4)
      synchronized {
        peerLeft = last
        // What the peer will not go on with was never begun there.
        if client then
          streams.values().forEach { flow =>
            if flow.id > last && flow.reset == null then
              flow.reset =
                if code == NoError then new Http2Refused("The server is leaving")
                else new Http2Exception(s"The server left (${named(code)})", code)
          }
      }
    case WindowUpdate =>
      if payload.size != 4 then error("A window update that is not one", FrameSize)
      val more = int(payload, 0) & 0x7fffffff
      if more == 0 then error("A window update of nothing", Protocol)
      synchronized {
        // Room is given back for data that was sent, and for streams begun: a peer with more of it to give than
        // those account for gives it to no purpose but to be read.
        updates += 1
        if updates > limits.windowUpdatesPerFrame * (1 + flows + dataSent) then
          error("More window updates than there was anything sent to make room for", EnhanceYourCalm)
        if stream == 0 then
          sendWindow += more
          if sendWindow > Int.MaxValue then error("A window larger than a window can be", FlowControl)
        else
          val flow = streams.get(stream)
          if flow != null then flow.sendWindow += more
      }
    case Continuation => error("The rest of a block of headers, with no beginning", Protocol)
    case _            => () // what is not known is passed over

  // ---- Writing

  /** Writes whole frames, as one write. The connection is every stream's, and a frame cut short by the end of one would
    * be the end of them all.
    *
    * Where the peer is given a time to take what is sent (`sendingWithin`), the writer's cancellation does not
    * interrupt the write, which that time bounds: the writer is cancelled at what it next waits for, and so one that is
    * cancelled here has written nothing, or has ended the connection. That time is short once the whole connection is
    * being stopped (`stoppable`). Where it is given none, a cancelled writer is not kept waiting on the peer: the write
    * is interrupted, and if that cut a frame short the connection is given up, for all who wait on it, and reset.
    */
  private def put(made: => Chunk[Byte])(using Async^): Unit =
    val guard = writing.acquire()
    var whole = false
    try
      // Made with the turn to write: a block of headers is to be read in the order it was made in.
      val frames = made
      if stallWithin != null then
        uninterruptible:
          writeInTime(frames)
          whole = true
      else
        connection.write(frames)
        whole = true
    catch
      case _: CancellationException if whole => ()
      case e: CancellationException          =>
        fail(new IOException("A frame was cut short, its writer being cancelled", e))
        told()
        connection.reset()
        throw e
      // Part of a frame may have gone: nothing more can be said over the connection, by anyone.
      case e: TimeoutException =>
        fail(new IOException("The peer did not take what was written in the time it had", e))
        told()
        throw e
    finally
      guard.release()
      settle()

  // Under the lock: the write to the connection that is under way, where it is to be over in time (`writeInTime`), and
  // whether the time it had is up, the connection having been stopped.
  private var underWay: CompletionGroup | Null = null
  private var stopped = false

  /** Writes `frames` to the connection, which has the time that writes have to take them, and once the connection is
    * being stopped (`stoppable`) no more than a little: it then fails with a `TimeoutException`, as it does where the
    * other is up, and the connection is reset. It is only the write that is given up so, and not whoever asked for it.
    */
  private def writeInTime(frames: Chunk[Byte])(using Async^): Unit =
    val group = CompletionGroup()
    val late = synchronized {
      underWay = group
      stopped
    }
    if late then group.cancel()
    try Async.withNewCompletionGroup(group)(connection.write(frames))
    catch
      case e: CancellationException if synchronized(stopped) =>
        connection.reset()
        throw new TimeoutException(s"The peer did not take what was being written within $Notice of the end")
    finally synchronized { underWay = null }

  private def stop(): Unit =
    val group = synchronized {
      stopped = true
      underWay
    }
    if group != null then group.cancel()

  /** Does `serving`, which is all that is done with the connection: where it is cancelled, there is no other stream to
    * keep the connection for, and the peer has a little time, and not all that writes have, to take what is being
    * written. After that it is cut, and the connection reset.
    */
  def stoppable(serving: Async^ ?=> Unit)(using async: Async^): Unit =
    val timer = AtomicReference[Cancellable | Null](null)
    val stopping = new Cancellable:
      def cancel(): Unit = timer.set(async.scheduler.schedule(Notice, () => stop()))
    try cancellationScope(stopping)(serving)
    finally
      val due = timer.get()
      if due != null then due.cancel()

  // Whole frames that are to be written by whoever next has the turn to write, or has it now: under the lock.
  private var owed = Chunk.empty[Byte]
  private var owedWithin = Notice // how long the peer has to take them in: the longest any of them was given

  /** Has `frames` written, whether or not the caller is cancelled, and without waiting for the turn to write: whoever
    * has it writes them when it is done. What is said of a stream that is let go of, which is most often because
    * whoever asked for it was cancelled.
    */
  private def owe(frames: Chunk[Byte], within: FiniteDuration = Notice)(using Async^): Unit =
    synchronized {
      owed = owed ++ frames
      if within > owedWithin then owedWithin = within
    }
    settle()

  /** Writes what is owed, if nobody has the turn to write: whoever has it does this after. The peer has a time to take
    * it in, whether or not it is given one for the rest, as nothing interrupts it. Fails with nothing.
    */
  private def settle()(using Async^): Unit =
    var trying = true
    while trying && synchronized(owed.nonEmpty && failure == null) do
      writing.poll() match
        case None        => trying = false
        case Some(guard) =>
          try
            val (frames, within) = synchronized {
              val taken = (owed, owedWithin)
              owed = Chunk.empty
              owedWithin = Notice
              taken
            }
            val stall = stallWithin
            if frames.nonEmpty then
              uninterruptible:
                if stall == null then connection.writeWithin(within)
                try writeInTime(frames)
                finally if stall == null then connection.writeWithin(null)
          catch
            case _: CancellationException => () // once it was written
            case e: IOException           => trying = false // of a connection that is gone
            case e: TimeoutException      =>
              fail(new IOException("The peer took nothing of what it was told of a stream's end", e))
              told()
              connection.reset()
          finally guard.release()

  /** A frame: the nine bytes that say what it is, and then `payload` as it is. */
  private def framed(kind: Int, flags: Int, stream: Int, payload: Chunk[Byte]): Chunk[Byte] =
    val length = payload.size
    val head = new Array[Byte](9)
    head(0) = (length >>> 16).toByte
    head(1) = (length >>> 8).toByte
    head(2) = length.toByte
    head(3) = kind.toByte
    head(4) = flags.toByte
    head(5) = (stream >>> 24).toByte
    head(6) = (stream >>> 16).toByte
    head(7) = (stream >>> 8).toByte
    head(8) = stream.toByte
    ByteChunk.wrap(head) ++ payload

  private def write(kind: Int, flags: Int, stream: Int, payload: Chunk[Byte])(using Async^): Unit =
    put(framed(kind, flags, stream, payload))

  /** Writes a frame that answers one of the peer's. It is the peer's to have, whoever read what it answers: where that
    * one is cancelled before it has the turn to write, whoever has the turn writes it.
    */
  private def answer(kind: Int, flags: Int, stream: Int, payload: Chunk[Byte])(using Async^): Unit =
    val frames = framed(kind, flags, stream, payload)
    try put(frames)
    catch
      case e: CancellationException =>
        owe(frames)
        throw e

  /** Tells the peer that this end is leaving, and why: no stream after the last it began is gone on with. */
  def goAway(code: Int = NoError)(using Async^): Unit =
    val last = synchronized {
      refusing = true
      lastPeerStream
    }
    write(GoAway, 0, 0, Binary.encodeInt(last) ++ Binary.encodeInt(code))

  /** Writes a block of headers, in as many frames as the peer's frames take it in: one after another, with nothing
    * between them.
    */
  private def putHeaders(stream: Int, headers: Seq[Header], last: Boolean, held: Flow | Null = null)(using
      Async^
  ): Unit =
    if !headers.forall(Http2.sendable) then throw new IllegalArgumentException("A header that cannot be written")
    // Held, for a body that is at hand: written with the first of it, as one.
    if held != null then held.ahead = headers else put(block(stream, headers, last))
    if last then
      synchronized {
        val flow = streams.get(stream)
        if flow != null then flow.sent = true
      }

  /** The frames of a block of headers. With the turn to write: they are read in the order they are made in. */
  private def block(stream: Int, headers: Seq[Header], last: Boolean): Chunk[Byte] =
    var block = ByteChunk.wrap(encoder.encode(headers))
    val most = synchronized(peerFrame)
    var frames = Chunk.empty[Byte]
    var first = true
    while first || block.nonEmpty do
      val (piece, rest) = block.splitAt(most)
      val flags = (if rest.isEmpty then EndHeaders else 0) | (if first && last then EndStream else 0)
      frames = frames ++ framed(if first then Headers else Continuation, flags, stream, piece)
      block = rest
      first = false
    frames

  /** Writes `bytes` as the data of `flow`, as the peer has room for it, waiting where it has none. */
  private def putData(flow: Flow, bytes: Chunk[Byte], last: Boolean)(using Async^): Unit =
    var left = bytes
    while left.nonEmpty do
      // A head that was held for this is not kept waiting for room that the peer has yet to make.
      if flow.ahead != null && !synchronized(sendWindow > 0 && flow.sendWindow > 0) then put(ahead(flow))
      val own = synchronized(flow.sendWithin)
      val stall = if own != null then own else stallWithin
      val due = if stall == null then Long.MaxValue else System.nanoTime() + stall.toNanos
      if stall != null then synchronized { flow.sendDue = due }
      // The stream's own time is told by a timer: a read of another's may be under way that began with no limit, and
      // would not see that it is over.
      val timer =
        if own == null then null
        else
          summon[Async].scheduler.schedule(
            own,
            () =>
              synchronized { if flow.sendDue == due then flow.sendLate = true }
              told()
          )
      try await(dead || flow.released || flow.reset != null || (sendWindow > 0 && flow.sendWindow > 0) || flow.sendLate)
      catch
        // Stopped as it waited: it is nobody's time any more, which whoever reads on would go by.
        case e: Throwable =>
          synchronized {
            flow.sendDue = Long.MaxValue
            flow.sendLate = false
          }
          throw e
      finally if timer != null then timer.cancel()
      val size = synchronized {
        val late = flow.sendLate
        flow.sendDue = Long.MaxValue
        flow.sendLate = false
        if flow.released then throw new IOException("Nothing more is written of a stream that is over")
        if flow.reset != null then throw flow.reset.nn
        if failure != null then throw failure.nn
        if late && !(sendWindow > 0 && flow.sendWindow > 0) then
          throw new TimeoutException(s"The peer made no room for more of the stream within $stall")
        val size = math.min(left.size.toLong, math.min(sendWindow, flow.sendWindow)).toInt
        sendWindow -= size
        flow.sendWindow -= size
        size
      }
      // All that there is room for goes out as one write, in as many frames as it takes.
      val (now, rest) = left.splitAt(size)
      val end = last && rest.isEmpty
      val most = peerFrame
      var frames = 0
      var begun = false
      try
        send(flow) {
          // Looked at again with the turn, which may have been waited for: nothing follows a stream's end.
          synchronized {
            if flow.released then throw new IOException("Nothing more is written of a stream that is over")
            if flow.reset != null then throw flow.reset.nn
          }
          begun = true
          var made = ahead(flow)
          var piece = now
          while piece.nonEmpty do
            val (frame, more) = piece.splitAt(most)
            made = made ++ framed(Data, if end && more.isEmpty then EndStream else 0, flow.id, frame)
            frames += 1
            piece = more
          made
        }
      catch
        // None of it was sent, and the room for it is there still: the connection's is the other streams' too.
        case e: Exception if !begun =>
          synchronized {
            sendWindow += size
            flow.sendWindow += size
          }
          told()
          throw e
      synchronized {
        dataSent += frames
        if end then flow.sent = true
      }
      left = rest
    if last && bytes.isEmpty then
      synchronized {
        if flow.released then throw new IOException("Nothing more is written of a stream that is over")
        if flow.reset != null then throw flow.reset.nn
        if failure != null then throw failure.nn
      }
      send(flow)(ahead(flow) ++ framed(Data, EndStream, flow.id, Chunk.empty))
      synchronized(flow.sent = true)

  /** Writes frames of `flow`'s data. Those of a stream that has a time of its own do not wait for the turn to write,
    * which another may have for as long as the peer takes nothing: they are owed, and go out after what is being
    * written. Such a stream has no head held, which would have to be made with the turn.
    */
  private def send(flow: Flow)(made: => Chunk[Byte])(using Async^): Unit =
    val own = synchronized(flow.sendWithin)
    if own == null || flow.ahead != null then put(made) else owe(made, own)

  /** The head that was held for the first of `flow`'s data, if one was, as its frames: held no more. With the turn to
    * write.
    */
  private def ahead(flow: Flow): Chunk[Byte] =
    val held = flow.ahead
    if held == null then Chunk.empty
    else
      flow.ahead = null
      block(flow.id, held, last = false)

  /** Says that `count` bytes were taken, of `flow` and of the connection: the peer is told it has room again once it is
    * worth telling.
    */
  private def credit(flow: Flow, count: Int)(using Async^): Unit =
    val (ofStream, ofAll) = credited(flow, count)
    if ofStream.nonEmpty || ofAll.nonEmpty then
      try put(ofAll ++ ofStream)
      catch
        // Counted as told, and so it is to be: by whoever has the turn to write.
        case e: CancellationException =>
          owe(ofAll ++ ofStream)
          throw e

  /** The frames that say so, of the stream and of the connection, where it is worth telling: they are to be written. */
  private def credited(flow: Flow | Null, count: Int): (Chunk[Byte], Chunk[Byte]) =
    val (ofStream, ofAll) = synchronized {
      consumed += count
      val ofAll = if consumed >= ConnectionWindow / 2 then consumed else 0
      consumed -= ofAll
      val ofStream =
        if flow == null then 0
        else
          flow.consumed += count
          if flow.ended || flow.released || flow.consumed < Window / 2 then 0
          else
            val give = flow.consumed
            flow.consumed = 0
            flow.window += give
            give
      (ofStream, ofAll)
    }
    def update(stream: Int, more: Int): Chunk[Byte] =
      if more > 0 then framed(WindowUpdate, 0, stream, Binary.encodeInt(more)) else Chunk.empty
    (if flow == null then Chunk.empty else update(flow.id, ofStream), update(0, ofAll))

  /** What the peer sends of a stream, as it comes. */
  private final class Body(flow: Flow, tunnel: Boolean = false) extends ReceivedBody:
    def trailers: Seq[Header] =
      Http2.this.synchronized(if flow.inbound.isEmpty && flow.ended then flow.trailers else Nil)

    def readOrNull()(using Async^): Chunk[Byte] | Null =
      // A body has the time its client gives bodies, and a protocol's stream what it was given itself, if any.
      if !tunnel then waitingUntil(flow, bodyWithin)
      else
        Http2.this.synchronized {
          val limit = flow.within
          flow.due = math.min(if limit == null then Long.MaxValue else System.nanoTime() + limit.toNanos, flow.until)
        }
      await(!flow.inbound.isEmpty || flow.ended || flow.released || flow.reset != null || dead || flow.late)
      val bytes = Http2.this.synchronized {
        val late = overdue(flow)
        if !flow.inbound.isEmpty then flow.inbound.pollFirst()
        else if flow.cut then
          throw new IOException("The body is read after its request is over, and before its own end")
        else if flow.ended then null
        else if late && tunnel then throw new TimeoutException("Nothing of the stream in the time it was given")
        else if late then throw new TimeoutException(s"Nothing of the body within $bodyWithin")
        else if flow.reset != null then throw flow.reset.nn
        else throw failure.nn
      }
      if bytes != null then
        try credit(flow, bytes.size)
        catch
          // A read that is cancelled has taken nothing: it is the next one's, and is counted as taken then.
          case e: CancellationException =>
            Http2.this.synchronized {
              if !flow.released then
                flow.inbound.addFirst(bytes)
                flow.consumed -= bytes.size
                consumed -= bytes.size
            }
            throw e
      bytes

  /** Where a body is written, as the data of a stream. */
  private final class Sink(flow: Flow) extends Http1.Framed:
    def write(bytes: Chunk[Byte])(using Async^): Unit =
      if bytes.nonEmpty then putData(flow, bytes, last = false)
    def end(trailers: Seq[Header] = Nil)(using Async^): Unit =
      val sent = plain(trailers)
      if sent.isEmpty then putData(flow, Chunk.empty, last = true)
      else
        if flow.ahead != null then put(ahead(flow))
        putHeaders(flow.id, sent, last = true)
    override def endWith(last: Chunk[Byte], trailers: Seq[Header])(using Async^): Unit =
      if plain(trailers).isEmpty then putData(flow, last, last = true) else super.endWith(last, trailers)

  /** A stream as a connection, for the protocol it was asked for as: what is read is what the peer sends of it, and
    * what is written is sent as the peer has room. Its ends are the stream's, and the connection's own are not touched:
    * to give it up is to have the peer told so when the stream is let go of. A read waits as long as it takes unless
    * told (`readWithin`, `readUntil`), and one that had nothing in time leaves the stream as it was. What is written
    * has the time the connection's writes have, unless it is given its own (`writeWithin`): the peer then has that to
    * make room for it, and it is written after what others are writing, without waiting for them.
    */
  private final class Tunnel(flow: Flow) extends Connection:
    private val source = new Body(flow, tunnel = true)
    def readOrNull()(using Async^): Chunk[Byte] | Null = source.readOrNull()
    def write(bytes: Chunk[Byte])(using Async^): Unit =
      if Http2.this.synchronized(flow.sent) then
        throw new IOException("Nothing more is written of a stream that was ended")
      if bytes.nonEmpty then putData(flow, bytes, last = false)
    def endOfOutput()(using Async^): Unit =
      if !Http2.this.synchronized(flow.sent) then putData(flow, Chunk.empty, last = true)
    def abandon(): Unit = Http2.this.synchronized { flow.dropped = true }
    def reset(): Unit = Http2.this.synchronized { flow.dropped = true }
    def localAddress: gears.async.io.IpSocketAddress | gears.async.io.UnixAddress = connection.localAddress
    def peerAddress: gears.async.io.IpSocketAddress | gears.async.io.UnixAddress = connection.peerAddress
    def readWithin(limit: FiniteDuration | Null): Unit =
      limited = true
      Http2.this.synchronized { flow.within = limit }
    def readUntil(nanoTime: Long): Unit =
      limited = true
      Http2.this.synchronized { flow.until = nanoTime }
    def writeWithin(limit: FiniteDuration | Null): Unit =
      limited = true // whoever reads as it waits is to stop in time
      Http2.this.synchronized { flow.sendWithin = limit }
    override private[async] def writeLimit: FiniteDuration | Null =
      val own = Http2.this.synchronized(flow.sendWithin)
      if own != null then own else stallWithin

  private def body(flow: Flow): ReceivedBody^{this} = new Body(flow)

  /** Lets go of a stream: the peer is told that it is over, if either end has not sent all of it, and what the peer had
    * sent is dropped.
    */
  private def release(flow: Flow, code: Int)(using Async^): Unit =
    val (tell, left) = synchronized {
      if flow.released then (false, 0)
      else
        flow.released = true
        // What nobody read is dropped here, and what had not come will not: that is no end of it to whoever reads on.
        flow.cut = !flow.ended || !flow.inbound.isEmpty
        streams.remove(flow.id)
        var left = 0
        flow.inbound.forEach(bytes => left += bytes.size)
        flow.inbound.clear()
        // Told unless both ends have sent all they will: a stream one end has not ended is cut, and is said to be.
        ((flow.dropped || !(flow.ended && flow.sent)) && flow.reset == null && failure == null, left)
    }
    val reset = if tell then framed(ResetStream, 0, flow.id, Binary.encodeInt(code)) else Chunk.empty
    val room = if left > 0 then credited(null, left)._2 else Chunk.empty
    owe(reset ++ room)
    told()

  private def start()(using Async^): Unit =
    var settings = Chunk.empty[Byte]
    def setting(id: Int, value: Int): Unit =
      settings = settings ++ ByteChunk.wrap(Array((id >>> 8).toByte, id.toByte)) ++ Binary.encodeInt(value)
    if client then setting(2, 0) // nothing is to be pushed
    else
      setting(3, Streams)
      if tunnelling then setting(8, 1) // a stream may be asked for as another protocol's
    setting(4, Window)
    setting(6, maxHead)
    val preface = if client then ByteChunk.wrap(Preface) else Chunk.empty
    put(
      preface ++ framed(Settings, 0, 0, settings) ++
        framed(WindowUpdate, 0, 0, Binary.encodeInt(ConnectionWindow - DefaultWindow))
    )

  // ---- A client's

  private var begun = false

  /** Whether a request may be begun on it: it has not ended, nor has its peer said it is leaving. */
  /** How many requests the server takes at once over this connection. */
  def atOnce: Int = peerStreams

  def usable: Boolean = synchronized(failure == null && !finished && peerLeft == Int.MaxValue && nextStream > 0)

  /** How many requests are under way on it. */
  def active: Int = synchronized(streams.size)

  /** Sends `request`, and gives its response, and what is to be done when the response is done with: the body is read
    * until then, and whatever of it was not read is given up.
    */
  def exchange[C^](request: HttpRequest[HttpBody^{C}])(using Async^): Http2.Answer^{this} =
    begin()
    val length = request.body.length
    val bodiless = length.contains(0L)
    val headers = Seq(
      Header(":method", request.method),
      Header(":scheme", request.scheme.toLowerCase),
      Header(":authority", request.authority),
      Header(":path", if request.target.isEmpty then "/" else request.target)
    ) ++ plain(request.headers) ++ (if bodiless then Nil else length.map(n => Header("content-length", n.toString)))
    val flow = open(headers, last = bodiless)
    try
      if bodiless then request.body.written(Success(()))
      else
        try request.body.writeTo(new Sink(flow))
        catch
          // A server may answer before it has read all it was sent, and say it wants no more.
          case e: IOException if synchronized(flow.head != null) => ()
      val (status, head) = answer(flow)
      val bodyless = request.method == "HEAD" || status == 204 || status == 304
      new Answer(status, head, if bodyless then Http1.Empty else body(flow), flow.id)
    catch
      case e: Throwable =>
        try release(flow, Cancel)
        catch case NonFatal(_) => ()
        throw e

  // Says what this end's settings are, before the first thing it asks.
  private def begin()(using Async^): Unit =
    val first = synchronized {
      val first = !begun
      begun = true
      first
    }
    if first then start()

  /** Whether the server lets a stream be asked for as another protocol's, which it says with its settings: they are
    * waited for, as long as the head of a response is (`within`), and it fails with a `TimeoutException` where they
    * have not come by then.
    */
  def tunnels()(using Async^): Boolean =
    begin()
    val limit = headWithin
    // Looked at after each read, which is over in a part of that time where nothing comes (`bound`).
    val until = if limit == null then 0L else System.nanoTime() + limit.toNanos
    def late: Boolean = limit != null && System.nanoTime() - until >= 0
    await(peerSettled || dead || late)
    synchronized {
      if !peerSettled && failure == null && !finished then
        throw new TimeoutException(s"The server did not say what its settings are within $limit")
      peerSettled && peerTunnels && failure == null
    }

  /** Asks for a stream to be `protocol`'s (RFC 8441), as `request` says, which has no body: what the server answers,
    * and the stream as a connection, which is the protocol's if the answer is that it is (2xx). It is let go of with
    * `done`.
    */
  def tunnel(request: HttpRequest[?], protocol: String)(using Async^): Http2.Tunnelled^{this} =
    begin()
    val headers = Seq(
      Header(":method", "CONNECT"),
      Header(":protocol", protocol),
      Header(":scheme", request.scheme.toLowerCase),
      Header(":authority", request.authority),
      Header(":path", if request.target.isEmpty then "/" else request.target)
    ) ++ plain(request.headers)
    val flow = open(headers, last = false)
    try
      val (status, head) = answer(flow)
      new Tunnelled(status, head, new Tunnel(flow), flow.id)
    catch
      case e: Throwable =>
        try release(flow, Cancel)
        catch case NonFatal(_) => ()
        throw e

  /** Lets go of the stream that `tunnelled` is of. */
  def done(tunnelled: Http2.Tunnelled^)(using Async^): Unit =
    val flow = synchronized(streams.get(tunnelled.stream))
    if flow != null then release(flow, Cancel)

  // The head of what a server answered with, once it has: its status, and its headers.
  private def answer(flow: Flow)(using Async^): (Int, Seq[Header]) =
    waitingUntil(flow, headWithin)
    await(flow.reset != null || dead || answered(flow) || flow.late)
    val head = synchronized {
      val late = overdue(flow)
      if answered(flow) then flow.head.nn
      else if late then throw new TimeoutException(s"No response within $headWithin")
      else if flow.reset != null then throw flow.reset.nn
      else throw failure.nn
    }
    val status = head.find(_.name == ":status").map(_.value).flatMap(_.toIntOption).getOrElse {
      throw new Http2Exception("A response with no status", Protocol)
    }
    (status, head.filterNot(_.name.startsWith(":")))

  // Begins a stream with `headers`. One at a time from its number to its head: a server takes streams in the order of
  // their numbers, and no other.
  private def open(headers: Seq[Header], last: Boolean)(using Async^): Flow =
    val guard = opening.acquire()
    try
      val flow = synchronized {
        if failure != null then throw new Http2Refused(s"The connection has ended: ${failure.nn.getMessage}")
        if finished || peerLeft != Int.MaxValue then throw new Http2Refused("The server is leaving")
        if streams.size >= peerStreams then throw new Http2Refused("The server takes no more requests at once")
        val flow = new Flow(nextStream, peerWindow.toLong)
        flows += 1
        nextStream += 2
        streams.put(flow.id, flow)
        flow
      }
      try putHeaders(flow.id, headers, last)
      catch
        case e: Throwable =>
          synchronized(streams.remove(flow.id))
          throw e
      flow
    finally guard.release()

  /** Lets go of the request that `answer` is of: whatever of its body was not read is given up. */
  def done(answer: Http2.Answer^)(using Async^): Unit =
    val flow = synchronized(streams.get(answer.stream))
    if flow != null then release(flow, Cancel)

  // The head of the response itself, and not of what a server may send before it.
  private def answered(flow: Flow): Boolean =
    flow.head != null && !flow.head.nn.exists(h => h.name == ":status" && h.value.startsWith("1"))

  // ---- A server's

  /** Serves the requests of the connection with `handler`, each in a future of its own, until the client ends the
    * connection, or leaves it with nothing under way after this end has said it is leaving (`goAway`). `busy` is told
    * whether anything is under way, as that changes.
    */
  def serve[C^](
      secure: Boolean,
      info: ConnectionInfo,
      handler: HttpHandlerOf[C]^{C},
      maxBody: Long,
      busy: Boolean => Unit
  )(using
      Async^
  ): Unit =
    if !reader.need(Preface.length) then throw new IOException("The connection ended before it began")
    if !prefaced(reader.take(Preface.length)) then
      throw new Http2Exception("A connection that does not begin as HTTP/2 does", Protocol)
    start()
    // The streams the client opens, as they come: no more once the connection is over.
    val opened = Stream.untilNull[Flow]:
      await(!accepted.isEmpty || dead)
      val flow = synchronized(accepted.pollFirst())
      if flow != null then busy(true)
      flow
    // Each is answered beside the others: there are never more of them than the client is let open.
    opened
      .parEvalSink(Streams): serving =>
        // Given up already, or since: what answers it is stopped, as it is when that comes later.
        val stop = CancelSource()
        if synchronized {
            serving.givenUp = stop
            serving.reset != null
          }
        then stop.cancel()
        // What the client is told if the stream is let go before its response has ended: that it was cut, where
        // the response failed, which is how it knows that what it has is not all of it.
        var code = NoError
        try if stop.signal.interrupts(respond(serving, secure, info, handler, maxBody)).isEmpty then code = Cancel
        catch
          case e: CancellationException =>
            code = Cancel
            throw e
          case NonFatal(e) => code = Internal // the response's, or the connection's, where nobody is left to tell
        finally
          try release(serving, code)
          catch case _: CancellationException => ()
          if active == 0 then busy(false)
      .foreachDrop
    val ended = synchronized(failure)
    if ended != null && !synchronized(finished) then throw ended

  private def respond[C^](
      flow: Flow,
      secure: Boolean,
      info: ConnectionInfo,
      handler: HttpHandlerOf[C]^{C},
      maxBody: Long
  )(using
      Async^
  ): Unit =
    val head = flow.head.nn
    def pseudo(name: String): Option[String] = head.find(_.name == name).map(_.value)
    // What the stream is asked for as, if it is asked for as another protocol's: with CONNECT, and with nothing else.
    val protocol = pseudo(":protocol")
    val request =
      for
        // Where it may not be, a request that asks is not one, as it is to a server that never heard of asking.
        method <- pseudo(":method") if protocol.isEmpty || (method == "CONNECT" && tunnelling)
        path <- pseudo(":path") if path.nonEmpty
        scheme <- pseudo(":scheme")
      yield
        // What a stream that is to be another protocol's carries is that protocol's, and no body of the request.
        val whole = if protocol.isEmpty then body(flow) else Http1.Empty
        val limited = if maxBody == Long.MaxValue then whole else ReceivedBody.limited(whole, maxBody)
        // A cookie may come in pieces, which are one header to whoever reads it.
        val cookies = head.filter(_.name == "cookie").map(_.value)
        // And the protocol asked for is told as it is over HTTP/1.1, by the header that asks for it there.
        val headers = head.filterNot(h => h.name.startsWith(":") || h.name == "cookie" || OfConnection(h.name)) ++
          (if cookies.isEmpty then Nil else Seq(Header("cookie", cookies.mkString("; ")))) ++
          protocol.map(Header("upgrade", _))
        HttpRequest(
          method,
          scheme,
          pseudo(":authority").orElse(Http1.header(head, "host")).getOrElse(""),
          path,
          headers,
          NoBody
        ) -> limited
    request match
      case None =>
        // Not a request: the stream is given up, and the connection is not.
        write(ResetStream, 0, flow.id, Binary.encodeInt(Protocol))
      case Some((request, body)) =>
        // The request's own scope: its body is of it, and so may its answer be, which is written before it ends.
        Scope:
          val declared =
            if protocol.nonEmpty then None else Http1.header(head, "content-length").flatMap(_.trim.toLongOption)
          val incoming = Incoming(request, Lent(body), info, declared)
          val response =
            if declared.exists(_ > maxBody) then
              HttpResponse(413, Nil, HttpBody.text(s"A body of more than $maxBody bytes"))
            else
              try handler(incoming)
              catch
                case e: CancellationException => throw e
                case e: HttpException         => HttpResponse(e.status, Nil, HttpBody.text(e.getMessage))
                case NonFatal(e)              => HttpResponse(500)
          val answer = response.body match
            case HttpBody.Upgrade(run) if protocol.nonEmpty && response.status == 101 =>
              // Agreed to: which HTTP/2 says with 200, and the stream is the other protocol's from here, to its end.
              val agreed = Seq(Header(":status", "200")) ++
                plain(response.headers).filterNot(_.name == "sec-websocket-accept")
              putHeaders(flow.id, agreed, last = false)
              val tunnel = new Tunnel(flow)
              try run(tunnel, summon[Async])
              finally tunnel.endOfOutput()
              null
            case HttpBody.Upgrade(_) =>
              HttpResponse(501, Nil, HttpBody.text("A change of protocol is asked for with CONNECT over HTTP/2"))
            // An answer that all is well, to a stream asked for as another protocol's, is HTTP/2's word that the stream
            // is now that protocol's: so one that did not agree to it is not sent as such, whatever it meant to say.
            case _ if protocol.nonEmpty && response.status / 100 == 2 =>
              response.body.written(Success(()))
              HttpResponse(501, Nil, HttpBody.text(s"Not something that speaks `${protocol.get.take(40)}`"))
            case _ if !Http1.writable(response.headers) =>
              // What cannot be written as a head, as a header with a line's end in it: the handler's failure.
              response.body.written(scala.util.Failure(new IllegalArgumentException("A header that cannot be written")))
              HttpResponse(500)
            case _ => response
          if answer != null then
            val code = answer.status
            val length = answer.body.length
            val bodiless = request.method == "HEAD" || code < 200 || code == 204 || code == 304
            val headers = Seq(Header(":status", code.toString)) ++ plain(HttpServer.dated(code, answer.headers)) ++
              (if code < 200 || code == 204 then Nil
               else HttpServer.lengthOf(request.method, answer).map(n => Header("content-length", n.toString)))
            if bodiless || length.contains(0L) then
              putHeaders(flow.id, headers, last = true)
              answer.body.written(Success(()))
            else
              putHeaders(flow.id, headers, last = false, held = if answer.body.atHand != null then flow else null)
              answer.body.writeTo(new Sink(flow))

private[http] object Http2:

  /** Whether `bytes` are those a client's connection begins with, as far as they go. */
  private[http] def prefaced(bytes: Chunk[Byte]): Boolean =
    val count = math.min(bytes.size, Preface.length)
    var i = 0
    while i < count && bytes(i) == Preface(i) do i += 1
    i == count

  /** What a server answered a request with, over a connection that speaks HTTP/2. */
  final class Answer(val status: Int, val headers: Seq[Header], lent: ReceivedBody^, val stream: Int):
    /** Its body, which is the answer's as the answer is the connection's. */
    def body: ReceivedBody^{this} = lent

  /** What a server answered a request for a stream to be another protocol's with, and the stream. */
  final class Tunnelled(val status: Int, val headers: Seq[Header], lent: Connection^, val stream: Int):
    /** The stream, as a connection: the answer's, as the answer is the connection's. */
    def connection: Connection^{this} = lent

  /** What a client sends first, before any frame. */
  val Preface: Array[Byte] = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".getBytes(ISO_8859_1)

  private inline val Data = 0
  private inline val Headers = 1
  private inline val PriorityFrame = 2
  private inline val ResetStream = 3
  private inline val Settings = 4
  private inline val PushPromise = 5
  private inline val Ping = 6
  private inline val GoAway = 7
  private inline val WindowUpdate = 8
  private inline val Continuation = 9

  private inline val EndStream = 0x1
  private inline val Ack = 0x1
  private inline val EndHeaders = 0x4
  private inline val Padded = 0x8
  private inline val Priority = 0x20

  inline val NoError = 0
  private inline val Protocol = 1
  private inline val Internal = 2
  private inline val FlowControl = 3
  private inline val StreamClosed = 5
  private inline val FrameSize = 6
  private inline val RefusedStream = 7
  private inline val Cancel = 8
  private inline val Compression = 9
  private inline val EnhanceYourCalm = 11

  private inline val DefaultWindow = 65535
  private inline val DefaultFrame = 16384

  /** How much of one stream is taken before its reader has taken any of it, and of all of a connection's together. */
  private[http] inline val Window = 1024 * 1024
  private inline val ConnectionWindow = 4 * 1024 * 1024

  /** How long a peer is given to take what it is told of a stream's end, where it is given no time for the rest. */
  private val Notice = 2.seconds

  /** How many streams a server serves at once, of one connection. */
  private inline val Streams = 100

  /** How large a table of headers the peer may keep for what it writes. */
  private inline val HeaderTable = 4096

  private def named(code: Int): String = code match
    case 0  => "NO_ERROR"
    case 1  => "PROTOCOL_ERROR"
    case 2  => "INTERNAL_ERROR"
    case 3  => "FLOW_CONTROL_ERROR"
    case 4  => "SETTINGS_TIMEOUT"
    case 5  => "STREAM_CLOSED"
    case 6  => "FRAME_SIZE_ERROR"
    case 7  => "REFUSED_STREAM"
    case 8  => "CANCEL"
    case 9  => "COMPRESSION_ERROR"
    case 10 => "CONNECT_ERROR"
    case 11 => "ENHANCE_YOUR_CALM"
    case 12 => "INADEQUATE_SECURITY"
    case 13 => "HTTP_1_1_REQUIRED"
    case _  => s"error $code"

  /** Data shorter than this is copied as it is kept for its stream. */
  private inline val Small = 1024

  /** The headers that are of a connection, and not of a message: HTTP/2 has none of them. */
  private val OfConnection =
    Set(
      "connection",
      "keep-alive",
      "proxy-connection",
      "transfer-encoding",
      "upgrade",
      "host",
      "content-length",
      "expect"
    )

  // What a block of headers is of, which decides the pseudo-headers it may have.
  private[http] inline val Request = 0
  private[http] inline val Response = 1
  private[http] inline val Trailers = 2

  private val RequestPseudo = Set(":method", ":scheme", ":authority", ":path", ":protocol")
  private val Forbidden = Set("connection", "keep-alive", "proxy-connection", "transfer-encoding", "upgrade")

  /** Whether a value can be a header's: no line's end and no zero in it, which would begin another header or end the
    * value early where it is passed on, and no space or tab at either end.
    */
  private def value(text: String): Boolean =
    def blank(c: Char) = c == ' ' || c == '\t'
    !text.exists(c => c == '\r' || c == '\n' || c == 0) &&
    (text.isEmpty || (!blank(text.charAt(0)) && !blank(text.charAt(text.length - 1))))

  /** Whether headers a peer sent are well-formed (RFC 9113, 8.2 and 8.3): names in lower case and of nothing but what a
    * name may be, values as `value` has them, no header of a connection's, and only the pseudo-headers that `of` may
    * have, each once and before the others. Which of them must be there is for whoever reads the message.
    */
  private[http] def wellFormed(headers: Seq[Header], of: Int): Boolean =
    var regular = false
    var seen = Set.empty[String]
    headers.forall { header =>
      val name = header.name
      value(header.value) && {
        if name.startsWith(":") then
          val allowed = of match
            case Request  => RequestPseudo(name)
            case Response => name == ":status"
            case _        => false
          val first = !seen(name)
          seen += name
          allowed && first && !regular
        else
          regular = true
          Http1.token(name, 0, name.length) && !name.exists(c => c >= 'A' && c <= 'Z') && !Forbidden(name) &&
          (name != "te" || header.value == "trailers")
      }
    }

  /** Whether a header can be sent: a name that is one, or a pseudo-header's, and a value with no line's end in it. */
  private def sendable(header: Header): Boolean =
    val name = header.name
    val from = if name.startsWith(":") then 1 else 0
    Http1.token(name, from, name.length) && !header.value.exists(c => c == '\r' || c == '\n' || c == 0)

  /** A message's headers as HTTP/2 has them: in lower case, and none that are of a connection. */
  private def plain(headers: Seq[Header]): Seq[Header] =
    headers.collect {
      case header if !OfConnection(header.name.toLowerCase) && !header.name.startsWith(":") =>
        Header(header.name.toLowerCase, header.value)
    }
