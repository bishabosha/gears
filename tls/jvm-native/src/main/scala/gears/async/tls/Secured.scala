package gears.async.tls

import gears.async.Async
import gears.async.CancelSource
import gears.async.Semaphore
import gears.async.io.Interface
import gears.async.io.Io
import gears.async.streams.Buffers
import gears.async.streams.Bytes
import gears.async.streams.Scope
import gears.async.streams.acquireWithin
import gears.async.streams.net.Connection
import gears.async.streams.Scope.{Opening, Resource}

import java.io.IOException
import java.nio.ByteBuffer
import java.util.concurrent.TimeoutException
import scala.concurrent.duration.*

import language.experimental.captureChecking

/** A connection secured by an engine, over another connection: the engine turns bytes into bytes, and everything that
  * waits is done here, between its calls, by reading and writing the connection underneath.
  *
  * Three things take turns. The engine is one thread's at a time, for the length of a call, which never waits
  * (`locked`). What it has for the peer leaves in the order it was made, whoever made it: a reader makes some too, as
  * it answers what it read (`flush`). And each direction is one future's at a time, as a connection's is.
  *
  * Bytes pass in buffers: what the connection underneath read is fed to the engine from the buffer it was read into,
  * and what the engine has for the peer is written from the engine's own.
  */
private[tls] final class Secured(engine: Engine^, under: Connection^)(using io: Io[Interface])(using
    Opening^
) extends Resource
    with SecureConnection:
  private val receiving = Semaphore(1) // what is read from underneath is fed in the order it came
  private val writing = Semaphore(1) // a chunk goes out whole, after the one before
  // The engine's output is taken and sent as one step, in a turn at the engine's buffers: they are not another's while
  // what is in them is being sent.
  private val sending = Semaphore(1)

  // Each guarded by the engine's monitor.
  private var outputEnded = false
  private var inputEnded = false
  private var endedWithPeer = false // the output was ended by the peer's end, as TLS before 1.3 has it
  private var underOutputEnded = false // under `writing`

  // Cancelled once the connection is over, and its peer takes nothing: what waits for it to is given up.
  private val over = CancelSource()

  /** A call to the engine, which is one thread's at a time, and fails with an `IOException` once it is released. */
  private inline def locked[A](inline body: A): A = engine.synchronized:
    engine.check()
    body

  /** Writes `bytes`, which are the engine's, underneath. */
  private def send(bytes: ByteBuffer^)(using Async^): Unit =
    if over.signal.interrupts(under.writeBuffer(bytes)).isEmpty then
      throw new IOException("The connection has been released")

  private def feeding(arrived: ByteBuffer^): Unit = locked(engine.feed(arrived))

  // What was taken from the engine and has not all been sent: under `sending`.
  private var unsent: ByteBuffer | Null = null

  /** Sends what the engine has for the peer, if anything.
    *
    * What the engine gave is sent whole or kept: if the write is cancelled or fails, the rest is sent first by the next
    * flush. A record that is dropped leaves every later one unreadable to the peer.
    */
  private def flush()(using Async^): Unit = sending.withPermit(flushing())

  /** As `flush`, for whoever has the turn to send. */
  private def flushing()(using Async^): Unit =
    val kept = unsent
    if kept != null then
      if kept.hasRemaining then send(kept)
      unsent = null
    var output = locked(engine.output())
    while output.hasRemaining do
      unsent = output
      send(output)
      unsent = null
      output = locked(engine.output())

  /** As `flush`, for after a failure: what is sent is the notice of it, and that it could not be sent is no news. */
  private def flushQuietly()(using Async^): Unit =
    try flush()
    catch case _: IOException => ()

  /** Does the handshake, to its end or its failure. Before anything else is asked of the connection. */
  def handshake()(using Async^): Unit =
    try
      while !locked(engine.handshake()) do
        flush()
        if !under.readBuffer(feeding) then throw new TlsException("The peer closed the connection during the handshake")
      flush()
    catch
      case failure: TlsException =>
        flushQuietly() // the alert that tells the peer why
        throw failure

  /** What the peer wrote, lent in the engine's own buffer: what was decrypted is copied nowhere. */
  override private[async] def readBuffer(f: ByteBuffer^ => Unit)(using Async^): Boolean =
    receiving.withPermit:
      try
        var read = false
        var reading = !locked(inputEnded)
        while reading do
          // Lent within the call, for the buffer is the engine's: `f` takes what it wants of it, and waits for nothing.
          val signal = locked {
            engine.read() match
              case bytes: ByteBuffer =>
                f(bytes)
                null
              case why: Engine.Signal => why
          }
          signal match
            case null =>
              read = true
              reading = false
            case Engine.Signal.Ended =>
              // Before TLS 1.3 an end is of both directions: the notice of ours answers the peer's. The JDK's engine
              // does so whatever is asked of it, and what it does is what every platform's is made to do.
              val answered = locked {
                inputEnded = true
                val both = !outputEnded && engine.version != "TLSv1.3"
                if both then
                  outputEnded = true
                  endedWithPeer = true
                  engine.end()
                both
              }
              if answered then flushQuietly()
              reading = false
            case Engine.Signal.WantsInput =>
              flush() // what it answered the last with, if anything
              if !under.readBuffer(feeding) then
                throw new TlsException("The connection was closed without TLS's notice of the end: it may be cut short")
        read
      catch
        case failure: TlsException =>
          flushQuietly()
          throw failure

  def readOrNull()(using Async^): Bytes | Null =
    var result: Bytes | Null = null
    readBuffer(bytes => result = Bytes.fromBuffer(bytes))
    result

  /** Writes from `src` as it is: the engine encrypts from it into its own buffer. */
  override private[async] def writeBuffer(src: ByteBuffer^)(using Async^): Unit =
    if src.hasRemaining then
      writing.withPermit:
        while src.hasRemaining do
          locked {
            if outputEnded then
              throw new IOException(
                if endedWithPeer then "The connection's output ended with the peer's, as an end is of both in TLS 1.2"
                else "The connection's output has been ended"
              )
            engine.write(src)
          }
          flush() // which is also what makes the engine room, where it took nothing

  def write(bytes: Bytes)(using Async^): Unit =
    if bytes.nonEmpty then bytes.lend(writeBuffer(_))

  def abandon(): Unit = under.abandon()

  def reset(): Unit = under.reset()

  def localAddress: gears.async.io.IpSocketAddress | gears.async.io.UnixAddress = under.localAddress

  def peerAddress: gears.async.io.IpSocketAddress | gears.async.io.UnixAddress = under.peerAddress

  def readWithin(limit: scala.concurrent.duration.FiniteDuration | Null): Unit = under.readWithin(limit)

  def readUntil(nanoTime: Long): Unit = under.readUntil(nanoTime)

  def writeWithin(limit: scala.concurrent.duration.FiniteDuration | Null): Unit = under.writeWithin(limit)

  override private[async] def writeLimit: scala.concurrent.duration.FiniteDuration | Null = under.writeLimit

  def endOfOutput()(using Async^): Unit =
    writing.withPermit:
      val first = locked {
        val first = !outputEnded
        if first then
          outputEnded = true
          engine.end()
        first
      }
      if first then flush()
      // Also where the output was ended with the peer's: the connection underneath has not been told.
      if !underOutputEnded then
        underOutputEnded = true
        under.endOfOutput()

  /** Ends the output, if that was not done. The peer is waited for only to take the notice of the end, and what
    * is being written before it, as long as writes have been given (`writeWithin`), and not for long where they have
    * not: one that takes nothing meanwhile is told by a reset that it was cut.
    */
  def release()(using Ending^, Async^): Unit = cut()

  private val cutting = Semaphore(1) // it is released once
  private var wasCut = false // under `cutting`

  /** Releases it, once: as its scope ends, or before, if the buffers its engine is over end first. */
  def cut()(using Async^): Unit = cutting.withPermit:
    if !wasCut then
      wasCut = true
      try
        // Its notice only: the connection underneath is its opener's to end.
        if locked(!outputEnded) then
          val had = under.writeLimit
          val limit = if had == null then Secured.Notice else had
          under.writeWithin(limit)
          val mine = sending.acquireWithin(limit)
          if mine == null then under.reset()
          else
            try
              locked {
                outputEnded = true
                engine.end()
              }
              flushing()
            catch
              case _: IOException      => () // a peer that has gone is not told
              case _: TimeoutException => under.reset()
            finally mine.release()
      finally
        // Whoever still sends does not end with the scope: it is stopped, and by its turn's end has done with the
        // engine's buffers.
        over.cancel()
        sending.withPermit(())

  /** For the tests: has the engine do `what`, which nothing of a connection's asks of it, and sends what comes of it.
    */
  private[tls] def asked(what: Engine^ => Unit)(using Async^): Unit =
    locked(what(engine))
    flush()

  def protocol: Option[String] = locked(engine.protocol)
  def version: String = locked(engine.version)
  def cipher: String = locked(engine.cipher)
  def peerCertificate: Option[Array[Byte]] = locked(engine.peerCertificate)

private[tls] object Secured:

  /** The most a TLS record carries. */
  inline val RecordSize = 16384

  /** How long a peer has to take the notice of the end as the connection is released, and what is written before it,
    * where writes have been given no time.
    */
  private val Notice: FiniteDuration = 2.seconds

  /** `under` secured by an engine over a set of the buffers of `pool`, held for as long as the connection is: the
    * engine is the connection's own, released after it when the scope ends, or at once if the handshake fails.
    */
  def opened[X^, Y^ <: {X}](under: Connection^, pool: Buffers^{Y})(
      make: (Buffers.Set^, Opening^) ->{Y} Engine
  )(using
      io: Io[Interface]
  )(using s: (Scope { type C = X })^, a: Async^): SecureConnection^{s, under, Y} = Scope.extend[{under, Y}]:
    val set = pool.hold()
    val engine = Scope.open(make(set, summon))
    // Made of `under`, which may end before the scope: `release` bears that, a peer it cannot tell is not told.
    val secured = Scope.open[{under}](new Secured(engine, under))
    // Its buffers ending first is a mistake: it is ended, and its engine released, which then asks nothing of them.
    set.stoppedBy:
      try secured.cut()
      finally engine.cut()
    secured.handshake()
    secured
