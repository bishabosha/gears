package gears.async.tls

import gears.async.Async
import gears.async.Semaphore
import gears.async.streams.Chunk
import gears.async.streams.Resource
import gears.async.streams.net.Connection

import java.io.IOException

/** A connection secured by an engine, over another connection: the engine turns bytes into bytes, and everything that
  * waits is done here, between its calls, by reading and writing the connection underneath.
  *
  * Three things take turns. The engine is one thread's at a time, for the length of a call, which never waits
  * (`locked`). What it has for the peer leaves in the order it was made, whoever made it: a reader makes some too, as
  * it answers what it read (`flush`). And each direction is one future's at a time, as a connection's is.
  */
private[tls] final class Secured(engine: Engine, under: Connection) extends SecureConnection:
  private val receiving = Semaphore(1) // what is read from underneath is fed in the order it came
  private val writing = Semaphore(1) // a chunk goes out whole, after the one before
  private val sending = Semaphore(1) // the engine's output is taken and sent as one step

  // Each guarded by the engine's monitor.
  private var freed = false
  private var outputEnded = false
  private var inputEnded = false

  private inline def locked[A](inline body: A): A = engine.synchronized {
    if freed then throw new IOException("The connection has been released")
    body
  }

  /** Sends what the engine has for the peer, if anything. */
  private def flush()(using Async): Unit =
    val turn = sending.acquire()
    try
      val output = locked(engine.output())
      if output.nonEmpty then under.write(output)
    finally turn.release()

  /** As `flush`, for after a failure: what is sent is the notice of it, and that it could not be sent is no news. */
  private def flushQuietly()(using Async): Unit =
    try flush()
    catch case _: IOException => ()

  /** Does the handshake, to its end or its failure. Before anything else is asked of the connection. */
  def handshake()(using Async): Unit =
    try
      while !locked(engine.handshake()) do
        flush()
        val arrived = under.readOrNull()
        if arrived == null then throw new TlsException("The peer closed the connection during the handshake")
        locked(engine.feed(arrived))
      flush()
    catch
      case failure: TlsException =>
        flushQuietly() // the alert that tells the peer why
        throw failure

  def readOrNull()(using Async): Chunk[Byte] | Null =
    val turn = receiving.acquire()
    try
      var result: Chunk[Byte] | Null = null
      var reading = !locked(inputEnded)
      while reading do
        locked(engine.read()) match
          case bytes: Chunk[Byte] =>
            result = bytes
            reading = false
          case Engine.Signal.Ended =>
            locked { inputEnded = true }
            reading = false
          case Engine.Signal.WantsInput =>
            flush() // what it answered the last with, if anything
            val arrived = under.readOrNull()
            if arrived == null then
              throw new TlsException("The connection was closed without TLS's notice of the end: it may be cut short")
            locked(engine.feed(arrived))
      result
    catch
      case failure: TlsException =>
        flushQuietly()
        throw failure
    finally turn.release()

  def write(bytes: Chunk[Byte])(using Async): Unit =
    if bytes.nonEmpty then
      val turn = writing.acquire()
      try
        var rest = bytes
        while rest.nonEmpty do
          // A record's worth at a time: what the engine holds for the peer stays that small.
          val (piece, after) = rest.splitAt(Secured.RecordSize)
          locked {
            if outputEnded then throw new IOException("The connection's output has been ended")
            engine.write(piece)
          }
          flush()
          rest = after
      finally turn.release()

  def endOfOutput()(using Async): Unit =
    val turn = writing.acquire()
    try
      val first = locked {
        val first = !outputEnded
        if first then
          outputEnded = true
          engine.end()
        first
      }
      if first then
        flush()
        under.endOfOutput()
    finally turn.release()

  /** Ends the output, if that was not done, without waiting for the peer, and gives the engine back. */
  def release()(using Async): Unit =
    try
      val unended = engine.synchronized(!freed && !outputEnded)
      // Its notice only: the connection underneath is its opener's to end.
      if unended then
        try
          locked {
            outputEnded = true
            engine.end()
          }
          flush()
        catch case _: IOException => () // a peer that has gone is not told
    finally
      engine.synchronized {
        if !freed then
          freed = true
          engine.free()
      }

  def protocol: Option[String] = locked(engine.protocol)
  def version: String = locked(engine.version)
  def cipher: String = locked(engine.cipher)

private[tls] object Secured:

  /** The most a TLS record carries. */
  inline val RecordSize = 16384

  /** `under` secured by `engine`, which is the resource's own from here: freed when it is released, or if the handshake
    * fails.
    */
  def resource(engine: => Engine, under: Connection): Resource[SecureConnection] = Resource:
    val secured = new Secured(engine, under)
    Resource.onRelease(secured.release())
    secured.handshake()
    secured
