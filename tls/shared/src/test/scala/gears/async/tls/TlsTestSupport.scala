package gears.async.tls

import gears.async.Async
import gears.async.UnboundedChannel
import gears.async.io.testkit.BufferArena
import gears.async.streams.Chunk
import gears.async.streams.Scope
import gears.async.streams.StreamApp
import gears.async.streams.net.Connection

import java.nio.ByteBuffer

/** What the suites make their buffers with: the testkit's arena, which is each platform's own kind. */
trait TlsTestSupport:
  protected given StreamApp.IoSupport:
    object console extends Console:
      def printLine(msg: String)(using Async): Unit = ()
      def input: gears.async.streams.Stream[gears.async.streams.Chunk[Byte]] = gears.async.streams.Stream.empty
      def charset: java.nio.charset.Charset = java.nio.charset.StandardCharsets.UTF_8
    def buffers()(using Scope, Async): Int => ByteBuffer =
      Scope.bracket(BufferArena.open())(_.close()).allocate
    override def temporaryFile()(using Scope, Async): String = gears.async.io.testkit.TemporaryFiles.make()

  /** One end of a connection in memory: what it writes the other reads, in order, and an empty chunk is the end. */
  protected final class MemoryConnection(in: UnboundedChannel[Chunk[Byte]], out: UnboundedChannel[Chunk[Byte]])
      extends Connection:
    private var ended = false
    @volatile var written = 0L
    def readOrNull()(using Async): Chunk[Byte] | Null =
      if ended then null
      else
        val chunk = in.read().toOption.get
        if chunk.isEmpty then
          ended = true
          null
        else chunk
    def write(bytes: Chunk[Byte])(using Async): Unit =
      written += bytes.size
      if bytes.nonEmpty then out.sendImmediately(bytes)
    def endOfOutput()(using Async): Unit = out.sendImmediately(Chunk.empty)
    def abandon(): Unit = ()
    def reset(): Unit = ()
    def localAddress: gears.async.io.IpSocketAddress | gears.async.io.UnixAddress = gears.async.io.UnixAddress("")
    def peerAddress: gears.async.io.IpSocketAddress | gears.async.io.UnixAddress = gears.async.io.UnixAddress("")
    def readWithin(limit: scala.concurrent.duration.FiniteDuration | Null): Unit = ()
    def readUntil(nanoTime: Long): Unit = ()
    def writeWithin(limit: scala.concurrent.duration.FiniteDuration | Null): Unit = ()

  /** The two ends of a connection in memory. */
  protected def pair(): (MemoryConnection, MemoryConnection) =
    val one = UnboundedChannel[Chunk[Byte]]()
    val other = UnboundedChannel[Chunk[Byte]]()
    (MemoryConnection(one, other), MemoryConnection(other, one))
