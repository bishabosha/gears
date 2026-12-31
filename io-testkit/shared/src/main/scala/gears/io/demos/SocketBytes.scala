package gears.io.demos

import gears.async.Async
import gears.async.io.Io
import gears.async.io.IpSocketAddress
import gears.async.io.IpStreams
import gears.async.io.testkit.BufferArena
import gears.async.streams.ByteSink
import gears.async.streams.ByteSource
import gears.async.streams.Bytes
import gears.async.streams.Scope
import gears.io.testkit.SimpleIO

import language.experimental.captureChecking
import language.experimental.separationChecking

/** A connection as what it reads and what it writes, made of the ops and one buffer: so it is read or written, and not
  * both at once.
  */
trait SocketBytes extends ByteSource, ByteSink

object SocketBytes {
  private inline val BufferSize = 8192

  /** Connects to `address`. The socket is closed, and its buffer freed, when the scope ends. */
  def connect(address: IpSocketAddress)(using io: Io[IpStreams], s: Scope^, a: Async^): SocketBytes^{s} = {
    val buf = Scope.bracket(BufferArena.open())(_.close()).allocate(BufferSize)
    val socket = Scope.bracket(SimpleIO.connect(address))(socket => io.perform(io.ops.close(socket)))
    new SocketBytes {
      def readOrNull()(using Async^): Bytes | Null =
        buf.clear()
        if SimpleIO.read(socket, buf) == 0 then null // nothing added: the peer has sent all it will
        else Bytes.fromBuffer(buf.flip())

      def write(bytes: Bytes)(using Async^): Unit =
        var rest = bytes
        while rest.nonEmpty do
          buf.clear()
          rest.take(BufferSize).copyToBuffer(buf)
          rest = rest.drop(BufferSize)
          SimpleIO.writeAll(socket, buf.flip())
    }
  }
}
