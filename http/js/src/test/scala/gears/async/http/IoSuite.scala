package gears.async.http

import gears.async.Async
import gears.async.io.Backend
import gears.async.io.Io
import gears.async.io.IpStreams
import gears.async.io.RegularFiles
import gears.async.io.Resolving
import gears.async.io.node.NodeBackend
import gears.async.io.testkit.BufferArena
import gears.async.io.testkit.FileStatuses
import gears.async.io.testkit.TemporaryFiles
import gears.async.streams.Scope
import gears.async.streams.StreamApp
import gears.async.tls.TlsTestSupport

import java.nio.ByteBuffer
import scala.scalajs.js

/** A suite whose tests run over the platform's backend: here Node's event loop, where each check runs within
  * `js.async`, so that a run over the backend can suspend it.
  */
abstract class IoSuite extends munit.FunSuite with TlsTestSupport:
  protected val backend: Backend { type Interface <: IpStreams & Resolving & RegularFiles } = NodeBackend

  /** The suites' support, which tells also of what paths lead to: by Node's own asking, which does not wait. */
  protected def filing(using Io[backend.Interface]): StreamApp.IoSupport = new StreamApp.IoSupport:
    object console extends Console:
      def printLine(msg: String)(using Async): Unit = ()
      def input: gears.async.streams.Stream[gears.async.streams.Chunk[Byte]] = gears.async.streams.Stream.empty
      def charset: java.nio.charset.Charset = java.nio.charset.StandardCharsets.UTF_8
    def buffers()(using Scope, Async): Int => ByteBuffer =
      Scope.bracket(BufferArena.open())(_.close()).allocate
    override def temporaryFile()(using Scope, Async): String = TemporaryFiles.make()
    override def fileStatus(path: String)(using Async): StreamApp.FileStatus | Null = FileStatuses.of(path)

  override def test(options: munit.TestOptions)(body: => Any)(using loc: munit.Location): Unit =
    super.test(options) {
      js.async {
        val result: Any = body // a block of its own: `js.async` takes no by-name argument as it is
        result
      }.toFuture
    }
