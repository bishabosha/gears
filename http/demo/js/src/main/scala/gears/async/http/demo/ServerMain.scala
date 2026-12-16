package gears.async.http.demo

import gears.async.Async
import gears.async.io.Io
import gears.async.io.node.NodeBackend
import gears.async.io.testkit.BufferArena
import gears.async.io.testkit.ProcessSignals
import gears.async.io.testkit.StandardInput
import gears.async.io.testkit.StandardOutput
import gears.async.streams.Chunk
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.StreamApp.Signal

import java.nio.ByteBuffer
import java.nio.charset.Charset
import scala.scalajs.js

object ServerMain:
  private val process = js.Dynamic.global.process

  /** What the server asks of the program that runs it: the console, the signals sent to it, and the testkit's buffers.
    */
  private def support: StreamApp.IoSupport = new StreamApp.IoSupport:
    object console extends Console:
      def printLine(msg: String)(using Async): Unit = StandardOutput.printLine(msg)
      def input: Stream[Chunk[Byte]] = Stream.empty
      def charset: Charset = StandardInput.charset
    def buffers()(using Scope, Async): Int => ByteBuffer =
      Scope.bracket(BufferArena.open())(_.close()).allocate
    override def temporaryFile()(using Scope, Async): String = gears.async.io.testkit.TemporaryFiles.make()
    override def signals(of: Signal*)(using Scope, Async): Stream[Signal] = ProcessSignals.listen(of)

  def main(args: Array[String]): Unit =
    val arguments = process.argv.asInstanceOf[js.Array[String]].toSeq.drop(2)
    val running = js.async {
      try Io.run(using NodeBackend)(Server.run(arguments)(using summon, support))
      catch
        case failure: Throwable =>
          failure.printStackTrace() // here, where it is still an exception of ours and says what it is
          throw failure
    }
    val done: js.Function1[Any, Unit] = _ => process.exit(0): Unit
    val failed: js.Function1[Any, Unit] = _ => process.exit(1): Unit
    running.`then`[Unit](done, failed): Unit
