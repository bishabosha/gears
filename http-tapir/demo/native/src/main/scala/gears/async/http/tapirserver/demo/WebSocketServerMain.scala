package gears.async.http.tapirserver.demo

import gears.async.Async
import gears.async.io.Blocking
import gears.async.io.Io
import gears.async.io.eventpolling.EventPollingBackend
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

object WebSocketServerMain:

  /** What the server asks of the program that runs it: the console, the signals sent to it, and the testkit's buffers.
    */
  private def support(using Io[Blocking]): StreamApp.IoSupport = new StreamApp.IoSupport:
    object console extends Console:
      def printLine(msg: String)(using Async): Unit = StandardOutput.printLine(msg)
      def input: Stream[Chunk[Byte]] = Stream.empty
      def charset: Charset = StandardInput.charset
    def buffers()(using Scope, Async): Int => ByteBuffer =
      Scope.bracket(BufferArena.open())(_.close()).allocate
    override def temporaryFile()(using Scope, Async): String = gears.async.io.testkit.TemporaryFiles.make()
    override def signals(of: Signal*)(using Scope, Async): Stream[Signal] = ProcessSignals.listen(of)

  def main(args: Array[String]): Unit =
    Io.run(using EventPollingBackend)(WebSocketServer.run()(using summon, support))
    System.exit(0) // whatever threads the backend still has
