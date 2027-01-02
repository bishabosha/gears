package gears.async.http.demo

import gears.async.Async
import gears.async.io.Blocking
import gears.async.io.Io
import gears.async.io.eventpolling.EventPollingBackend
import gears.async.io.testkit.BufferArena
import gears.async.io.testkit.StandardInput
import gears.async.io.testkit.StandardOutput
import gears.async.streams.Bytes
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.StreamApp

import java.nio.ByteBuffer
import java.nio.charset.Charset

object HttpDemoMain:

  /** What the demo asks of the program that runs it: the console, files of its own, and the testkit's buffers.
    */
  private def support(using Io[Blocking]): StreamApp.IoSupport = new StreamApp.IoSupport:
    object console extends Console:
      def printLine(msg: String)(using Async): Unit = StandardOutput.printLine(msg)
      def input: Stream[Bytes] = StandardInput.reads()
      def charset: Charset = StandardInput.charset
    def buffers()(using Scope, Async): Int => ByteBuffer =
      BufferArena.open().allocate
    override def temporaryFile()(using Scope, Async): String = gears.async.io.testkit.TemporaryFiles.make()
    override def fileStatus(path: String)(using Async): StreamApp.FileStatus | Null =
      gears.async.io.testkit.FileStatuses.of(path)

  def main(args: Array[String]): Unit =
    Io.run(using EventPollingBackend)(HttpDemo.run(args.toSeq)(using summon, support))
    System.exit(0) // whatever threads the backend still has
