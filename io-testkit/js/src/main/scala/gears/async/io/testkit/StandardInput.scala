package gears.async.io.testkit

import gears.async.UnboundedChannel
import gears.async.streams.ByteChunk
import gears.async.streams.Chunk
import gears.async.streams.Stream

import java.nio.charset.Charset
import java.nio.charset.StandardCharsets
import scala.scalajs.js
import scala.scalajs.js.typedarray.*

/** The program's standard input, for `StreamApp.IoSupport`'s console, as this platform has it. */
object StandardInput:

  private val process = js.Dynamic.global.process

  /** The standard input, its bytes as Node hands them over: until its end. Node has no blocking op, and tells of what
    * arrives, which waits here until it is read.
    */
  def reads(): Stream[Chunk[Byte]] =
    val arrived = UnboundedChannel[Chunk[Byte] | Stream.End.type]()
    val onData: js.Function1[Uint8Array, Unit] = bytes =>
      arrived.sendImmediately(ByteChunk.wrap(new Int8Array(bytes.buffer, bytes.byteOffset, bytes.length).toArray))
    val onEnd: js.Function0[Unit] = () => arrived.sendImmediately(Stream.End)
    process.stdin.on("data", onData)
    process.stdin.on("end", onEnd)
    Stream.fromChannel(arrived)

  /** What the input is text in: UTF-8, which is what Node takes it to be. */
  def charset: Charset = StandardCharsets.UTF_8

/** The program's standard output, for `StreamApp.IoSupport`'s console, as this platform has it. */
object StandardOutput:

  /** Writes `line` and the end of a line: handed to Node, which writes it when it can, so this does not wait. */
  def printLine(line: String): Unit = println(line)
