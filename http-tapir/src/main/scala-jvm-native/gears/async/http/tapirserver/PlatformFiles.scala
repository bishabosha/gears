package gears.async.http.tapirserver

import gears.async.Async
import gears.async.http.Http1
import gears.async.http.HttpBody
import gears.async.http.HttpException
import gears.async.io.Io
import gears.async.io.RegularFiles
import gears.async.streams.ByteSource
import gears.async.streams.Chunk
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.files.file

import java.io.IOException

import sttp.tapir.FileRange
import sttp.tapir.TapirFile

/** Tapir's files where a file is one of the system's (`java.io.File`): read and written as gears reads and writes
  * files, and one that is received is one of the program's own (`StreamApp.IoSupport.temporaryFile`).
  */
private[tapirserver] object PlatformFiles:

  /** A file with what `source` gives to its end, up to `most` bytes, which is there for as long as the scope. */
  def received(source: ByteSource, most: Long)(using
      Scope,
      Async,
      Io[RegularFiles],
      StreamApp.IoSupport
  ): TapirFile =
    val path = summon[StreamApp.IoSupport].temporaryFile()
    Scope:
      val out = file.open(path, write = true)
      var at = 0L
      var bytes = source.readOrNull()
      while bytes != null do
        if at + bytes.size > most then throw new HttpException(s"A body of more than $most bytes", 413)
        out.write(at, bytes)
        at += bytes.size
        bytes = source.readOrNull()
    new java.io.File(path)

  /** The whole of what is in `from`. */
  def all(from: TapirFile)(using Async, Io[RegularFiles], StreamApp.IoSupport): Array[Byte] = Scope:
    val in = file.open(from.getPath)
    val out = new java.io.ByteArrayOutputStream
    var bytes = in.read(0L)
    while bytes.nonEmpty do
      out.write(bytes.toArray)
      bytes = in.read(out.size.toLong)
    out.toByteArray

  /** A body that is the file of `range`, or the part of it that it says, read as it is written: the file is open for as
    * long as the scope. A file that ends before what was said of it has been read fails the body.
    */
  def sent(range: FileRange)(using Scope, Async, Io[RegularFiles], StreamApp.IoSupport): HttpBody =
    val (from, length) =
      range.range.flatMap(said => said.startAndEnd.map(bounds => (bounds(0), said.contentLength))) match
        case Some(part) => part
        case None       => (0L, range.file.length)
    val in = file.open(range.file.getPath)
    var at = from
    val end = from + length
    val stream = Stream.untilNull[Chunk[Byte]]:
      if at >= end then null
      else
        val bytes = in.read(at, math.min(in.bufferSize.toLong, end - at).toInt)
        if bytes.isEmpty then throw new IOException(s"A file of ${at - from} bytes that was to have $length")
        at += bytes.size
        bytes
    HttpBody.Streamed(stream, Some(length))
