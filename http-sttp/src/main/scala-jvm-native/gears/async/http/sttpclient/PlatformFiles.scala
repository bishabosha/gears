package gears.async.http.sttpclient

import gears.async.Async
import gears.async.http.HttpBody
import gears.async.http.direct.BlockingOps
import gears.async.http.direct.DirectMonad
import gears.async.io.Io
import gears.async.io.RegularFiles
import gears.async.streams.ByteSource
import gears.async.streams.Chunk
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.files.file

import java.io.IOException

import sttp.client4.internal.SttpFile

/** Sttp's files where a file is one of the system's: read as gears reads files. */
private[sttpclient] object PlatformFiles:

  /** The whole of what is in `from`. */
  def all(from: SttpFile)(using Async, Io[RegularFiles], StreamApp.IoSupport): Array[Byte] = Scope:
    val in = file.open(from.toPath.toString)
    val out = new java.io.ByteArrayOutputStream
    var bytes = in.read(0L)
    while bytes.nonEmpty do
      out.write(bytes.toArray)
      bytes = in.read(out.size.toLong)
    out.toByteArray

  /** Keeps what `from` gives in `to`, written as it is read: the file is made, with the directories it is in, or
    * emptied if it is there.
    */
  def kept(from: ByteSource, to: SttpFile)(using Async, Io[RegularFiles & BlockingOps], StreamApp.IoSupport): SttpFile =
    val path = to.toPath
    DirectMonad.onBackend.blocking:
      val parent = path.toAbsolutePath.getParent
      if parent != null then java.nio.file.Files.createDirectories(parent)
      java.nio.file.Files.write(path, Array.emptyByteArray)
    Scope:
      val out = file.open(path.toString, write = true)
      var at = 0L
      var chunk = from.readOrNull()
      while chunk != null do
        out.write(at, chunk)
        at += chunk.size
        chunk = from.readOrNull()
    to

  /** A body that is `from`, read as it is written, and as long as the file was when it was asked for: the file is open
    * for as long as the scope. A file that ends before that fails the body.
    */
  def sent(from: SttpFile)(using Scope, Async, Io[RegularFiles], StreamApp.IoSupport): HttpBody =
    val length = from.size
    val in = file.open(from.toPath.toString)
    var at = 0L
    val stream = Stream.untilNull[Chunk[Byte]]:
      if at >= length then null
      else
        val bytes = in.read(at, math.min(in.bufferSize.toLong, length - at).toInt)
        if bytes.isEmpty then throw new IOException(s"A file of $at bytes that was to have $length")
        at += bytes.size
        bytes
    HttpBody.Streamed(stream, Some(length))
