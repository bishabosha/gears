package gears.async.http.sttpclient

import gears.async.Async
import gears.async.io.Io
import gears.async.io.RegularFiles
import gears.async.streams.ByteChunk
import gears.async.streams.Scope
import gears.async.streams.StreamApp
import gears.async.streams.files.file

import sttp.client4.internal.SttpFile

/** A file for a test to send, as the platform has files: here one of the program's own, on the system. */
object TestFiles:
  def make(bytes: Array[Byte])(using Scope, Async, Io[RegularFiles], StreamApp.IoSupport): SttpFile =
    val path = summon[StreamApp.IoSupport].temporaryFile()
    Scope(file.open(path, write = true).write(0L, ByteChunk.wrap(bytes)))
    SttpFile.fromPath(java.nio.file.Path.of(path))
