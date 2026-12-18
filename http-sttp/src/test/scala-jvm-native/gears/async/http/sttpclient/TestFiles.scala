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

  /** A file that is not there yet, in a directory that is not either: as `asFile` is given one. */
  def fresh()(using Scope, Async, Io[RegularFiles], StreamApp.IoSupport): java.io.File =
    // Removed with its directory as the scope ends, before what the temporary file is in is.
    Scope.bracket(new java.io.File(summon[StreamApp.IoSupport].temporaryFile() + ".kept", "response.bin")): file =>
      file.delete()
      file.getParentFile.delete(): Unit

  /** The name of a file a response was kept in, and what is in it. */
  def read(kept: java.io.File)(using Async, Io[RegularFiles], StreamApp.IoSupport): (String, Array[Byte]) =
    (kept.getName, PlatformFiles.all(SttpFile.fromFile(kept)))
