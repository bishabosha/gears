package gears.async.http.sttpclient

import gears.async.Async
import gears.async.io.Io
import gears.async.io.RegularFiles
import gears.async.streams.Scope
import gears.async.streams.StreamApp

import scala.scalajs.js
import scala.scalajs.js.typedarray.byteArray2Int8Array

import org.scalajs.dom
import sttp.client4.internal.SttpFile

/** A file for a test to send, as the platform has files: here one of JavaScript's, in memory. */
object TestFiles:
  def make(bytes: Array[Byte])(using Scope, Async, Io[RegularFiles], StreamApp.IoSupport): SttpFile =
    SttpFile.fromDomFile(new dom.File(js.Array[dom.BlobPart](byteArray2Int8Array(bytes)), "file"))

  /** A file to keep a response in, as `asFile` is given one: one of JavaScript's, of which the name is what is kept. */
  def fresh()(using Scope, Async, Io[RegularFiles], StreamApp.IoSupport): dom.File =
    new dom.File(js.Array[dom.BlobPart](), "response.bin")

  /** The name of a file a response was kept in, and what is in it. */
  def read(kept: dom.File)(using Async, Io[RegularFiles], StreamApp.IoSupport): (String, Array[Byte]) =
    (kept.name, PlatformFiles.all(SttpFile.fromDomFile(kept)))
