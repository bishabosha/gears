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
