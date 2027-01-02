package gears.async.http.tapirserver

import gears.async.Async
import gears.async.http.Http1
import gears.async.http.HttpBody
import gears.async.io.Io
import gears.async.io.RegularFiles
import gears.async.streams.ByteSource
import gears.async.streams.Scope
import gears.async.streams.StreamApp

import scala.scalajs.js
import scala.scalajs.js.typedarray.Int8Array
import scala.scalajs.js.typedarray.byteArray2Int8Array
import scala.scalajs.js.typedarray.int8Array2ByteArray
import scala.scalajs.js.wasm.JSPI.allowOrphanJSAwait

import org.scalajs.dom
import sttp.tapir.FileRange
import sttp.tapir.TapirFile

/** Tapir's files on Scala.js, where a file is one of JavaScript's (`File`): what it carries is held in memory, and is
  * nowhere in the file system, so one that is received is read whole and one that is sent is written whole.
  */
private[tapirserver] object PlatformFiles:

  /** A file with what `source` gives to its end, up to `most` bytes. */
  def received(source: ByteSource, most: Long)(using
      Scope,
      Async,
      Io[RegularFiles],
      StreamApp.IoSupport
  ): TapirFile =
    val bytes = byteArray2Int8Array(Http1.all(source, most))
    new dom.File(js.Array[dom.BlobPart](bytes), "body")

  /** The whole of what is in `from`. */
  def all(from: TapirFile)(using Async, Io[RegularFiles], StreamApp.IoSupport): Array[Byte] =
    int8Array2ByteArray(new Int8Array(js.await(from.arrayBuffer())))

  /** A body that is the file of `range`, or the part of it that it says. */
  def sent(range: FileRange)(using Scope, Async, Io[RegularFiles], StreamApp.IoSupport): HttpBody =
    val bytes = all(range.file)
    range.range.flatMap(said => said.startAndEnd.map(bounds => (bounds(0), said.contentLength))) match
      case Some((from, length)) => HttpBody.Bytes(bytes.slice(from.toInt, (from + length).toInt))
      case None                 => HttpBody.Bytes(bytes)
