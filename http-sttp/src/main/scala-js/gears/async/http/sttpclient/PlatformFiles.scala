package gears.async.http.sttpclient

import gears.async.Async
import gears.async.http.Http1
import gears.async.http.HttpBody
import gears.async.http.direct.BlockingOps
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
import sttp.client4.internal.SttpFile

/** Sttp's files on Scala.js, where a file is one of JavaScript's (`File`), which is in memory: sent whole. */
private[sttpclient] object PlatformFiles:

  /** The whole of what is in `from`. */
  def all(from: SttpFile)(using Async, Io[RegularFiles], StreamApp.IoSupport): Array[Byte] =
    int8Array2ByteArray(new Int8Array(js.await(from.toDomFile.arrayBuffer())))

  /** Keeps what `from` gives in a file of the name of `to`, which is a new one: a file of JavaScript's is not written
    * to.
    */
  def kept(from: ByteSource, to: SttpFile)(using Async, Io[RegularFiles & BlockingOps], StreamApp.IoSupport): SttpFile =
    val bytes = Http1.all(from)
    SttpFile.fromDomFile(new dom.File(js.Array[dom.BlobPart](byteArray2Int8Array(bytes)), to.name))

  /** A body that is `from`. */
  def sent(from: SttpFile)(using Scope, Async, Io[RegularFiles], StreamApp.IoSupport): HttpBody =
    HttpBody.Bytes(all(from))
