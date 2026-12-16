package gears.async.http.sttpclient

import gears.async.Async
import gears.async.http.HttpBody
import gears.async.io.Io
import gears.async.io.RegularFiles
import gears.async.streams.Scope
import gears.async.streams.StreamApp

import scala.scalajs.js
import scala.scalajs.js.typedarray.Int8Array
import scala.scalajs.js.typedarray.int8Array2ByteArray
import scala.scalajs.js.wasm.JSPI.allowOrphanJSAwait

import sttp.client4.internal.SttpFile

/** Sttp's files on Scala.js, where a file is one of JavaScript's (`File`), which is in memory: sent whole. */
private[sttpclient] object PlatformFiles:

  /** The whole of what is in `from`. */
  def all(from: SttpFile)(using Async, Io[RegularFiles], StreamApp.IoSupport): Array[Byte] =
    int8Array2ByteArray(new Int8Array(js.await(from.toDomFile.arrayBuffer())))

  /** A body that is `from`. */
  def sent(from: SttpFile)(using Scope, Async, Io[RegularFiles], StreamApp.IoSupport): HttpBody =
    HttpBody.Bytes(all(from))
