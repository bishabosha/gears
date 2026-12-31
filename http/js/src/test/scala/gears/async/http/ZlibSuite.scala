package gears.async.http

import gears.async.Async
import gears.async.Future
import gears.async.io.Io
import gears.async.streams.Bytes

import java.nio.ByteBuffer

class ZlibSuite extends IoSuite:

  test("a piece is whole, also after one whose writer was cancelled before the stream was done with it") {
    Io.run(using backend):
      val first = Array.tabulate[Byte](100_000)(i => (i * 31 % 251).toByte)
      val second = Array.tabulate[Byte](100_000)(i => (i * 17 % 241).toByte)
      val coder = Zlib.deflater()
      try
        val begun = Future.Promise[Unit]()
        var made: Bytes = Bytes.empty
        val writing = Future:
          begun.complete(scala.util.Success(()))
          made = coder(ByteBuffer.wrap(first))
        begun.asFuture.await
        writing.cancel()
        writing.awaitResult: Unit
        val both = made ++ coder(ByteBuffer.wrap(second))
        val reader = Zlib.inflater()
        val read =
          try both.lend(reader(_)).toArray
          finally reader.close()
        assertEquals(read.length, first.length + second.length)
        assert(java.util.Arrays.equals(read, first ++ second))
      finally coder.close()
  }
