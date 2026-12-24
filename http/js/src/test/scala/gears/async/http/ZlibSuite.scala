package gears.async.http

import gears.async.Async
import gears.async.Future
import gears.async.io.Io
import gears.async.streams.ByteChunk
import gears.async.streams.Chunk

/** Node's `zlib`, whose streams are done with a piece some time after they were given it. */
class ZlibSuite extends IoSuite:

  test("a piece is whole, also after one whose writer was cancelled before the stream was done with it") {
    Io.run(using backend):
      val first = Array.tabulate[Byte](100_000)(i => (i * 31 % 251).toByte)
      val second = Array.tabulate[Byte](100_000)(i => (i * 17 % 241).toByte)
      val coder = Zlib.deflater()
      try
        val begun = Future.Promise[Unit]()
        var made: Chunk[Byte] = Chunk.empty
        val writing = Future:
          begun.complete(scala.util.Success(()))
          made = coder(first)
        begun.asFuture.await
        writing.cancel()
        writing.awaitResult: Unit
        val both = made ++ coder(second)
        val reader = Zlib.inflater()
        val read =
          try reader(both.toArray).toArray
          finally reader.close()
        assertEquals(read.length, first.length + second.length)
        assert(java.util.Arrays.equals(read, first ++ second))
      finally coder.close()
  }
