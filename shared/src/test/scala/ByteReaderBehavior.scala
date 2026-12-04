import gears.async.Async
import gears.async.default.given
import gears.async.streams.ByteChunk
import gears.async.streams.ByteLimitException
import gears.async.streams.ByteReader
import gears.async.streams.ByteSink
import gears.async.streams.ByteSource
import gears.async.streams.ByteWriter
import gears.async.streams.Chunk

import java.io.EOFException
import java.nio.charset.StandardCharsets
import scala.collection.mutable

class ByteReaderBehavior extends munit.FunSuite {

  /** `bytes`, as a source that gives them `piece` at a time, and then ends. */
  private def cut(bytes: Array[Byte], piece: Int): ByteSource = new ByteSource {
    private var at = 0
    def readOrNull()(using Async): Chunk[Byte] | Null =
      if at == bytes.length then null
      else
        val count = math.min(piece, bytes.length - at)
        at += count
        ByteChunk.wrap(java.util.Arrays.copyOfRange(bytes, at - count, at))
  }

  /** A sink that keeps what it is written, each write apart. */
  private final class Kept extends ByteSink {
    val sent = mutable.ArrayBuffer.empty[Array[Byte]]
    def write(bytes: Chunk[Byte])(using Async): Unit = sent += bytes.toArray
    def all: Array[Byte] = sent.toArray.flatten
  }

  private def ascii(text: String): Array[Byte] = text.getBytes(StandardCharsets.ISO_8859_1)

  private def text(bytes: Chunk[Byte] | Null): String = new String(bytes.nn.toArray, StandardCharsets.ISO_8859_1)

  /** Every size of piece that cuts `length` bytes differently, and one that does not cut them. */
  private def pieces(length: Int): Seq[Int] = (1 to math.min(length, 40)) :+ (length + 1)

  test("numbers are read highest byte first, however the bytes are cut") {
    Async.fromSync:
      val bytes = Array[Int](0xfe, 0x12, 0x34, 0xab, 0xcd, 0xef, 0x80, 0x00, 0x00, 0x01, 0xff, 0xee, 0xdd, 0xcc, 0xbb,
        0xaa, 0x99, 0x88, 0x07).map(_.toByte)
      for piece <- pieces(bytes.length) do
        val reader = ByteReader(cut(bytes, piece))
        assertEquals(reader.readU8(), 0xfe, s"piece $piece")
        assertEquals(reader.readU16(), 0x1234)
        assertEquals(reader.readU24(), 0xabcdef)
        assertEquals(reader.readInt(), 0x80000001)
        assertEquals(reader.readLong(), 0xffeeddccbbaa9988L)
        assertEquals(reader.readByte(), 7)
        assertEquals(reader.readByte(), -1)
        assert(reader.ended())
  }

  test("a number the source ends within fails, and so does a count of bytes it ends short of") {
    Async.fromSync:
      intercept[EOFException](ByteReader(cut(Array[Byte](1, 2, 3), 2)).readInt())
      intercept[EOFException](ByteReader(cut(Array[Byte](), 1)).readU8())
      val short = intercept[EOFException](ByteReader(cut(new Array[Byte](10), 3)).readExactly(11))
      assert(short.getMessage.nn.contains("1 bytes short"), short.getMessage)
  }

  test("exactly so many bytes are read, few or many, and what follows them is read next") {
    Async.fromSync:
      val bytes = Array.tabulate[Byte](50_000)(i => (i * 7 + i / 251).toByte)
      for piece <- List(1, 7, 100, 8192, 8193, 20_000, 60_000); small <- List(16, 8192) do
        val reader = ByteReader(cut(bytes, piece), capacity = small)
        assertEquals(reader.readExactly(0).size, 0)
        val head = reader.readExactly(9)
        val body = reader.readExactly(40_000)
        assertEquals(head.toArray.toList, bytes.take(9).toList, s"piece $piece")
        assert(java.util.Arrays.equals(body.toArray, bytes.slice(9, 40_009)), s"piece $piece")
        assertEquals(reader.readU8(), bytes(40_009) & 0xff)
        reader.skip(9_989)
        assertEquals(reader.readByte(), bytes(49_999) & 0xff)
        assert(reader.ended())
  }

  test("a line is read without its ending, which is a line feed, with or without a carriage return before it") {
    Async.fromSync:
      val bytes = ascii("GET / HTTP/1.1\r\nHost: example\r\n\r\nbare\n\nlast\r\n")
      for piece <- pieces(bytes.length) do
        val reader = ByteReader(cut(bytes, piece), capacity = 4)
        assertEquals(reader.readLine(), "GET / HTTP/1.1", s"piece $piece")
        assertEquals(reader.readLine(), "Host: example")
        assertEquals(reader.readLine(), "")
        assertEquals(reader.readLine(), "bare")
        assertEquals(reader.readLine(), "")
        assertEquals(reader.readLine(), "last")
        assertEquals(reader.readLine(), null)
        assertEquals(reader.readLine(), null) // and again
  }

  test("a line longer than its limit fails, as does one the source ends within, and one of exactly the limit is read") {
    Async.fromSync:
      for piece <- List(1, 3, 100) do
        val exact = ByteReader(cut(ascii("12345\nrest"), piece))
        assertEquals(text(exact.readUntil('\n'.toByte, 5)), "12345", s"piece $piece")
        intercept[EOFException](exact.readUntil('\n'.toByte, 100)) // "rest" has no ending
        intercept[ByteLimitException](ByteReader(cut(ascii("123456\n"), piece)).readUntil('\n'.toByte, 5))
        intercept[ByteLimitException](ByteReader(cut(new Array[Byte](100_000), piece * 100)).readLine(max = 1000))
        // The limit is each line's own, not of what is kept.
        val lines = ByteReader(cut(ascii("ab\ncd\nef\n"), piece))
        assertEquals(
          (lines.readLine(2), lines.readLine(2), lines.readLine(2), lines.readLine(2)),
          ("ab", "cd", "ef", null)
        )
  }

  test("so many bytes are a source of their own, which ends after them and leaves the reader at what follows") {
    Async.fromSync:
      val body = Array.tabulate[Byte](30_000)(i => (i * 3).toByte)
      val bytes = ascii("head\r\n") ++ body ++ ascii("tail\r\n")
      for piece <- List(1, 5, 4096, 8192, 100_000) do
        val reader = ByteReader(cut(bytes, piece))
        assertEquals(reader.readLine(), "head")
        val part = reader.take(body.length)
        assertEquals(part.remaining, body.length.toLong)
        val out = new java.io.ByteArrayOutputStream
        var chunk = part.readOrNull()
        while chunk != null do
          out.write(chunk.toArray)
          chunk = part.readOrNull()
        assert(java.util.Arrays.equals(out.toByteArray, body), s"piece $piece")
        assertEquals(part.remaining, 0L)
        assertEquals(part.readOrNull(), null) // and again
        assertEquals(reader.readLine(), "tail")
        // One that is not read is passed over, and one of nothing ends at once.
        val again = ByteReader(cut(bytes, piece))
        again.readLine()
        assertEquals(again.take(0).readOrNull(), null)
        again.take(body.length).drain()
        assertEquals(again.readLine(), "tail")
        // One the source ends within fails where it ends.
        val short = ByteReader(cut(bytes, piece)).take(bytes.length + 1)
        intercept[EOFException](short.drain())
  }

  test("read as a source, it gives what it kept and then what its own source gives") {
    Async.fromSync:
      val bytes = ascii("line\nthe rest, which is what comes after the line")
      for piece <- pieces(bytes.length) do
        val reader = ByteReader(cut(bytes, piece))
        assertEquals(reader.readLine(), "line")
        val out = new java.io.ByteArrayOutputStream
        var chunk = reader.readOrNull()
        while chunk != null do
          assert(chunk.nonEmpty)
          out.write(chunk.toArray)
          chunk = reader.readOrNull()
        assertEquals(
          new String(out.toByteArray, StandardCharsets.ISO_8859_1),
          "the rest, which is what comes after the line"
        )
        // And at most so much at a time, where that is asked.
        val limited = ByteReader(cut(bytes, piece))
        limited.readLine()
        val some = text(limited.readUpTo(3))
        assert(some.nonEmpty && "the".startsWith(some), s"piece $piece: $some")
        assertEquals(some + text(limited.readExactly(8 - some.length)), "the rest")
  }

  test("a writer keeps what is written until it is flushed, and sends it as one write") {
    Async.fromSync:
      val sink = Kept()
      val writer = ByteWriter(sink, capacity = 64)
      writer.writeU8(0x1fe)
      writer.writeU16(0x1234)
      writer.writeU24(0xabcdef)
      writer.writeInt(0x80000001)
      writer.writeLong(0xffeeddccbbaa9988L)
      writer.writeLatin1("line\r\n")
      writer.write(Array[Byte](1, 2, 3))
      writer.write(ByteChunk.wrap(Array[Byte](4, 5)))
      assertEquals(sink.sent.length, 0)
      assertEquals(writer.buffered, 29)
      writer.flush()
      writer.flush() // which sends nothing more
      assertEquals(sink.sent.length, 1)
      assertEquals(writer.buffered, 0)
      val reader = ByteReader(cut(sink.all, 5))
      assertEquals(reader.readU8(), 0xfe)
      assertEquals(reader.readU16(), 0x1234)
      assertEquals(reader.readU24(), 0xabcdef)
      assertEquals(reader.readInt(), 0x80000001)
      assertEquals(reader.readLong(), 0xffeeddccbbaa9988L)
      assertEquals(reader.readLine(), "line")
      assertEquals(reader.readExactly(5).toArray.toList, List[Byte](1, 2, 3, 4, 5))
      assert(reader.ended())
  }

  test("a writer sends what it holds when it has no more room, and a chunk as large as its capacity as it is") {
    Async.fromSync:
      val sink = Kept()
      val writer = ByteWriter(sink, capacity = 16)
      val expected = new java.io.ByteArrayOutputStream
      def note(bytes: Array[Byte]): Array[Byte] = { expected.write(bytes); bytes }
      writer.write(note(Array.tabulate[Byte](10)(_.toByte)))
      writer.writeInt(0x01020304) // fits
      expected.write(Array[Byte](1, 2, 3, 4))
      assertEquals(sink.sent.length, 0)
      writer.writeInt(0x05060708) // does not: what was kept goes first, whole
      expected.write(Array[Byte](5, 6, 7, 8))
      assertEquals(sink.sent.map(_.length).toList, List(14))
      val large = note(Array.tabulate[Byte](100)(i => (i + 50).toByte))
      writer.write(ByteChunk.wrap(large)) // after what was written before it, and not kept
      assertEquals(sink.sent.map(_.length).toList, List(14, 4, 100))
      writer.write(note(Array.fill[Byte](16)(9))) // an array as large too
      assertEquals(sink.sent.map(_.length).toList, List(14, 4, 100, 16))
      val long = "a text longer than the writer's capacity, written across several sends"
      writer.writeLatin1(long)
      expected.write(ascii(long))
      writer.flush()
      assert(sink.sent.forall(_.length <= 100))
      assert(java.util.Arrays.equals(sink.all, expected.toByteArray))
  }

  test("frames of HTTP/2's shape and of WebSocket's are written and read back") {
    Async.fromSync:
      val sink = Kept()
      val writer = ByteWriter(sink)
      val payload = Array.tabulate[Byte](20_000)(i => (i * 11).toByte)
      // HTTP/2: a length of three bytes, a type, flags, a stream, and then the payload.
      writer.writeU24(payload.length)
      writer.writeU8(0)
      writer.writeU8(1)
      writer.writeInt(5)
      writer.write(ByteChunk.wrap(payload))
      // WebSocket: a final binary frame, masked, of a length that takes the two bytes after the first two.
      val key = 0x37fa213d
      writer.writeU8(0x82)
      writer.writeU8(0x80 | 126)
      writer.writeU16(300)
      writer.writeInt(key)
      writer.write(ByteChunk.masked(ByteChunk.wrap(payload.take(300)), key))
      writer.flush()
      for piece <- List(1, 9, 1000, 100_000) do
        val reader = ByteReader(cut(sink.all, piece))
        val length = reader.readU24()
        assertEquals((length, reader.readU8(), reader.readU8(), reader.readInt()), (payload.length, 0, 1, 5))
        assert(java.util.Arrays.equals(reader.readExactly(length).toArray, payload), s"piece $piece")
        assertEquals((reader.readU8(), reader.readU8()), (0x82, 0x80 | 126))
        val masked = reader.readU16()
        val mask = reader.readInt()
        // Unmasked in two pieces, the second knowing how far into the payload it is.
        val first = ByteChunk.masked(reader.readExactly(101), mask)
        val second = ByteChunk.masked(reader.readExactly(masked - 101), mask, phase = 101)
        assertEquals((first ++ second).toArray.toList, payload.take(300).toList)
        assert(reader.ended())
  }

  test("WebSocket's own example of masking: Hello, with the key 37 fa 21 3d") {
    val masked = ByteChunk.masked(ByteChunk.wrap(ascii("Hello")), 0x37fa213d)
    assertEquals(masked.toArray.toList, List(0x7f, 0x9f, 0x4d, 0x51, 0x58).map(_.toByte)) // RFC 6455 §5.7
    assertEquals(text(ByteChunk.masked(masked, 0x37fa213d)), "Hello")
  }

  test("a request of HTTP/1's shape is read: lines, a body of a known length, and one sent in chunks") {
    Async.fromSync:
      val request = ascii(
        "POST /a HTTP/1.1\r\nContent-Length: 11\r\n\r\nhello world" +
          "POST /b HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n" +
          "GET /c HTTP/1.1\r\n\r\n"
      )
      for piece <- pieces(request.length) do
        val reader = ByteReader(cut(request, piece))
        def headers(): List[String] = Iterator.continually(reader.readLine().nn).takeWhile(_.nonEmpty).toList
        def all(source: ByteSource): String =
          val out = new StringBuilder
          var chunk = source.readOrNull()
          while chunk != null do
            out ++= text(chunk)
            chunk = source.readOrNull()
          out.toString
        assertEquals(reader.readLine(), "POST /a HTTP/1.1", s"piece $piece")
        assertEquals(headers(), List("Content-Length: 11"))
        assertEquals(all(reader.take(11)), "hello world")
        assertEquals(reader.readLine(), "POST /b HTTP/1.1")
        assertEquals(headers(), List("Transfer-Encoding: chunked"))
        val body = new StringBuilder
        var size = Integer.parseInt(reader.readLine().nn, 16)
        while size > 0 do
          body ++= all(reader.take(size))
          assertEquals(reader.readLine(), "")
          size = Integer.parseInt(reader.readLine().nn, 16)
        assertEquals(reader.readLine(), "") // no trailers
        assertEquals(body.toString, "hello world")
        assertEquals(reader.readLine(), "GET /c HTTP/1.1")
        assertEquals(headers(), Nil)
        assert(reader.ended())
  }
}
