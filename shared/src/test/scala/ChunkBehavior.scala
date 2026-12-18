import gears.async.Async
import gears.async.default.given
import gears.async.streams.Binary
import gears.async.streams.ByteChunk
import gears.async.streams.ByteReader
import gears.async.streams.ByteSource
import gears.async.streams.Chunk
import gears.async.streams.Text

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets

class ChunkBehavior extends munit.FunSuite {

  private def bytes(xs: Int*): Chunk[Byte] = ByteChunk.wrap(xs.map(_.toByte).toArray)

  /** 0 until 10, joined from pieces cut unevenly, leaning left as a buffer that is appended to does. */
  private val joined: Chunk[Byte] = bytes(0, 1, 2) ++ bytes() ++ bytes(3) ++ bytes(4, 5, 6, 7) ++ bytes(8, 9)

  test("size, apply and toArray see through the joins") {
    assertEquals(joined.size, 10)
    assertEquals((0 until 10).map(joined(_).toInt), 0 until 10)
    assertEquals(joined.toArray.toList, (0 until 10).map(_.toByte).toList)
    intercept[IndexOutOfBoundsException](joined(10))
    intercept[IndexOutOfBoundsException](joined(-1))
  }

  test("splitAt, take and drop cut anywhere, within a piece or between two") {
    for n <- -1 to 11 do
      val (first, rest) = joined.splitAt(n)
      val at = n.max(0).min(10)
      assertEquals(first.toArray.toList, (0 until at).map(_.toByte).toList, s"first of $n")
      assertEquals(rest.toArray.toList, (at until 10).map(_.toByte).toList, s"rest of $n")
      assertEquals(joined.take(n).size + joined.drop(n).size, 10)
  }

  test("a cut of a cut, joined again, is the same elements") {
    val middle = joined.drop(2).take(6) // 2 until 8
    assertEquals(middle.toArray.toList, (2 until 8).map(_.toByte).toList)
    assertEquals((middle.drop(3) ++ middle.take(3)).toArray.toList, List(5, 6, 7, 2, 3, 4).map(_.toByte))
    assertEquals(middle(0).toInt, 2)
    assertEquals(middle(5).toInt, 7)
  }

  test("the empty chunk joins to nothing and cuts to nothing") {
    val empty = Chunk.empty[Byte]
    assert(empty.isEmpty)
    assert((empty ++ joined) eq joined)
    assert((joined ++ empty) eq joined)
    assertEquals(empty.splitAt(3)._1.size + empty.splitAt(3)._2.size, 0)
    assertEquals(empty.toArray.length, 0)
  }

  test("toArray gives an array of its caller's: writing it leaves the chunk as it was") {
    val array = joined.toArray
    array(0) = 99
    assertEquals(joined(0).toInt, 0)
  }

  test("map keeps bytes as bytes and makes anything else of them") {
    val doubled = joined.map(b => (b * 2).toByte)
    assertEquals(doubled.toArray.toList, (0 until 10).map(n => (n * 2).toByte).toList)
    assertEquals(joined.take(3).map(_.toString).toArray.toList, List("0", "1", "2"))
    assertEquals(Chunk("a", "b").map(_.length).toArray.toList, List(1, 1))
  }

  test("foreach and copyToArray go through the elements in order") {
    var seen = List.empty[Int]
    joined.foreach(b => seen :+= b.toInt)
    assertEquals(seen, (0 until 10).toList)
    val dest = new Array[Byte](12)
    joined.copyToArray(dest, 1)
    assertEquals(dest.toList, (0.toByte +: (0 until 10).map(_.toByte) :+ 0.toByte).toList)
  }

  test("Binary.decodeInt reads big-endian across pieces, negative values too") {
    val chunk = bytes(0xff, 0x00, 0x00) ++ bytes(0x01, 0x02) ++ bytes(0x80, 0x00, 0x00, 0x00)
    assertEquals(Binary.decodeInt(chunk, 1), 0x00000102)
    assertEquals(Binary.decodeInt(chunk, 5), Int.MinValue)
    assertEquals(Binary.decodeInt(bytes(0xff, 0xff, 0xff, 0xfe)), -2)
    intercept[IndexOutOfBoundsException](Binary.decodeInt(chunk, 6))
  }

  test("Text.decode decodes a piece where it is, and text cut inside a character once joined") {
    val text = "héllo wörld"
    val encoded = text.getBytes(StandardCharsets.UTF_8)
    val whole: Chunk[Byte] = ByteChunk.wrap(encoded.clone())
    assertEquals(Text.decode(whole, StandardCharsets.UTF_8), text)
    assertEquals(Text.decode(whole.drop(7), StandardCharsets.UTF_8), "wörld")
    val (a, b) = encoded.splitAt(2) // inside the two bytes of 'é'
    assertEquals(Text.decode(ByteChunk.wrap(a) ++ ByteChunk.wrap(b), StandardCharsets.UTF_8), text)
    assertEquals(Text.encode(text, StandardCharsets.UTF_8).toArray.toList, encoded.toList)
  }

  test("Binary.encodeInt is what decodeInt reads") {
    for n <- List(0, 1, 258, -2, Int.MaxValue, Int.MinValue) do
      assertEquals(Binary.encodeInt(n).size, 4)
      assertEquals(Binary.decodeInt(Binary.encodeInt(n)), n)
      assertEquals(ByteBuffer.wrap(Binary.encodeInt(n).toArray).getInt(0), n) // big-endian, as a ByteBuffer's is
    assertEquals(Binary.decodeInt(bytes(7) ++ Binary.encodeInt(258), 1), 258)
  }

  test(
    "ByteChunk.fromBuffer copies what remains, and copyToBuffer puts a joined and cut chunk back, into a direct buffer too"
  ) {
    val source = ByteBuffer.wrap((0 until 10).map(_.toByte).toArray)
    source.position(2).limit(8)
    val chunk = ByteChunk.fromBuffer(source)
    assertEquals(source.remaining(), 0)
    assertEquals(chunk.toArray.toList, (2 until 8).map(_.toByte).toList)
    source.put(2, 99.toByte) // the buffer is its owner's again: the chunk is as it was
    assertEquals(chunk(0).toInt, 2)

    for dest <- List(ByteBuffer.allocate(12), ByteBuffer.allocateDirect(12)) do
      dest.put(42.toByte)
      ByteChunk.copyToBuffer(joined.drop(1).take(8), dest) // 1 until 9, from four of the pieces
      dest.flip()
      val out = new Array[Byte](dest.remaining())
      dest.get(out)
      assertEquals(out.toList, (42 +: (1 until 9)).map(_.toByte).toList)
    intercept[java.nio.BufferOverflowException](ByteChunk.copyToBuffer(joined, ByteBuffer.allocate(9)))
    ByteChunk.copyToBuffer(Chunk.empty[Byte], ByteBuffer.allocate(0))
    ByteChunk.copyToBuffer(Chunk(1.toByte, 2.toByte).map(b => (b + 1).toByte), ByteBuffer.allocate(2))
  }

  test("a chunk built up a piece at a time stays shallow, and is what it would have been") {
    val n = 200000
    var built: Chunk[Byte] = Chunk.empty
    var i = 0
    while i < n do
      built ++= ByteChunk.wrap(Array((i % 251).toByte))
      if built.size >= 4 then Binary.decodeInt(built) // read from the start each time, as a decoder does
      i += 1
    assertEquals(built.size, n)
    assertEquals(built(n - 1), ((n - 1) % 251).toByte)
    val (first, rest) = built.splitAt(n / 2)
    assertEquals((first ++ rest).toArray.toList, List.tabulate(n)(i => (i % 251).toByte))
    assertEquals(built.drop(4).size, n - 4)
    // Of other elements too, primitive or not.
    var ints: Chunk[Int] = Chunk.empty
    var words: Chunk[String] = Chunk.empty
    for i <- 0 until 1000 do
      ints ++= Chunk(i)
      words ++= Chunk(i.toString)
    assertEquals(ints.toArray.toList, List.range(0, 1000))
    assertEquals(ints.map(_ + 1)(999), 1000)
    assertEquals(words.toArray.toList, List.range(0, 1000).map(_.toString))
  }

  test("indexOf finds an element from where it is told to look, within a piece or past several") {
    val joined =
      ByteChunk.wrap("ab,cd".getBytes) ++ ByteChunk.wrap(",".getBytes) ++ ByteChunk.wrap("ef,".getBytes).drop(1)
    val comma: Byte = ','
    assertEquals(joined.indexOf(comma), 2)
    assertEquals(joined.indexOf(comma, 2), 2)
    assertEquals(joined.indexOf(comma, 3), 5)
    assertEquals(joined.indexOf(comma, 6), 7)
    assertEquals(joined.indexOf(comma, 8), -1)
    assertEquals(joined.indexOf(comma, -3), 2)
    assertEquals(joined.indexOf('z'.toByte), -1)
    assertEquals(joined.drop(3).indexOf(comma), 2) // of a cut, counted from where it begins
    assertEquals(Chunk.empty[Byte].indexOf(comma), -1)
    assertEquals(Chunk("a", "b", "a").indexOf("a", 1), 2)
  }

  test("a ByteReader gives what a source reads by the count, however the source cut it") {
    Async.fromSync:
      val pieces = Iterator("ab", "c", "", "defgh", "ij").map(text => ByteChunk.wrap(text.getBytes))
      val source = new ByteSource:
        def readOrNull()(using Async): Chunk[Byte] | Null = if pieces.hasNext then pieces.next() else null
      val reader = ByteReader(source, ByteChunk.wrap("0".getBytes))
      def text(bytes: Chunk[Byte] | Null): String = if bytes == null then "end" else new String(bytes.toArray)
      assertEquals(reader.available, 1)
      assert(reader.need(4))
      assertEquals(reader(3).toChar, 'c')
      assertEquals(text(reader.take(2)), "0a")
      assertEquals(reader.indexOf('c'.toByte), 1)
      reader.skip(2)
      assertEquals(reader.available, 0)
      // As a source, it gives what it holds and then what its source gives, no more than it is asked for.
      assertEquals(text(reader.readOrNull(2)), "de")
      assertEquals(text(reader.readOrNull()), "fgh")
      assert(!reader.need(3))
      assertEquals(reader.available, 2)
      assert(reader.atEnd)
      assertEquals(reader.received, 11L)
      assertEquals(text(reader.readOrNull()), "ij")
      assertEquals(text(reader.readOrNull()), "end")
  }
}
