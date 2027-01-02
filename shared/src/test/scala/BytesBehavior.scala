import gears.async.Async
import gears.async.default.given
import gears.async.streams.ByteReader
import gears.async.streams.ByteSource
import gears.async.streams.Bytes

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets

class BytesBehavior extends munit.FunSuite {

  private def bytes(xs: Int*): Bytes = Bytes.wrap(xs.map(_.toByte).toArray)

  /** 0 until 10, joined from pieces cut unevenly, leaning left as a buffer that is appended to does. */
  private val joined: Bytes = bytes(0, 1, 2) ++ bytes() ++ bytes(3) ++ bytes(4, 5, 6, 7) ++ bytes(8, 9)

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

  test("a cut of a cut, joined again, is the same bytes") {
    val middle = joined.drop(2).take(6) // 2 until 8
    assertEquals(middle.toArray.toList, (2 until 8).map(_.toByte).toList)
    assertEquals((middle.drop(3) ++ middle.take(3)).toArray.toList, List(5, 6, 7, 2, 3, 4).map(_.toByte))
    assertEquals(middle(0).toInt, 2)
    assertEquals(middle(5).toInt, 7)
  }

  test("no bytes join to nothing and cut to nothing") {
    val empty = Bytes.empty
    assert(empty.isEmpty)
    assert((empty ++ joined) eq joined)
    assert((joined ++ empty) eq joined)
    assertEquals(empty.splitAt(3)._1.size + empty.splitAt(3)._2.size, 0)
    assertEquals(empty.toArray.length, 0)
  }

  test("toArray gives an array of its caller's: writing it leaves the bytes as they were") {
    val array = joined.toArray
    array(0) = 99
    assertEquals(joined(0).toInt, 0)
  }

  test("copyToArray goes through the bytes in order") {
    val dest = new Array[Byte](12)
    joined.copyToArray(dest, 1)
    assertEquals(dest.toList, (0.toByte +: (0 until 10).map(_.toByte) :+ 0.toByte).toList)
  }

  test("intAt reads big-endian across pieces, negative values too") {
    val joined = bytes(0xff, 0x00, 0x00) ++ bytes(0x01, 0x02) ++ bytes(0x80, 0x00, 0x00, 0x00)
    assertEquals(joined.intAt(1), 0x00000102)
    assertEquals(joined.intAt(5), Int.MinValue)
    assertEquals(bytes(0xff, 0xff, 0xff, 0xfe).intAt(0), -2)
    intercept[IndexOutOfBoundsException](joined.intAt(6))
  }

  test("decode decodes a piece where it is, and text cut inside a character once joined") {
    val text = "héllo wörld"
    val encoded = text.getBytes(StandardCharsets.UTF_8)
    val whole: Bytes = Bytes.wrap(encoded.clone())
    assertEquals(whole.decode(StandardCharsets.UTF_8), text)
    assertEquals(whole.drop(7).decode(StandardCharsets.UTF_8), "wörld")
    val (a, b) = encoded.splitAt(2) // inside the two bytes of 'é'
    assertEquals((Bytes.wrap(a) ++ Bytes.wrap(b)).decode(StandardCharsets.UTF_8), text)
    assertEquals(Bytes.encode(text, StandardCharsets.UTF_8).toArray.toList, encoded.toList)
  }

  test("fromInt is what intAt reads") {
    for n <- List(0, 1, 258, -2, Int.MaxValue, Int.MinValue) do
      assertEquals(Bytes.fromInt(n).size, 4)
      assertEquals(Bytes.fromInt(n).intAt(0), n)
      assertEquals(ByteBuffer.wrap(Bytes.fromInt(n).toArray).getInt(0), n) // big-endian, as a ByteBuffer's is
    assertEquals((bytes(7) ++ Bytes.fromInt(258)).intAt(1), 258)
  }

  test(
    "fromBuffer copies what remains, and copyToBuffer puts a joined and cut run back, into a direct buffer too"
  ) {
    val source = ByteBuffer.wrap((0 until 10).map(_.toByte).toArray)
    source.position(2).limit(8)
    val copied = Bytes.fromBuffer(source)
    assertEquals(source.remaining(), 0)
    assertEquals(copied.toArray.toList, (2 until 8).map(_.toByte).toList)
    source.put(2, 99.toByte) // the buffer is its owner's again: the bytes are as they were
    assertEquals(copied(0).toInt, 2)

    for dest <- List(ByteBuffer.allocate(12), ByteBuffer.allocateDirect(12)) do
      dest.put(42.toByte)
      joined.drop(1).take(8).copyToBuffer(dest) // 1 until 9, from four of the pieces
      dest.flip()
      val out = new Array[Byte](dest.remaining())
      dest.get(out)
      assertEquals(out.toList, (42 +: (1 until 9)).map(_.toByte).toList)
    intercept[java.nio.BufferOverflowException](joined.copyToBuffer(ByteBuffer.allocate(9)))
    Bytes.empty.copyToBuffer(ByteBuffer.allocate(0))
  }

  test("bytes built up a piece at a time stay shallow, and are what they would have been") {
    val n = 200000
    var built: Bytes = Bytes.empty
    var i = 0
    while i < n do
      built ++= Bytes.wrap(Array((i % 251).toByte))
      if built.size >= 4 then built.intAt(0) // read from the start each time, as a decoder does
      i += 1
    assertEquals(built.size, n)
    assertEquals(built(n - 1), ((n - 1) % 251).toByte)
    val (first, rest) = built.splitAt(n / 2)
    assertEquals((first ++ rest).toArray.toList, List.tabulate(n)(i => (i % 251).toByte))
    assertEquals(built.drop(4).size, n - 4)
  }

  test("indexOf finds a byte from where it is told to look, within a piece or past several") {
    val joined =
      Bytes.wrap("ab,cd".getBytes) ++ Bytes.wrap(",".getBytes) ++ Bytes.wrap("ef,".getBytes).drop(1)
    val comma: Byte = ','
    assertEquals(joined.indexOf(comma), 2)
    assertEquals(joined.indexOf(comma, 2), 2)
    assertEquals(joined.indexOf(comma, 3), 5)
    assertEquals(joined.indexOf(comma, 6), 7)
    assertEquals(joined.indexOf(comma, 8), -1)
    assertEquals(joined.indexOf(comma, -3), 2)
    assertEquals(joined.indexOf('z'.toByte), -1)
    assertEquals(joined.drop(3).indexOf(comma), 2) // of a cut, counted from where it begins
    assertEquals(Bytes.empty.indexOf(comma), -1)
  }

  test("a ByteReader gives what a source reads by the count, however the source cut it") {
    Async.fromSync:
      val pieces = Iterator("ab", "c", "", "defgh", "ij").map(text => Bytes.wrap(text.getBytes))
      val source = new ByteSource:
        def readOrNull()(using Async): Bytes | Null = if pieces.hasNext then pieces.next() else null
      val reader = ByteReader(source, Bytes.wrap("0".getBytes))
      def text(bytes: Bytes | Null): String = if bytes == null then "end" else new String(bytes.toArray)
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
