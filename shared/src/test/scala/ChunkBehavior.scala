import gears.async.streams.Chunk
import gears.async.streams.Chunk.Bytes

import java.nio.charset.StandardCharsets

class ChunkBehavior extends munit.FunSuite {

  private def bytes(xs: Int*): Chunk[Byte] = Bytes(xs.map(_.toByte).toArray)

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
    assert(doubled.isInstanceOf[Bytes])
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

  test("getInt reads big-endian across pieces, negative values too") {
    val chunk = bytes(0xff, 0x00, 0x00) ++ bytes(0x01, 0x02) ++ bytes(0x80, 0x00, 0x00, 0x00)
    assertEquals(chunk.getInt(1), 0x00000102)
    assertEquals(chunk.getInt(5), Int.MinValue)
    assertEquals(bytes(0xff, 0xff, 0xff, 0xfe).getInt(0), -2)
    intercept[IndexOutOfBoundsException](chunk.getInt(6))
  }

  test("decodeString decodes a piece where it is, and text cut inside a character once joined") {
    val text = "héllo wörld"
    val encoded = text.getBytes(StandardCharsets.UTF_8)
    val whole: Chunk[Byte] = Bytes(encoded.clone())
    assertEquals(whole.decodeString(StandardCharsets.UTF_8), text)
    assertEquals(whole.drop(7).decodeString(StandardCharsets.UTF_8), "wörld")
    val (a, b) = encoded.splitAt(2) // inside the two bytes of 'é'
    assertEquals((Bytes(a) ++ Bytes(b)).decodeString(StandardCharsets.UTF_8), text)
  }
}
