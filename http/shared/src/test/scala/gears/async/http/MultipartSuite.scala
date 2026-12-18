package gears.async.http

import gears.async.Async
import gears.async.default.given
import gears.async.streams.ByteChunk
import gears.async.streams.Chunk
import gears.async.streams.Stream

import java.nio.charset.StandardCharsets.UTF_8

/** Bodies of several parts, read and made: nothing here is sent anywhere. */
class MultipartSuite extends munit.FunSuite:

  private def status(body: => Any): Int =
    try
      body
      0
    catch case e: HttpException => e.status

  test("the parameters of a header are read by name, with their quotes off") {
    assertEquals(Multipart.boundary("multipart/form-data; boundary=xyz"), Some("xyz"))
    assertEquals(Multipart.boundary("multipart/form-data; charset=utf-8; Boundary=\"x y;z\""), Some("x y;z"))
    assertEquals(Multipart.boundary("multipart/form-data"), None)
    assertEquals(Multipart.boundary("multipart/form-data; boundary="), None)
    assertEquals(
      Multipart.parameters("form-data; name=\"a\"; filename=\"a \\\"b\\\"; c\\\\d.bin\"; x=1"),
      Map("name" -> "a", "filename" -> "a \"b\"; c\\d.bin", "x" -> "1")
    )
  }

  test("a body is read into its parts: headers, bytes of every value, and parts with nothing in them") {
    val every = Array.tabulate[Byte](600)(i => i.toByte) ++ "\r\n--xy\r\n--".getBytes(UTF_8)
    val sent = new java.io.ByteArrayOutputStream
    def line(text: String): Unit = sent.write((text + "\r\n").getBytes(UTF_8))
    line("what comes before the first part is passed over")
    line("--xyz")
    line("Content-Disposition: form-data; name=\"title\"")
    line("")
    line("héllo; there")
    line("--xyz   ")
    line("Content-Disposition: form-data; name=\"data\"; filename=\"a.bin\"")
    line("content-type: application/octet-stream")
    line("")
    sent.write(every)
    line("")
    line("--xyz")
    line("Content-Disposition: form-data; name=\"empty\"")
    line("")
    line("")
    line("--xyz")
    line("")
    line("no headers at all")
    line("--xyz--")
    line("and what comes after the last is passed over too")
    val parts = Multipart.parse(sent.toByteArray, "xyz")
    assertEquals(parts.map(_.name), Seq(Some("title"), Some("data"), Some("empty"), None))
    assertEquals(parts(0).text, "héllo; there")
    assertEquals(parts(1).fileName, Some("a.bin"))
    assertEquals(parts(1).contentType, Some("application/octet-stream"))
    assert(java.util.Arrays.equals(parts(1).body, every), "the bytes of a part")
    assertEquals(parts(2).body.length, 0)
    assertEquals(parts(3).headers, Nil)
    assertEquals(parts(3).text, "no headers at all")
    // With nothing before the first part, and with no parts at all.
    assertEquals(Multipart.parse("--b\r\n\r\nx\r\n--b--".getBytes(UTF_8), "b").map(_.text), Seq("x"))
    assertEquals(Multipart.parse("--b--\r\n".getBytes(UTF_8), "b"), Nil)
  }

  test("what is not a body of several parts is the fault of who sent it") {
    assertEquals(status(Multipart.parse("nothing of the kind".getBytes(UTF_8), "b")), 400)
    assertEquals(status(Multipart.parse("--b\r\nA: 1\r\n\r\ncut off".getBytes(UTF_8), "b")), 400)
    assertEquals(status(Multipart.parse("--b\r\nnot a header\r\n\r\nx\r\n--b--".getBytes(UTF_8), "b")), 400)
    assertEquals(status(Multipart.parse("--b\r\nA: 1\r\n\r\nx\r\n--b--".getBytes(UTF_8), "other")), 400)
    assertEquals(status(Multipart.parse("--b".getBytes(UTF_8), "b")), 400)
  }

  test("a body made of parts is read back as them, whatever they carry, and says what is between them") {
    val bytes = Array.tabulate[Byte](3000)(i => (i * 7).toByte)
    val parts = Seq(
      MultipartPart.text("title", "a \"quoted\" title\r\n--gears-"),
      MultipartPart
        .form("data", bytes, fileName = Some("a \"b\"; c.bin"), contentType = Some("application/octet-stream")),
      MultipartPart.form("empty", Array.emptyByteArray)
    )
    val (header, body) = Multipart.body(parts)
    assertEquals(header.name, "Content-Type")
    assert(header.value.startsWith("multipart/form-data; boundary=gears-"), header.value)
    val made = body match
      case HttpBody.Bytes(made) => made
      case other                => fail(s"not bytes: $other")
    val read = Multipart.parse(made, Multipart.boundary(header.value).get)
    assertEquals(read.map(_.name), Seq(Some("title"), Some("data"), Some("empty")))
    assertEquals(read(0).text, "a \"quoted\" title\r\n--gears-")
    assertEquals(read(1).fileName, Some("a \"b\"; c.bin"))
    assertEquals(read(1).contentType, Some("application/octet-stream"))
    assert(java.util.Arrays.equals(read(1).body, bytes))
    assertEquals(read(2).body.length, 0)
    // What is between them is in none of them, whatever they carry.
    val awkward = Seq(MultipartPart.text("x", "--gears-0"), MultipartPart.text("y", "gears-"))
    val between = Multipart.boundaryFor(awkward)
    assert(!awkward.exists(_.text.contains(between)))
    // And a header that would break out of its part is not written.
    intercept[IllegalArgumentException]:
      Multipart.bytes(Seq(MultipartPart(Seq(Header("X", "a\r\nY: b")), Array.emptyByteArray)), "b")
  }

  // The parts that the pieces of `body` come to, where it arrives `size` bytes at a time.
  private def pieced(body: Array[Byte], boundary: String, size: Int)(using Async): Seq[MultipartPart] =
    val found = Seq.newBuilder[MultipartPart]
    var headers = Seq.empty[Header]
    var carried: Chunk[Byte] = Chunk.empty
    var open = false
    Stream(body.grouped(size).map(ByteChunk.wrap).toSeq*)
      .through(Multipart.pieces(boundary))
      .foreach:
        case Multipart.Piece.Head(read) =>
          assert(!open, "a part begun within another")
          open = true
          headers = read
        case Multipart.Piece.Data(bytes) =>
          assert(open && bytes.nonEmpty)
          carried = carried ++ bytes
        case Multipart.Piece.End =>
          assert(open, "a part ended that never began")
          open = false
          found += MultipartPart(headers, carried.toArray)
          carried = Chunk.empty
    found.result()

  test("a body that arrives cut anywhere is read a piece at a time, into the same parts") {
    Async.fromSync:
      val bytes = Array.tabulate[Byte](5000)(i => (i * 7).toByte)
      val parts = Seq(
        MultipartPart.text("title", "a title\r\n--gears\r\n-- and nearly what is between them"),
        MultipartPart.form("data", bytes, fileName = Some("c.bin"), contentType = Some("application/octet-stream")),
        MultipartPart.form("empty", Array.emptyByteArray),
        MultipartPart.text("last", "\r\n")
      )
      val between = Multipart.boundaryFor(parts)
      val made = "passed over\r\n".getBytes(UTF_8) ++ Multipart.bytes(parts, between) ++ "and this too".getBytes(UTF_8)
      val whole = Multipart.parse(made, between)
      assertEquals(whole.map(_.name), Seq(Some("title"), Some("data"), Some("empty"), Some("last")))
      for size <- Seq(1, 2, 3, 7, 64, 1000, made.length) do
        val read = pieced(made, between, size)
        assertEquals(read.map(_.headers), whole.map(_.headers), s"$size at a time")
        assertEquals(read.map(_.body.toSeq), whole.map(_.body.toSeq), s"$size at a time")
  }

  test("what a part carries is given as it comes, before the part has ended") {
    Async.fromSync:
      val head = "--b\r\nA: 1\r\n\r\n".getBytes(UTF_8)
      val some = new Array[Byte](10000)
      var seen = 0
      // The stream never ends the part: what it carried so far was given all the same, but for what may be a mark.
      val cut = status:
        Stream(ByteChunk.wrap(head), ByteChunk.wrap(some), ByteChunk.wrap(some))
          .through(Multipart.pieces("b"))
          .foreach:
            case Multipart.Piece.Data(bytes) => seen += bytes.size
            case _                           => ()
      assertEquals(cut, 400)
      assert(seen >= 20000 - 8, s"$seen")
  }
