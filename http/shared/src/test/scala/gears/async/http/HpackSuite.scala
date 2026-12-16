package gears.async.http

import java.io.ByteArrayOutputStream

/** HPACK, by the examples of RFC 7541 (Appendix C), and by what it writes read back. */
class HpackSuite extends munit.FunSuite:

  private def bytes(hex: String): Array[Byte] =
    hex.filterNot(_.isWhitespace).grouped(2).map(Integer.parseInt(_, 16).toByte).toArray

  private def fields(headers: Seq[Header]): Seq[(String, String)] = headers.map(h => h.name -> h.value)

  test("requests whose strings are in the code are read, with the table they build (C.4)") {
    val decoder = new Hpack.Decoder()
    val first = Seq(":method" -> "GET", ":scheme" -> "http", ":path" -> "/", ":authority" -> "www.example.com")
    assertEquals(fields(decoder.decode(bytes("8286 8441 8cf1 e3c2 e5f2 3a6b a0ab 90f4 ff"))), first)
    assertEquals(
      fields(decoder.decode(bytes("8286 84be 5886 a8eb 1064 9cbf"))),
      first :+ ("cache-control" -> "no-cache")
    )
    assertEquals(
      fields(decoder.decode(bytes("8287 85bf 4088 25a8 49e9 5ba9 7d7f 8925 a849 e95b b8e8 b4bf"))),
      Seq(
        ":method" -> "GET",
        ":scheme" -> "https",
        ":path" -> "/index.html",
        ":authority" -> "www.example.com",
        "custom-key" -> "custom-value"
      )
    )
  }

  test("a request whose strings are written as they are is read (C.3)") {
    val decoder = new Hpack.Decoder()
    assertEquals(
      fields(decoder.decode(bytes("8286 8441 0f77 7777 2e65 7861 6d70 6c65 2e63 6f6d"))),
      Seq(":method" -> "GET", ":scheme" -> "http", ":path" -> "/", ":authority" -> "www.example.com")
    )
  }

  test("responses are read with a table too small for them all, which loses its oldest (C.6)") {
    val decoder = new Hpack.Decoder(limit = 256)
    val date = "Mon, 21 Oct 2013 20:13:21 GMT"
    assertEquals(
      fields(
        decoder.decode(
          bytes(
            "4882 6402 5885 aec3 771a 4b61 96d0 7abe 9410 54d4 44a8 2005 9504 0b81 66e0 82a6 2d1b ff6e 919d 29ad 1718" +
              "63c7 8f0b 97c8 e9ae 82ae 43d3"
          )
        )
      ),
      Seq(":status" -> "302", "cache-control" -> "private", "date" -> date, "location" -> "https://www.example.com")
    )
    assertEquals(
      fields(decoder.decode(bytes("4883 640e ffc1 c0bf"))),
      Seq(":status" -> "307", "cache-control" -> "private", "date" -> date, "location" -> "https://www.example.com")
    )
    assertEquals(
      fields(
        decoder.decode(
          bytes(
            "88c1 6196 d07a be94 1054 d444 a820 0595 040b 8166 e084 a62d 1bff c05a 839b d9ab 77ad 94e7 821d d7f2 e6c7" +
              "b335 dfdf cd5b 3960 d5af 2708 7f36 72c1 ab27 0fb5 291f 9587 3160 65c0 03ed 4ee5 b106 3d50 07"
          )
        )
      ),
      Seq(
        ":status" -> "200",
        "cache-control" -> "private",
        "date" -> "Mon, 21 Oct 2013 20:13:22 GMT",
        "location" -> "https://www.example.com",
        "content-encoding" -> "gzip",
        "set-cookie" -> "foo=ASDJKHQKBZXOQWEOPIUAXQWEOIU; max-age=3600; version=1"
      )
    )
  }

  test("every byte survives the code, alone and with the others") {
    val all = Array.tabulate[Byte](256)(_.toByte)
    val out = new ByteArrayOutputStream
    Hpack.huffmanEncode(all, out)
    val coded = out.toByteArray
    assertEquals(coded.length, Hpack.huffmanSize(all))
    assertEquals(Hpack.huffmanDecode(coded, 0, coded.length).toSeq, all.toSeq)
    all.foreach { byte =>
      val one = new ByteArrayOutputStream
      Hpack.huffmanEncode(Array(byte), one)
      assertEquals(Hpack.huffmanDecode(one.toByteArray, 0, one.size).toSeq, Seq(byte))
    }
  }

  test("what is written is read back, whatever is in it") {
    val encoder = new Hpack.Encoder
    val decoder = new Hpack.Decoder()
    val headers = Seq(
      Header(":method", "GET"),
      Header(":path", "/a/long/path?with=a&query=" + "x" * 300),
      Header(":authority", ""),
      Header("Content-Type", "text/plain; charset=utf-8"),
      Header("authorization", "Bearer abc.def"),
      Header("x-odd", "éÿ\u0001 odd"),
      Header("x-empty", "")
    )
    val read = decoder.decode(encoder.encode(headers))
    assertEquals(fields(read), headers.map(h => h.name.toLowerCase -> h.value))
  }

  test("a block that is not one is refused") {
    def refused(hex: String, limit: Int = 4096): Unit =
      intercept[HpackException](new Hpack.Decoder(limit).decode(bytes(hex))): Unit
    refused("80") // a reference to nothing
    refused("c0") // a reference beyond the table
    refused("8286 3f e1 1f", limit = 4096) // the table's size changed after a header
    refused("3f e1 3f") // a table larger than was allowed
    refused("00 05 6162") // a string longer than its block
    refused("00 81 ff 00") // a string that is all padding
    refused("7f ff ff ff ff ff 0f") // a number too large
  }

  test("headers of more bytes than are taken are refused") {
    val encoder = new Hpack.Encoder
    val block = encoder.encode(Seq.fill(20)(Header("x-filler", "y" * 100)))
    intercept[HpackException](new Hpack.Decoder(maxList = 1024).decode(block)): Unit
    assertEquals(new Hpack.Decoder(maxList = 4096).decode(block).size, 20)
  }
