package gears.async.io.nio

import gears.async.io.testkit.StandardInput

import java.nio.charset.Charset
import java.nio.charset.StandardCharsets

/** What the JVM's standard input is taken to be text in, by what the JVM says of it. */
class StandardInputCharsetSuite extends munit.FunSuite:

  /** `body` with these properties as given, a null for one that is not set, and as they were after. */
  private def having[T](properties: (String, String | Null)*)(body: => T): T =
    val before = properties.map((name, _) => name -> System.getProperty(name))
    def set(all: Seq[(String, String | Null)]): Unit =
      all.foreach((name, value) =>
        if value == null then System.clearProperty(name) else System.setProperty(name, value)
      )
    set(properties)
    try body
    finally set(before)

  test("the input is in what the JVM says it is, then what the system's is, and its default only after") {
    val other = if Charset.defaultCharset() == StandardCharsets.ISO_8859_1 then "UTF-16BE" else "ISO-8859-1"
    having("stdin.encoding" -> "UTF-16LE", "native.encoding" -> other):
      assertEquals(StandardInput.charset, StandardCharsets.UTF_16LE)
    // A JVM before 25 says nothing of the input, and its default is UTF-8 whatever the locale.
    having("stdin.encoding" -> null, "native.encoding" -> other):
      assertEquals(StandardInput.charset, Charset.forName(other))
    having("stdin.encoding" -> "no such charset", "native.encoding" -> other):
      assertEquals(StandardInput.charset, Charset.forName(other))
    having("stdin.encoding" -> null, "native.encoding" -> null):
      assertEquals(StandardInput.charset, Charset.defaultCharset())
    having("stdin.encoding" -> null, "native.encoding" -> "no such charset"):
      assertEquals(StandardInput.charset, Charset.defaultCharset())
    // A name there is no charset for, where the one before could be no charset's name.
    having("stdin.encoding" -> "x-none-there-is", "native.encoding" -> other):
      assertEquals(StandardInput.charset, Charset.forName(other))
  }
