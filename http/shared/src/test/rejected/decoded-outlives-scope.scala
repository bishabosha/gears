//> using scala 3.10.1
// What reads a compressed body is kept past the scope that releases it.
import language.experimental.captureChecking

import gears.async.*
import gears.async.http.ContentEncoding
import gears.async.streams.{ByteSource, Scope}

def test(source: ByteSource^)(using Async^): Unit =
  val body = Scope(ContentEncoding.decode(source))
  println(body.readOrNull())
