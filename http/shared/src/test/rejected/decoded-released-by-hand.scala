//> using scala 3.10.1
// What reads a compressed body is released before its scope ends.
import language.experimental.captureChecking

import gears.async.*
import gears.async.http.ContentEncoding
import gears.async.streams.{ByteSource, Scope}

def test(source: ByteSource^)(using s: Scope^, a: Async^): Unit =
  val body = ContentEncoding.decode(source)
  body.release()
