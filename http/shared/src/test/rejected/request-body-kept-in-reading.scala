//> using scala 3.10.1
// What a handler reads its body with puts the body aside.
import language.experimental.captureChecking

import gears.async.*
import gears.async.io.{Interface, Io, IpStreams, Resolving}
import gears.async.streams.{ByteSource, Chunk, Pool, Scope, Shutdown, Stream, StreamApp}
import gears.async.streams.net.{Connection, StreamServer}
import gears.async.http.*

def handler: HttpHandler =
  var kept: Option[ByteSource^] = None
  HttpHandler: (incoming: Incoming^) =>
    val request = incoming.read { body => kept = Some(body); Http1.all(body).length }
    HttpResponse(200)
