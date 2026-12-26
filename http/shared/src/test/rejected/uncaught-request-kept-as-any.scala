//> using scala 3.10.1
// A handler keeps what it was given beyond the request, as an `Any`: which is not caught. `Any` is the one type that
// what is tracked may be given to with nothing said of what it is of: kept as `AnyRef`, `Object` or `Incoming` it is
// rejected (`request-kept`). And it is got back with no cast, by a match, as what it was with nothing tracked of it.
// The body of a request kept so is still not read once the request has been answered: the read fails as it is made.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.Chunk
import gears.async.http.*

var kept: Any = null

def handler: HttpHandler =
  HttpHandler: (incoming: Incoming^) =>
    kept = incoming
    HttpResponse(200)

def later()(using Async): Chunk[Byte] | Null = kept match
  case request: Incoming => request.body.readOrNull()
  case _                 => null
