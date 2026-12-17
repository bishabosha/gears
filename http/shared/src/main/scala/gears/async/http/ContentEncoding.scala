package gears.async.http

import gears.async.Async
import gears.async.streams.ByteChunk
import gears.async.streams.ByteSource
import gears.async.streams.Chunk
import gears.async.streams.Scope
import gears.async.streams.Stream

import java.io.ByteArrayOutputStream
import scala.util.Try

import language.experimental.captureChecking
import caps.unsafe.unsafeAssumePure

/** Bodies that are compressed on their way (`Content-Encoding`): `gzip`, and `deflate`, with the platform's own zlib.
  *
  * A client asks for them and reads them without being told to (`HttpClient`). A server compresses what it answers
  * where it is given leave to, by wrapping its handler:
  * {{{
  * HttpServer.serve(listener, ContentEncoding.handler(handler))
  * }}}
  * What is written is flushed a piece at a time, so a body that is sent as it is made, as events are, arrives as it is
  * made.
  */
object ContentEncoding:
  val Gzip = "gzip"
  val Deflate = "deflate"

  /** Whether `coding` is one that is read and written here: `x-gzip` is an old name of `gzip`. */
  def known(coding: String): Boolean = named(coding) != null

  private def named(coding: String): String | Null = coding.trim.toLowerCase match
    case "gzip" | "x-gzip" => Gzip
    case "deflate"         => Deflate
    case _                 => null

  private def unknown(coding: String): Nothing =
    throw new IllegalArgumentException(s"Not a way a body is compressed here: `$coding`")

  /** `bytes` compressed as `coding`, a piece to each that has something to say: what was written so far can be read
    * from what was emitted so far.
    */
  def encode(coding: String)(bytes: Stream[Chunk[Byte]]^): Stream[Chunk[Byte]]^{bytes} =
    val name = named(coding)
    if name == null then unknown(coding)
    Stream.withEmitter[Chunk[Byte]] { emit =>
      val coder = Zlib.compressor(gzip = name == Gzip)
      try
        for chunk <- bytes do
          val out = coder(chunk.toArray)
          if out.nonEmpty then emit(ByteChunk.wrap(out))
        val last = coder.end()
        if last.nonEmpty then emit(ByteChunk.wrap(last))
      finally coder.close()
    }

  /** `bytes` compressed as `coding`, in one piece. */
  def encode(coding: String, bytes: Array[Byte])(using Async^): Array[Byte] =
    val name = named(coding)
    if name == null then unknown(coding)
    val coder = Zlib.compressor(gzip = name == Gzip)
    try
      val out = new ByteArrayOutputStream
      out.write(coder(bytes))
      out.write(coder.end())
      out.toByteArray
    finally coder.close()

  /** What a source of compressed bytes is of, read as it is read. It holds memory of the platform's until it has been
    * read to its end, or is closed.
    */
  final class Decoded private[ContentEncoding] (source: ByteSource^) extends ByteSource:
    private val coder = Zlib.decompressor()
    private var ended = false

    def readOrNull()(using Async^): Chunk[Byte] | Null =
      var out: Chunk[Byte] | Null = null
      while out == null && !ended do
        val chunk = source.readOrNull()
        val made =
          if chunk == null then
            ended = true
            coder.end() // which fails, if what there was is cut short
          else coder(chunk.toArray)
        if made.nonEmpty then out = ByteChunk.wrap(made)
      out

    /** Frees what it holds, wherever it was read to. */
    def close(): Unit =
      ended = true
      coder.close()

  /** What `source` is of, which is compressed as `gzip` or `deflate`: it is told which by how the bytes begin. Bytes
    * that are not what they should be, or are cut short, fail the read that finds it, with an `IOException`.
    */
  def decode(source: ByteSource^): Decoded^{source} = new Decoded(source)

  /** The coding to answer with, of those here, that a request's `Accept-Encoding` likes best, `gzip` where it likes
    * them alike: none where it names none of them, or has no such header.
    */
  def accepted(header: Option[String]): Option[String] =
    header.flatMap { value =>
      var gzip = -1.0
      var deflate = -1.0
      var any = -1.0
      for part <- value.split(',') do
        val pieces = part.split(';').map(_.trim)
        val weight = pieces.tail
          .collectFirst { case q if q.toLowerCase.startsWith("q=") => Try(q.substring(2).trim.toDouble).getOrElse(0.0) }
          .getOrElse(1.0)
        pieces.head.toLowerCase match
          case "gzip" | "x-gzip" => gzip = weight
          case "deflate"         => deflate = weight
          case "*"               => any = weight
          case _                 => ()
      // What is not named is as `*` says, where there is one, and is not wanted where there is none.
      val g = if gzip >= 0 then gzip else any
      val d = if deflate >= 0 then deflate else any
      if g <= 0 && d <= 0 then None else if g >= d then Some(Gzip) else Some(Deflate)
    }

  /** What is already as small as it gets, by what it says it is: compressing it again is work for nothing. */
  private def compressed(kind: String): Boolean =
    val k = kind.toLowerCase
    k.startsWith("image/") && !k.startsWith("image/svg") || k.startsWith("video/") || k.startsWith("audio/") ||
    k.contains("zip") || k.contains("compress") || k.startsWith("font/woff") || k.startsWith("application/pdf")

  // Trusted, in these three: a body compressed is made of the body it was, and of nothing else, which taking a body
  // apart loses sight of. What `handler` gives back is of what it was given (`C`).
  private def trusted[C^](body: HttpBody^{C}): HttpBody = unsafeAssumePure(body)

  private def stream(body: HttpBody): Stream[Chunk[Byte]] = body match
    case HttpBody.Empty               => Stream()
    case HttpBody.Bytes(bytes)        => Stream(ByteChunk.wrap(bytes))
    case HttpBody.Source(source, _)   => unsafeAssumePure(source.reads)
    case HttpBody.Streamed(stream, _) => unsafeAssumePure(stream)
    case HttpBody.Listened(body, _)   => stream(unsafeAssumePure(body))
    case HttpBody.Trailed(body, _)    => stream(unsafeAssumePure(body))
    case HttpBody.Upgrade(_)          => Stream()

  private def encoded(coding: String, body: HttpBody)(using Async^): HttpBody = body match
    case HttpBody.Bytes(bytes)          => HttpBody.Bytes(encode(coding, bytes))
    case HttpBody.Listened(body, after) =>
      unsafeAssumePure(HttpBody.Listened(encoded(coding, unsafeAssumePure(body)), after))
    case HttpBody.Trailed(body, trailers) =>
      unsafeAssumePure(HttpBody.Trailed(encoded(coding, unsafeAssumePure(body)), trailers))
    case other => unsafeAssumePure(HttpBody.Streamed(encode(coding)(stream(other))))

  /** `handler`, with bodies compressed on their way in and out.
    *
    * A request whose body is compressed is given to `handler` with the body as it was before, and one compressed in a
    * way that is not known is refused (415). What `handler` answers is compressed in the way the request likes best,
    * unless it is not worth it or not to be done: a body of less than `minimum` bytes, one that says it is compressed
    * already, by its `Content-Encoding` or by its kind, an answer with no body, one that is a part of something (206),
    * whose bytes are counted as they are, or a request that accepts none of the ways here.
    *
    * What is compressed is not the bytes that the answer said it was: a tag that says they are those very bytes
    * (`ETag`) is made one that says only that they are as good (`W/`), and the answer no longer says that parts of it
    * may be asked for (`Accept-Ranges`).
    */
  def handler[C^](handler: HttpHandlerOf[C]^{C}, minimum: Int = 1024): HttpHandlerOf[C]^{C} =
    HttpHandler[C]: (request: Incoming^) =>
      val sent =
        request.header("Content-Encoding").map(_.trim).filter(c => c.nonEmpty && !c.equalsIgnoreCase("identity"))
      sent match
        case Some(coding) if !known(coding) =>
          HttpResponse(415, Nil, HttpBody.text(s"A body compressed as `$coding` is not read here"))
        case _ =>
          // What reads a compressed body is the request's: it is freed when the request has been answered, which is
          // after the response is written, as the body may be read until then.
          val asked: Incoming^{request} =
            if sent.isEmpty then request
            else
              val scope: Scope^{request} = request.scope
              Incoming(
                request.head.copy(headers = request.headers.filterNot(_.name.equalsIgnoreCase("Content-Encoding"))),
                ReceivedBody(Scope.bracket(using scope)(decode(request.body))(_.close()), request.body),
                request.connection
              )(using scope)
          val answer = handler(asked)
          val response: HttpResponse[HttpBody] = answer.copy(body = trusted(answer.body))
          val status = response.status
          val coding = accepted(request.header("Accept-Encoding")).filter { _ =>
            request.method != "HEAD" && status >= 200 && status != 204 && status != 206 && status != 304 &&
            response.header("Content-Range").isEmpty &&
            response.body.length.forall(_ >= minimum) && response.header("Content-Encoding").isEmpty &&
            !response.header("Content-Type").exists(compressed)
          }
          coding.fold(response) { coding =>
            val vary = response.header("Vary").fold("Accept-Encoding")(_ + ", Accept-Encoding")
            val kept = response.headers
              .filterNot(header =>
                header.name.equalsIgnoreCase("Vary") || header.name.equalsIgnoreCase("Accept-Ranges")
              )
              .map: header =>
                if header.name.equalsIgnoreCase("ETag") && !header.value.trim.startsWith("W/") then
                  Header(header.name, "W/" + header.value.trim)
                else header
            response.copy(
              headers = kept ++ Seq(Header("Content-Encoding", coding), Header("Vary", vary)),
              body = encoded(coding, response.body)
            )
          }
