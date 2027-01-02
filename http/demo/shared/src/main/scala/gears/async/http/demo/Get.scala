package gears.async.http.demo

import gears.async.Async
import gears.async.http.*
import gears.async.io.Io
import gears.async.io.IpStreams
import gears.async.io.Resolving
import gears.async.streams.Scope
import gears.async.streams.StreamApp
import gears.async.streams.Text

import java.nio.charset.StandardCharsets

/** Asks for each URL in turn, and prints what it is answered as it comes, a line at a time.
  * {{{
  * get <url>...
  * }}}
  * Where the answer is a server's events, what is printed is the data of each. One client asks for them all, so those
  * of one server go over one connection, which is kept from one to the next.
  */
object Get:

  // The scheme, the authority, and what is asked for there.
  private val Url = "(https?)://([^/?#]+)([^#]*)(?:#.*)?".r

  def run(urls: Seq[String])(using
      io: Io[IpStreams & Resolving],
      support: StreamApp.IoSupport,
      async: Async
  ): Unit =
    import support.console.printLine
    val requests = urls.map:
      case Url(scheme, authority, target) => HttpRequest("GET", scheme, authority, target, Nil, HttpBody.Empty)
      case other                          => throw new IllegalArgumentException(s"Not a URL that is asked for: $other")
    Scope:
      val client = HttpClient()
      for (request, url) <- requests.zip(urls) do
        Scope:
          val response = client.send(request)
          printLine(s"--- $url: ${response.status}")
          if response.header("Content-Type").exists(_.startsWith("text/event-stream")) then
            for event <- ServerSentEvents.events(response) do printLine(event.data)
          else
            val lines = response.body.reads.through(Text.decoding(StandardCharsets.UTF_8)).through(Text.lines)
            for line <- lines do printLine(line)
