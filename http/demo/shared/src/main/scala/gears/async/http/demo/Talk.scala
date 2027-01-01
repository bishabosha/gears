package gears.async.http.demo

import gears.async.Async
import gears.async.http.*
import gears.async.io.Io
import gears.async.io.IpStreams
import gears.async.io.Resolving
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.streams.StreamApp
import gears.async.streams.Text

/** Talks to a web socket, as the server's `/socket` is.
  * {{{
  * talk <url> [message]...
  * }}}
  * It sends each message, or each line of its input where it is given none, and prints what comes back meanwhile. Then
  * it closes the socket, and is over when the other end has closed it too.
  */
object Talk:

  def run(url: String, messages: Seq[String])(using
      io: Io[IpStreams & Resolving],
      support: StreamApp.IoSupport,
      spawn: Async.Spawn
  ): Unit =
    import support.console
    val said =
      if messages.nonEmpty then Stream(messages*)
      else console.input.through(Text.decoding(console.charset)).through(Text.lines)
    Scope:
      val client = HttpClient()
      val socket = WebSocket.connect(client, url, compress = true)
      val saying = said.sink(line => socket.sendText(line)) ++ Stream.evalSink(socket.close())
      val hearing = socket.messages.sink:
        case WebSocketMessage.Text(text)    => console.printLine(text)
        case WebSocketMessage.Binary(bytes) => console.printLine(s"${bytes.length} bytes")
      hearing.concurrently(saying).foreachDrop
