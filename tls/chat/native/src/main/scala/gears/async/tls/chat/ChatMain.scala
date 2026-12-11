package gears.async.tls.chat

import gears.async.UnboundedChannel
import gears.async.io.Io
import gears.async.io.eventpolling.EventPollingBackend
import gears.async.streams.Stream

object ChatMain:

  /** The lines of the standard input, read by a thread of its own, since reading it blocks: until its end. */
  private def input(): Stream[String] =
    val lines = UnboundedChannel[String | Stream.End.type]()
    val reader = new Thread(() =>
      val in = new java.io.BufferedReader(new java.io.InputStreamReader(System.in))
      var line = in.readLine()
      while line != null do
        lines.sendImmediately(line)
        line = in.readLine()
      lines.sendImmediately(Stream.End)
    )
    reader.setDaemon(true)
    reader.start()
    Stream.fromChannel(lines)

  def main(args: Array[String]): Unit =
    Io.run(using EventPollingBackend)(Chat.run(args.toSeq, () => input()))
    System.exit(0) // whatever threads the backend still has
