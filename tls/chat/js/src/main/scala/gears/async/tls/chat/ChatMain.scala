package gears.async.tls.chat

import gears.async.UnboundedChannel
import gears.async.io.Io
import gears.async.io.node.NodeBackend
import gears.async.streams.Stream

import scala.scalajs.js

object ChatMain:
  private val process = js.Dynamic.global.process

  /** The lines of the standard input, as Node hands its text over: until its end. */
  private def input(): Stream[String] =
    val lines = UnboundedChannel[String | Stream.End.type]()
    var pending = ""
    val onData: js.Function1[String, Unit] = text =>
      pending += text
      var end = pending.indexOf('\n')
      while end >= 0 do
        lines.sendImmediately(pending.substring(0, end).stripSuffix("\r"))
        pending = pending.substring(end + 1)
        end = pending.indexOf('\n')
    val onEnd: js.Function0[Unit] = () =>
      if pending.nonEmpty then lines.sendImmediately(pending)
      lines.sendImmediately(Stream.End)
    process.stdin.setEncoding("utf8")
    process.stdin.on("data", onData)
    process.stdin.on("end", onEnd)
    Stream.fromChannel(lines)

  def main(args: Array[String]): Unit =
    val arguments = process.argv.asInstanceOf[js.Array[String]].toSeq.drop(2)
    val running = js.async {
      try Io.run(using NodeBackend)(Chat.run(arguments, () => input()))
      catch
        case failure: Throwable =>
          failure.printStackTrace() // here, where it is still an exception of ours and says what it is
          throw failure
    }
    val done: js.Function1[Any, Unit] = _ => process.exit(0): Unit
    val failed: js.Function1[Any, Unit] = _ => process.exit(1): Unit
    running.`then`[Unit](done, failed): Unit
