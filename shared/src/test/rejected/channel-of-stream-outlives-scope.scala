//> using scala 3.10.1
// The channel a stream is run into is read after the scope of what the stream reads from.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Scope, Stream}

class Connection:
  def read(): Int = 1
  def close(): Unit = ()

def open()(using s: Scope^, a: Async^): Connection^{s} = Scope.bracket(Connection())(_.close())

def test(using Async.Spawn): Unit =
  val channel = Scope:
    val connection = open()
    Stream(1, 2).map(i => connection.read() + i).runToChannel
  println(channel.read())
