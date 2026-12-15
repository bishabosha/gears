package gears.async.tls.interop

import gears.async.io.Io
import gears.async.io.node.NodeBackend

import scala.scalajs.js

object InteropMain:
  def main(args: Array[String]): Unit =
    val process = js.Dynamic.global.process
    val arguments = process.argv.asInstanceOf[js.Array[String]].toSeq.drop(2)
    val running = js.async {
      try Io.run(using NodeBackend)(Interop.run(arguments))
      catch
        case failure: Throwable =>
          failure.printStackTrace() // here, where it is still an exception of ours and says what it is
          throw failure
    }
    val done: js.Function1[Any, Unit] = _ => process.exit(0): Unit
    val failed: js.Function1[Any, Unit] = _ => process.exit(1): Unit
    running.`then`[Unit](done, failed): Unit
