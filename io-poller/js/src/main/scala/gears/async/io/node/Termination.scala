package gears.async.io.node

import scala.collection.mutable
import scala.scalajs.js
import scala.scalajs.js.wasm.JSPI.allowOrphanJSAwait

/** What becomes of the programs that are running (`Io.run`) when the process is told to end, by a signal that asks it
  * to (`SIGINT`, which Ctrl-C sends, and `SIGTERM`) or by the program itself or anything it uses (`process.exit`): each
  * is cancelled, as a future is, so that it unwinds, and what it holds is released as it is when a scope ends; and the
  * process ends when all of them have, with a status of 128 and the signal's number, or with the status that was asked
  * for. A run that is ended so does not return to its caller, nor fail: there is nothing to go on to.
  *
  * Scala.js has no shutdown hooks, which do this on the other platforms. So the two signals are listened for, and
  * `process.exit` is put aside for one that does this first, while a program runs: when none does, the signals end the
  * process as they do, and `process.exit` is Node's own again. Whoever calls `process.exit` while a program runs is
  * returned to, as Node's would not, and the process ends shortly after.
  *
  * A program that does not unwind keeps the process `Grace` long and no longer, and is said to have.
  */
private[node] object Termination {

  /** How long the runs are given to unwind, in milliseconds. */
  val Grace: Int = 30000

  /** A program that is running: `cancel` has it unwind. */
  final class Run(val cancel: () => Unit)

  private val process = js.Dynamic.global.process
  private val active = mutable.LinkedHashSet[Run]()
  private var status = -1 // what the process is ending with, once it is ending
  private var exit: js.Dynamic = null // Node's own `process.exit`, while ours is in its place

  private val interrupted: js.Function0[Unit] = () => terminate(128 + 2)
  private val terminated: js.Function0[Unit] = () => terminate(128 + 15)

  // In place of `process.exit` while a program runs: with no status it is the one the process was going to end with.
  private val exiting: js.Function1[js.UndefOr[Int], Unit] = asked =>
    terminate(asked.getOrElse {
      val set = process.exitCode
      if js.typeOf(set) == "number" then set.asInstanceOf[Int] else 0
    })

  private def exitWith(code: Int): Unit = exit.call(process, code): Unit

  /** Told of a program as it begins, by whoever runs it, which tells of its end with `ended`. */
  def begun(cancel: () => Unit): Run = {
    val run = new Run(cancel)
    if active.isEmpty && status < 0 then {
      process.on("SIGINT", interrupted)
      process.on("SIGTERM", terminated)
      exit = process.exit
      process.exit = exiting
    }
    active += run
    if status >= 0 then cancel() // begun as the process ends: it is to unwind as the others are
    run
  }

  /** Told that `run` has unwound, and released all that it held. Where the process is ending this does not return. */
  def ended(run: Run): Unit = {
    active -= run
    if status >= 0 then {
      if active.isEmpty then exitWith(status)
      js.await(new js.Promise[Unit]((_, _) => ())): Unit // until the last of them has unwound, which ends the process
    } else if active.isEmpty then {
      process.off("SIGINT", interrupted)
      process.off("SIGTERM", terminated)
      process.exit = exit
      exit = null
    }
  }

  private def terminate(code: Int): Unit =
    if status < 0 then {
      status = code
      val late: js.Function0[Unit] = () => {
        js.Dynamic.global.console.error(
          s"gears: the process ends with ${active.size} of its programs still running, ${Grace / 1000} s after they were cancelled"
        )
        exitWith(code)
      }
      js.Dynamic.global.setTimeout(late, Grace).unref()
      active.toList.foreach(_.cancel())
    }
}
