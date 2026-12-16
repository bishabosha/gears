package gears.async.io.shareable

import java.util.concurrent.atomic.AtomicBoolean

/** What becomes of the programs that are running (`Io.run`) when the process is told to end, by a signal that asks it
  * to (`SIGINT`, which Ctrl-C sends, and `SIGTERM`) or by anything else that begins its shutdown, as `System.exit`
  * does: each is cancelled, as a future is, so that it unwinds, and what it holds is released as it is when a scope
  * ends; and the process ends when all of them have, as it was going to and with the status it was going to. A run that
  * is ended so does not return to its caller, nor fail: there is nothing to go on to.
  *
  * It is a shutdown hook (`Runtime.addShutdownHook`), on the JVM and on Scala Native alike, registered when the first
  * program runs: no signal is taken from the program, or from whatever else of it listens for one. On Scala Native
  * (0.5.13) hooks are run for the two signals, for `System.exit` and when `main` returns, and not for `SIGHUP`, nor
  * when `main` ends with an exception (scala-native#5458).
  *
  * A program that does not unwind keeps the process `Grace` long and no longer, and is said to have: one that waits on
  * what is not gears', or that itself asked the process to end from within a run (`System.exit`), and so waits for
  * itself.
  */
private[io] object Termination {

  /** How long the runs are given to unwind, in milliseconds. */
  val Grace: Long = 30000

  /** A program that is running: `cancel` has it unwind. */
  final class Run(val cancel: () => Unit)

  private val installed = new AtomicBoolean(false)
  private val active = new java.util.HashSet[Run]() // guarded by its own monitor
  private var terminating = false // guarded by `active`

  /** Told of a program as it begins, by whoever runs it, which tells of its end with `ended`. */
  def begun(cancel: () => Unit): Run = {
    if installed.compareAndSet(false, true) then
      Runtime.getRuntime.addShutdownHook(new Thread(() => terminate(), "gears-termination"))
    val run = new Run(cancel)
    val late = active.synchronized {
      active.add(run)
      terminating
    }
    if late then cancel() // begun as the process ends: it is to unwind as the others are
    run
  }

  /** Told that `run` has unwound, by the program itself as the last thing it does, on whatever thread it ends on: the
    * process need wait for it no longer. Not by its caller, whose thread may be the one that is ending the process, as
    * the main thread is on Scala Native, and so never comes to say.
    */
  def unwound(run: Run): Unit = active.synchronized {
    active.remove(run)
    active.notifyAll()
  }

  /** Told by the caller of `run` that it is done with it, when it gets to: where the process is ending this does not
    * return.
    */
  def ended(run: Run): Unit = {
    val ending = active.synchronized {
      active.remove(run)
      active.notifyAll()
      terminating
    }
    if ending then while true do Thread.sleep(Long.MaxValue)
  }

  /** Cancels every program that is running, and returns when they have all unwound, or when their time is out: what the
    * hook does, on a thread that is none of theirs.
    */
  private def terminate(): Unit = {
    val running = active.synchronized {
      terminating = true
      active.toArray(new Array[Run](0))
    }
    running.foreach(_.cancel())
    val deadline = System.nanoTime() + Grace * 1000000L
    val left = active.synchronized {
      var remaining = deadline - System.nanoTime()
      while !active.isEmpty && remaining > 0 do {
        active.wait(remaining / 1000000L + 1)
        remaining = deadline - System.nanoTime()
      }
      active.size
    }
    if left > 0 then
      System.err.println(
        s"gears: the process ends with $left of its programs still running, ${Grace / 1000} s after they were cancelled"
      )
  }
}
