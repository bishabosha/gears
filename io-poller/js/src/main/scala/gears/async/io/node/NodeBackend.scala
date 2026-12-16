package gears.async.io
package node

import gears.async.Async
import gears.async.CompletionGroup
import gears.async.Future
import gears.async.js.UnsafeJsAsyncFromSync

import scala.scalajs.js

/** Node.js I/O backend for Scala.js programs compiled to WebAssembly and run on Node.js with JSPI suspension.
  *
  * Programs run single-threaded on Node's event loop (`NodeLoop`), with each `Io.run` session owning its own handles
  * (`NodeRun`). Operations are attempted immediately on the calling future; if data or space is not ready, the future
  * suspends while waiting on its handle, the timer heap, or a Node callback. Nothing blocks the event loop, so all
  * other futures, timers, and sockets continue progressing concurrently.
  *
  * Because `Io.run` suspends its caller via JSPI, it must be invoked inside Scala.js `js.async`. Use `start` when
  * launching from JavaScript entry points (such as `main` or callbacks) where suspension is not available.
  */
object NodeBackend extends Backend {
  type Interface = NodeOps.type

  def pool(bufferSize: Int, buffers: Int): BufferPool = new NodePool(bufferSize, buffers)

  /** Runs `program` on Node's event loop, suspending the caller until it returns (requires a `js.async` context). A
    * process that is told to end cancels the program, and ends when it has unwound: this does not return then.
    */
  private[io] def run[T](program: Io[Interface] ?=> Async.Spawn ?=> T): T = {
    val run = new NodeRun
    // By the time this returns the program's futures have been cancelled and have ended, so nothing of its own is
    // under way on what it left open.
    // The program is a future of a group of its own, which is cancelled if the process is told to end while it runs
    // (`Termination`): it then unwinds as it does when it fails.
    val group = CompletionGroup()
    val running = Termination.begun(() => group.cancel())
    try
      Async.fromSync(using UnsafeJsAsyncFromSync) {
        Async.withNewCompletionGroup(group)(Future(program(using run)).awaitResult).get
      }
    finally {
      run.end()
      Termination.ended(running) // which does not return where the process is ending
    }
  }

  /** Launches `program` inside `js.async` from a non-suspending context and returns a `js.Promise` resolving with its
    * result or rejecting with its failure.
    */
  def start[T](program: Io[Interface] ?=> Async.Spawn ?=> T): js.Promise[T] = js.async(run(program))
}
