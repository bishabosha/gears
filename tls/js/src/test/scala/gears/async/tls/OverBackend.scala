package gears.async.tls

import gears.async.io.Backend
import gears.async.io.node.NodeBackend

import scala.scalajs.js

/** A suite that runs over the platform's backend, Node's event loop: each check runs within `js.async`, where a run
  * over the backend can suspend it.
  */
trait OverBackend extends munit.FunSuite:
  protected val backend: Backend = NodeBackend

  override def test(options: munit.TestOptions)(body: => Any)(using loc: munit.Location): Unit =
    super.test(options) {
      js.async {
        val result: Any = body // a block of its own: `js.async` takes no by-name argument as it is
        result
      }.toFuture
    }
