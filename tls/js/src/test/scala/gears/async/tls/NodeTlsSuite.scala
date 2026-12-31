package gears.async.tls

import gears.async.io.node.NodeBackend

import scala.scalajs.js

/** Over Node's event loop: each check runs within `js.async`, where a run over the backend can suspend it. */
class NodeTlsSuite extends TlsOverTcpSuite(NodeBackend):
  override def test(options: munit.TestOptions)(body: => Any)(using loc: munit.Location): Unit =
    super.test(options) {
      js.async {
        val result: Any = body // a block of its own: `js.async` takes no by-name argument as it is
        result
      }.toFuture
    }
