package gears.async.http

import gears.async.io.Backend
import gears.async.io.IpStreams
import gears.async.io.RegularFiles
import gears.async.io.Resolving
import gears.async.io.node.NodeBackend
import gears.async.tls.TlsTestSupport

import scala.scalajs.js

/** A suite whose tests run over the platform's backend: here Node's event loop, where each check runs within
  * `js.async`, so that a run over the backend can suspend it.
  */
abstract class IoSuite extends munit.FunSuite with TlsTestSupport:
  protected val backend: Backend { type Interface <: IpStreams & Resolving & RegularFiles } = NodeBackend

  override def test(options: munit.TestOptions)(body: => Any)(using loc: munit.Location): Unit =
    super.test(options) {
      js.async {
        val result: Any = body // a block of its own: `js.async` takes no by-name argument as it is
        result
      }.toFuture
    }
