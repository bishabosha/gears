package gears.async.tls

import gears.async.io.Backend
import gears.async.io.nio.NioBackend

/** A suite that runs over the platform's backend. */
trait OverBackend extends munit.FunSuite:
  protected val backend: Backend = NioBackend
