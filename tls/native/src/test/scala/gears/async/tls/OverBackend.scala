package gears.async.tls

import gears.async.io.Backend
import gears.async.io.eventpolling.EventPollingBackend

/** A suite that runs over the platform's backend. */
trait OverBackend extends munit.FunSuite:
  protected val backend: Backend = EventPollingBackend
