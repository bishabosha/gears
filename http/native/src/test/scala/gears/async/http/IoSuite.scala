package gears.async.http

import gears.async.io.Backend
import gears.async.io.Blocking
import gears.async.io.IpStreams
import gears.async.io.RegularFiles
import gears.async.io.Resolving
import gears.async.io.eventpolling.EventPollingBackend
import gears.async.tls.TlsTestSupport

/** A suite whose tests run over the platform's backend: here the system's event poller. */
abstract class IoSuite extends munit.FunSuite with TlsTestSupport:
  protected val backend: Backend { type Interface <: IpStreams & Resolving & RegularFiles & Blocking } =
    EventPollingBackend
