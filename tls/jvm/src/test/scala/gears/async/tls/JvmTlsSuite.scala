package gears.async.tls

import gears.async.io.nio.NioBackend

/** Over the JDK's selector. */
class NioTlsSuite extends TlsOverTcpSuite(NioBackend)
