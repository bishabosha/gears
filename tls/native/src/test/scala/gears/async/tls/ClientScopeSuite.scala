package gears.async.tls

import gears.async.Async
import gears.async.Future
import gears.async.io.Io
import gears.async.streams.Scope
import gears.async.streams.StreamApp

import java.nio.ByteBuffer
import scala.scalanative.memory.PointerBuffer
import scala.scalanative.meta.LinktimeInfo
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

@extern
private object pages:
  def mmap(address: Ptr[Byte], size: CSize, access: CInt, flags: CInt, file: CInt, offset: CLongLong): Ptr[Byte] =
    extern
  def mprotect(address: Ptr[Byte], size: CSize, access: CInt): CInt = extern

/** A connection secured in a scope that ends after its client's: ending it uses no memory that ended with the client.
  * The backend's buffers here are pages that can't be touched once their scope has ended, so that using one then
  * crashes the program each time, where freed memory may go on looking as it did.
  */
class ClientScopeSuite extends OverBackend with TlsTestSupport:

  private object guarded extends StreamApp.IoSupport:
    object console extends Console:
      def printLine(msg: String)(using Async): Unit = ()
      def input: gears.async.streams.Stream[gears.async.streams.Bytes] = gears.async.streams.Stream.empty
      def charset: java.nio.charset.Charset = java.nio.charset.StandardCharsets.UTF_8
    override def temporaryFile()(using Scope, Async): String = gears.async.io.testkit.TemporaryFiles.make()
    def buffers()(using Scope, Async): Int => ByteBuffer =
      val made = java.util.concurrent.ConcurrentLinkedQueue[(Ptr[Byte], Int)]()
      // Kept mapped, so that nothing else is put there.
      Scope.defer(made.forEach { case (memory, capacity) => val _ = pages.mprotect(memory, capacity.toCSize, 0) })
      capacity =>
        val anonymous = 0x2 | (if LinktimeInfo.isMac then 0x1000 else 0x20) // private, and of no file
        val memory = pages.mmap(null, capacity.toCSize, 0x3, anonymous, -1, 0)
        made.add((memory, capacity))
        PointerBuffer.wrap(memory, capacity)

  test("a connection in a scope that ends after its client's is ended with TLS's notice") {
    Io.run(using backend):
      val (near, far) = pair()
      Scope:
        val server = Tls.server(TlsFixtures.localhost)
        val serving = Future(Scope(server.secure(far).readOrNull()))
        Scope: (outer, _) ?=>
          val connection = Scope:
            val client = Tls.client(TlsFixtures.trusting)(using summon, guarded)
            client.secure(near, "localhost")(using outer)
          val version = scala.util.Try(connection.version)
          assert(version.failed.toOption.exists(_.isInstanceOf[java.io.IOException]), s"asked its version: $version")
        val heard = serving.awaitResult
        assertEquals(heard, scala.util.Success(null))
  }
