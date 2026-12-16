package gears.async.http.tapirserver.tests

import gears.async.Async
import gears.async.AsyncOperations
import gears.async.Future
import gears.async.http.HttpServer
import gears.async.http.direct.Direct
import gears.async.http.direct.DirectMonad
import gears.async.http.direct.GearsStreams
import gears.async.http.tapirserver.TapirServer
import gears.async.io.Io
import gears.async.io.nio.NioBackend
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.tls.TlsTestSupport

import java.util.concurrent.CompletableFuture
import scala.concurrent.duration.*
import scala.util.Success

import cats.effect.IO
import cats.effect.kernel.Resource
import cats.effect.unsafe.implicits.global
import org.scalactic.source.Position
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AsyncFunSuite
import sttp.capabilities.WebSockets
import sttp.monad.MonadError
import sttp.tapir.server.ServerEndpoint
import sttp.tapir.server.interceptor.CustomiseInterceptors
import sttp.tapir.server.tests.*
import sttp.tapir.tests.Port

/** A server of tapir's suite: one `TapirServer`, in a program of its own (`Io.run`) on a thread of its own, since the
  * suite is not gears' and waits as cats-effect does.
  */
final class Running(server: TapirServer) extends TlsTestSupport:
  private val bound = new CompletableFuture[Int]
  private val stopped = new CompletableFuture[Unit]
  private val stopAsked = Future.Promise[Unit]()
  private val done = Future.Promise[Unit]()
  private def serve(): Unit =
    try
      Io.run(using NioBackend):
        Scope:
          Running.operations = summon[AsyncOperations]
          val binding = server.start()
          bound.complete(binding.port)
          val stopping = Future:
            stopAsked.asFuture.await
            try binding.stop()
            finally stopped.complete(())
          done.asFuture.await
          stopping.cancel()
    catch
      case e: Throwable =>
        bound.completeExceptionally(e)
        stopped.completeExceptionally(e): Unit

  private val thread = new Thread(() => serve(), "gears-tapir-server")
  thread.setDaemon(true)
  thread.start()

  def port: Int = bound.get()

  /** Stops it in good order, and returns when it has stopped. */
  def stop(): Unit =
    stopAsked.complete(Success(()))
    stopped.get()

  /** Ends its program, which stops it at once. */
  def close(): Unit =
    done.complete(Success(()))
    thread.join()

object Running:
  /** The timers of the server that was started last, which is the one a test is asking: for what an endpoint of the
    * suite's waits with, the suite itself having none of gears'.
    */
  @volatile var operations: AsyncOperations | Null = null

class GearsTestServerInterpreter extends TestServerInterpreter[Direct, GearsStreams & WebSockets, Unit, TapirServer]:
  def route(es: List[ServerEndpoint[GearsStreams & WebSockets, Direct]], interceptors: Interceptors): TapirServer =
    TapirServer()
      .port(0)
      .addEndpoints(es)
      .interceptors(interceptors(new CustomiseInterceptors[Direct, Unit](_ => ())).interceptors)

  override def serverWithStop(
      route: TapirServer,
      gracefulShutdownTimeout: Option[FiniteDuration]
  ): Resource[IO, (Port, IO[Unit])] =
    val server = gracefulShutdownTimeout.fold(route)(grace => route.settings(HttpServer.Settings(grace = grace)))
    Resource
      .make(IO.blocking { val running = new Running(server); running.port; running })(running =>
        IO.blocking(running.close())
      )
      .map(running => (running.port, IO.blocking(running.stop())))

  def server(route: TapirServer, gracefulShutdownTimeout: Option[FiniteDuration]): Resource[IO, Port] =
    serverWithStop(route, gracefulShutdownTimeout).map(_(0))

/** Tapir's suite for its servers, against `TapirServer`. Some of it alone, by a part of the tests' names:
  * `httpTapirServerTests/testOnly *GearsTapirServerTest -- -z "web socket"`.
  */
object GearsTapirServerTest:

  /** The tests that ask what this server does not do, by a part of their names: each is of how tapir's servers over
    * Netty stop, which are the only ones of tapir's that these are run against.
    *
    * Two ask that requests sent one after another over a connection, before the first is answered, are all being
    * answered at once: here they are answered in turn, and the next is not begun by a server that is stopping.
    *
    * One asks that a request is given up when its client is gone. Here a request that is being answered is not read
    * past, so a client that went is found when it is written to; and what blocks a thread is not cancelled by it.
    */
  val notServed: List[String] = List(
    "Server completes in-flight pipelined requests, but doesn't handle new ones, during shutdown",
    "Server completes a failed pipelined request, and the next one, during shutdown",
    "Server stops once the client of an in-flight request disconnects during shutdown"
  )

class GearsTapirServerTest extends AsyncFunSuite with BeforeAndAfterAll:
  given MonadError[Direct] = DirectMonad

  val (backend, stopBackend) = backendResource.allocated.unsafeRunSync()

  locally:
    val interpreter = new GearsTestServerInterpreter
    val createServerTest = new DefaultCreateServerTest(backend, interpreter)

    val webSocketTests =
      new ServerWebSocketTests(createServerTest, GearsStreams, autoPing = true, handlePong = true):
        override def functionToPipe[A, B](f: A => B): streams.Pipe[A, B] = _.map(f)
        override def emptyPipe[A, B]: streams.Pipe[A, B] = _ => Stream()

    val drain: GearsStreams.BinaryStream => Direct[Unit] = stream => stream.foreachDrop

    val tests =
      new AllServerTests(createServerTest, interpreter, backend).tests() ++
        new ServerGracefulShutdownTests(createServerTest).tests() ++
        new ServerStreamingTests(createServerTest).tests(GearsStreams)(drain) ++
        webSocketTests.tests() ++
        webSocketTests.gracefulShutdownTests(_ =>
          Stream.ticks(100.millis)(using Running.operations.nn).map(_ => "tick")
        ) ++
        webSocketTests.unsupportedVersionTests() ++
        new ServerIncompleteRequestBodyTests(createServerTest).tests()

    tests.foreach: t =>
      given Position = t.pos
      if GearsTapirServerTest.notServed.exists(t.name.contains) then this.ignore(t.name)(t.f())
      else this.test(t.name)(t.f())

  override protected def afterAll(): Unit =
    stopBackend.unsafeRunSync()
    super.afterAll()
