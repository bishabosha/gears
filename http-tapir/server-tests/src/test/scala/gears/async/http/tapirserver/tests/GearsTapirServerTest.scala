package gears.async.http.tapirserver.tests

import gears.async.Async
import gears.async.AsyncOperations
import gears.async.Future
import gears.async.http.HttpServer
import gears.async.http.direct.Direct
import gears.async.http.direct.DirectMonad
import gears.async.http.direct.GearsStreams
import gears.async.http.tapirserver.GearsServer
import gears.async.io.Io
import gears.async.io.nio.NioBackend
import gears.async.streams.ByteChunk
import gears.async.streams.Scope
import gears.async.streams.Stream
import gears.async.tls.TlsTestSupport

import java.nio.charset.StandardCharsets
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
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
import sttp.tapir.*
import sttp.tapir.server.ServerEndpoint
import sttp.tapir.server.interceptor.CustomiseInterceptors
import sttp.tapir.server.tests.*
import sttp.tapir.tests.Port
import sttp.tapir.tests.Test

/** A server of tapir's suite: one `GearsServer`, in a program of its own (`Io.run`) on a thread of its own, since the
  * suite is not gears' and waits as cats-effect does.
  */
final class Running(server: GearsServer) extends TlsTestSupport:
  private val bound = new CompletableFuture[Int]
  private val stopped = new CompletableFuture[Unit]
  private val stopAsked = Future.Promise[Unit]()
  private val done = Future.Promise[Unit]()
  private def serve(): Unit =
    try
      Io.run(using NioBackend):
        Scope:
          Running.operations = summon[AsyncOperations]
          Running.io = summon[Io[gears.async.io.Blocking]]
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

  /** That server's backend, for what an endpoint of the suite's says blocks. */
  @volatile var io: Io[gears.async.io.Blocking] | Null = null

class GearsTestServerInterpreter extends TestServerInterpreter[Direct, GearsStreams & WebSockets, Unit, GearsServer]:
  def route(es: List[ServerEndpoint[GearsStreams & WebSockets, Direct]], interceptors: Interceptors): GearsServer =
    GearsServer()
      .port(0)
      .addEndpoints(es)
      .interceptors(interceptors(new CustomiseInterceptors[Direct, Unit](_ => ())).interceptors)

  override def serverWithStop(
      route: GearsServer,
      gracefulShutdownTimeout: Option[FiniteDuration]
  ): Resource[IO, (Port, IO[Unit])] =
    // A request whose client has gone is given up, and requests sent one after another are answered at once, as the
    // suite asks: which this server does where it is told to.
    val watching = HttpServer.Settings(stopWhenGone = true, pipelining = 16)
    val server = route.settings(gracefulShutdownTimeout.fold(watching)(grace => watching.copy(grace = grace)))
    Resource
      .make(IO.blocking { val running = new Running(server); running.port; running })(running =>
        IO.blocking(running.close())
      )
      .map(running => (running.port, IO.blocking(running.stop())))

  def server(route: GearsServer, gracefulShutdownTimeout: Option[FiniteDuration]): Resource[IO, Port] =
    serverWithStop(route, gracefulShutdownTimeout).map(_(0))

/** Tapir's suite for its servers, against `GearsServer`. Some of it alone, by a part of the tests' names:
  * `httpTapirServerTests/testOnly *GearsTapirServerTest -- -z "web socket"`.
  */
class GearsTapirServerTest extends AsyncFunSuite with BeforeAndAfterAll:
  // What the suite's own logic says blocks is run as the backend of the server under test runs what blocks: the
  // suite is given its effect before any server is there, and so it is looked for as it is asked.
  given MonadError[Direct] = new DirectMonad:
    override def blocking[T](t: => T): Direct[T] = DirectMonad.onBackend(using Running.io.nn).blocking(t)

  val (backend, stopBackend) = backendResource.allocated.unsafeRunSync()

  locally:
    val interpreter = new GearsTestServerInterpreter
    val createServerTest = new DefaultCreateServerTest(backend, interpreter)

    val webSocketTests =
      new ServerWebSocketTests(createServerTest, GearsStreams, autoPing = true, handlePong = true):
        override def functionToPipe[A, B](f: A => B): streams.Pipe[A, B] = _.map(x => f(x))
        override def emptyPipe[A, B]: streams.Pipe[A, B] = _ => Stream()

    val drain: GearsStreams.BinaryStream => Direct[Unit] = stream => stream.foreachDrop

    // Tapir's `ServerCancellationTests` asks for cats-effect's `Async` of what the server's logic is in, and so is
    // not run as it is: this is the first of its two, as tapir's own server that blocks has it. The second is of a
    // client that goes having sent a part of a body that the logic does not read, which this server does not find
    // out: it looks for a client's going once the body has been read (`HttpServer.Settings.stopWhenGone`).
    def cancellation(create: CreateServerTest[Direct, Any, Unit, GearsServer]): Test =
      val started = new CountDownLatch(1)
      val interrupted = new CountDownLatch(1)
      create.testServerLogic(
        endpoint.get
          .out(stringBody)
          .serverLogicSuccess[Direct]: _ =>
            summon[MonadError[Direct]].blocking:
              started.countDown()
              try
                Thread.sleep(15000)
                "done"
              catch
                case e: InterruptedException =>
                  interrupted.countDown()
                  throw e
        ,
        "client disconnecting interrupts the server logic"
      ): (_, baseUri) =>
        for
          startedBeforeDisconnect <- rawSocket(baseUri.port.get).use: socket =>
            sendRaw(socket, rawGet()) >> IO.blocking(started.await(10, TimeUnit.SECONDS))
          wasInterrupted <- IO.blocking(interrupted.await(10, TimeUnit.SECONDS))
        yield assert(
          startedBeforeDisconnect && wasInterrupted,
          s"started $startedBeforeDisconnect, stopped $wasInterrupted"
        )

    // What the suite does not ask of a client that goes: a body that the logic reads as it comes fails the read
    // that finds it cut short, and a body that is written as it is made is made no more once it cannot be written.
    // Neither is of what the server is told to look for: reading and writing find a client gone themselves.
    def cutShort(create: CreateServerTest[Direct, GearsStreams, Unit, GearsServer]): List[Test] =
      val reading = new CountDownLatch(1)
      val failed = new CountDownLatch(1)
      val made = new AtomicInteger(0)
      List(
        create.testServerLogic(
          endpoint.post
            .in(streamBinaryBody(GearsStreams)(CodecFormat.OctetStream()))
            .out(stringBody)
            .serverLogicSuccess[Direct]: stream =>
              reading.countDown()
              try
                stream.foreachDrop
                "read"
              catch
                case e: java.io.IOException =>
                  failed.countDown()
                  throw e
          ,
          "client disconnecting while its body is read fails the read"
        ): (_, baseUri) =>
          val begun = "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 100\r\n\r\nhello"
          for
            wasReading <- rawSocket(baseUri.port.get).use: socket =>
              sendRaw(socket, begun.getBytes(StandardCharsets.US_ASCII)) >>
                IO.blocking(reading.await(10, TimeUnit.SECONDS))
            wasFailed <- IO.blocking(failed.await(10, TimeUnit.SECONDS))
          yield assert(wasReading && wasFailed, s"reading $wasReading, failed $wasFailed")
        ,
        create.testServerLogic(
          endpoint.get
            .out(streamBinaryBody(GearsStreams)(CodecFormat.OctetStream()))
            .serverLogicSuccess[Direct]: _ =>
              Stream
                .ticks(20.millis)(using Running.operations.nn)
                .map: _ =>
                  made.incrementAndGet()
                  ByteChunk.wrap(new Array[Byte](4096))
          ,
          "client disconnecting while its answer is written stops the answer being made"
        ): (_, baseUri) =>
          for
            _ <- rawSocket(baseUri.port.get).use: socket =>
              sendRaw(socket, rawGet()) >> IO.blocking {
                // Until some of the body has come, past the answer's head.
                val in = socket.getInputStream
                val buffer = new Array[Byte](4096)
                var came = 0
                var last = 0
                while came < 3 * 4096 && last >= 0 do
                  last = in.read(buffer)
                  if last > 0 then came += last
              }
            // Made no more, some time after: what was made before the server found out is not counted.
            _ <- IO.sleep(1.second)
            before <- IO(made.get())
            _ <- IO.sleep(1.second)
            after <- IO(made.get())
          yield assert(before > 0 && after == before, s"made $before, and then $after")
      )

    val tests =
      new AllServerTests(createServerTest, interpreter, backend).tests() ++
        new ServerGracefulShutdownTests(createServerTest).tests() ++
        new ServerStreamingTests(createServerTest).tests(GearsStreams)(drain) ++
        webSocketTests.tests() ++
        webSocketTests.gracefulShutdownTests(_ =>
          Stream.ticks(100.millis)(using Running.operations.nn).map(_ => "tick")
        ) ++
        webSocketTests.unsupportedVersionTests() ++
        new ServerIncompleteRequestBodyTests(createServerTest).tests() :+
        cancellation(createServerTest) :++
        cutShort(createServerTest)

    tests.foreach: t =>
      given Position = t.pos
      this.test(t.name)(t.f())

  override protected def afterAll(): Unit =
    stopBackend.unsafeRunSync()
    super.afterAll()
