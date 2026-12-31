package gears.async.tls

import gears.async.Async
import gears.async.Semaphore
import gears.async.io.Interface
import gears.async.io.Io
import gears.async.streams.BufferBytes
import gears.async.streams.Buffers
import gears.async.streams.Bytes
import gears.async.streams.Scope
import gears.async.streams.Scope.{Opening, Resource}
import gears.async.streams.acquireWithin
import gears.async.streams.net.Connection

import java.io.IOException
import java.nio.ByteBuffer
import scala.collection.mutable
import scala.scalajs.js
import scala.scalajs.js.annotation.JSImport
import scala.scalajs.js.typedarray.TypedArrayBuffer
import scala.scalajs.js.typedarray.Uint8Array
import scala.scalajs.js.wasm.JSPI.allowOrphanJSAwait

@js.native
@JSImport("node:tls", JSImport.Namespace)
private[tls] object NodeTls extends js.Object:
  def connect(options: js.Object): js.Dynamic = js.native
  def createSecureContext(options: js.Object): js.Object = js.native
  val TLSSocket: js.Dynamic = js.native

@js.native
@JSImport("node:crypto", JSImport.Namespace)
private[tls] object NodeCrypto extends js.Object:
  val constants: js.Dynamic = js.native

@js.native
@JSImport("node:stream", JSImport.Namespace)
private[tls] object NodeStreams extends js.Object:
  val Duplex: js.Dynamic = js.native

@js.native
@JSImport("node:net", JSImport.Namespace)
private[tls] object NodeNet extends js.Object:
  def isIP(text: String): Int = js.native

/** TLS on Node.js: its own (`node:tls`), which is OpenSSL within Node. A TLS socket of Node's is made over a stream of
  * ours in place of a socket of its own, and what crosses that stream is read from and written to the connection
  * underneath.
  */
private[tls] object Platform:

  /** Node keeps its own buffers: a connection has none of the pool's. */
  inline val BuffersEach = 0
  inline val BufferSize = 0

  /** What the pool's buffers are made with: `platform`'s, as its backend takes them best. */
  def allocator(platform: => Int => ByteBuffer): Int => ByteBuffer = platform

  def library: String =
    val versions = js.Dynamic.global.process.versions
    s"Node.js ${versions.node}, with OpenSSL ${versions.openssl}"

  /** An error of Node's, as text: its message, and its code where it has one. */
  def describe(error: js.Dynamic): String =
    val message =
      if js.typeOf(error.message) == "string" then error.message.asInstanceOf[String].trim else error.toString
    if js.typeOf(error.code) == "string" then s"$message (${error.code})" else message

  /** What has OpenSSL, within Node, negotiate a connection once: a peer that asks again is told no. */
  def negotiatedOnce: js.Any = NodeCrypto.constants.SSL_OP_NO_RENEGOTIATION

  /** A context of the platform's own: one of Node's secure contexts. */
  type Own = js.Object

  /** A secure context of Node's that trusts `trusted`, or what Node does, and is `identified`, if anyone. */
  private def secureContext(
      trusted: Option[String],
      identified: Option[TlsContext.Identity],
      older: Boolean
  ): js.Object =
    val options = js.Dynamic.literal()
    options.secureOptions = negotiatedOnce
    if older then options.maxVersion = "TLSv1.2"
    trusted.foreach { pem =>
      // Node takes text with no certificate in it as no authority at all, and says nothing.
      if !pem.contains("-----BEGIN CERTIFICATE-----") then
        throw new TlsException("No certificate to trust was read from the PEM text")
      options.ca = pem
    }
    identified.foreach { (certificateChain, privateKey) =>
      options.cert = certificateChain
      options.key = privateKey
    }
    try NodeTls.createSecureContext(options)
    catch
      case js.JavaScriptException(error) =>
        throw new TlsException(s"The certificates were not accepted: ${describe(error.asInstanceOf[js.Dynamic])}")

  /** The secure context `context` asks for: its own, or one made of its PEM text, or none where it asks for nothing but
    * Node's defaults.
    */
  private def secured(context: TlsContext): js.UndefOr[js.Object] =
    if context.own != null then context.own.nn
    else if context.trusted.isEmpty && context.identified.isEmpty && !context.older then js.undefined
    else secureContext(context.trusted, context.identified, context.older)

  private def options(protocols: Seq[String], secure: js.UndefOr[js.Object]): js.Dynamic =
    val options = js.Dynamic.literal()
    // A secure context says whether it is negotiated once, and Node's own is told so here.
    if secure.isEmpty then options.secureOptions = negotiatedOnce
    secure.foreach(secure => options.secureContext = secure)
    if protocols.nonEmpty then options.ALPNProtocols = js.Array(protocols*)
    options

  def clientContext(context: TlsContext)(using Opening): Context =
    val nodeContext = secured(context)
    new NodeContext:
      def opened(under: Connection, serverName: String | Null, set: Buffers.Set)(using
          Io[Interface],
          Scope,
          Async
      ): SecureConnection =
        NodeSecured.opened(under, client = true, verifying = false, set) { stream =>
          val connecting = options(context.offered, nodeContext)
          connecting.socket = stream
          // The name is what the server's certificate is checked against, and what the server is asked for (SNI),
          // unless it is an address, which is not to be asked for.
          connecting.host = serverName.nn
          if NodeNet.isIP(serverName.nn) == 0 then connecting.servername = serverName.nn
          NodeTls.connect(connecting.asInstanceOf[js.Object])
        }
      def release()(using Ending, Async): Unit = ()

  def serverContext(context: TlsContext)(using Opening): Context =
    // One of the application's own may say who the server is, for all that is known.
    if context.own == null && context.identified.isEmpty then
      throw new TlsException("A server needs a certificate and its key: the context has none")
    val nodeContext = secured(context)
    // Who the server is by the name a client asks for, where it is another by one: a secure context each.
    val byName: Map[String, js.Object] =
      context.named.map((name, identity) => name -> secureContext(context.trusted, Some(identity), context.older))
    new NodeContext:
      def opened(under: Connection, serverName: String | Null, set: Buffers.Set)(using
          Io[Interface],
          Scope,
          Async
      ): SecureConnection =
        NodeSecured.opened(under, client = false, verifying = context.certified, set) { stream =>
          val accepting = options(context.offered, nodeContext)
          accepting.isServer = true
          if byName.nonEmpty then
            // Who the server is to this client, by the name it asks for: nothing, for the context's own.
            accepting.SNICallback = (
                (name: String, chosen: js.Function2[js.Any, js.Any, Unit]) =>
                  chosen(null, byName.get(name.toLowerCase).fold[js.Any](js.undefined)(identity))
            ): js.Function2[String, js.Function2[js.Any, js.Any, Unit], Unit]
          if context.certified then
            // Node then refuses a client that gives no certificate. One that gives a certificate it does not trust it
            // lets through, for whoever made the socket to refuse: see `NodeSecured`.
            accepting.requestCert = true
            accepting.rejectUnauthorized = true
          js.Dynamic.newInstance(NodeTls.TLSSocket)(stream, accepting)
        }
      def release()(using Ending, Async): Unit = ()

/** A connection secured by a TLS socket of Node's, over another connection.
  *
  * Node's socket does its work in turns of the event loop, on a stream it reads what the peer sent from and writes what
  * it has for the peer to. That stream is this class's: what Node writes to it is kept (`outbox`) until a future sends
  * it underneath, and what a future read underneath is pushed into it. Nothing here runs of itself: as with the other
  * platforms, everything that waits is done by whoever reads, writes or ends, who lets Node take its turns (`settle`),
  * sends what Node then has (`flush`), and looks at what Node then says.
  */
private final class NodeSecured(
    under: Connection,
    client: Boolean,
    verifying: Boolean,
    start: js.Dynamic => js.Dynamic
)(using Io[Interface], Opening)
    extends Resource
    with SecureConnection:
  private val receiving = Semaphore(1) // what is read from underneath is pushed in the order it came
  private val writing = Semaphore(1) // a chunk goes out whole, after the one before
  private val sending = Semaphore(1) // what Node has for the peer is sent in the order it was written

  // What Node wrote for the peer, each with what tells Node it has gone.
  private val outbox = mutable.Queue.empty[(Uint8Array, js.Function1[js.Any, Unit])]
  // The first of the outbox, as far as it has been sent: under `sending`.
  private var unsent: ByteBuffer | Null = null
  // What the peer wrote, as Node gave it.
  private val plain = mutable.Queue.empty[Uint8Array]

  private var secured = false // the handshake is done, and the peer accepted
  private var ended = false // the peer ended its output, as TLS ends it
  private var finished = false // our end of output has been written to the stream
  private var failure: TlsException | Null = null
  private var underEnded = false
  private var outputEnded = false
  private var endedWithPeer = false // the output was ended by the peer's end, as TLS before 1.3 has it
  private var underOutputEnded = false
  private var released = false
  private var cutting = false // released, or being released

  private val stream: js.Dynamic = js.Dynamic.newInstance(NodeStreams.Duplex)(
    js.Dynamic.literal(
      "read" -> ((() => ()): js.Function0[Unit]),
      "write" -> ((
          (chunk: Uint8Array, _: js.Any, done: js.Function1[js.Any, Unit]) => outbox.enqueue((chunk, done))
      ): js.Function3[Uint8Array, js.Any, js.Function1[js.Any, Unit], Unit]),
      "final" -> (((done: js.Function1[js.Any, Unit]) => done(null)): js.Function1[js.Function1[js.Any, Unit], Unit])
    )
  )

  private val socket: js.Dynamic =
    try start(stream)
    catch
      case js.JavaScriptException(error) => throw new TlsException(Platform.describe(error.asInstanceOf[js.Dynamic]))

  socket.on(
    "error",
    (
        (error: js.Dynamic) =>
          if failure == null then
            failure = new TlsException(
              if secured then s"TLS failed: ${Platform.describe(error)}"
              else s"The handshake failed: ${Platform.describe(error)}"
            )
    ): js.Function1[js.Dynamic, Unit]
  )
  // A client's is the later of the two: it comes once the server's certificate has been accepted.
  socket.on(
    if client then "secureConnect" else "secure",
    (() =>
      val refused = if verifying then NodeSecured.refusal(socket) else null
      if refused == null then secured = true
      else if failure == null then failure = new TlsException(s"The peer's certificate was not accepted: $refused")
    ): js.Function0[Unit]
  )
  socket.on("data", ((chunk: Uint8Array) => plain.enqueue(chunk)): js.Function1[Uint8Array, Unit])
  socket.on("end", (() => ended = true): js.Function0[Unit])
  socket.on("finish", (() => finished = true): js.Function0[Unit])

  // What was read underneath, as a chunk of Node's own, pushed to its stream.
  private val pushing: ByteBuffer => Unit = arrived => stream.push(BufferBytes.chunkOf(arrived)): Unit

  private def usable(): Unit =
    if released then throw new IOException("The connection has been released")
    if failure != null then throw failure.nn

  /** Lets Node take its turns, until it has taken in all that was pushed to its stream. */
  private def settle(): Unit =
    var more = true
    while more do
      js.await(
        new js.Promise[Unit]((resolve, _) => js.Dynamic.global.setImmediate((() => resolve(())): js.Function0[Unit]))
      )
      more = stream.readableLength.asInstanceOf[Int] > 0

  /** Sends what Node has for the peer: whether there was anything. */
  private def flush()(using Async): Boolean =
    sending.withPermit:
      var any = false
      while outbox.nonEmpty do
        // Sent whole or kept: a write that is cancelled leaves the rest for the next flush to send first, as a record
        // that is dropped leaves every later one unreadable to the peer, and Node waiting to hear of it.
        val (bytes, done) = outbox.head
        if unsent == null then unsent = NodeSecured.buffer(bytes)
        try
          if unsent.nn.hasRemaining() then under.writeBuffer(unsent.nn)
          unsent = null
          outbox.dequeue()
        catch
          case failed: IOException =>
            // Node is told, of this and of all it wrote since, or it would wait on them.
            val error = new js.Error(String.valueOf(failed.getMessage))
            unsent = null
            outbox.dequeueAll(_ => true).foreach(_._2(error))
            throw failed
        done(null)
        any = true
      any

  /** Lets Node work and sends what comes of it, until it has nothing more to send. */
  private def pump()(using Async): Unit =
    while
      settle()
      flush()
    do ()

  private def pumpQuietly()(using Async): Unit =
    try pump()
    catch case _: IOException => ()

  def handshake()(using Async): Unit =
    try
      while !secured do
        pump()
        if failure != null then throw failure.nn
        if !secured then
          if !under.readBuffer(pushing) then
            throw new TlsException("The peer closed the connection during the handshake")
      settled()
      pump()
    catch
      case failed: TlsException =>
        pumpQuietly()
        throw failed

  /** What the peer wrote next, as Node gave it, or `null` at the end. */
  private def next()(using Async): Uint8Array | Null =
    receiving.withPermit:
      try
        var result: Uint8Array | Null = null
        var reading = true
        while reading do
          if released then throw new IOException("The connection has been released")
          if plain.nonEmpty then
            result = plain.dequeue()
            reading = false
          else if failure != null then throw failure.nn
          else if ended then
            // Before TLS 1.3 an end is of both directions, as on the other platforms: see `Secured`.
            if !outputEnded && agreedVersion != "TLSv1.3" then
              endedWithPeer = true
              if failure == null then
                try end()
                catch case _: IOException => ()
              else outputEnded = true
            reading = false
          else if underEnded then
            // Node gives a stream that was cut as one that ended. It did not say the peer ended, having taken all the
            // peer sent, so the peer did not.
            throw new TlsException("The connection was closed without TLS's notice of the end: it may be cut short")
          else
            if !under.readBuffer(pushing) then underEnded = true
            pump()
        result
      catch
        case failed: TlsException =>
          pumpQuietly()
          throw failed

  def readOrNull()(using Async): Bytes | Null =
    val chunk = next()
    if chunk == null then null else Bytes.wrap(BufferBytes.take(chunk))

  /** What the peer wrote, lent as Node gave it: a buffer over Node's own chunk. */
  override private[async] def readBuffer(f: ByteBuffer => Unit)(using Async): Boolean =
    val chunk = next()
    if chunk == null then false
    else
      f(NodeSecured.buffer(chunk))
      true

  /** Gives Node `chunk`, which is Node's from here, to send, and waits for it to have gone underneath. */
  private def send(chunk: Uint8Array)(using Async): Unit =
    writing.withPermit:
      usable()
      if outputEnded then
        throw new IOException(
          if endedWithPeer then "The connection's output ended with the peer's, as an end is of both in TLS 1.2"
          else "The connection's output has been ended"
        )
      var done = false
      var error: js.Any = null
      socket.write(
        chunk,
        ((failed: js.Any) =>
          done = true
          error = failed
        ): js.Function1[js.Any, Unit]
      )
      while !done && failure == null do pump()
      if failure != null then throw failure.nn
      if !js.isUndefined(error) && error != null then
        throw new IOException(Platform.describe(error.asInstanceOf[js.Dynamic]))

  def write(bytes: Bytes)(using Async): Unit =
    if bytes.nonEmpty then send(bytes.lend(BufferBytes.chunkOf(_)))

  override private[async] def writeBuffer(src: ByteBuffer)(using Async): Unit =
    if src.hasRemaining() then send(BufferBytes.chunkOf(src))

  /** Ends Node's output, and waits for the notice of it to have gone underneath. */
  private def end()(using Async): Unit =
    outputEnded = true
    socket.end()
    while !finished && failure == null do pump()

  def abandon(): Unit = under.abandon()

  def reset(): Unit = under.reset()

  def localAddress: gears.async.io.IpSocketAddress | gears.async.io.UnixAddress = under.localAddress

  def peerAddress: gears.async.io.IpSocketAddress | gears.async.io.UnixAddress = under.peerAddress

  def readWithin(limit: scala.concurrent.duration.FiniteDuration | Null): Unit = under.readWithin(limit)
  def readUntil(nanoTime: Long): Unit = under.readUntil(nanoTime)

  def writeWithin(limit: scala.concurrent.duration.FiniteDuration | Null): Unit =
    under.writeWithin(limit)

  override private[async] def writeLimit: scala.concurrent.duration.FiniteDuration | Null = under.writeLimit

  def endOfOutput()(using Async): Unit =
    writing.withPermit:
      if released then throw new IOException("The connection has been released")
      if !outputEnded then if failure == null then end() else outputEnded = true
      // Also where the output was ended with the peer's: the connection underneath has not been told.
      if !underOutputEnded then
        underOutputEnded = true
        under.endOfOutput()

  /** Ends the output, if that was not done, and gives Node's socket back. The peer is waited for as on the other
    * platforms: see `Secured`.
    */
  def release()(using Ending, Async): Unit = cut()

  /** Releases it, once: as its scope ends, or before, if the pool that counts it ends first. */
  def cut()(using Async): Unit =
    if !cutting then
      cutting = true
      try
        // Its notice only: the connection underneath is its opener's to end.
        if secured && !outputEnded && failure == null then
          val had = under.writeLimit
          val limit = if had == null then NodeSecured.Notice else had
          under.writeWithin(limit)
          val mine = sending.acquireWithin(limit)
          if mine == null then under.reset()
          else
            mine.release()
            try end()
            catch
              case _: IOException                           => () // a peer that has gone is not told
              case _: java.util.concurrent.TimeoutException => under.reset()
      finally
        released = true
        socket.destroy()
        stream.destroy()

  // What the handshake settled, kept from then: Node's socket no longer says once it has closed, which it does of
  // itself when both ends have ended.
  private var agreedProtocol: Option[String] = None
  private var agreedVersion = ""
  private var agreedCipher = ""
  private var agreedCertificate: Option[Array[Byte]] = None

  private def settled(): Unit =
    val agreed = socket.alpnProtocol
    agreedProtocol =
      if js.typeOf(agreed) == "string" && agreed.asInstanceOf[String].nonEmpty then Some(agreed.asInstanceOf[String])
      else None
    agreedVersion = String.valueOf(socket.getProtocol())
    agreedCipher = String.valueOf(socket.getCipher().name)
    val certificate = socket.getPeerCertificate()
    agreedCertificate =
      if certificate == null || js.isUndefined(certificate) || js.isUndefined(certificate.raw) then None
      else
        val raw = certificate.raw.asInstanceOf[js.typedarray.Uint8Array]
        val bytes = new Array[Byte](raw.length)
        var i = 0
        while i < bytes.length do
          bytes(i) = raw(i).toByte
          i += 1
        Some(bytes)

  /** For the tests: asks the peer to negotiate the connection again, as nothing of a connection's does, and waits for
    * what comes of it, which is a failure if the peer refuses.
    */
  private[tls] def renegotiate()(using Async): Unit =
    var done = false
    var error: js.Any = null
    val begun = socket.renegotiate(
      js.Dynamic.literal(),
      ((failed: js.Any) =>
        done = true
        error = failed
      ): js.Function1[js.Any, Unit]
    )
    if js.typeOf(begun) == "boolean" && !begun.asInstanceOf[Boolean] then
      throw new TlsException("The connection could not be negotiated again")
    while !done && failure == null do
      pump()
      if !done && failure == null && !under.readBuffer(pushing) then
        throw new TlsException("The peer closed the connection as it was asked to negotiate it again")
    if failure != null then throw failure.nn
    if !js.isUndefined(error) && error != null then
      throw new TlsException(Platform.describe(error.asInstanceOf[js.Dynamic]))

  def protocol: Option[String] = agreedProtocol
  def version: String = agreedVersion
  def cipher: String = agreedCipher
  def peerCertificate: Option[Array[Byte]] = agreedCertificate.map(_.clone())

private object NodeSecured:

  /** How long a peer has to take the notice of the end as the connection is released, and what is written before it. */
  private val Notice = scala.concurrent.duration.FiniteDuration(2, "s")

  def opened(under: Connection, client: Boolean, verifying: Boolean, set: Buffers.Set)(
      start: js.Dynamic => js.Dynamic
  )(using Io[Interface], Scope, Async): SecureConnection =
    Scope.extend:
      val secured = Scope.open(new NodeSecured(under, client, verifying, start))
      // The set is of no buffers, and counts the connections: its pool ending first is a mistake all the same.
      set.stoppedBy(secured.cut())
      secured.handshake()
      secured

  /** Why the certificate the peer of `socket` gave is not trusted, or `null` if it is.
    *
    * A server's socket made as ours are, and not by a server of Node's, is not told by Node: Node checks the
    * certificate, lets the handshake go on whatever came of the check, and leaves refusing to its server, which asks
    * the socket's handle what came of it, as is done here. The handle is not of Node's documented interface, so a Node
    * that has it no more is refused everything, and the suites say so.
    */
  def refusal(socket: js.Dynamic): String | Null =
    val handle = socket.ssl
    if js.typeOf(handle) != "object" || handle == null || js.typeOf(handle.verifyError) != "function" then
      "this Node.js does not say whether it is trusted"
    else
      val error = handle.verifyError()
      if js.isUndefined(error) || error == null then null else Platform.describe(error)

  /** A chunk of Node's as a buffer over the same memory. */
  def buffer(chunk: Uint8Array): ByteBuffer = TypedArrayBuffer.wrap(chunk.buffer, chunk.byteOffset, chunk.length)
