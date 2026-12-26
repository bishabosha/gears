package gears.async.tls

import gears.async.Async
import gears.async.streams.Buffers
import gears.async.streams.Opening

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import scala.scalanative.memory.PointerBufferOps.*
import scala.scalanative.unsafe.*

/** The functions of `gears_tls.c`, which is all of OpenSSL that is bound: see there for what each does. A `Ptr[Byte]`
  * is one of its contexts or connections.
  */
@link("ssl")
@link("crypto")
@extern
private object glue:
  def gears_tls_built_with(): CUnsignedLong = extern
  def gears_tls_running_with(): CUnsignedLong = extern
  def gears_tls_library(): CString = extern
  def gears_tls_error(buf: Ptr[Byte], capacity: CInt): CInt = extern

  def gears_tls_context_new(server: CInt): Ptr[Byte] = extern
  def gears_tls_context_free(context: Ptr[Byte]): Unit = extern
  def gears_tls_context_trust_default(context: Ptr[Byte]): CInt = extern
  def gears_tls_context_trust_pem(context: Ptr[Byte], pem: Ptr[Byte], size: CInt): CInt = extern
  def gears_tls_context_identity(
      context: Ptr[Byte],
      chain: Ptr[Byte],
      chainSize: CInt,
      key: Ptr[Byte],
      keySize: CInt
  ): CInt = extern
  def gears_tls_context_identity_for(
      context: Ptr[Byte],
      name: CString,
      chain: Ptr[Byte],
      chainSize: CInt,
      key: Ptr[Byte],
      keySize: CInt
  ): CInt = extern
  def gears_tls_context_protocols(context: Ptr[Byte], protocols: Ptr[Byte], size: CInt): CInt = extern
  def gears_tls_context_require_peer(context: Ptr[Byte]): CInt = extern
  def gears_tls_context_older_only(context: Ptr[Byte]): CInt = extern

  def gears_tls_new(context: Ptr[Byte], name: CString): Ptr[Byte] = extern
  def gears_tls_free(tls: Ptr[Byte]): Unit = extern
  def gears_tls_feed(tls: Ptr[Byte], bytes: Ptr[Byte], size: CInt): CInt = extern
  def gears_tls_pending(tls: Ptr[Byte]): CInt = extern
  def gears_tls_take(tls: Ptr[Byte], bytes: Ptr[Byte], capacity: CInt): CInt = extern
  def gears_tls_handshake(tls: Ptr[Byte]): CInt = extern
  def gears_tls_verification(tls: Ptr[Byte], buf: Ptr[Byte], capacity: CInt): CInt = extern
  def gears_tls_read(tls: Ptr[Byte], bytes: Ptr[Byte], capacity: CInt): CInt = extern
  def gears_tls_write(tls: Ptr[Byte], bytes: Ptr[Byte], size: CInt): CInt = extern
  def gears_tls_end(tls: Ptr[Byte]): CInt = extern
  def gears_tls_protocol(tls: Ptr[Byte], buf: Ptr[Byte], capacity: CInt): CInt = extern
  def gears_tls_version(tls: Ptr[Byte]): CString = extern
  def gears_tls_cipher(tls: Ptr[Byte]): CString = extern
  def gears_tls_peer_certificate(tls: Ptr[Byte], buf: Ptr[Byte], capacity: CInt): CInt = extern

/** TLS on Scala Native: OpenSSL, through `gears_tls.c`. */
private[tls] object Platform:
  import glue.*

  /** No context of the platform's own is taken: OpenSSL is set up from PEM text. */
  type Own = Nothing

  /** What a connection's engine has of the pool: what it has for the peer, as it is sent, and what the peer wrote. What
    * the peer sent, and what it has for the peer until that is taken, OpenSSL keeps itself.
    */
  inline val BuffersEach = 2

  /** Room for the most a record carries, which is the most one read gives. */
  inline val BufferSize = 17 * 1024

  // What a call of the glue's that did not finish says.
  private inline val Failed = -1
  private inline val Closed = -2
  private inline val WantsInput = -3

  /** The library's queued errors, as text. */
  private def errors(): String =
    val buf = stackalloc[Byte](1024)
    val size = gears_tls_error(buf, 1024)
    if size == 0 then "no reason given" else fromCString(buf)

  private def failure(what: String): TlsException = new TlsException(s"$what: ${errors()}")

  /** What the pool's buffers are made with: `platform`'s, as its backend takes them best. */
  def allocator(platform: => Int => ByteBuffer): Int => ByteBuffer = platform

  def library: String = fromCString(gears_tls_library())

  /** The library the program runs with is the one the glue was compiled for, or a later one of the same series, which
    * keeps what the earlier had. Checked once, as the first context is made: a program linked on one machine may be run
    * on another.
    */
  private lazy val checked: Unit =
    // A version is written as a number: the major in its top four bits, then the minor in eight.
    val built = gears_tls_built_with().toLong >>> 20
    val running = gears_tls_running_with().toLong >>> 20
    if (running >>> 8) != (built >>> 8) || running < built then
      throw new TlsException(
        s"The program was built for OpenSSL ${built >>> 8}.${built & 0xff} or later of that series, and runs with $library"
      )

  private def context(server: Boolean, names: Seq[String], pool: Buffers | Null)(
      configure: Ptr[Byte] => Unit
  )(using Opening): Context =
    checked
    val protocols = Tls.wire(names)
    val context = gears_tls_context_new(if server then 1 else 0)
    if context == null then throw failure("A TLS context could not be made")
    try
      if protocols.nonEmpty && gears_tls_context_protocols(context, protocols.at(0), protocols.length) < 0 then
        throw failure("The protocols were not accepted")
      configure(context)
    catch
      case e: Throwable =>
        gears_tls_context_free(context)
        throw e
    new EngineContext(pool.nn, BuffersEach):
      def engine(serverName: String | Null, buffers: IndexedSeq[ByteBuffer])(using Opening): Engine =
        val tls = Zone {
          gears_tls_new(context, if serverName == null then null else toCString(serverName))
        }
        if tls == null then throw failure("A TLS connection could not be made")
        new OpenSslEngine(tls, buffers(0), buffers(1))
      def release()(using Ending, Async): Unit = gears_tls_context_free(context)

  /** Has `context` trust what `settings` says to: the library's default, if it says nothing. */
  private def trust(context: Ptr[Byte], settings: TlsContext): Unit =
    settings.trusted match
      case None =>
        if gears_tls_context_trust_default(context) < 0 then throw failure("The default certificates were not found")
      case Some(pem) =>
        val text = pem.getBytes(StandardCharsets.US_ASCII)
        if text.isEmpty || gears_tls_context_trust_pem(context, text.at(0), text.length) < 0 then
          throw failure("No certificate to trust was read from the PEM text")

  /** Gives `context` the certificate and key that are `identity`. */
  private def identify(context: Ptr[Byte], identity: (String, String)): Unit =
    val chain = identity(0).getBytes(StandardCharsets.US_ASCII)
    val key = identity(1).getBytes(StandardCharsets.US_ASCII)
    if chain.isEmpty || key.isEmpty ||
      gears_tls_context_identity(context, chain.at(0), chain.length, key.at(0), key.length) < 0
    then throw failure("The certificate and its key were not accepted")

  def clientContext(settings: TlsContext, pool: Buffers | Null)(using Opening): Context =
    context(server = false, settings.offered, pool) { context =>
      trust(context, settings)
      settings.identified.foreach(identify(context, _))
      if settings.older && gears_tls_context_older_only(context) < 0 then throw failure("TLS 1.2 could not be set")
    }

  def serverContext(settings: TlsContext, pool: Buffers | Null)(using Opening): Context =
    context(server = true, settings.offered, pool) { context =>
      identify(
        context,
        settings.identified.getOrElse(
          throw new TlsException("A server needs a certificate and its key: the context has none")
        )
      )
      if settings.older && gears_tls_context_older_only(context) < 0 then throw failure("TLS 1.2 could not be set")
      settings.named.foreach { case (name, (certificateChain, privateKey)) =>
        val chain = certificateChain.getBytes(StandardCharsets.US_ASCII)
        val key = privateKey.getBytes(StandardCharsets.US_ASCII)
        val taken = chain.nonEmpty && key.nonEmpty && Zone {
          gears_tls_context_identity_for(context, toCString(name), chain.at(0), chain.length, key.at(0), key.length)
        } >= 0
        if !taken then throw failure(s"The certificate and its key for `$name` were not accepted")
      }
      if settings.certified then
        trust(context, settings)
        if gears_tls_context_require_peer(context) < 0 then
          throw failure("The server could not be set to ask for certificates")
    }

  /** `count` bytes of `buffer`'s memory from its position, to C for the length of `body`: its own pointer where it is
    * memory off the heap, as the pool's are, and else its array, which the collector does not move. A buffer that is
    * neither, a read-only one on the heap, is copied.
    */
  private inline def pointing[A](buffer: ByteBuffer, count: Int)(inline body: Ptr[Byte] => A): A =
    if buffer.hasPointer() then body(buffer.pointer() + buffer.position())
    else if buffer.hasArray() then body(buffer.array().at(buffer.arrayOffset() + buffer.position()))
    else
      val copy = new Array[Byte](math.max(count, 1))
      buffer.duplicate().get(copy, 0, count)
      body(copy.at(0))

  /** A connection of the glue's, as an engine: OpenSSL reads from and writes into the memory of the buffers it is
    * handed, for the length of a call.
    */
  private final class OpenSslEngine(tls: Ptr[Byte], outgoing: ByteBuffer, incoming: ByteBuffer)(using Opening)
      extends Engine:

    def handshake(): Boolean = gears_tls_handshake(tls) match
      case 1          => true
      case WantsInput => false
      case Closed     => throw new TlsException("The peer ended the connection during the handshake")
      case _          =>
        val buf = stackalloc[Byte](256)
        val refused = gears_tls_verification(tls, buf, 256) > 0
        val why = errors()
        throw new TlsException(
          if refused then s"The peer's certificate was not accepted: ${fromCString(buf)} ($why)"
          else s"The handshake failed: $why"
        )

    def feed(bytes: ByteBuffer): Unit =
      val count = bytes.remaining
      if count > 0 then
        if pointing(bytes, count)(gears_tls_feed(tls, _, count)) < 0 then
          throw failure("What the peer sent was not taken")
        bytes.position(bytes.limit())

    def output(): ByteBuffer =
      outgoing.clear()
      val pending = gears_tls_pending(tls)
      val taken =
        if pending <= 0 then 0
        else pointing(outgoing, outgoing.capacity)(gears_tls_take(tls, _, math.min(pending, outgoing.capacity)))
      outgoing.limit(math.max(taken, 0))

    def read(): ByteBuffer | Engine.Signal =
      incoming.clear()
      val count = pointing(incoming, incoming.capacity)(gears_tls_read(tls, _, incoming.capacity))
      if count > 0 then incoming.limit(count)
      else
        count match
          case WantsInput => Engine.Signal.WantsInput
          case Closed     => Engine.Signal.Ended
          case _          => throw failure("What the peer sent could not be read")

    def write(bytes: ByteBuffer): Unit =
      // A record's worth at a time: what OpenSSL holds for the peer stays that small.
      val count = math.min(bytes.remaining, Secured.RecordSize)
      if count > 0 then
        // All of it, or none: a write is never left partly done, as nothing here makes it wait.
        if pointing(bytes, count)(gears_tls_write(tls, _, count)) != count then
          throw failure("The bytes could not be written")
        bytes.position(bytes.position() + count)

    def end(): Unit =
      if gears_tls_end(tls) < 0 then throw failure("The output could not be ended")

    def protocol: Option[String] =
      val buf = stackalloc[Byte](256)
      if gears_tls_protocol(tls, buf, 256) > 0 then Some(fromCString(buf)) else None

    def version: String = fromCString(gears_tls_version(tls))

    def cipher: String = fromCString(gears_tls_cipher(tls))

    def peerCertificate: Option[Array[Byte]] =
      // Asked twice: for how long it is, and then for it.
      val size = gears_tls_peer_certificate(tls, null, 0)
      if size <= 0 then None
      else
        Zone {
          val buf = alloc[Byte](size)
          if gears_tls_peer_certificate(tls, buf, size) != size then None
          else
            val bytes = new Array[Byte](size)
            var i = 0
            while i < size do
              bytes(i) = buf(i)
              i += 1
            Some(bytes)
        }

    def release()(using Ending, Async): Unit = gears_tls_free(tls)
