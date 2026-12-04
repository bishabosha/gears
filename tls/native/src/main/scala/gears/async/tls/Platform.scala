package gears.async.tls

import gears.async.streams.ByteChunk
import gears.async.streams.Chunk

import java.nio.charset.StandardCharsets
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
  def gears_tls_context_protocols(context: Ptr[Byte], protocols: Ptr[Byte], size: CInt): CInt = extern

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

/** TLS on Scala Native: OpenSSL, through `gears_tls.c`. */
private[tls] object Platform:
  import glue.*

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

  private def context(server: Boolean, names: Seq[String])(configure: Ptr[Byte] => Unit): Context =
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
    new EngineContext:
      def engine(serverName: String | Null): Engine =
        val tls = Zone {
          gears_tls_new(context, if serverName == null then null else toCString(serverName))
        }
        if tls == null then throw failure("A TLS connection could not be made")
        new OpenSslEngine(tls)
      def free(): Unit = gears_tls_context_free(context)

  def clientContext(protocols: Seq[String], settings: TlsContext): Context = context(server = false, protocols) {
    context =>
      settings.trusted match
        case None =>
          if gears_tls_context_trust_default(context) < 0 then throw failure("The default certificates were not found")
        case Some(pem) =>
          val text = pem.getBytes(StandardCharsets.US_ASCII)
          if text.isEmpty || gears_tls_context_trust_pem(context, text.at(0), text.length) < 0 then
            throw failure("No certificate to trust was read from the PEM text")
  }

  def serverContext(protocols: Seq[String], settings: TlsContext): Context = context(server = true, protocols) {
    context =>
      val (certificateChain, privateKey) = settings.identity.getOrElse(
        throw new TlsException("A server needs a certificate and its key: the context has none")
      )
      val chain = certificateChain.getBytes(StandardCharsets.US_ASCII)
      val key = privateKey.getBytes(StandardCharsets.US_ASCII)
      if chain.isEmpty || key.isEmpty ||
        gears_tls_context_identity(context, chain.at(0), chain.length, key.at(0), key.length) < 0
      then throw failure("The server's certificate and key were not accepted")
  }

  /** A connection of the glue's, as an engine. Its arrays are handed to C for the length of a call: the collector does
    * not move them.
    */
  private final class OpenSslEngine(tls: Ptr[Byte]) extends Engine:
    // What one read gives is at most a record.
    private val incoming = new Array[Byte](Secured.RecordSize)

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

    def feed(bytes: Chunk[Byte]): Unit =
      if bytes.nonEmpty then
        val array = bytes.toArray
        if gears_tls_feed(tls, array.at(0), array.length) < 0 then throw failure("What the peer sent was not taken")

    def output(): Chunk[Byte] =
      val pending = gears_tls_pending(tls)
      if pending <= 0 then Chunk.empty
      else
        val array = new Array[Byte](pending)
        val taken = gears_tls_take(tls, array.at(0), pending)
        if taken == pending then ByteChunk.wrap(array) else ByteChunk.wrap(java.util.Arrays.copyOf(array, taken))

    def read(): Chunk[Byte] | Engine.Signal =
      val count = gears_tls_read(tls, incoming.at(0), incoming.length)
      if count > 0 then ByteChunk.wrap(java.util.Arrays.copyOf(incoming, count))
      else
        count match
          case WantsInput => Engine.Signal.WantsInput
          case Closed     => Engine.Signal.Ended
          case _          => throw failure("What the peer sent could not be read")

    def write(bytes: Chunk[Byte]): Unit =
      if bytes.nonEmpty then
        val array = bytes.toArray
        // All of it, or none: a write is never left partly done, as nothing here makes it wait.
        if gears_tls_write(tls, array.at(0), array.length) != array.length then
          throw failure("The bytes could not be written")

    def end(): Unit =
      if gears_tls_end(tls) < 0 then throw failure("The output could not be ended")

    def protocol: Option[String] =
      val buf = stackalloc[Byte](256)
      if gears_tls_protocol(tls, buf, 256) > 0 then Some(fromCString(buf)) else None

    def version: String = fromCString(gears_tls_version(tls))

    def cipher: String = fromCString(gears_tls_cipher(tls))

    def free(): Unit = gears_tls_free(tls)
