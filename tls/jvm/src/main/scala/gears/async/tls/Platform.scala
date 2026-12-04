package gears.async.tls

import gears.async.streams.ByteChunk
import gears.async.streams.Chunk

import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.security.cert.CertificateException
import javax.net.ssl.SSLContext
import javax.net.ssl.SSLEngine
import javax.net.ssl.SSLEngineResult.HandshakeStatus
import javax.net.ssl.SSLEngineResult.Status
import javax.net.ssl.SSLException

/** TLS on the JVM: the JDK's own (JSSE), through `SSLEngine`, which is the shape of an engine already. */
private[tls] object Platform:

  private val Versions = Set("TLSv1.3", "TLSv1.2")

  def library: String =
    val provider = SSLContext.getDefault.getProvider
    s"${provider.getName} of Java ${Runtime.version}"

  private def context(server: Boolean, protocols: Seq[String], ssl: SSLContext): Context =
    Tls.wire(protocols) // which says if a name is not one
    new EngineContext:
      def engine(serverName: String | Null): Engine =
        // The name is what the server is asked for (SNI), unless it is an address, and what its certificate is checked
        // against: no port, as no session is kept to be found by it.
        val engine = if serverName == null then ssl.createSSLEngine() else ssl.createSSLEngine(serverName, -1)
        engine.setUseClientMode(!server)
        engine.setEnabledProtocols(engine.getSupportedProtocols.filter(Versions.contains))
        val parameters = engine.getSSLParameters
        // Without this a client checks that the certificate is trusted, and not whose it is.
        if !server then parameters.setEndpointIdentificationAlgorithm("HTTPS")
        if protocols.nonEmpty then parameters.setApplicationProtocols(protocols.toArray)
        engine.setSSLParameters(parameters)
        new JsseEngine(engine)
      def free(): Unit = ()

  def clientContext(protocols: Seq[String], context: TlsContext): Context =
    this.context(server = false, protocols, context.ssl)

  def serverContext(protocols: Seq[String], context: TlsContext): Context =
    this.context(server = true, protocols, context.ssl)

  /** An `SSLEngine` as an engine: its buffers kept here, and what it asks to be done between its calls (its tasks, and
    * the wraps and unwraps a handshake is made of) done here, until it wants more from the peer.
    */
  private final class JsseEngine(engine: SSLEngine) extends Engine:
    // What the peer sent and the engine has not taken: written to, and flipped for the length of an unwrap.
    private var input = ByteBuffer.allocate(engine.getSession.getPacketBufferSize)
    // What the engine has for the peer, until `output` takes it.
    private val pending = new ByteArrayOutputStream
    private val record = ByteBuffer.allocate(engine.getSession.getPacketBufferSize)
    private var plain = ByteBuffer.allocate(engine.getSession.getApplicationBufferSize)
    private val nothing = ByteBuffer.allocate(0)
    private var begun = false

    private def refusal(e: SSLException): TlsException =
      def causes(t: Throwable | Null): List[Throwable] = if t == null then Nil else t :: causes(t.getCause)
      val ofCertificate = causes(e).exists(_.isInstanceOf[CertificateException])
      new TlsException(
        if ofCertificate then s"The peer's certificate was not accepted: ${e.getMessage}"
        else s"TLS failed: ${e.getMessage}"
      )

    /** One wrap of `from` into `pending`: how it went. */
    private def wrap(from: ByteBuffer) =
      record.clear()
      val result = engine.wrap(from, record)
      pending.write(record.array, 0, record.position)
      result

    /** What the engine has to say of its own, with no bytes of the application's: a handshake's messages, an alert. */
    private def wrapOwn(): Unit =
      var going = true
      while going do going = wrap(nothing).bytesProduced > 0 && !engine.isOutboundDone

    /** As `body`, with a failure of the engine's as a `TlsException`, its alert left in `pending` for the peer. */
    private inline def failing[A](inline body: A): A =
      try body
      catch
        case e: SSLException =>
          try wrapOwn()
          catch case _: SSLException => ()
          throw refusal(e)

    /** One unwrap of `input` into `plain`, which is then to be read from its start to its position. */
    private def unwrap() =
      input.flip()
      plain.clear()
      try
        var result = engine.unwrap(input, plain)
        while result.getStatus == Status.BUFFER_OVERFLOW do
          plain = ByteBuffer.allocate(plain.capacity * 2)
          result = engine.unwrap(input, plain)
        result
      finally input.compact()

    private def runTasks(): Unit =
      var task = engine.getDelegatedTask
      while task != null do
        task.run()
        task = engine.getDelegatedTask

    // What a peer wrote before the handshake was known to be done, if anything.
    private var early: Chunk[Byte] | Null = null

    private def taken(): Chunk[Byte] = ByteChunk.wrap(java.util.Arrays.copyOf(plain.array, plain.position))

    def handshake(): Boolean = failing:
      if !begun then
        begun = true
        engine.beginHandshake()
      var done = false
      var waiting = false
      while !done && !waiting do
        engine.getHandshakeStatus match
          case HandshakeStatus.NEED_TASK => runTasks()
          case HandshakeStatus.NEED_WRAP =>
            if wrap(nothing).getStatus == Status.CLOSED then
              throw new TlsException("The connection was ended during the handshake")
          case HandshakeStatus.NEED_UNWRAP | HandshakeStatus.NEED_UNWRAP_AGAIN =>
            val result = unwrap()
            if plain.position > 0 then early = taken()
            result.getStatus match
              case Status.BUFFER_UNDERFLOW => waiting = true
              case Status.CLOSED => throw new TlsException("The peer ended the connection during the handshake")
              case _             => ()
          case _ => done = true
      done

    def feed(bytes: Chunk[Byte]): Unit =
      if bytes.nonEmpty then
        val array = bytes.toArray
        if input.remaining < array.length then
          val larger = ByteBuffer.allocate(math.max(input.capacity * 2, input.position + array.length))
          input.flip()
          larger.put(input)
          input = larger
        input.put(array)

    def output(): Chunk[Byte] =
      if pending.size == 0 then Chunk.empty
      else
        val bytes = pending.toByteArray
        pending.reset()
        ByteChunk.wrap(bytes)

    def read(): Chunk[Byte] | Engine.Signal = failing:
      if early != null then
        val bytes = early.nn
        early = null
        bytes
      else
        var result: Chunk[Byte] | Engine.Signal | Null = null
        while result == null do
          val unwrapped = unwrap()
          // What the engine does of its own after the handshake: a new key, a ticket, and with TLS 1.2 its answer to
          // the peer's end.
          engine.getHandshakeStatus match
            case HandshakeStatus.NEED_TASK => runTasks()
            case HandshakeStatus.NEED_WRAP => wrapOwn()
            case _                         => ()
          if plain.position > 0 then result = taken()
          else
            unwrapped.getStatus match
              case Status.CLOSED           => result = Engine.Signal.Ended
              case Status.BUFFER_UNDERFLOW => result = Engine.Signal.WantsInput
              case _                       =>
                // A record of TLS's own was taken. One that is neither that nor anything else would be met for ever.
                if unwrapped.bytesConsumed == 0 && engine.getHandshakeStatus == HandshakeStatus.NEED_UNWRAP then
                  result = Engine.Signal.WantsInput
        result.nn

    def write(bytes: Chunk[Byte]): Unit = failing:
      val from = ByteBuffer.wrap(bytes.toArray)
      while from.hasRemaining do
        val result = wrap(from)
        if result.getStatus == Status.CLOSED then
          throw new TlsException("The connection's output has been ended by TLS")
        if result.bytesConsumed == 0 && result.bytesProduced == 0 then
          throw new TlsException(s"The bytes could not be written: ${result.getStatus}, ${result.getHandshakeStatus}")

    def end(): Unit = failing:
      engine.closeOutbound()
      wrapOwn()

    def protocol: Option[String] =
      val agreed = engine.getApplicationProtocol
      if agreed == null || agreed.isEmpty then None else Some(agreed)

    def version: String = engine.getSession.getProtocol

    def cipher: String = engine.getSession.getCipherSuite

    def free(): Unit = ()
