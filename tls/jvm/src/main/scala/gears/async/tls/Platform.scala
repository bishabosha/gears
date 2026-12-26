package gears.async.tls

import gears.async.Async
import gears.async.streams.Buffers
import gears.async.streams.Opening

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

  /** What a connection's engine has of the pool: what the peer sent, two for what it has for the peer, of which one is
    * being sent while the other is filled, and what the peer wrote.
    */
  inline val BuffersEach = 4

  /** Room for two of the largest packets the JDK makes, which is what one buffer of output wants at most. */
  inline val BufferSize = 36 * 1024

  /** What the pool's buffers are made with: the JDK's own direct buffers, and not `platform`'s. Those may be memory of
    * a shared arena, as a backend's often are, and before Java 22 the JDK's ciphers refuse to encrypt into such a
    * buffer. A direct buffer is read into and written from by any backend with no copy all the same.
    */
  def allocator(platform: => Int => ByteBuffer): Int => ByteBuffer = ByteBuffer.allocateDirect

  def library: String =
    val provider = SSLContext.getDefault.getProvider
    s"${provider.getName} of Java ${Runtime.version}"

  /** A context of the platform's own: an `SSLContext`. */
  type Own = SSLContext

  private def context(server: Boolean, settings: TlsContext, ssl: SSLContext, pool: Buffers | Null)(using
      Opening
  ): Context =
    val protocols = settings.offered
    val versions = if settings.older then Set("TLSv1.2") else Versions
    new EngineContext(pool.nn, BuffersEach):
      def engine(serverName: String | Null, buffers: IndexedSeq[ByteBuffer])(using Opening): Engine =
        // The name is what the server is asked for (SNI), unless it is an address, and what its certificate is checked
        // against: no port, as no session is kept to be found by it.
        val engine = if serverName == null then ssl.createSSLEngine() else ssl.createSSLEngine(serverName, -1)
        engine.setUseClientMode(!server)
        // Of what the context has on for an engine of this kind, which is the application's to say, and the JDK's.
        engine.setEnabledProtocols(engine.getEnabledProtocols.filter(versions.contains))
        val parameters = engine.getSSLParameters
        // Without this a client checks that the certificate is trusted, and not whose it is.
        if !server then parameters.setEndpointIdentificationAlgorithm("HTTPS")
        // On the parameters, and not the engine, whose own setting they replace.
        if server && settings.certified then parameters.setNeedClientAuth(true)
        if protocols.nonEmpty then parameters.setApplicationProtocols(protocols.toArray)
        engine.setSSLParameters(parameters)
        new JsseEngine(engine, buffers)
      def release()(using Ending, Async): Unit = ()

  def clientContext(settings: TlsContext, pool: Buffers | Null)(using Opening): Context =
    val ssl =
      if settings.own != null then settings.own.nn
      else if settings.trusted.isEmpty && settings.identified.isEmpty then SSLContext.getDefault
      else Pem.context(settings)
    context(server = false, settings, ssl, pool)

  def serverContext(settings: TlsContext, pool: Buffers | Null)(using Opening): Context =
    val ssl =
      if settings.own != null then settings.own.nn
      else if settings.identified.isEmpty then
        throw new TlsException("A server needs a certificate and its key: the context has none")
      else Pem.context(settings)
    context(server = true, settings, ssl, pool)

  /** An `SSLEngine` as an engine: what it asks to be done between its calls (its tasks, and the wraps and unwraps a
    * handshake is made of) is done here, until it wants more from the peer. It wraps and unwraps between buffers, and
    * these are the pool's, which are off the heap where the platform's are: what it decrypts from and encrypts into is
    * what the connection underneath is read into and written from.
    *
    * A buffer that turns out too small is left for a larger one, on the heap: none should, as the pool's are sized for
    * what the JDK says it makes.
    */
  private[tls] final class JsseEngine(engine: SSLEngine, buffers: IndexedSeq[ByteBuffer])(using Opening) extends Engine:
    private val packet = engine.getSession.getPacketBufferSize
    // What the peer sent and the engine has not taken: written to, and flipped for the length of an unwrap.
    private var input = buffers(0).clear()
    // What the engine has for the peer: written to until `output` hands it over, when the other takes its place.
    private var filling = buffers(1).clear()
    private var sending = buffers(2).clear()
    // What the peer wrote, as the last unwrap left it.
    private var plain = buffers(3).clear()
    private val nothing = ByteBuffer.allocate(0)
    private var begun = false
    // What a peer wrote before the handshake was known to be done, if anything.
    private var early: ByteBuffer | Null = null
    // Whether the handshake settled on a version in which a connection can be negotiated again.
    private var renegotiable = false
    private var refused: TlsException | Null = null

    /** For the tests: asks the peer to negotiate the connection again, as nothing of ours does. */
    private[tls] def renegotiate(): Unit = failing:
      engine.beginHandshake()
      wrapOwn()

    /** Whether the engine has begun to negotiate the connection again, which only a peer's asking has it do: it is
      * about its own business once the handshake is done, and neither direction has ended.
      */
    private def renegotiating: Boolean =
      renegotiable && !engine.isInboundDone && !engine.isOutboundDone && (engine.getHandshakeStatus match
        case HandshakeStatus.NEED_TASK | HandshakeStatus.NEED_WRAP | HandshakeStatus.NEED_UNWRAP |
            HandshakeStatus.NEED_UNWRAP_AGAIN =>
          true
        case _ => false)

    /** Refuses the peer that asked: the engine can't be told to say no and go on, so the connection is ended. */
    private def refuse(): Nothing =
      val refusal = new TlsException("The peer asked to negotiate the connection again, which is refused")
      refused = refusal
      try
        engine.closeOutbound()
        wrapOwn()
      catch case _: SSLException => ()
      throw refusal

    private def refusal(e: SSLException): TlsException =
      def causes(t: Throwable | Null): List[Throwable] = if t == null then Nil else t :: causes(t.getCause)
      val ofCertificate = causes(e).exists(_.isInstanceOf[CertificateException])
      new TlsException(
        if ofCertificate then s"The peer's certificate was not accepted: ${e.getMessage}"
        else s"TLS failed: ${e.getMessage}"
      )

    private def larger(buffer: ByteBuffer, atLeast: Int): ByteBuffer =
      val grown = ByteBuffer.allocate(math.max(buffer.capacity * 2, atLeast))
      buffer.flip()
      grown.put(buffer)
      grown

    /** One wrap of `from` into what is being filled, which is made larger if it must be: how it went. */
    private def wrap(from: ByteBuffer) =
      val held = filling.position
      try
        var result = engine.wrap(from, filling)
        while result.getStatus == Status.BUFFER_OVERFLOW do
          filling = larger(filling, filling.position + packet)
          result = engine.wrap(from, filling)
        result
      catch
        case e: SSLException =>
          // A wrap that fails part way leaves the buffer as it was working in it: back to what it held, so that the
          // alert that follows is not behind bytes of nothing.
          filling.limit(filling.capacity).position(held)
          throw e

    /** What the engine has to say of its own, with no bytes of the application's: a handshake's messages, an alert. */
    private def wrapOwn(): Unit =
      var going = true
      while going do going = wrap(nothing).bytesProduced > 0 && !engine.isOutboundDone

    /** As `body`, with a failure of the engine's as a `TlsException`, its alert left for the peer. */
    private inline def failing[A](inline body: A): A =
      try body
      catch
        case e: SSLException =>
          try wrapOwn()
          catch case _: SSLException => ()
          throw refusal(e)

    /** One unwrap of `input` into `plain`, which is left to be read from its position to its limit. */
    private def unwrap() =
      input.flip()
      plain.clear()
      try
        var result = engine.unwrap(input, plain)
        while result.getStatus == Status.BUFFER_OVERFLOW do
          plain = ByteBuffer.allocate(plain.capacity * 2)
          result = engine.unwrap(input, plain)
        plain.flip()
        result
      finally input.compact()

    private def runTasks(): Unit =
      var task = engine.getDelegatedTask
      while task != null do
        task.run()
        task = engine.getDelegatedTask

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
            if plain.hasRemaining then
              val kept = ByteBuffer.allocate(plain.remaining)
              kept.put(plain).flip()
              early = kept
            result.getStatus match
              case Status.BUFFER_UNDERFLOW => waiting = true
              case Status.CLOSED => throw new TlsException("The peer ended the connection during the handshake")
              case _             => ()
          case _ => done = true
      if done then renegotiable = engine.getSession.getProtocol != "TLSv1.3"
      done

    def feed(bytes: ByteBuffer): Unit =
      if input.remaining < bytes.remaining then input = larger(input, input.position + bytes.remaining)
      input.put(bytes)

    def output(): ByteBuffer =
      // What was handed over the last time has been sent: it is the one to fill from here.
      val full = filling
      filling = sending.clear()
      sending = full
      full.flip()

    def read(): ByteBuffer | Engine.Signal = failing:
      if refused != null then throw refused.nn
      if early != null then
        val bytes = early.nn
        early = null
        bytes
      else
        var result: ByteBuffer | Engine.Signal | Null = null
        while result == null do
          val unwrapped = unwrap()
          if renegotiating then refuse()
          // What the engine does of its own after the handshake: a new key, a ticket, and with TLS 1.2 its answer to
          // the peer's end.
          engine.getHandshakeStatus match
            case HandshakeStatus.NEED_TASK => runTasks()
            case HandshakeStatus.NEED_WRAP => wrapOwn()
            case _                         => ()
          if plain.hasRemaining then result = plain
          else
            unwrapped.getStatus match
              case Status.CLOSED           => result = Engine.Signal.Ended
              case Status.BUFFER_UNDERFLOW => result = Engine.Signal.WantsInput
              case _                       =>
                // A record of TLS's own was taken. One that is neither that nor anything else would be met for ever.
                if unwrapped.bytesConsumed == 0 && engine.getHandshakeStatus == HandshakeStatus.NEED_UNWRAP then
                  result = Engine.Signal.WantsInput
        result.nn

    def write(bytes: ByteBuffer): Unit = failing:
      if refused != null then throw refused.nn
      // A packet at a time, while there is room for one: `output` makes room.
      while bytes.hasRemaining && filling.remaining >= packet do
        val result = wrap(bytes)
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

    def peerCertificate: Option[Array[Byte]] =
      try engine.getSession.getPeerCertificates.headOption.map(_.getEncoded)
      catch case _: javax.net.ssl.SSLPeerUnverifiedException => None

    def release()(using Ending, Async): Unit = ()
