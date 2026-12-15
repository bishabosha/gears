package gears.async.tls

import gears.async.Async
import gears.async.Future
import gears.async.default.given
import gears.async.streams.ByteChunk
import gears.async.streams.Scope

import java.io.ByteArrayInputStream
import java.nio.charset.StandardCharsets
import java.security.KeyFactory
import java.security.KeyStore
import java.security.spec.PKCS8EncodedKeySpec
import java.util.Base64
import javax.net.ssl.KeyManagerFactory
import javax.net.ssl.SSLContext
import javax.net.ssl.TrustManagerFactory

/** Contexts of `SSLContext`s that are the application's own, made as an application would make them. */
class JvmContextSuite extends munit.FunSuite with TlsTestSupport:
  import TlsPems.*

  private def certificate =
    java.security.cert.CertificateFactory
      .getInstance("X.509")
      .generateCertificate(new ByteArrayInputStream(localhostCertificate.trim.getBytes(StandardCharsets.US_ASCII)))

  private def serving: SSLContext =
    val encoded = Base64.getMimeDecoder.decode(localhostKey.linesIterator.filterNot(_.startsWith("-----")).mkString)
    val key = KeyFactory.getInstance("EC").generatePrivate(new PKCS8EncodedKeySpec(encoded))
    val password = new Array[Char](0)
    val store = KeyStore.getInstance("PKCS12")
    store.load(null, null)
    store.setKeyEntry("localhost", key, password, Array(certificate))
    val keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm)
    keys.init(store, password)
    val ssl = SSLContext.getInstance("TLS")
    ssl.init(keys.getKeyManagers, null, null)
    ssl

  private def trusting: SSLContext =
    val store = KeyStore.getInstance(KeyStore.getDefaultType)
    store.load(null, null)
    store.setCertificateEntry("trusted", certificate)
    val trusted = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm)
    trusted.init(store)
    val ssl = SSLContext.getInstance("TLS")
    ssl.init(null, trusted.getTrustManagers, null)
    ssl

  test("a server and a client of `SSLContext`s of the application's own, with the protocols they are told") {
    Async.fromSync:
      val (near, far) = pair()
      Scope {
        val server = Tls.server(TlsContext(serving).protocols("h2"))
        Scope {
          val client = Tls.client(TlsContext(trusting).protocols("h2"))
          val answering = Future {
            Scope {
              val connection = server.secure(far)
              connection.write(connection.readOrNull().nn)
              connection.protocol
            }
          }
          Scope {
            val connection = client.secure(near, "localhost")
            connection.write(ByteChunk.wrap("hello".getBytes("UTF-8")))
            val answer = new String(connection.readOrNull().nn.toArray, "UTF-8")
            assertEquals(answer, "hello")
            assertEquals(connection.protocol, Some("h2"))
          }
          assertEquals(answering.await, Some("h2"))
        }
      }
  }

  test("a context of an `SSLContext` takes neither what it trusts nor who it is again") {
    intercept[IllegalStateException](TlsContext(trusting).trusting(localhostCertificate))
    intercept[IllegalStateException](TlsContext(serving).identity(localhostCertificate, localhostKey))
  }
