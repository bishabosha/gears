package gears.async.tls

import java.nio.charset.StandardCharsets

class TrustStoreSuite extends munit.FunSuite:

  /** ISRG Root X1, a root every platform's store has: valid from 4 June 2015 to 4 June 2035, 11:04:38 UTC. */
  private val isrgPem =
    """
      |-----BEGIN CERTIFICATE-----
      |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
      |-----END CERTIFICATE-----
      |""".stripMargin

  private val isrgDer = Pem.certificates(isrgPem).head

  private def time(tag: Int, text: String): Long =
    val bytes = Array[Byte](tag.toByte, text.length.toByte) ++ text.getBytes(StandardCharsets.US_ASCII)
    Der.time(Der.read(bytes, 0, bytes.length))

  private def utcTime(text: String): Long = time(Der.UtcTime, text)

  private def generalizedTime(text: String): Long = time(Der.GeneralizedTime, text)

  test("a certificate's subject, issuer, validity and key are read") {
    val certificate = Certificate.decode(isrgDer)
    assertEquals(certificate.subject.toString, "C=US, O=Internet Security Research Group, CN=ISRG Root X1")
    assertEquals(certificate.subject.commonName, Some("ISRG Root X1"))
    assertEquals(certificate.issuer, certificate.subject)
    assert(certificate.isSelfIssued)
    assertEquals(certificate.notBefore, 1433415878L)
    assertEquals(certificate.notAfter, 2064567878L)
    assert(certificate.holdsAt(1433415878L))
    assert(certificate.holdsAt(2064567878L))
    assert(!certificate.holdsAt(1433415877L))
    assert(!certificate.holdsAt(2064567879L))
    // The key is an element of its own: a sequence, of an RSA key of 4096 bits here.
    val key = certificate.publicKeyInfo
    assertEquals(key(0), Der.Sequence.toByte)
    assertEquals(Der.read(key, 0, key.length).until, key.length)
    assert(key.length > 512, key.length)
    assert(java.util.Arrays.equals(certificate.encoded, isrgDer))
  }

  test("certificates of the same bytes are the same certificate") {
    assertEquals(Certificate.decode(isrgDer), Certificate.decode(isrgDer.clone()))
    assertEquals(Certificate.decode(isrgDer).hashCode, Certificate.decode(isrgDer.clone()).hashCode)
  }

  test("what is not a certificate is refused") {
    intercept[MalformedCertificate](Certificate.decode(Array.emptyByteArray))
    intercept[MalformedCertificate](Certificate.decode(isrgDer.take(isrgDer.length - 1)))
    intercept[MalformedCertificate](Certificate.decode(isrgDer :+ 0.toByte))
    intercept[MalformedCertificate](Certificate.decode(isrgDer.drop(4)))
    intercept[MalformedCertificate](Certificate.decode(Array[Byte](0x30, 0x80.toByte, 0, 0))) // a length not given
    intercept[MalformedCertificate](Certificate.decode(Array[Byte](0x04, 0x02, 1, 2))) // not a sequence
  }

  test("times of both kinds are seconds since 1970") {
    assertEquals(utcTime("700101000000Z"), 0L)
    assertEquals(utcTime("500101000000Z"), -631152000L) // two digits from 50 are the 1900s
    assertEquals(utcTime("491231235959Z"), 2524607999L) // and below 50 the 2000s
    assertEquals(generalizedTime("20000229120000Z"), 951825600L) // a leap day
    assertEquals(generalizedTime("21000301000000Z"), 4107542400L) // after a February that had none
    intercept[MalformedCertificate](utcTime("7001010000Z")) // no seconds
    intercept[MalformedCertificate](utcTime("700101000000+0100")) // not UTC
    intercept[MalformedCertificate](utcTime("701301000000Z")) // no such month
  }

  test("PEM text gives its certificates, and passes over the rest") {
    val text = s"a comment\n$isrgPem\n-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n$isrgPem"
    val found = Pem.certificates(text)
    assertEquals(found.length, 2)
    assert(found.forall(java.util.Arrays.equals(_, isrgDer)))
    assertEquals(Pem.certificates("nothing here"), Nil)
    assert(java.util.Arrays.equals(Pem.certificates(Pem.encode(isrgDer)).head, isrgDer))
    intercept[MalformedCertificate](Pem.certificates("-----BEGIN CERTIFICATE-----\nAAAA"))
    intercept[MalformedCertificate](Pem.certificates("-----BEGIN CERTIFICATE-----\n!!!!\n-----END CERTIFICATE-----"))
  }

  test("a store finds its certificates by name, each once") {
    val store = TrustStore.fromPem(isrgPem + isrgPem)
    val certificate = Certificate.decode(isrgDer)
    assertEquals(store.size, 1)
    assertEquals(store.named(certificate.subject), List(certificate))
    assertEquals(store.issuersOf(certificate), List(certificate))
    assert(store.contains(certificate))
    assertEquals((store ++ store).size, 1)
    assertEquals(TrustStore.fromPem(store.toPem).anchors, store.anchors)
    assertEquals(TrustStore.empty.size, 0)
    assertEquals(TrustStore.empty.issuersOf(certificate), Nil)
    assert(!TrustStore.empty.contains(certificate))
  }

  test("the system's store has the roots a server's chain ends in") {
    val store = TrustStore.system()
    assert(store.size >= 50, store.size)
    assertEquals(store.unreadable, 0)
    assert(store.contains(Certificate.decode(isrgDer)), store.anchors.flatMap(_.subject.commonName).sorted)
    // Roots, nearly all: what an administrator added may be an authority that another signed.
    val selfIssued = store.anchors.count(_.isSelfIssued)
    assert(selfIssued * 10 >= store.size * 9, s"$selfIssued of ${store.size}")
    // Every one of them is found by its own name.
    assert(store.anchors.forall(certificate => store.named(certificate.subject).contains(certificate)))
  }
