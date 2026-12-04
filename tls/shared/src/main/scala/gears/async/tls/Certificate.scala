package gears.async.tls

import java.util.Arrays

/** Whom a certificate is of, or by: a distinguished name, kept as it is encoded. Two are the same name if their
  * encodings are the same bytes, which is how an issuer is matched to the certificate it names.
  */
final class Name private[tls] (private val der: Array[Byte]):

  /** The name as it is encoded. */
  def encoded: Array[Byte] = der.clone()

  /** Its attributes, in the order they are written, each the short name of its kind (`CN`, `O`, `C`), or the kind's
    * object identifier where it has none here, and its value.
    */
  lazy val attributes: List[(String, String)] =
    val name = Der.read(der, 0, der.length)
    val found = List.newBuilder[(String, String)]
    var at = name.from
    while at < name.until do
      val relative = Der.read(der, at, name.until).as(Der.Set, "A relative name")
      var within = relative.from
      while within < relative.until do
        val attribute = Der.read(der, within, relative.until).as(Der.Sequence, "A name's attribute")
        val kind = attribute.first.as(Der.ObjectId, "An attribute's kind")
        val value = kind.next(attribute.until)
        val id = Der.objectId(kind)
        // A value that is no string of a kind read here is left out, not a reason to refuse the name.
        try found += ((Name.shortNames.getOrElse(id, id), Der.text(value)))
        catch case _: MalformedCertificate => ()
        within = attribute.until
      at = relative.until
    found.result()

  /** Its common name, if it has one: the last, where there are several. */
  def commonName: Option[String] = attributes.findLast(_(0) == "CN").map(_(1))

  override def equals(other: Any): Boolean = other match
    case name: Name => Arrays.equals(der, name.der)
    case _          => false

  override def hashCode: Int = Arrays.hashCode(der)

  override def toString: String =
    try attributes.map((kind, value) => s"$kind=$value").mkString(", ")
    catch case _: MalformedCertificate => s"Name(${der.length} bytes)"

private object Name:
  val shortNames: Map[String, String] = Map(
    "2.5.4.3" -> "CN",
    "2.5.4.6" -> "C",
    "2.5.4.7" -> "L",
    "2.5.4.8" -> "ST",
    "2.5.4.10" -> "O",
    "2.5.4.11" -> "OU"
  )

/** An X.509 certificate, as it is encoded, with the parts of it that say whose it is, who issued it and when it holds.
  * Reading one checks its form only: nothing here says its signature is good, or that it is to be trusted.
  */
final class Certificate private (
    private val der: Array[Byte],
    /** Whom it is of. */
    val subject: Name,
    /** Who issued it. */
    val issuer: Name,
    /** From when it holds, in seconds since 1970. */
    val notBefore: Long,
    /** Until when it holds, in seconds since 1970: that second is still within it. */
    val notAfter: Long,
    private val keyStart: Int,
    private val keyEnd: Int
):

  /** The certificate as it is encoded. */
  def encoded: Array[Byte] = der.clone()

  /** Its subject's public key, with the algorithm it is for, as that is encoded (`SubjectPublicKeyInfo`). */
  def publicKeyInfo: Array[Byte] = Arrays.copyOfRange(der, keyStart, keyEnd)

  /** Whether it names itself as its issuer, as a root does. Its signature is not looked at. */
  def isSelfIssued: Boolean = subject == issuer

  /** Whether it holds at a time, in seconds since 1970. */
  def holdsAt(epochSeconds: Long): Boolean = epochSeconds >= notBefore && epochSeconds <= notAfter

  /** The same certificate, which is one of the same bytes. */
  override def equals(other: Any): Boolean = other match
    case certificate: Certificate => Arrays.equals(der, certificate.der)
    case _                        => false

  override def hashCode: Int = Arrays.hashCode(der)

  override def toString: String = s"Certificate($subject)"

object Certificate:

  /** The certificate that `der` is the encoding of, the whole of it. Fails with a `MalformedCertificate` if it is not
    * one.
    */
  def decode(der: Array[Byte]): Certificate =
    val bytes = der.clone()
    val certificate = Der.read(bytes, 0, bytes.length).as(Der.Sequence, "A certificate")
    if certificate.until != bytes.length then
      throw new MalformedCertificate(s"${bytes.length - certificate.until} bytes after the certificate")
    val signed = certificate.first.as(Der.Sequence, "What a certificate signs")
    val end = signed.until
    var element = signed.first
    if element.tag == Der.context(0) then element = element.next(end) // the version, left out by the oldest
    val serial = element.as(Der.Integer, "A serial number")
    val algorithm = serial.next(end).as(Der.Sequence, "A signature algorithm")
    val issuer = algorithm.next(end).as(Der.Sequence, "An issuer")
    val validity = issuer.next(end).as(Der.Sequence, "A validity")
    val subject = validity.next(end).as(Der.Sequence, "A subject")
    val key = subject.next(end).as(Der.Sequence, "A public key")
    val notBefore = validity.first
    val notAfter = notBefore.next(validity.until)
    new Certificate(
      bytes,
      new Name(subject.encoded),
      new Name(issuer.encoded),
      Der.time(notBefore),
      Der.time(notAfter),
      key.start,
      key.until
    )
