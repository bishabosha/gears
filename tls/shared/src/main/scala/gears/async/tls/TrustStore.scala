package gears.async.tls

/** The certificates a chain may end in to be trusted: the roots, found by the name a certificate gives as its issuer.
  * It holds them and no more: whether a certificate was signed by one of them is for whoever checks a chain.
  *
  * @param unreadable
  *   how many certificates it was made from that were left out, as not ones this reads (see `system`).
  */
final class TrustStore private (val anchors: IndexedSeq[Certificate], val unreadable: Int):
  private val bySubject: Map[Name, List[Certificate]] = anchors.toList.groupBy(_.subject)
  private val all: Set[Certificate] = anchors.toSet

  /** How many certificates it holds. */
  def size: Int = anchors.length

  /** The certificates of `subject`: more than one where an authority has renewed its own, none if it is not here. */
  def named(subject: Name): List[Certificate] = bySubject.getOrElse(subject, Nil)

  /** The certificates here that `certificate` names as its issuer, each of which may be what signed it. */
  def issuersOf(certificate: Certificate): List[Certificate] = named(certificate.issuer)

  /** Whether `certificate` itself is one of them. */
  def contains(certificate: Certificate): Boolean = all.contains(certificate)

  /** This store and `other` as one, each certificate once. */
  def ++(other: TrustStore): TrustStore =
    new TrustStore((anchors ++ other.anchors).distinct, unreadable + other.unreadable)

  /** Its certificates as PEM text, as a bundle file holds them. */
  def toPem: String = anchors.map(certificate => Pem.encode(certificate.encoded)).mkString

  override def toString: String = s"TrustStore($size certificates)"

object TrustStore:

  /** A store of no certificates, which trusts nothing. */
  val empty: TrustStore = new TrustStore(IndexedSeq.empty, 0)

  /** A store of `certificates`, each once. */
  def of(certificates: Iterable[Certificate]): TrustStore = new TrustStore(certificates.toIndexedSeq.distinct, 0)

  /** A store of the certificates in PEM text, as a bundle file holds them (see `Pem.certificates`). One that is not a
    * certificate fails the whole, with a `MalformedCertificate`: a bundle given by name is expected to be right.
    */
  def fromPem(text: String): TrustStore = of(Pem.certificates(text).map(Certificate.decode))

  /** The certificates this machine trusts for servers, as the platform keeps them:
    *
    *   - on the JVM, its default trust managers', which is the JDK's own store unless the `javax.net.ssl.trustStore`
    *     properties name another;
    *   - on Node, those built into it, with the system's and those of `NODE_EXTRA_CA_CERTS`;
    *   - on Scala Native, the file `SSL_CERT_FILE` names if it is set, and otherwise the system's: on macOS its root
    *     certificates, with what the user and the administrator have added to the keychains and without what they have
    *     denied, and on other systems the bundle file or directory the distribution keeps.
    *
    * A certificate of the system's that is not one this reads is left out and counted (`unreadable`): one odd entry
    * should not leave a program trusting nothing. It asks the system and reads files, on the calling thread, so it is
    * for a program's start, or for a call that may block. Fails with an `IOException` if the system's store can't be
    * read at all.
    */
  def system(): TrustStore =
    var unreadable = 0
    val read = PlatformTrust.load().flatMap { der =>
      try Some(Certificate.decode(der))
      catch
        case _: MalformedCertificate =>
          unreadable += 1
          None
    }
    new TrustStore(read.toIndexedSeq.distinct, unreadable)
