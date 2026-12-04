package gears.async.tls

import java.io.IOException
import java.nio.ByteBuffer
import scala.collection.mutable
import scala.scalanative.libc.string.memcpy
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

/** The Security framework's calls for certificates and what is trusted. A `Ptr[Byte]` is a reference to one of its
  * objects, or Core Foundation's.
  */
@extern
private object Security:
  def SecTrustCopyAnchorCertificates(anchors: Ptr[Ptr[Byte]]): CInt = extern
  def SecTrustSettingsCopyCertificates(domain: CInt, certificates: Ptr[Ptr[Byte]]): CInt = extern
  def SecTrustSettingsCopyTrustSettings(certificate: Ptr[Byte], domain: CInt, settings: Ptr[Ptr[Byte]]): CInt = extern
  def SecCertificateCopyData(certificate: Ptr[Byte]): Ptr[Byte] = extern
  def SecPolicyCopyProperties(policy: Ptr[Byte]): Ptr[Byte] = extern

  /** The key of a policy's properties under which its object identifier is. */
  var kSecPolicyOid: Ptr[Byte] = extern

  /** The object identifier of the policy for TLS. */
  var kSecPolicyAppleSSL: Ptr[Byte] = extern

@extern
private object CoreFoundation:
  def CFArrayGetCount(array: Ptr[Byte]): Long = extern
  def CFArrayGetValueAtIndex(array: Ptr[Byte], index: Long): Ptr[Byte] = extern
  def CFDataGetBytePtr(data: Ptr[Byte]): Ptr[Byte] = extern
  def CFDataGetLength(data: Ptr[Byte]): Long = extern
  def CFDictionaryGetValue(dictionary: Ptr[Byte], key: Ptr[Byte]): Ptr[Byte] = extern
  def CFNumberGetValue(number: Ptr[Byte], kind: Long, value: Ptr[Byte]): Byte = extern
  def CFStringCreateWithCString(allocator: Ptr[Byte], text: CString, encoding: CUnsignedInt): Ptr[Byte] = extern
  def CFEqual(one: Ptr[Byte], other: Ptr[Byte]): Byte = extern
  def CFRelease(reference: Ptr[Byte]): Unit = extern

/** macOS's trusted certificates: its own roots, with those the administrator and the user have marked as trusted in the
  * keychains, and without those they have marked as never to be.
  */
private[tls] object MacTrust:
  import CoreFoundation.*
  import Security.*

  // The trust settings' domains: whose settings they are.
  private inline val User = 0
  private inline val Admin = 1

  // What a setting says of a certificate (`SecTrustSettingsResult`).
  private inline val TrustRoot = 1
  private inline val TrustAsRoot = 2
  private inline val Deny = 3

  private inline val NoTrustSettings = -25263 // errSecNoTrustSettings: a domain nobody has set anything in
  private inline val Utf8 = 0x08000100 // kCFStringEncodingUTF8
  private inline val SInt32 = 3L // kCFNumberSInt32Type

  private enum Verdict:
    case Trusted, Denied, Unsaid

  /** Each certificate as it is encoded. */
  def load(): Seq[Array[Byte]] =
    // Keyed by the encoding, in the order found: a setting is of a certificate, whichever store it came from.
    val trusted = mutable.LinkedHashMap.empty[ByteBuffer, Array[Byte]]
    val reference = stackalloc[Ptr[Byte]]()

    val status = SecTrustCopyAnchorCertificates(reference)
    if status != 0 then throw new IOException(s"The system's root certificates can't be read: status $status")
    val anchors = !reference
    try each(anchors)(certificate => encoding(certificate).foreach(der => trusted(ByteBuffer.wrap(der)) = der))
    finally CFRelease(anchors)

    // The keys of a setting are named by macros in the headers, so they are made here, with the same text.
    val policyKey = CFStringCreateWithCString(null, c"kSecTrustSettingsPolicy", Utf8.toUInt)
    val resultKey = CFStringCreateWithCString(null, c"kSecTrustSettingsResult", Utf8.toUInt)
    try
      // The administrator's, then the user's, which are the later word.
      for domain <- List(Admin, User) do
        val found = SecTrustSettingsCopyCertificates(domain, reference)
        if found == 0 then
          val certificates = !reference
          try
            each(certificates) { certificate =>
              encoding(certificate).foreach { der =>
                verdict(certificate, domain, policyKey, resultKey) match
                  case Verdict.Trusted => trusted(ByteBuffer.wrap(der)) = der
                  case Verdict.Denied  => trusted.remove(ByteBuffer.wrap(der)): Unit
                  case Verdict.Unsaid  => ()
              }
            }
          finally CFRelease(certificates)
        else if found != NoTrustSettings then
          throw new IOException(s"The keychain's trust settings can't be read: status $found")
    finally
      CFRelease(policyKey)
      CFRelease(resultKey)
    trusted.values.toSeq

  private inline def each(array: Ptr[Byte])(inline body: Ptr[Byte] => Unit): Unit =
    val count = CFArrayGetCount(array)
    var i = 0L
    while i < count do
      body(CFArrayGetValueAtIndex(array, i))
      i += 1

  /** A certificate as it is encoded, or none if the system has no encoding of it. */
  private def encoding(certificate: Ptr[Byte]): Option[Array[Byte]] =
    val data = SecCertificateCopyData(certificate)
    if data == null then None
    else
      try
        val length = CFDataGetLength(data).toInt
        val bytes = new Array[Byte](length)
        if length > 0 then memcpy(bytes.at(0), CFDataGetBytePtr(data), length.toCSize): Unit
        Some(bytes)
      finally CFRelease(data)

  /** What a domain's settings say of a certificate for TLS: the first of them that is for TLS, or for every use. A
    * certificate with settings that are empty is trusted for everything.
    */
  private def verdict(certificate: Ptr[Byte], domain: CInt, policyKey: Ptr[Byte], resultKey: Ptr[Byte]): Verdict =
    val reference = stackalloc[Ptr[Byte]]()
    if SecTrustSettingsCopyTrustSettings(certificate, domain, reference) != 0 then Verdict.Unsaid
    else
      val settings = !reference
      try
        val count = CFArrayGetCount(settings)
        if count == 0 then Verdict.Trusted
        else
          val value = stackalloc[CInt]()
          var said = Verdict.Unsaid
          var found = false
          var i = 0L
          while !found && i < count do
            val setting = CFArrayGetValueAtIndex(settings, i)
            val policy = CFDictionaryGetValue(setting, policyKey)
            if policy == null || isForTls(policy) then
              found = true
              val result = CFDictionaryGetValue(setting, resultKey)
              // With no result given, it is trusted as a root.
              !value = TrustRoot
              if result != null then CFNumberGetValue(result, SInt32, value.asInstanceOf[Ptr[Byte]]): Unit
              said = !value match
                case TrustRoot | TrustAsRoot => Verdict.Trusted
                case Deny                    => Verdict.Denied
                case _                       => Verdict.Unsaid
            i += 1
          said
      finally CFRelease(settings)

  private def isForTls(policy: Ptr[Byte]): Boolean =
    val properties = SecPolicyCopyProperties(policy)
    if properties == null then false
    else
      try
        val id = CFDictionaryGetValue(properties, kSecPolicyOid)
        id != null && CFEqual(id, kSecPolicyAppleSSL) != 0
      finally CFRelease(properties)
