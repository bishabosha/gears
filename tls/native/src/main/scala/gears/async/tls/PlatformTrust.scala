package gears.async.tls

import java.io.File
import java.io.IOException
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import scala.scalanative.meta.LinktimeInfo

/** A native program's trusted certificates: the file `SSL_CERT_FILE` names, if it is set, and otherwise the system's,
  * which macOS keeps in its keychains and other systems in files.
  */
private[tls] object PlatformTrust:

  /** Each certificate as it is encoded. */
  def load(): Seq[Array[Byte]] =
    val named = System.getenv("SSL_CERT_FILE")
    if named != null && named.nonEmpty then BundleFiles.read(new File(named))
    else if LinktimeInfo.isMac then MacTrust.load()
    else BundleFiles.load()

/** The certificates of a system that keeps them in files: one bundle of them all, or a directory of them. */
private[tls] object BundleFiles:

  /** Where the bundle is, on one distribution or another: the first that is there is the system's. */
  private val bundles = List(
    "/etc/ssl/certs/ca-certificates.crt", // Debian, Ubuntu, Arch, Gentoo
    "/etc/pki/tls/certs/ca-bundle.crt", // Fedora, RHEL 6
    "/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem", // RHEL 7 and later, CentOS
    "/etc/ssl/ca-bundle.pem", // openSUSE
    "/etc/pki/tls/cacert.pem", // OpenELEC
    "/etc/ssl/cert.pem", // Alpine, the BSDs
    "/usr/local/share/certs/ca-root-nss.crt" // FreeBSD
  )

  /** Where a certificate is a file of its own, on a system with no bundle. */
  private val directories = List("/etc/ssl/certs", "/etc/pki/tls/certs", "/system/etc/security/cacerts")

  /** The certificates in one file of PEM text. Fails with an `IOException` if it can't be read, or is not that. */
  def read(file: File): Seq[Array[Byte]] =
    // Read as bytes each a character: what matters here is ASCII, and a comment in any other encoding is passed over.
    Pem.certificates(new String(Files.readAllBytes(file.toPath()), StandardCharsets.ISO_8859_1))

  def load(): Seq[Array[Byte]] =
    bundles.map(new File(_)).find(_.isFile()) match
      case Some(bundle) => read(bundle)
      case None         =>
        val files = directories.flatMap { path =>
          val listed = new File(path).listFiles()
          if listed == null then Nil else listed.toList.filter(_.isFile())
        }
        if files.isEmpty then throw new IOException("No file or directory of the system's certificates was found")
        // A directory holds other things too: a file that is no certificate is passed over.
        files.flatMap { file =>
          try read(file)
          catch case _: IOException => Nil
        }
