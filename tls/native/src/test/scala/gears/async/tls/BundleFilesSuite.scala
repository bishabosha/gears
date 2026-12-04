package gears.async.tls

import java.io.File
import java.io.IOException

class BundleFilesSuite extends munit.FunSuite:

  /** A bundle that macOS and the BSDs both keep, and Alpine: the test is for a system that has it. */
  private val bundle = new File("/etc/ssl/cert.pem")

  test("a bundle file gives its certificates, each one that is read") {
    assume(bundle.isFile(), s"$bundle is not here")
    val found = BundleFiles.read(bundle)
    assert(found.length >= 50, found.length)
    val store = TrustStore.of(found.map(Certificate.decode))
    assert(store.anchors.exists(_.subject.commonName.contains("ISRG Root X1")))
  }

  test("a file that is not there fails") {
    intercept[IOException](BundleFiles.read(new File("/nonexistent/certificates.pem")))
  }
