package gears.async.tls.interop

import java.io.BufferedReader
import java.io.InputStreamReader
import java.util.concurrent.TimeUnit
import scala.concurrent.duration.*

/** The platforms' TLS against each other: `Interop`, as a server on one and a client on another, each a process, for
  * every pair of the three. How each is run is the build's to say, by system properties, since it is the build that
  * compiles and links them (see `tlsInterop` there).
  */
class InteropSuite extends munit.FunSuite:
  override def munitTimeout: Duration = 2.minutes

  private def property(name: String): String =
    val value = System.getProperty(name)
    assert(value != null, s"The build is to say how the program is run on this platform: -D$name")
    value.nn

  /** How the program is started on each platform, before its own arguments. */
  private val platforms: List[(String, () => List[String])] = List(
    "JVM" -> (() =>
      List(
        java.nio.file.Paths.get(System.getProperty("java.home"), "bin", "java").toString,
        "-cp",
        property("interop.jvm.classpath"),
        "gears.async.tls.interop.InteropMain"
      )
    ),
    "Native" -> (() => List(property("interop.native.binary"))),
    "Node" -> (() => List(property("interop.node"), "--stack-size=204800", property("interop.js.main")))
  )

  private def start(command: List[String]): Process =
    new ProcessBuilder(command*).redirectError(ProcessBuilder.Redirect.INHERIT).start()

  private def ended(process: Process, what: String): Unit =
    if !process.waitFor(60, TimeUnit.SECONDS) then
      process.destroyForcibly()
      fail(s"$what did not end")
    assertEquals(process.exitValue, 0, what)

  for
    certified <- List(false, true)
    (serverName, server) <- platforms
    (clientName, client) <- platforms
  do
    // Each as the other, and then with a certificate that the server requires of the client.
    val mode = if certified then List("certified") else Nil
    test(
      s"a $clientName client and a $serverName server${if certified then ", which requires its certificate" else ""}"
    ) {
      val serving = start(server() ++ ("server" :: mode))
      try
        val said = new BufferedReader(new InputStreamReader(serving.getInputStream))
        val first = said.readLine()
        assert(first != null && first.startsWith("PORT "), s"the $serverName server said: $first")
        val port = first.drop(5).trim.toInt
        val asking = start(client() ++ List("client", port.toString) ++ mode)
        try
          val answer = new BufferedReader(new InputStreamReader(asking.getInputStream)).readLine()
          ended(asking, s"the $clientName client")
          assert(answer != null && answer.startsWith("OK TLSv1.3 "), s"the $clientName client said: $answer")
          ended(serving, s"the $serverName server")
        finally asking.destroyForcibly()
      finally serving.destroyForcibly()
    }
