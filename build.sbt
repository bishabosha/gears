import org.scalajs.jsenv.nodejs.*
import org.scalajs.linker.interface.ESVersion
import sbtcrossproject.CrossPlugin.autoImport.{CrossType, crossProject}

scalaVersion := "3.10.1"

// A Scala Native nightly, if one is asked for in project/plugins.sbt, brings its libraries from the snapshot repository.
ThisBuild / resolvers ++= (if (sys.env.get("SCALA_NATIVE_NIGHTLY").contains("1")) Seq(Resolver.sonatypeCentralSnapshots)
                           else Nil)

// Which Scala Native the build uses is decided as its plugins load (project/plugins.sbt), from the environment of the
// JVM that loads them. `sbt` by default is a thin client of a server already running for the directory, an IDE's as
// likely as not, started without SCALA_NATIVE_NIGHTLY: the variable is then the client's alone, the build goes on with
// the release, and nothing says so. `sbt --server` is a JVM of its own, with the caller's environment. So it is checked
// here, where the two can be told apart.
Global / onLoad := {
  val before = (Global / onLoad).value
  (state: State) => {
    val asked = sys.env.get("SCALA_NATIVE_NIGHTLY").contains("1")
    val nightly = scala.scalanative.nir.Versions.current.contains("SNAPSHOT")
    if (asked != nightly)
      sys.error(
        s"SCALA_NATIVE_NIGHTLY is ${if (asked) "set" else "not set"}, but the build was made with Scala Native " +
          s"${scala.scalanative.nir.Versions.current}: run `sbt --server`, a JVM with this environment."
      )
    before(state)
  }
}

LocalRootProject / publish / skip := true

val MUnitFramework = new TestFramework("munit.Framework")

// Common publishing settings for all platforms.
organization := "ch.epfl.lamp"
homepage := Some(uri("https://lampepfl.github.io/gears"))
licenses := List(License.Apache2)
developers := List(
  Developer("natsukagami", "Natsu Kagami", "nki@fastmail.com", uri("https://github.com/natsukagami"))
)

lazy val root =
  crossProject(JSPlatform, JVMPlatform, NativePlatform)
    .crossType(CrossType.Full)
    .in(file("."))
    .settings(
      Seq(
        name := "Gears",
        publish / skip := false,
        versionScheme := Some("early-semver"),
        libraryDependencies += "org.scalameta" %% "munit" % "1.3.6" % Test,
        testFrameworks += MUnitFramework
      )
    )
    .jvmSettings(
      Seq(
        scalacOptions += "-release:21",
        threadedTests,
        // Reactive Streams' verification of `Stream.toPublisher` and `Stream.fromPublisher`.
        libraryDependencies += "org.reactivestreams" % "reactive-streams-tck-flow" % "1.0.4" % Test
      )
    )
    .nativeSettings(
      Seq(
        threadedTests,
        nativeConfig ~= { c =>
          c.withMultithreading(true)
        }
      )
    )
    .jsSettings(jsWasmSettings)
    .jsSettings(jsGlueModules)

// Tests that put threads where they want them, for the two platforms that have threads.
lazy val threadedTests =
  Test / unmanagedSourceDirectories += baseDirectory.value / ".." / "shared" / "src" / "test" / "scala-threads"

// Emit ES modules with the Wasm backend, run on Node.js 26+, which supports Wasm and JSPI, including the nested async
// stack fix.
lazy val jsWasmSettings = Seq(
  scalaJSLinkerConfig := {
    scalaJSLinkerConfig.value
      .withESFeatures(_.withESVersion(ESVersion.ES2022).withUseWebAssembly(true))
      .withWasmFeatures(_.withUseJSPI(true)) // enable js.async/js.await
      .withModuleKind(ModuleKind.ESModule) // required by the Wasm backend
  },
  // Without it, Node 26 (26.0.0 and 26.15.0) ends some test runs with "SuspendError: trying to suspend JS frames", at
  // a plain await on a stack that is all Wasm: which run depends on the layout of the code.
  jsEnv := Def.uncached(nodeWith("--experimental-wasm-growable-stacks"))
)

// Turns each `src/main/js/<package>/<Name>.mjs` into a constant `<Name>Module.Address` in that package: the file as a
// `data:` URL, for `@JSImport`. A library cannot ship a file beside what its user links, so the address carries the
// source. In such a file, a comment is a `//` line of its own, and no string spans lines.
lazy val jsGlueModules = Seq(
  Compile / sourceGenerators += Def.task {
    val from = (Compile / sourceDirectory).value / "js"
    val to = (Compile / sourceManaged).value / "glue"
    val root = (ThisBuild / baseDirectory).value
    // Escapes what a URL or a Scala string would read as its own.
    def escaped(text: String): String =
      text
        .getBytes("UTF-8")
        .map { byte =>
          val c = (byte & 0xff).toChar
          if (c < ' ' || c > '~' || "?#%\"\\".indexOf(c) >= 0) f"%%${byte & 0xff}%02X" else c.toString
        }
        .mkString
    // Drops comment lines and indentation.
    def source(file: File): String =
      IO.readLines(file).map(_.trim).filterNot(line => line.isEmpty || line.startsWith("//")).mkString("\n")
    (from ** "*.mjs").pair(Path.relativeTo(from)).sortBy(_._2).map { case (file, path) =>
      val parts = path.split("[/\\\\]").toList
      val pack = parts.init
      val name = parts.last.stripSuffix(".mjs")
      val address =
        ("data:text/javascript," + escaped(source(file))).grouped(100).map(p => s"\"$p\"").mkString(" +\n      ")
      val out = pack.foldLeft(to)(_ / _) / s"${name}Module.scala"
      val where = IO.relativize(root, file).getOrElse(file.getPath).replace('\\', '/')
      IO.write(
        out,
        s"""package ${pack.mkString(".")}
           |
           |/** Generated from `$where`. */
           |private[${pack.last}] object ${name}Module {
           |  final val Address =
           |    $address
           |}
           |""".stripMargin
      )
      out
    }
  }.taskValue
)

/** Node, as tests and programs are run on it, with `stacks` saying what the stacks that code suspends on are. */
def nodeWith(stacks: String): NodeJSEnv =
  new NodeJSEnv(NodeJSEnv.Config().withArgs(List("--stack-size=204800", stacks)))

// Tapir's server is the one suite that stacks that grow do not do for: on Node 26.15.0 it ends with "RangeError:
// Maximum call stack size exceeded", five frames into a future that has just begun, whatever the logic of the endpoint
// asked is. With stacks that do not grow it passes or ends with "SuspendError" by their size and by what the suite is:
// as it was first written it passed at 16 MB, and with a test more it does not at 16 MB and does at 4 MB and at 64 MB.
// With a test more again it does not at 32 MB, 64 MB or 128 MB, and does at 4 MB and at 8 MB.
// At 4 MB it then ended that way in two runs of ten with nothing of the suite changed; at 8 MB in none of ten.
// With the server changed again (it stops listening when it stops, and more), 8 MB ended that way in six runs of ten
// here and in two of ten for sttp's suite, which this server serves. Of ten runs each then, for this suite and for
// sttp's: 0.5 MB, none and ten passed; 2 MB, six and eight; 6 MB, ten and twenty of twenty; 12 MB, none and none. So
// it is 6 MB, and no size is known to be right for a reason.
// `tlsJS` in turn does not pass at 16 MB, so the size is this project's only, and is one to change when the suite
// starts to end that way again.
// Since bodies are written 64 KB at a time (2026-12-18) the suite of `http` itself ends the same way with stacks that
// grow ("RangeError", nine frames deep, in its HTTP/2 suite), and tapir's with "SuspendError" at 6 MB in six runs of
// eight. At 12 MB `http` passed 14 of 14, tapir 8 of 8 and sttp 8 of 8; at 16 MB each 8 of 8.
// Since 2026-12-24 `http` ends that way at 12 MB in about half its runs, at 10 MB in two of three and at 14 MB in two
// of five. At 16 MB it passed eight of eight, and then one in six of the three projects' runs together did not.
lazy val jsFixedStacks = Seq(jsEnv := Def.uncached(nodeWith("--wasm-stack-switching-stack-size=16384")))

// gears' I/O interface lives in the core project, in `gears.async.io` (shared, so every platform has it), with what a
// backend shares in `gears.async.io.internal` and the runner, `Io.run`, per platform. Backends live in projects of
// their own, each in a subpackage of `gears.async.io`, which is what lets them reach what the interface keeps
// `private[io]`.

val munit = "org.scalameta" %% "munit" % "1.3.6"

val mainargs = "com.lihaoyi" %% "mainargs" % "0.7.8"

// What every backend is checked against, published beside the core so that a backend written elsewhere can check
// itself against the same contracts: the contract suites (`gears.async.io.testkit`), `BufferArena`, buffers each
// platform allocates, the gears demos (`gears.io.demos`) and `SimpleIO`, with `SimpleIOChecks`, in `gears.io.testkit`.
// The demos and `SimpleIO` live outside `gears.async`, so they see only the public `gears.async.io` interface. Each
// takes the `Io` and `Async` it runs with, and a backend's demo application is what starts their runs. Built for every platform
// the core is, though only the JVM has a backend to run them on yet.
lazy val ioTestkit =
  crossProject(JSPlatform, JVMPlatform, NativePlatform)
    .crossType(CrossType.Full)
    .in(file("io-testkit"))
    .settings(
      name := "gears-io-testkit",
      publish / skip := false,
      versionScheme := Some("early-semver"),
      libraryDependencies ++= Seq(munit, mainargs),
      testFrameworks += MUnitFramework
    )
    .jvmSettings(scalacOptions += "-release:21")
    .nativeSettings(nativeConfig ~= { _.withMultithreading(true) })
    .jsSettings(jsWasmSettings)
    .dependsOn(root)

// The reference backend: the semantics of the interface on the JDK's channels, over a plain selector poll, with no
// regard for speed. It is what the contracts are checked against, not a backend to deploy.
lazy val ioReference =
  (project in file("io-reference"))
    .settings(
      publish / skip := true,
      scalacOptions += "-release:21",
      libraryDependencies += munit % Test,
      testFrameworks += MUnitFramework,
      Test / fork := true
    )
    .dependsOn(root.jvm, ioTestkit.jvm % Test)

// The reference backend's demo application: the testkit's gears demos over it, as `ioReferenceDemos/run <command>`.
lazy val ioReferenceDemos =
  (project in file("io-reference/demos"))
    .settings(
      publish / skip := true,
      scalacOptions += "-release:21",
      Compile / mainClass := Some("referencedemos.ReferenceDemos"),
      run / fork := true,
      testFrameworks += MUnitFramework,
      Test / fork := true
    )
    .dependsOn(ioReference, ioTestkit.jvm)

// The backends that run a program over the event queue of their platform (`io-poller`): on the JVM the JDK's channels
// over selectors (`gears.async.io.nio`), on Scala Native the system's own event queue (`gears.async.io.eventpolling`),
// kqueue on macOS and FreeBSD and epoll on Linux, and on Scala.js Node's event loop (`gears.async.io.node`), for
// programs linked to WebAssembly, which suspend with JSPI. `shared` is what all three have in common, and
// `jvm-native` what the two with threads do besides: the pool of workers, their inboxes, and what waits on them.
lazy val ioPoller =
  crossProject(JSPlatform, JVMPlatform, NativePlatform)
    .crossType(CrossType.Full)
    .in(file("io-poller"))
    .settings(
      name := "gears-io-poller",
      publish / skip := false,
      versionScheme := Some("early-semver"),
      libraryDependencies += munit % Test,
      testFrameworks += MUnitFramework
    )
    .jsSettings(jsWasmSettings)
    .jsSettings(jsGlueModules)
    .jsSettings(
      // One event loop runs every suite: run together, their timers would be measured against each other's work.
      Test / parallelExecution := false
    )
    .jvmSettings(
      scalacOptions += "-release:21",
      Test / fork := true,
      // For `NioPoolBackend`, whose pool carries the virtual threads.
      Test / javaOptions += "--add-opens=java.base/java.lang=ALL-UNNAMED"
    )
    .nativeSettings(
      scalacOptions += "-release:21",
      // The tests of one poller's own, which name it and so link its system calls: only on a system that has them.
      Test / unmanagedSourceDirectories += {
        val linux = sys.props.getOrElse("os.name", "").toLowerCase.contains("linux")
        (Test / sourceDirectory).value / (if (linux) "scala-epoll" else "scala-kqueue")
      },
      Test / fork := false,
      Test / logBuffered := false,
      Test / logLevel := Level.Info,
      Test / testOptions += Tests.Argument(
        MUnitFramework,
        "--logger=sbt",
        "--log=info",
        "-F"
      ),
      // MUnit 1.3.6's JS/Native reporter omits stack traces; the test events still carry them.
      Test / testListeners += {
        val log = streams.value.log
        new TestReportListener {
          private def printFailure(failure: Throwable): Unit = {
            val trace = new java.io.StringWriter()
            failure.printStackTrace(new java.io.PrintWriter(trace))
            log.error(trace.toString)
          }

          override def startGroup(name: String): Unit = ()

          override def testEvent(event: TestEvent): Unit =
            event.detail.foreach { result =>
              if (result.status() == sbt.testing.Status.Failure || result.status() == sbt.testing.Status.Error)
                if (result.throwable().isDefined) printFailure(result.throwable().get)
            }

          override def endGroup(name: String, failure: Throwable): Unit = printFailure(failure)

          override def endGroup(name: String, result: sbt.protocol.testing.TestResult): Unit = ()
        }
      }
    )
    .dependsOn(root, ioTestkit % Test)

// The backends' demo applications: the testkit's gears demos over them, as `ioPollerDemosJVM/run <command>` and
// `ioPollerDemosNative/run <command>`. The Node.js one is linked with `ioPollerDemosJS/fastLinkJS` and run as
// `node <linked>/main.js <command>`, since Scala.js's `run` passes a program no arguments.
lazy val ioPollerDemos =
  crossProject(JSPlatform, JVMPlatform, NativePlatform)
    .crossType(CrossType.Full)
    .in(file("io-poller/demos"))
    .settings(publish / skip := true, testFrameworks += MUnitFramework)
    .jsSettings(jsWasmSettings)
    .jsSettings(
      scalaJSUseMainModuleInitializer := true,
      Compile / mainClass := Some("nodedemos.NodeDemos"),
      linkedDemos(Def.task {
        val linked = (Compile / fastLinkJS).value
        (Compile / fastLinkJS / scalaJSLinkerOutputDirectory).value / "main.js"
      })
    )
    .jvmSettings(
      scalacOptions += "-release:21",
      run / fork := true,
      Test / fork := true,
      Compile / mainClass := Some("niodemos.NioDemos"),
      // For `--backend nio-pool`.
      run / javaOptions += "--add-opens=java.base/java.lang=ALL-UNNAMED"
    )
    .nativeSettings(
      scalacOptions += "-release:21",
      run / fork := true,
      Compile / mainClass := Some("eventpollingdemos.EventPollingDemos"),
      linkedDemos(Def.task(fileConverter.value.toPath((Compile / nativeLink).value).toFile))
    )
    .dependsOn(ioPoller, ioTestkit)

// TLS for the streams' connections (`gears.async.tls`): a connection secured is a connection, over the one it was made
// of, so it needs no backend. The TLS itself is a library's, bound per platform: on the JVM the JDK's own, through
// `SSLEngine`, on Node.js its `node:tls`, over a stream of ours, and on Scala Native OpenSSL 3 or 4, through C of its
// own (`gears_tls.c`) that is compiled against the headers installed where the program is linked.
//
// Where those are is the machine's, and `opensslRoot` says: `OPENSSL_ROOT` if it is set, else where Homebrew keeps the
// OpenSSL it has as its default, else nowhere, which leaves it to the compiler's own search path, as on a Linux
// distribution. `tlsNativeLinking` is the setting that builds against it, for this project and for any that links it
// into a program: its paths go before every other, Scala Native's own among them, which name Homebrew's shared
// directories, where whichever OpenSSL was installed last is found.
//
// `tlsNativeOpenssl 3` and `tlsNativeOpenssl 4` run the Native tests against the OpenSSL of that major version, found
// under `OPENSSL3_ROOT` or `OPENSSL4_ROOT`, or where Homebrew keeps `openssl@3` or `openssl@4`, or else on the
// compiler's own path: the glue refuses to compile against any other major than the one it is told to expect.
lazy val opensslRoot = settingKey[Option[File]]("Where the OpenSSL that Native TLS is built against is installed.")
lazy val opensslMajor = settingKey[Option[Int]]("The major version of OpenSSL that Native TLS must be built against.")

def opensslInstalled(names: String*): Option[File] =
  (for (name <- names; prefix <- Seq("/opt/homebrew/opt", "/usr/local/opt")) yield file(prefix) / name)
    .find(root => (root / "include" / "openssl" / "ssl.h").exists)

lazy val defaultOpensslRoot: Option[File] =
  sys.env.get("OPENSSL_ROOT").map(file).orElse(opensslInstalled("openssl", "openssl@4", "openssl@3"))

def opensslOfMajor(major: Int): Option[File] =
  sys.env.get(s"OPENSSL${major}_ROOT").map(file).orElse(opensslInstalled(s"openssl@$major"))

ThisBuild / opensslRoot := defaultOpensslRoot
ThisBuild / opensslMajor := None

Global / commands += Command.single("tlsNativeOpenssl") { (state, version) =>
  val major = version.trim.toInt
  def written(root: Option[File]): String = root.map(root => s"""Some(file("$root"))""").getOrElse("None")
  s"set ThisBuild / opensslRoot := ${written(opensslOfMajor(major))}" ::
    s"set ThisBuild / opensslMajor := Some($major)" ::
    "tlsNative/testFull" ::
    s"set ThisBuild / opensslRoot := ${written(defaultOpensslRoot)}" ::
    "set ThisBuild / opensslMajor := None" ::
    state
}

lazy val tlsNativeLinking = nativeConfig := {
  val config = nativeConfig.value
  val root = (ThisBuild / opensslRoot).value
  val expected = (ThisBuild / opensslMajor).value.map(major => s"-DGEARS_TLS_OPENSSL_MAJOR=$major")
  config
    .withMultithreading(true)
    .withCompileOptions(root.map(root => s"-I${root / "include"}").toSeq ++ expected ++ config.compileOptions)
    .withLinkingOptions(root.map(root => s"-L${root / "lib"}").toSeq ++ config.linkingOptions)
}

lazy val tls =
  crossProject(JSPlatform, JVMPlatform, NativePlatform)
    .crossType(CrossType.Full)
    .in(file("tls"))
    .settings(
      name := "gears-tls",
      publish / skip := true,
      libraryDependencies += munit % Test,
      testFrameworks += MUnitFramework
    )
    .jsSettings(jsWasmSettings)
    .jsSettings(Test / parallelExecution := false) // one event loop runs every suite
    .jvmSettings(scalacOptions += "-release:21", Test / fork := true)
    .nativeSettings(tlsNativeLinking)
    // Tested in memory, and over real sockets: a backend of the platform's, and the testkit's buffers.
    .dependsOn(root, ioPoller % Test, ioTestkit % Test)

// HTTP over the streams' connections, plain or secured (`http`): messages, HTTP/1.1, a server and a client, with
// nothing of another library's. What follows it adapts it to sttp's client and tapir's server, which both take
// gears' capability as their effect (`Async ?=> X`, in `http-direct`).
lazy val http =
  crossProject(JSPlatform, JVMPlatform, NativePlatform)
    .crossType(CrossType.Full)
    .in(file("http"))
    .settings(
      name := "gears-http",
      publish / skip := true,
      libraryDependencies += munit % Test,
      testFrameworks += MUnitFramework
    )
    .jsSettings(jsWasmSettings)
    .jsSettings(jsFixedStacks)
    .jsSettings(Test / parallelExecution := false) // one event loop runs every suite
    .jvmSettings(scalacOptions += "-release:21", Test / fork := true)
    .nativeSettings(tlsNativeLinking)
    .dependsOn(tls % "compile->compile;test->test", ioPoller % Test, ioTestkit % Test)

// A server of HTTP that runs until the process is told to end, and clients: `httpDemoJVM/run server [port]`,
// `httpDemoJVM/run get <url>...` and `httpDemoJVM/run talk <url> [message]...`, of a web socket. The same of
// `httpDemoNative`, and for Node.js `httpDemoJS/fastLinkJS` and `node <linked>/main.js <command>`.
lazy val httpDemo =
  crossProject(JSPlatform, JVMPlatform, NativePlatform)
    .crossType(CrossType.Full)
    .in(file("http/demo"))
    .settings(
      publish / skip := true,
      Compile / mainClass := Some("gears.async.http.demo.HttpDemoMain")
    )
    .jsSettings(jsWasmSettings)
    .jsSettings(scalaJSUseMainModuleInitializer := true)
    .jvmSettings(scalacOptions += "-release:21", Compile / run / fork := true)
    .nativeSettings(scalacOptions += "-release:21", tlsNativeLinking)
    .dependsOn(http, ioPoller, ioTestkit)

lazy val httpAdapter = Seq(
  publish / skip := true,
  libraryDependencies += munit % Test,
  testFrameworks += MUnitFramework
)

// What HTTP costs: a server and a client of `http` in one program, over the loopback, each scenario timed
// (`http/bench`): `httpBenchJVM/run`, `httpBenchNative/run`, and for Node.js `httpBenchJS/fullLinkJS` and
// `node --wasm-stack-switching-stack-size=6144 <linked>/main.js`.
lazy val httpBench =
  crossProject(JSPlatform, JVMPlatform, NativePlatform)
    .crossType(CrossType.Full)
    .in(file("http/bench"))
    .settings(
      publish / skip := true,
      Compile / mainClass := Some("gears.async.http.bench.BenchMain")
    )
    .jsSettings(jsWasmSettings)
    .jsSettings(scalaJSUseMainModuleInitializer := true)
    .jvmSettings(
      scalacOptions += "-release:21",
      run / fork := true,
      run / javaOptions ++= Seq("-Xms1g", "-Xmx1g")
    )
    .nativeSettings(
      scalacOptions += "-release:21",
      tlsNativeLinking,
      nativeConfig ~= { config =>
        config
          .withMode(scala.scalanative.build.Mode.releaseFast)
          .withLinkingOptions(config.linkingOptions ++ Seq("-lssl", "-lcrypto"))
      }
    )
    .dependsOn(http, ioPoller, ioTestkit)

lazy val httpDirect =
  crossProject(JSPlatform, JVMPlatform, NativePlatform)
    .crossType(CrossType.Pure)
    .in(file("http-direct"))
    .settings(httpAdapter)
    .settings(name := "gears-http-direct", libraryDependencies += "com.softwaremill.sttp.shared" %% "core" % "1.6.0")
    .jsSettings(jsWasmSettings)
    .jsSettings(adapterFiles("scala-js"))
    .jvmSettings(scalacOptions += "-release:21")
    .jvmSettings(adapterFiles("scala-jvm-native"))
    .nativeSettings(adapterFiles("scala-jvm-native"))
    .dependsOn(root)

// What a file is to tapir and to sttp is not one thing: the system's on the JVM and Scala Native, JavaScript's on
// Scala.js. What the adapters do with one is in a directory for each, of what they are and of their tests.
def adapterFiles(dir: String) = Seq(
  Compile / unmanagedSourceDirectories += baseDirectory.value / ".." / "src" / "main" / dir,
  Test / unmanagedSourceDirectories += baseDirectory.value / ".." / "src" / "test" / dir
)

lazy val httpTapir =
  crossProject(JSPlatform, JVMPlatform, NativePlatform)
    .crossType(CrossType.Pure)
    .in(file("http-tapir"))
    .settings(httpAdapter)
    .settings(
      name := "gears-http-tapir",
      libraryDependencies += "com.softwaremill.sttp.tapir" %% "tapir-server" % "1.14.2"
    )
    .jsSettings(jsWasmSettings)
    .jsSettings(jsFixedStacks)
    .jsSettings(Test / parallelExecution := false)
    .jsSettings(adapterFiles("scala-js"))
    .jvmSettings(scalacOptions += "-release:21", Test / fork := true)
    .jvmSettings(adapterFiles("scala-jvm-native"))
    .nativeSettings(tlsNativeLinking)
    .nativeSettings(adapterFiles("scala-jvm-native"))
    .dependsOn(http % "compile->compile;test->test", httpDirect)

// Tapir's own suite for its servers (`tapir-server-tests`), run against this one on the JVM, which is where tapir
// has it: `httpTapirServerTests/testFull`. It is scalatest's, and asks with sttp's client over cats-effect.
lazy val httpTapirServerTests =
  project
    .in(file("http-tapir/server-tests"))
    .settings(
      publish / skip := true,
      scalacOptions += "-release:21",
      Test / fork := true,
      Test / parallelExecution := false,
      libraryDependencies += "com.softwaremill.sttp.tapir" %% "tapir-server-tests" % "1.14.2" % Test
    )
    .dependsOn(httpTapir.jvm % "test->test")

// Tapir's example of a web socket beside a plain endpoint (`WebSocketNettySyncServer`), over gears, for each platform:
// `httpTapirDemoJVM/run [port]`.
lazy val httpTapirDemo =
  crossProject(JSPlatform, JVMPlatform, NativePlatform)
    .crossType(CrossType.Full)
    .in(file("http-tapir/demo"))
    .settings(
      publish / skip := true,
      Compile / mainClass := Some("gears.async.http.tapirserver.demo.WebSocketServerMain")
    )
    .jsSettings(jsWasmSettings)
    .jsSettings(jsFixedStacks)
    .jsSettings(scalaJSUseMainModuleInitializer := true)
    .jvmSettings(scalacOptions += "-release:21", Compile / run / fork := true)
    .nativeSettings(scalacOptions += "-release:21", tlsNativeLinking)
    .dependsOn(httpTapir, ioPoller, ioTestkit)

lazy val httpSttp =
  crossProject(JSPlatform, JVMPlatform, NativePlatform)
    .crossType(CrossType.Pure)
    .in(file("http-sttp"))
    .settings(httpAdapter)
    .settings(
      name := "gears-http-sttp",
      libraryDependencies += "com.softwaremill.sttp.client4" %% "core" % "4.1.5"
    )
    .jsSettings(jsWasmSettings)
    .jsSettings(jsFixedStacks) // its suite is served by tapir's server, and ends as that one's does
    .jsSettings(Test / parallelExecution := false)
    .jsSettings(adapterFiles("scala-js"))
    .jvmSettings(scalacOptions += "-release:21", Test / fork := true)
    .jvmSettings(adapterFiles("scala-jvm-native"))
    .nativeSettings(tlsNativeLinking)
    .nativeSettings(adapterFiles("scala-jvm-native"))
    // Tested against tapir's server: a request sent with one is answered by the other.
    .dependsOn(http % "compile->compile;test->test", httpDirect, httpTapir % Test)

// A client written with sttp, of the server that is tapir's example (`httpTapirDemo`), for each platform:
// `httpSttpDemoJVM/run [url] [name]...`.
lazy val httpSttpDemo =
  crossProject(JSPlatform, JVMPlatform, NativePlatform)
    .crossType(CrossType.Full)
    .in(file("http-sttp/demo"))
    .settings(
      publish / skip := true,
      Compile / mainClass := Some("gears.async.http.sttpclient.demo.GreetMain")
    )
    .jsSettings(jsWasmSettings)
    .jsSettings(jsFixedStacks)
    .jsSettings(scalaJSUseMainModuleInitializer := true)
    .jvmSettings(scalacOptions += "-release:21", Compile / run / fork := true)
    .nativeSettings(scalacOptions += "-release:21", tlsNativeLinking)
    .dependsOn(httpSttp, ioPoller, ioTestkit)

// The platforms' TLS against each other (`tls/interop`): one program, a TLS server or a client of one, built for each
// platform, and a suite on the JVM that runs every pair of them as processes, which `tlsInteropJVM/testFull` does. The
// suite is told how each is run by the build, which is what links them.
lazy val tlsInterop =
  crossProject(JSPlatform, JVMPlatform, NativePlatform)
    .crossType(CrossType.Full)
    .in(file("tls/interop"))
    .settings(
      publish / skip := true,
      Compile / mainClass := Some("gears.async.tls.interop.InteropMain")
    )
    .jsSettings(jsWasmSettings)
    .jsSettings(scalaJSUseMainModuleInitializer := true)
    .jvmSettings(
      scalacOptions += "-release:21",
      libraryDependencies += munit % Test,
      testFrameworks += MUnitFramework,
      Test / fork := true
    )
    .nativeSettings(scalacOptions += "-release:21", tlsNativeLinking)
    // The tests' certificates and buffers are what the program uses, and a backend of each platform's.
    .dependsOn(tls % "compile->test", ioPoller, ioTestkit)

lazy val tlsInteropJVM = tlsInterop.jvm.settings(
  Test / javaOptions ++= Def.uncached {
    // Where the build's files really are: it names them from roots of its own.
    val converter = fileConverter.value
    def real(named: String): String =
      converter.toPath(xsbti.VirtualFileRef.of(named.takeWhile(_ != '>'))).toString // a name may end in a hash
    val classpath =
      (Compile / fullClasspath).value.map(entry => real(entry.data.toString)).mkString(java.io.File.pathSeparator)
    val binary = real((tlsInterop.native / Compile / nativeLink).value.toString)
    val linked = file(real((tlsInterop.js / Compile / fastLinkJS / scalaJSLinkerOutputDirectory).value.toString))
    (tlsInterop.js / Compile / fastLinkJS).value
    Seq(
      s"-Dinterop.jvm.classpath=$classpath",
      s"-Dinterop.native.binary=$binary",
      s"-Dinterop.js.main=${linked / "main.js"}",
      s"-Dinterop.node=${sys.env.getOrElse("NODE", "node")}"
    )
  }
)

// A chat over TLS (`tls/chat`): one program, a server that is a room or a client of it, built for each platform, as
// `tlsChatJVM/run server [[host:]port]` and `tlsChatJVM/run client [host:]port`, `tlsChatNative/run`, and for Node.js
// `tlsChatJS/fastLinkJS` and `node <linked>/main.js`.
lazy val tlsChat =
  crossProject(JSPlatform, JVMPlatform, NativePlatform)
    .crossType(CrossType.Full)
    .in(file("tls/chat"))
    .settings(
      publish / skip := true,
      Compile / mainClass := Some("gears.async.tls.chat.ChatMain")
    )
    .jsSettings(jsWasmSettings)
    .jsSettings(scalaJSUseMainModuleInitializer := true)
    .jvmSettings(
      scalacOptions += "-release:21",
      libraryDependencies += munit % Test,
      testFrameworks += MUnitFramework,
      Compile / run / fork := true,
      Compile / run / connectInput := true
    )
    .nativeSettings(scalacOptions += "-release:21", tlsNativeLinking)
    // The tests' certificate and buffers are what the program uses, and a backend of each platform's.
    .dependsOn(tls % "compile->test", ioPoller, ioTestkit)

// Generates `LinkedDemos.path`, the linked demo application's location, for its tests to run it as a separate process
// (`TerminationContract`).
def linkedDemos(linked: Def.Initialize[Task[File]]) =
  Test / sourceGenerators += Def.task {
    val pack = (Compile / mainClass).value.get.split('.').init.mkString(".")
    val out = (Test / sourceManaged).value / "LinkedDemos.scala"
    val path = linked.value.getAbsolutePath.replace("\\", "\\\\")
    IO.write(out, s"package $pack\n\nobject LinkedDemos {\n  val path = \"$path\"\n}\n")
    Seq(out)
  }.taskValue

// The bench: scenarios over every capability (`io-bench/shared`), run over this branch's backends, the JVM's
// (`ioCapBenchJVM/run`) and the native one (`ioCapBenchNative/nativeLink`), and by `io-bench/compare` over another branch's too.
// With `SCALA_NATIVE_NIGHTLY=1` the native one is linked with a Scala Native nightly (see project/plugins.sbt).
lazy val ioCapBench =
  crossProject(JSPlatform, JVMPlatform, NativePlatform)
    .crossType(CrossType.Full)
    .in(file("io-bench"))
    .settings(
      publish / skip := true,
      Compile / mainClass := Some("gears.async.io.bench.BenchMain")
    )
    // Linked with `ioCapBenchJS/fullLinkJS` and run as `node --stack-size=204800 <linked>/main.js <arguments>`.
    .jsSettings(jsWasmSettings)
    .jsSettings(scalaJSUseMainModuleInitializer := true)
    .jvmSettings(
      scalacOptions += "-release:21",
      run / fork := true,
      run / javaOptions ++= Seq("-Xms1g", "-Xmx1g", "--add-opens=java.base/java.lang=ALL-UNNAMED")
    )
    .nativeSettings(
      scalacOptions += "-release:21",
      nativeConfig ~= { _.withMultithreading(true).withMode(scala.scalanative.build.Mode.releaseFast) }
    )
    .dependsOn(ioPoller)

// Gears' streams and Ox's flows, each as the other (`streams-ox`): for the platforms Ox is on, which have threads.
lazy val streamsOx =
  crossProject(JVMPlatform, NativePlatform)
    .crossType(CrossType.Pure)
    .in(file("streams-ox"))
    .settings(
      name := "gears-streams-ox",
      publish / skip := true,
      libraryDependencies ++= Seq("com.softwaremill.ox" %% "core" % "1.1.2", munit % Test),
      testFrameworks += MUnitFramework
    )
    .jvmSettings(scalacOptions += "-release:21", Test / fork := true)
    .nativeSettings(nativeConfig ~= { _.withMultithreading(true) })
    .dependsOn(root)

// Gears' streams as publishers of Reactive Streams' own interfaces, and those as streams (`streams-reactive`). The
// interfaces are the JDK's `java.util.concurrent.Flow` under another name, which the core has: so this is only the
// adapters between the two, for the JVM, where the library is.
lazy val streamsReactive =
  project
    .in(file("streams-reactive"))
    .settings(
      name := "gears-streams-reactive",
      publish / skip := true,
      scalacOptions += "-release:21",
      Test / fork := true,
      libraryDependencies ++= Seq("org.reactivestreams" % "reactive-streams" % "1.0.4", munit % Test),
      testFrameworks += MUnitFramework
    )
    .dependsOn(root.jvm)

// A board of notes that those who look at it share (`http-tapir/board`): tapir's endpoints served by `GearsServer`,
// asked by sttp's client over `GearsBackend`, and by a page of the server's own in a browser. One program, a server
// or a client of one: `httpBoardJVM/run serve`, `httpBoardNative/run serve`, and for Node.js `httpBoardJS/fastLinkJS`
// and `node <linked>/main.js serve`. See `http-tapir/board/README.md`.
lazy val boardPage = Def.task {
  // The page the board gives a browser (`http-tapir/board/web`), as text in the program: so that the server is one
  // program on every platform, with nothing beside it to be found when it runs.
  val web = (ThisBuild / baseDirectory).value / "http-tapir" / "board" / "web"
  def literal(text: String): String =
    text
      .grouped(4000) // a constant of the JVM's holds 65535 bytes at the most
      .map(_.flatMap {
        case '"'                     => "\\\""
        case '\\'                    => "\\\\"
        case '\n'                    => "\\n"
        case c if c < ' ' || c > '~' => f"\\u${c.toInt}%04x"
        case c                       => c.toString
      })
      .map(part => s"\"$part\"")
      .mkString("Seq(", ",\n      ", ").mkString")
  val files = Seq("html" -> "index.html", "script" -> "app.js", "style" -> "style.css")
  val members = files.map((name, file) => s"  val $name: String =\n    ${literal(IO.read(web / file))}")
  val out = (Compile / sourceManaged).value / "gears" / "async" / "http" / "board" / "Page.scala"
  IO.write(
    out,
    s"package gears.async.http.board\n\n/** Made by the build of `http-tapir/board/web`. */\nobject Page:\n${members.mkString("\n")}\n"
  )
  Seq(out)
}

lazy val httpBoard =
  crossProject(JSPlatform, JVMPlatform, NativePlatform)
    .crossType(CrossType.Full)
    .in(file("http-tapir/board"))
    .settings(
      publish / skip := true,
      Compile / mainClass := Some("gears.async.http.board.BoardMain"),
      libraryDependencies ++= Seq(
        "com.softwaremill.sttp.tapir" %% "tapir-json-upickle" % "1.14.2",
        "com.softwaremill.sttp.tapir" %% "tapir-sttp-client4" % "1.14.2",
        munit % Test
      ),
      testFrameworks += MUnitFramework,
      Compile / sourceGenerators += boardPage.taskValue
    )
    .jsSettings(jsWasmSettings)
    // Of its own size: at that of `jsFixedStacks` its suite ends with "SuspendError" in every run.
    .jsSettings(jsEnv := Def.uncached(nodeWith("--wasm-stack-switching-stack-size=6144")))
    .jsSettings(scalaJSUseMainModuleInitializer := true, Test / parallelExecution := false)
    .jvmSettings(scalacOptions += "-release:21", Compile / run / fork := true, Test / fork := true)
    .nativeSettings(scalacOptions += "-release:21", tlsNativeLinking)
    .dependsOn(http % "compile->compile;test->test", httpTapir, httpSttp, ioPoller, ioTestkit)
