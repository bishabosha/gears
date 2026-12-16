package gears.async.io.nio

import gears.async.io.Io

import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters.*

/** A program that waits, for a process to be told to end while it runs: it says when it has begun, when it has unwound,
  * and, as it must not, when its run has returned.
  */
object TerminationProbe:
  def main(args: Array[String]): Unit =
    try
      Io.run(using NioBackend):
        try
          println("ready")
          summon[Io[?]].sleep(600000)
          println("slept")
        finally println("unwound")
    finally println("returned")
    println("went on")

/** A process that is told to end cancels the programs it runs, and ends when they have unwound (`Termination`). */
class TerminationSuite extends munit.FunSuite:

  // What this suite's classes are loaded from: by the loaders that loaded them, as the build runs a suite, and by the
  // JVM's own class path, as it is run otherwise.
  private def classpath: String =
    def loaders(loader: ClassLoader | Null): List[ClassLoader] =
      if loader == null then Nil else loader :: loaders(loader.getParent)
    val loaded = loaders(getClass.getClassLoader).flatMap {
      case urls: java.net.URLClassLoader => urls.getURLs.toList.map(url => java.nio.file.Path.of(url.toURI).toString)
      case _                             => Nil
    }
    (loaded :+ System.getProperty("java.class.path")).distinct.mkString(java.io.File.pathSeparator)

  test("a process that is told to end cancels its program, which unwinds and does not return") {
    val launcher = java.nio.file.Path.of(System.getProperty("java.home"), "bin", "java").toString
    val command = List(launcher, "-cp", classpath, "gears.async.io.nio.TerminationProbe")
    // What it says goes to a file: a process that has been told to end is no longer read from.
    val said = java.nio.file.Files.createTempFile("gears-termination", ".txt")
    def lines = java.nio.file.Files.readAllLines(said).asScala.toList
    val process = new ProcessBuilder(command.asJava).redirectErrorStream(true).redirectOutput(said.toFile).start()
    try
      val began = System.nanoTime()
      while lines.isEmpty && process.isAlive && System.nanoTime() - began < 20000000000L do Thread.sleep(20)
      assertEquals(lines, List("ready"))
      val told = System.nanoTime()
      process.destroy() // which asks it to end, as `SIGTERM` does
      assert(process.waitFor(20, TimeUnit.SECONDS), "the process did not end")
      val took = (System.nanoTime() - told) / 1000000
      assertEquals(lines, List("ready", "unwound"))
      assertEquals(process.exitValue(), 143)
      assert(took < 10000, s"it took $took ms to end")
    finally
      process.destroyForcibly()
      java.nio.file.Files.deleteIfExists(said): Unit
  }
