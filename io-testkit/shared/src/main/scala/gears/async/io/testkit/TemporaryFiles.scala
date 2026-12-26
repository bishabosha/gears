package gears.async.io
package testkit

import gears.async.Async
import gears.async.streams.Scope

/** Files of a program's own, as its support gives them (`StreamApp.IoSupport.temporaryFile`): made on the host as each
  * platform does, in a directory of their own, which is removed with them when the scope ends.
  */
object TemporaryFiles {

  /** The path of a file that is new and empty, and is there for as long as the scope. */
  def make()(using Scope, Async): String = {
    val dir = Scope.bracket(HostFiles.createTempDirectory("gears-"))(HostFiles.deleteDirectory(_))
    val path = dir.resolve("file")
    HostFiles.write(path, Array.emptyByteArray)
    path.toString
  }
}
