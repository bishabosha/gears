package gears.async.io
package testkit

import gears.async.Async
import gears.async.streams.StreamApp.FileStatus

import java.io.IOException
import java.nio.file.Files
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.nio.file.attribute.BasicFileAttributes

/** What paths lead to, as a program's support tells it (`StreamApp.IoSupport.fileStatus`), on the JVM and Scala Native:
  * asked of `java.nio.file`, which blocks, as a blocking op of the backend's.
  */
object FileStatuses {

  /** What `path` leads to, or `null` where it leads to nothing. */
  def of(path: String)(using io: Io[Blocking], async: Async): FileStatus | Null = {
    val slot = Slot[Option[FileStatus]]()
    io.perform(io.ops.blocking(() => asked(path), slot))
    slot.clear().orNull
  }

  private def asked(path: String): Option[FileStatus] = {
    val at = Path.of(path)
    try {
      val told = Files.readAttributes(at, classOf[BasicFileAttributes])
      val real = at.toRealPath().toString
      Some(FileStatus(told.isRegularFile, told.isDirectory, told.size, told.lastModifiedTime.toMillis, real))
    } catch {
      case _: NoSuchFileException => None
      // Through what is not a directory, as `file.txt/more` is: nothing is there either.
      case e: IOException => if Files.exists(at) then throw e else None
    }
  }
}
