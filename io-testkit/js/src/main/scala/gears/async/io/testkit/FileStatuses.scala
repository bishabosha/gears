package gears.async.io
package testkit

import gears.async.Async
import gears.async.Future
import gears.async.streams.StreamApp.FileStatus

import java.io.IOException
import scala.scalajs.js
import scala.scalajs.js.annotation.JSImport
import scala.util.Failure
import scala.util.Success

/** What paths lead to, as a program's support tells it (`StreamApp.IoSupport.fileStatus`), on Scala.js: asked of Node's
  * `fs.stat`, which answers when the system has, and does not hold the event loop up meanwhile.
  */
object FileStatuses {
  @js.native
  @JSImport("node:fs", JSImport.Namespace)
  private object fs extends js.Object {
    def stat(path: String, told: js.Function2[js.Dynamic, js.Dynamic, Unit]): Unit = js.native
  }

  /** What `path` leads to, or `null` where it leads to nothing. */
  def of(path: String)(using Async): FileStatus | Null = {
    val answer = Future.Promise[Option[FileStatus]]()
    fs.stat(
      path,
      (failure, told) =>
        if js.isUndefined(failure) || failure == null then
          answer.complete(
            Success(
              Some(
                FileStatus(
                  told.isFile().asInstanceOf[Boolean],
                  told.isDirectory().asInstanceOf[Boolean],
                  told.size.asInstanceOf[Double].toLong,
                  told.mtimeMs.asInstanceOf[Double].toLong
                )
              )
            )
          )
        else
          // Nothing there, or through what is not a directory, as `file.txt/more` is.
          val code = failure.code.asInstanceOf[js.UndefOr[String]].getOrElse("")
          if code == "ENOENT" || code == "ENOTDIR" then answer.complete(Success(None))
          else answer.complete(Failure(new IOException(s"$path: ${failure.message}")))
    )
    answer.asFuture.await.orNull
  }
}
