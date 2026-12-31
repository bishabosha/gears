package gears.async.http.demo

import gears.async.Async
import gears.async.io.Io
import gears.async.io.IpStreams
import gears.async.io.RegularFiles
import gears.async.io.Resolving
import gears.async.streams.StreamApp

/** The HTTP demos, by their names: `server` (`Server`), which is also what is run where none is named, and `get`
  * (`Get`).
  */
object HttpDemo:

  def run(args: Seq[String])(using
      Io[IpStreams & Resolving & RegularFiles],
      StreamApp.IoSupport,
      Async.Spawn
  ): Unit = args match
    case "get" +: urls    => Get.run(urls)
    case "server" +: rest => Server.run(rest)
    case _                => Server.run(args)
