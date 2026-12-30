package gears.async.streams

import gears.async.Async

import java.nio.ByteBuffer
import java.nio.charset.Charset

import language.experimental.captureChecking
import language.experimental.separationChecking

object StreamApp:

  /** What a path leads to, as the system says of it: whether it is a file of bytes, or a directory, or neither, as a
    * device is; how many bytes are in it; and when it was last changed, in milliseconds since 1970 began. A link is
    * followed, and it is what it leads to that is told of: `real` is the path of that, from the root of the file
    * system, through no link and with nothing in it that is not a name (`..`), so that what is in a directory, and not
    * only reached through it, is what has a `real` that begins with the directory's.
    */
  final case class FileStatus(regular: Boolean, directory: Boolean, size: Long, modified: Long, real: String)

  trait IoSupport:
    val console: Console

    /** How the platform makes buffers for its backend's ops to read into and write from, as it does best: given a
      * capacity, a buffer of it, cleared. It may be called from any thread, and from several at once. The buffers are
      * for as long as the scope they were made in, and not to be used once it has ended, when their memory is freed.
      */
    def buffers()(using s: Scope^, a: Async^): Int ->{s} ByteBuffer

    /** A file of the program's own, new and empty, and where it is: a path to open it by (`files.file.open`), as often
      * as is wanted. It is there for as long as the scope, and is removed when the scope ends, with whatever was
      * written to it. Where it is made is the platform's to say, and no two that are asked for are the same file.
      * Support that has no files to give, as a program without a file system has none, fails whoever asks with an
      * `UnsupportedOperationException`.
      */
    def temporaryFile()(using s: Scope^, a: Async^): String =
      throw new UnsupportedOperationException("A file of the program's own is not to be had from this support")

    /** What `path` leads to, or `null` where it leads to nothing: asked of the system without holding up what runs the
      * program's futures. Support that has no files to tell of fails whoever asks with an
      * `UnsupportedOperationException`.
      */
    def fileStatus(path: String)(using a: Async^): FileStatus | Null =
      throw new UnsupportedOperationException("What a path leads to is not to be had from this support")

    trait Console:
      self: console.type =>
      def printLine(msg: String)(using Async^): Unit

      /** The program's standard input, its bytes as they are read, a read at a time, until its end: the lines of it are
        * `input.through(Text.decoding(charset)).through(Text.lines)`. There is one input, and what one reader of this
        * takes no other is given. A program that has no input, as a test has none, gives a stream that is empty.
        */
      def input: Stream[Bytes]^

      /** What the text of the input is in, as the platform says: by the locale the program was started in, where it has
        * one.
        */
      def charset: Charset
