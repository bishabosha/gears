package gears.async.streams

import gears.async.Async

import java.nio.ByteBuffer
import java.nio.charset.Charset

import language.experimental.captureChecking

object StreamApp:

  /** What the system sends a program to have it end: from the terminal it runs in (`Interrupt`, which Ctrl-C sends),
    * from whoever manages it (`Terminate`), or as its terminal goes away (`Hangup`).
    */
  enum Signal:
    case Interrupt, Terminate, Hangup

  trait IoSupport:
    val console: Console

    /** The signals sent to the program, of those named, as they arrive, for as long as the scope: while it is open they
      * do not end the program, as they would, and are the program's to act on, which is most often to stop what it is
      * doing in good order (`Shutdown`). When the scope ends they do again what they did before.
      *
      * They are listened for by one at a time in a program: a second that asks while the first's scope is open fails
      * with an `IllegalStateException`. Support that has no signals, as a test's has none, fails whoever asks with an
      * `UnsupportedOperationException`.
      */
    def signals(of: Signal*)(using s: Scope^, a: Async^): Stream[Signal]^{s} =
      throw new UnsupportedOperationException("The program's signals are not to be had from this support")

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

    trait Console:
      self: console.type =>
      def printLine(msg: String)(using Async^): Unit

      /** The program's standard input, its bytes as they are read, a read at a time, until its end: the lines of it are
        * `input.through(Text.decoding(charset)).through(Text.lines)`. There is one input, and what one reader of this
        * takes no other is given. A program that has no input, as a test has none, gives a stream that is empty.
        */
      def input: Stream[Chunk[Byte]]^

      /** What the text of the input is in, as the platform says: by the locale the program was started in, where it has
        * one.
        */
      def charset: Charset
