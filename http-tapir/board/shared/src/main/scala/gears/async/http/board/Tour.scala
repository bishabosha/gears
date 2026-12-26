package gears.async.http.board

import gears.async.Async
import gears.async.Future
import gears.async.streams.ByteChunk
import gears.async.streams.Chunk
import gears.async.streams.Stream

import java.nio.charset.StandardCharsets.UTF_8
import scala.util.boundary
import scala.util.boundary.break

import sttp.model.MediaType

/** A walk through everything the board does, as a client of it: each step asks something of the server, checks the
  * answer, and says what it saw. It fails at the first answer that is not what it should be.
  */
object Tour:

  /** How much the tour pins to its note as a stream, in bytes: more than is ever in flight at once. */
  inline val Streamed = 3 * 1024 * 1024

  private def check(what: String, holds: Boolean): Unit =
    if !holds then throw new IllegalStateException(s"The tour stopped: $what")

  /** The status the server refuses `asked` with. */
  private def refusedWith(asked: => Any): Int =
    try
      asked
      0
    catch case refused: BoardRefused => refused.status

  /** The same bytes each time, without holding them: `total` of them, in chunks. */
  private def pattern(total: Int, chunk: Int = 16 * 1024): Stream[Chunk[Byte]] =
    Stream((0 until total by chunk)*).map: from =>
      ByteChunk.wrap(Array.tabulate[Byte](math.min(chunk, total - from))(i => ((from + i) * 31 % 251).toByte))

  def run(client: BoardClient, say: String => Unit)(using Async.Spawn): Unit =
    val info = client.info()
    say(s"server: ${info.platform}, over ${info.protocol}, ${info.secured.fold("not secured")("secured: " + _)}")

    check("a note is not put up by a stranger", refusedWith(client.create(NewNote("not let in"))) == 401)
    say("put up a note without signing in: refused (401)")

    val name = s"tour-${System.nanoTime() % 100000}"
    val session = client.login(name)
    check("the server knows who signed in", client.me().name == session.name)
    say(s"signed in as ${session.name}")

    // Two watchers of the board, each in a future of its own: one of the events of a response that stays open, one
    // of a web socket. Each reads until it is told that the tour's note is gone.
    val seenFirst = Future.Promise[Unit]()
    val socketFirst = Future.Promise[Unit]()
    var mine = -1L
    def untilGone(first: Future.Promise[Unit], next: () => Option[BoardEvent]): List[BoardEvent] =
      var seen = List.empty[BoardEvent]
      var more = true
      while more do
        next() match
          case None        => more = false
          case Some(event) =>
            seen = event :: seen
            if event.kind == "snapshot" then first.complete(scala.util.Success(()))
            if event.kind == "deleted" && event.id.contains(mine) then more = false
      seen.reverse
    val events = Future:
      client.events: events =>
        // A stream is read to where it is no longer wanted, and is then let go of, the response with it: here at
        // the event that says the note is gone, and not at the one after it, which may be long in coming.
        var seen = List.empty[BoardEvent]
        boundary:
          events.foreach: event =>
            seen = event :: seen
            if event.kind == "snapshot" then seenFirst.complete(scala.util.Success(()))
            if event.kind == "deleted" && event.id.contains(mine) then break()
        seen.reverse
    val socket = Future:
      client.live(live => (live.compressed, untilGone(socketFirst, () => live.next())))
    seenFirst.asFuture.await
    socketFirst.asFuture.await
    say("watching the board twice over: server-sent events, and a web socket")

    val note = client.create(NewNote("pinned by the tour", "pink", 500, 60))
    mine = note.id
    check("a note is put up as it was asked", note.author == name && note.color == "pink" && note.version == 1)
    say(s"put up note ${note.id}")

    check("a note of no colour that there is, is refused", refusedWith(client.create(NewNote("x", "mauve"))) == 422)
    say("put up a note of a colour there is not: refused (422)")

    val moved = client.change(note.id, NoteChange(text = Some("moved by the tour"), x = Some(620)))
    check("a note is changed in what was said only", moved.x == 620 && moved.y == 60 && moved.version == 2)
    say(s"changed note ${note.id}: version ${moved.version}")

    // A file that is never whole in memory, either side: sent as it is made, and summed as it comes back.
    val sum = new Checksum
    pattern(Streamed).foreach(chunk => sum.add(chunk.toArray))
    val pinned = client.attach(note.id, "pattern.bin", "application/x-pattern", pattern(Streamed))
    check(
      "what was pinned is what was sent",
      pinned.attachment.exists(a => a.size == Streamed && a.checksum == sum.result && a.name == "pattern.bin")
    )
    val (kind, size, back) = client.attachment(note.id): (kind, bytes) =>
      val sum = new Checksum
      var size = 0L
      bytes.foreach: chunk =>
        sum.add(chunk.toArray)
        size += chunk.size
      (kind, size, sum.result)
    check("what comes down is what went up", size == Streamed && back == sum.result && kind == "application/x-pattern")
    say(s"pinned ${Streamed >> 20} MB to it as a stream, and took it down again: the same $size bytes")

    val words = "pinned as a form sends a file\n".getBytes(UTF_8)
    val formed = client.attachForm(note.id, "words.txt", MediaType.TextPlain, words)
    check("a form's file is pinned", formed.attachment.exists(a => a.size == words.length && a.name == "words.txt"))
    val text = client.attachment(note.id)((_, bytes) => bytes.runToList.flatMap(_.toArray).toArray)
    check("a form's file comes down as it went up", java.util.Arrays.equals(text, words))
    say("pinned a file as a form sends one (multipart), in its place")

    check("a note is found by who put it up", client.notes(Some(name)).map(_.id) == List(note.id))
    val all = client.notes()
    check("the whole board is written a line to a note", client.exported().map(_.id) == all.map(_.id))
    say(s"read the board: ${all.size} notes, the same listed and as lines of a stream")

    // Several at once: over one connection where it speaks HTTP/2, and over as many as it takes where it does not.
    val together = (1 to 8).map(_ => Future(client.notes().size)).map(_.await)
    check("requests made at once are each answered", together.forall(_ == all.size))
    say(s"asked ${together.size} times at once over ${info.protocol}")

    client.remove(note.id)
    check("a note that is gone is not there to take down", refusedWith(client.remove(note.id)) == 404)
    say(s"took note ${note.id} down, and was refused a second time (404)")

    val kinds =
      events.await.filter(event => event.note.exists(_.id == note.id) || event.id.contains(note.id)).map(_.kind)
    val (compressed, heard) = socket.await
    val overSocket = heard.filter(event => event.note.exists(_.id == note.id) || event.id.contains(note.id)).map(_.kind)
    val told = List("created", "updated", "updated", "updated", "deleted")
    check(s"the events told of the note, in order: $kinds", kinds == told)
    check(s"the web socket told of the note, in order: $overSocket", overSocket == told)
    check("the watcher who signed in is among the people", heard.exists(_.people.contains(name)))
    say(s"both watchers were told of it all, in order: ${told.mkString(", ")}")
    say(s"the web socket's messages were ${if compressed then "compressed (permessage-deflate)" else "not compressed"}")

    client.logout()
    check("who signed out is a stranger again", refusedWith(client.me()) == 401)
    say("signed out")
    say("the tour is over: everything was as it should be")
