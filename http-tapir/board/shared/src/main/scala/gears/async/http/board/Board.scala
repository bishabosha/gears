package gears.async.http.board

import gears.async.Async
import gears.async.BufferedChannel
import gears.async.streams.Scope
import gears.async.streams.Stream

import scala.collection.immutable.SortedMap

/** The board itself: its notes, where what is pinned to them is kept, and those who watch it. It is the server's, in
  * memory, and gone with the server. Nothing here waits: every change is made, and told to the watchers, under one
  * lock.
  */
final class Board:
  import Board.*

  private var notes = SortedMap.empty[Long, Note]
  private var kept = Map.empty[Long, String] // where what is pinned to a note is, by the note
  private var lastId = 0L
  private var seq = 0L
  private var watchers = Map.empty[Int, Watcher]
  private var lastWatcher = 0

  def all: List[Note] = synchronized(notes.values.toList)

  def count: Int = synchronized(notes.size)

  def get(id: Long): Option[Note] = synchronized(notes.get(id))

  /** Where what is pinned to the note is kept, with what it is. */
  def pinned(id: Long): Option[(Attachment, String)] = synchronized:
    for note <- notes.get(id); attachment <- note.attachment; path <- kept.get(id) yield (attachment, path)

  /** Who watches, of those who said who they are. */
  def people: List[String] = synchronized(named)

  def watching: Int = synchronized(watchers.size)

  def create(author: String, asked: NewNote): Either[String, Note] = synchronized:
    if notes.size >= MaxNotes then Left(s"The board is full: it holds $MaxNotes notes")
    else
      checked(asked.text, asked.color).map: _ =>
        lastId += 1
        val note = Note(lastId, asked.text.trim, asked.color, within(asked.x), within(asked.y), author, 1)
        notes += note.id -> note
        tell(seq => BoardEvent("created", seq, note = Some(note), who = Some(author)))
        note

  /** The note as it is once changed, or why it was not: `None` where there is no such note. */
  def change(id: Long, by: String, asked: NoteChange): Option[Either[String, Note]] = synchronized:
    notes
      .get(id)
      .map: note =>
        val text = asked.text.fold(note.text)(_.trim)
        val color = asked.color.getOrElse(note.color)
        checked(text, color).map: _ =>
          put(
            note.copy(text = text, color = color, x = asked.x.fold(note.x)(within), y = asked.y.fold(note.y)(within)),
            by
          )

  /** Pins to the note what is kept at `path`. */
  def attach(id: Long, by: String, attachment: Attachment, path: String): Option[Note] = synchronized:
    notes
      .get(id)
      .map: note =>
        kept += id -> path
        put(note.copy(attachment = Some(attachment)), by)

  def remove(id: Long, by: String): Boolean = synchronized:
    val there = notes.contains(id)
    if there then
      notes -= id
      kept -= id
      tell(seq => BoardEvent("deleted", seq, id = Some(id), who = Some(by)))
    there

  /** A note that is being dragged about by one watcher, told to the rest: it is not kept. */
  def moving(by: Int, who: Option[String], id: Long, x: Int, y: Int): Unit = synchronized:
    if notes.contains(id) then
      tell(seq => BoardEvent("moving", seq, id = Some(id), who = who, x = Some(within(x)), y = Some(within(y))), by)

  /** What happens on the board from now, after the board as it is now: for as long as the scope, when the watcher is no
    * longer one. A watcher that does not keep up, by as many events as `Behind`, is told no more: its stream ends, and
    * it is for the watcher to ask again and be told the board anew.
    */
  def watch(who: Option[String])(using Scope, Async): Watching = synchronized:
    lastWatcher += 1
    val watcher = new Watcher(lastWatcher, who)
    Scope.bracket(watcher)(leave)
    val before = named
    watchers += watcher.id -> watcher
    seq += 1
    watcher.told(BoardEvent("snapshot", seq, notes = notes.values.toList, people = named))
    if named != before then tell(seq => BoardEvent("people", seq, people = named), watcher.id)
    new Watching(watcher.id, Stream.fromChannel[BoardEvent](watcher.events))

  private def leave(watcher: Watcher): Unit = synchronized:
    val before = named
    watchers -= watcher.id
    watcher.events.close()
    if named != before then tell(seq => BoardEvent("people", seq, people = named))

  private def named: List[String] = watchers.values.flatMap(_.who).toList.distinct.sorted

  private def put(note: Note, by: String): Note =
    val changed = note.copy(version = note.version + 1)
    notes += changed.id -> changed
    tell(seq => BoardEvent("updated", seq, note = Some(changed), who = Some(by)))
    changed

  /** Tells every watcher but `except`. One that has no room for it is dropped. */
  private def tell(event: Long => BoardEvent, except: Int = 0): Unit =
    seq += 1
    val said = event(seq)
    for watcher <- watchers.values if watcher.id != except do
      if !watcher.told(said) then
        watchers -= watcher.id
        watcher.events.close()

object Board:
  inline val MaxNotes = 200
  inline val MaxText = 400

  /** How many events a watcher may be behind by. */
  inline val Behind = 512

  val Colors: Set[String] = Set("yellow", "pink", "blue", "green", "orange")

  /** A watcher's events, and the number it is known by: what it says is doing is told to the others. */
  final class Watching(val id: Int, val events: Stream[BoardEvent])

  private final class Watcher(val id: Int, val who: Option[String]):
    val events = BufferedChannel[BoardEvent | Stream.End.type](Behind)

    /** Whether there was room for the event: it is put where the watcher reads it from, and not waited on. */
    def told(event: BoardEvent): Boolean = events.sendSource(event).poll().exists(_.isRight)

  private def within(at: Int): Int = math.max(0, math.min(4000, at))

  private def checked(text: String, color: String): Either[String, Unit] =
    if text.trim.isEmpty then Left("A note says something")
    else if text.length > MaxText then Left(s"A note says $MaxText characters at the most")
    else if !Colors(color) then Left(s"A note is one of ${Colors.toList.sorted.mkString(", ")}")
    else Right(())

/** Who has been let in, by the token each was given. */
final class Sessions:
  private var names = Map.empty[String, String]
  // Tokens of a demonstration: guessable by whoever can work out the generator's state, which a real server's are not.
  private val random = new java.util.Random()

  def open(name: String): Either[String, Session] = synchronized:
    val trimmed = name.trim
    if trimmed.isEmpty || trimmed.length > 24 then Left("A name is of 1 to 24 characters")
    else if !trimmed.forall(c => c.isLetterOrDigit || " -_.".contains(c)) then
      Left("A name is of letters, digits, spaces, and - _ .")
    else
      val bytes = new Array[Byte](16)
      random.nextBytes(bytes)
      val token = bytes.map(b => f"${b & 0xff}%02x").mkString
      names += token -> trimmed
      Right(Session(trimmed, token))

  def named(token: String): Option[String] = synchronized(names.get(token))

  def close(token: String): Unit = synchronized(names -= token)
