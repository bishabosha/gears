package gears.async.http.board

import sttp.model.Part
import sttp.tapir.MultipartCodec
import sttp.tapir.Schema
import upickle.default.ReadWriter

/** What is pinned to a note: a file's name, what kind it says it is, its size in bytes, and a sum of its bytes that
  * whoever takes it down may check them by (`Checksum`).
  */
final case class Attachment(name: String, contentType: String, size: Long, checksum: String) derives ReadWriter, Schema

/** A note on the board: where it is, what it says, who put it there, and how often it has been changed. */
final case class Note(
    id: Long,
    text: String,
    color: String,
    x: Int,
    y: Int,
    author: String,
    version: Int,
    attachment: Option[Attachment] = None
) derives ReadWriter,
      Schema

/** A note to be put up. */
final case class NewNote(text: String, color: String = "yellow", x: Int = 40, y: Int = 40) derives ReadWriter, Schema

/** What is to change of a note: each thing that is said, and nothing else. */
final case class NoteChange(
    text: Option[String] = None,
    color: Option[String] = None,
    x: Option[Int] = None,
    y: Option[Int] = None
) derives ReadWriter,
      Schema

final case class Login(name: String) derives ReadWriter, Schema

/** Who was let in, and the token that says so: sent back as it is (`Authorization: Bearer`), or as the cookie that the
  * same answer sets, which is what a browser does.
  */
final case class Session(name: String, token: String) derives ReadWriter, Schema

final case class Who(name: String) derives ReadWriter, Schema

/** Why a request was refused. */
final case class Refused(message: String) derives ReadWriter, Schema

/** What the server says of itself, and of the connection the question came over. */
final case class Info(
    platform: String,
    protocol: String,
    secured: Option[String],
    peer: String,
    notes: Int,
    people: List[String],
    watching: Int,
    upSeconds: Long
) derives ReadWriter,
      Schema

/** Something that happened on the board, as those who watch it are told, in the order it happened (`seq`):
  *   - `snapshot`: the board as it is, which is the first thing a watcher is told (`notes`, `people`)
  *   - `created`, `updated`: a note as it now is (`note`), and whose doing it was (`who`)
  *   - `deleted`: a note that is gone (`id`)
  *   - `moving`: a note that is being dragged about and is not yet put down (`id`, `x`, `y`): not kept, and told to the
  *     others only
  *   - `people`: who is watching, of those who said who they are (`people`)
  */
final case class BoardEvent(
    kind: String,
    seq: Long,
    note: Option[Note] = None,
    id: Option[Long] = None,
    who: Option[String] = None,
    x: Option[Int] = None,
    y: Option[Int] = None,
    notes: List[Note] = Nil,
    people: List[String] = Nil
) derives ReadWriter,
      Schema

/** What a watcher says over its web socket: `moving`, of a note it is dragging. */
final case class WatcherSays(kind: String, id: Option[Long] = None, x: Option[Int] = None, y: Option[Int] = None)
    derives ReadWriter,
      Schema

/** A file sent as a browser's form sends one (`multipart/form-data`), with its name and kind. */
final case class Upload(file: Part[Array[Byte]]) derives Schema

object Upload:
  // Made here, and not where the endpoints are: there JSON is at hand for every type, and the file's bytes would be
  // read and written as JSON, an array of numbers, which is not what a browser sends.
  given MultipartCodec[Upload] = MultipartCodec.multipartCaseClassCodec

/** A sum of bytes (FNV-1a, 64 bits), worked out as they pass: enough to tell that what came down is what went up, and
  * the same on every platform, which a digest of the JDK's is not.
  */
final class Checksum:
  private var hash = 0xcbf29ce484222325L
  def add(bytes: Array[Byte]): Unit =
    var i = 0
    while i < bytes.length do
      hash = (hash ^ (bytes(i) & 0xff)) * 0x100000001b3L
      i += 1
  def result: String = java.lang.Long.toHexString(hash)

object Checksum:
  def of(bytes: Array[Byte]): String =
    val sum = new Checksum
    sum.add(bytes)
    sum.result
