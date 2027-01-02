package gears.async.http

import java.io.IOException
import java.nio.charset.StandardCharsets.ISO_8859_1
import java.util.ArrayDeque
import java.util.HashMap

import language.experimental.captureChecking

/** A block of headers that cannot be read. The table its connection keeps can no longer be the peer's, so that it is
  * the end of the connection, and not of one request.
  */
final class HpackException(message: String) extends IOException(message)

/** HPACK (RFC 7541): how HTTP/2 writes the headers of a message, as references to a table both ends keep, and strings
  * that may be written in a code of their own.
  */
private[http] object Hpack:
  import HpackTables.*

  /** What a field counts for in a table, and in a list of headers, beyond its name and value. */
  private inline val Overhead = 32

  /** Bytes, as they are written one after another. */
  private final class Written(room: Int):
    private var bytes = new Array[Byte](room)
    private var count = 0

    private def grow(more: Int): Unit =
      if count + more > bytes.length then
        bytes = java.util.Arrays.copyOf(bytes, math.max(bytes.length * 2, count + more))

    def put(byte: Int): Unit =
      grow(1)
      bytes(count) = byte.toByte
      count += 1

    def put(all: Array[Byte]): Unit =
      grow(all.length)
      System.arraycopy(all, 0, bytes, count, all.length)
      count += all.length

    def result: Array[Byte] = java.util.Arrays.copyOf(bytes, count)

  // ---- The code of strings

  // The code as a tree: a node's two branches at `2 * node` and `2 * node + 1`, each another node, or, below zero, a
  // symbol (`-symbol - 1`). Zero is no branch: the root is nobody's.
  private val tree: Array[Int] =
    var nodes = new Array[Int](1024)
    var count = 1
    var symbol = 0
    while symbol <= 256 do
      val code = HuffmanCodes(symbol)
      val length = HuffmanLengths(symbol).toInt
      var node = 0
      var bit = length - 1
      while bit >= 0 do
        val branch = 2 * node + ((code >>> bit) & 1)
        if bit == 0 then nodes(branch) = -symbol - 1
        else
          if nodes(branch) == 0 then
            if 2 * count + 1 >= nodes.length then nodes = java.util.Arrays.copyOf(nodes, nodes.length * 2)
            nodes(branch) = count
            count += 1
          node = nodes(branch)
        bit -= 1
      symbol += 1
    java.util.Arrays.copyOf(nodes, 2 * count)

  private inline val Failed = 1 << 24

  // The tree walked four bits at a time: for a node and the four bits that follow it (`16 * node + bits`), the node
  // they lead to, in the low twelve bits; above it, the byte they end, and one more, or nothing where they end none
  // (no code is shorter than five bits, so they end one at most); and `Failed`, where they are no code, or the end of
  // a string written out.
  private val steps: Array[Int] =
    val nodes = tree.length / 2
    val steps = new Array[Int](16 * nodes)
    var node = 0
    while node < nodes do
      var bits = 0
      while bits < 16 do
        var at = node
        var step = 0
        var bit = 3
        while bit >= 0 && (step & Failed) == 0 do
          val next = tree(2 * at + ((bits >>> bit) & 1))
          if next < 0 then
            val symbol = -next - 1
            if symbol == 256 then step = Failed else step = (symbol + 1) << 12
            at = 0
          else if next == 0 then step = Failed
          else at = next
          bit -= 1
        steps(16 * node + bits) = step | at
        bits += 1
      node += 1
    steps

  // Whether a string may end at a node: what is left over fills its last byte with ones, and is less than a byte.
  private val ending: Array[Boolean] =
    val ending = new Array[Boolean](tree.length / 2)
    var node = 0
    var depth = 0
    while depth <= 7 do
      ending(node) = true
      node = tree(2 * node + 1)
      depth += 1
    ending

  /** How many bytes `bytes` are of in the code. */
  def huffmanSize(bytes: Array[Byte]): Int =
    var bits = 0L
    var i = 0
    while i < bytes.length do
      bits += HuffmanLengths(bytes(i) & 0xff)
      i += 1
    ((bits + 7) / 8).toInt

  /** `bytes` in the code, the last byte filled with ones. */
  def huffmanEncode(bytes: Array[Byte]): Array[Byte] =
    val out = new Array[Byte](huffmanSize(bytes))
    var at = 0
    var pending = 0L // the bits not yet written, in its low `held` bits
    var held = 0
    var i = 0
    while i < bytes.length do
      val symbol = bytes(i) & 0xff
      val length = HuffmanLengths(symbol).toInt
      pending = (pending << length) | (HuffmanCodes(symbol).toLong & ((1L << length) - 1))
      held += length
      while held >= 8 do
        out(at) = (pending >>> (held - 8)).toByte
        at += 1
        held -= 8
      i += 1
    if held > 0 then out(at) = ((pending << (8 - held)) | ((1 << (8 - held)) - 1)).toByte
    out

  /** What the `length` bytes of `bytes` from `from` are the code of, as text of a byte a letter. */
  private def huffmanText(bytes: Array[Byte], from: Int, length: Int): String =
    // No code is shorter than five bits.
    val out = new Array[Byte](length * 8 / 5 + 1)
    var count = 0
    var node = 0
    var i = from
    val end = from + length
    while i < end do
      val byte = bytes(i) & 0xff
      val high = steps(16 * node + (byte >>> 4))
      if (high & Failed) != 0 then throw new HpackException("A string in a code that is not the code")
      if (high >>> 12) != 0 then
        out(count) = ((high >>> 12) - 1).toByte
        count += 1
      val low = steps(16 * (high & 0xfff) + (byte & 0xf))
      if (low & Failed) != 0 then throw new HpackException("A string in a code that is not the code")
      if (low >>> 12) != 0 then
        out(count) = ((low >>> 12) - 1).toByte
        count += 1
      node = low & 0xfff
      i += 1
    // What is left over fills the last byte: less than a byte of it, and all ones.
    if !ending(node) then throw new HpackException("A string that does not end as the code ends")
    new String(out, 0, count, ISO_8859_1)

  /** What the `length` bytes of `bytes` from `from` are the code of. */
  def huffmanDecode(bytes: Array[Byte], from: Int, length: Int): Array[Byte] =
    huffmanText(bytes, from, length).getBytes(ISO_8859_1)

  // ---- The tables

  private val staticFields: HashMap[(String, String), Integer] =
    val fields = new HashMap[(String, String), Integer]()
    Static.indices.reverse.foreach(i => fields.put(Static(i), i + 1))
    fields
  private val staticNames: HashMap[String, Integer] =
    val names = new HashMap[String, Integer]()
    Static.indices.reverse.foreach(i => names.put(Static(i)._1, i + 1))
    names

  /** The headers whose values are not to be kept in a table by whoever passes them on. */
  private val Secret = Set("authorization", "proxy-authorization", "cookie", "set-cookie")

  /** The headers whose values are seldom the same twice: kept in no table, where they would only push out what is. */
  private val Passing =
    Set(":path", "age", "content-length", "content-range", "etag", "if-modified-since", "if-none-match", "location")

  // ---- Writing

  /** Writes `value` as an integer that begins in the low `prefix` bits of a byte whose high bits are `high`. */
  private def putInt(out: Written, high: Int, prefix: Int, value: Int): Unit =
    val most = (1 << prefix) - 1
    if value < most then out.put(high | value)
    else
      out.put(high | most)
      var rest = value - most
      while rest >= 128 do
        out.put((rest & 0x7f) | 0x80)
        rest >>>= 7
      out.put(rest)

  private def putString(out: Written, text: String): Unit =
    val bytes = text.getBytes(ISO_8859_1)
    val coded = huffmanSize(bytes)
    if coded < bytes.length then
      putInt(out, 0x80, 7, coded)
      out.put(huffmanEncode(bytes))
    else
      putInt(out, 0, 7, bytes.length)
      out.put(bytes)

  /** Writes blocks of headers, and keeps the table its reader keeps: a field written once is a reference from then on,
    * for as long as the table has room for it, which is `limit` bytes at most, and no more than the reader said it
    * takes (`resize`). The blocks are to be read in the order they were written: it is one writer's at a time.
    */
  final class Encoder(limit: Int = 4096):
    // The fields of the table, the oldest first, each with a number: the last one added has `added`. A field's
    // reference counts back from the newest. The newest of a field, and of a name, are found by what they are.
    private val table = new ArrayDeque[(String, String)]()
    private val fields = new HashMap[(String, String), java.lang.Long]()
    private val names = new HashMap[String, java.lang.Long]()
    private var added = 0L
    private var size = 0
    private var capacity = limit
    // What the reader said it takes, since the last block: the least of it, and the last.
    private var least = limit
    private var asked = limit

    /** The reader takes a table of `most` bytes, and no more: said with the next block. */
    def resize(most: Int): Unit = synchronized {
      val to = math.min(math.max(most, 0), limit)
      asked = to
      least = math.min(least, to)
    }

    private def evict(): Unit =
      while size > capacity do
        val field = table.pollFirst()
        val number = added - table.size // the oldest's, before it was taken
        size -= field._1.length + field._2.length + Overhead
        if fields.get(field) == number then fields.remove(field)
        if names.get(field._1) == number then names.remove(field._1)

    private def reference(number: java.lang.Long): Int = Static.length + (added - number).toInt + 1

    /** `headers` as a block, their names in lower case as HTTP/2 has them. */
    def encode(headers: Seq[Header]): Array[Byte] =
      val out = new Written(256)
      val (lowest, last) = synchronized {
        val said = (least, asked)
        least = asked
        said
      }
      if lowest < capacity || last != capacity then
        // A table made smaller and then larger again was emptied in between: both are said.
        if lowest < last then
          capacity = lowest
          evict()
          putInt(out, 0x20, 5, lowest)
        capacity = last
        evict()
        putInt(out, 0x20, 5, last)
      headers.foreach { header =>
        val name = header.name.toLowerCase
        val field = (name, header.value)
        val known = staticFields.get(field)
        if known != null then putInt(out, 0x80, 7, known)
        else
          val kept = fields.get(field)
          if kept != null then putInt(out, 0x80, 7, reference(kept))
          else
            val cost = name.length + header.value.length + Overhead
            // Never kept in a table (0001), not kept in this one (0000), or kept from here on (01).
            val keep = !Secret(name) && !Passing(name) && cost <= capacity / 4
            val (kind, prefix) = if keep then (0x40, 6) else if Secret(name) then (0x10, 4) else (0x00, 4)
            val named = staticNames.get(name)
            if named != null then putInt(out, kind, prefix, named)
            else
              val before = names.get(name)
              if before != null then putInt(out, kind, prefix, reference(before))
              else
                out.put(kind)
                putString(out, name)
            putString(out, header.value)
            if keep then
              added += 1
              size += cost
              table.addLast(field)
              fields.put(field, added)
              names.put(name, added)
              evict()
      }
      out.result

  // ---- Reading

  /** Reads blocks of headers, in the order they were written, and keeps the table they refer to: of `limit` bytes at
    * most, which is what the peer was told it may use (`SETTINGS_HEADER_TABLE_SIZE`). A list of headers of more than
    * `maxList` bytes, counted as a table counts them, is refused.
    */
  final class Decoder(limit: Int = 4096, maxList: Int = 64 * 1024):
    // The table, in a ring: the newest at `newest`, and those before it behind it.
    private var names = new Array[String](64)
    private var values = new Array[String](64)
    private var newest = -1
    private var count = 0
    private var size = 0
    private var capacity = limit

    private var block: Array[Byte] = Array.emptyByteArray
    private var at = 0

    private def evict(): Unit =
      while size > capacity do
        val oldest = (newest - count + 1) & (names.length - 1)
        size -= names(oldest).length + values(oldest).length + Overhead
        names(oldest) = null
        values(oldest) = null
        count -= 1

    private def add(name: String, value: String): Unit =
      if count == names.length then
        // Twice the room, the oldest first.
        val room = names.length * 2
        val moreNames = new Array[String](room)
        val moreValues = new Array[String](room)
        var i = 0
        while i < count do
          val from = (newest - count + 1 + i) & (names.length - 1)
          moreNames(i) = names(from)
          moreValues(i) = values(from)
          i += 1
        names = moreNames
        values = moreValues
        newest = count - 1
      newest = (newest + 1) & (names.length - 1)
      names(newest) = name
      values(newest) = value
      count += 1
      size += name.length + value.length + Overhead
      evict() // which leaves the table empty for a field larger than it

    // Where the field of a reference is in the ring, or, below zero, among those known from the start.
    private def place(index: Int): Int =
      if index <= 0 then throw new HpackException("A header that is a reference to nothing")
      else if index <= Static.length then -index
      else if index - Static.length <= count then (newest - (index - Static.length - 1)) & (names.length - 1)
      else throw new HpackException("A header that is a reference to what is not in the table")

    private def nameAt(place: Int): String = if place < 0 then Static(-place - 1)._1 else names(place)
    private def valueAt(place: Int): String = if place < 0 then Static(-place - 1)._2 else values(place)

    private def int(prefix: Int): Int =
      if at >= block.length then throw new HpackException("A block of headers that ends in the middle of one")
      val most = (1 << prefix) - 1
      var value = block(at) & most
      at += 1
      if value == most then
        var shift = 0
        var more = true
        while more do
          if at >= block.length then throw new HpackException("A block of headers that ends in the middle of a number")
          val byte = block(at) & 0xff
          at += 1
          if shift > 21 then throw new HpackException("A number too large for anything in a block of headers")
          value += (byte & 0x7f) << shift
          shift += 7
          more = (byte & 0x80) != 0
      value

    private def string(): String =
      if at >= block.length then throw new HpackException("A block of headers that ends in the middle of one")
      val coded = (block(at) & 0x80) != 0
      val length = int(7)
      if length > block.length - at then throw new HpackException("A string longer than the block it is in")
      val text =
        if coded then huffmanText(block, at, length)
        else new String(block, at, length, ISO_8859_1)
      at += length
      text

    /** The headers of `bytes`, a whole block, in the order they were written. */
    def decode(bytes: Array[Byte]): Seq[Header] =
      block = bytes
      at = 0
      val headers = Seq.newBuilder[Header]
      var listed = 0
      var began = false
      def emit(name: String, value: String): Unit =
        listed += name.length + value.length + Overhead
        if listed > maxList then throw new HpackException(s"Headers of more than $maxList bytes")
        headers += Header(name, value)
      try
        while at < block.length do
          val first = block(at) & 0xff
          if (first & 0x80) != 0 then
            val from = place(int(7))
            emit(nameAt(from), valueAt(from))
            began = true
          else if (first & 0xc0) == 0x40 then
            // Written out, and added to the table.
            val index = int(6)
            val name = if index == 0 then string() else nameAt(place(index))
            val value = string()
            add(name, value)
            emit(name, value)
            began = true
          else if (first & 0xe0) == 0x20 then
            // The table is to be of another size: said before any header of the block, and within what was allowed.
            val to = int(5)
            if began then throw new HpackException("The table's size changed in the middle of a block of headers")
            if to > limit then throw new HpackException(s"A table of $to bytes, where $limit were allowed")
            capacity = to
            evict()
          else
            // Written out, and not added: whether or not it may be by whoever passes it on.
            val index = int(4)
            val name = if index == 0 then string() else nameAt(place(index))
            emit(name, string())
            began = true
        headers.result()
      finally block = Array.emptyByteArray
