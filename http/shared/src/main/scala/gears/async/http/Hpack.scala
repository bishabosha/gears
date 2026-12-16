package gears.async.http

import java.io.ByteArrayOutputStream
import java.io.IOException
import java.nio.charset.StandardCharsets.ISO_8859_1
import java.util.ArrayDeque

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

  /** How many bytes `bytes` are of in the code. */
  def huffmanSize(bytes: Array[Byte]): Int =
    var bits = 0L
    var i = 0
    while i < bytes.length do
      bits += HuffmanLengths(bytes(i) & 0xff)
      i += 1
    ((bits + 7) / 8).toInt

  /** Writes `bytes` in the code, the last byte filled with ones. */
  def huffmanEncode(bytes: Array[Byte], out: ByteArrayOutputStream): Unit =
    var pending = 0L // the bits not yet written, in its low `held` bits
    var held = 0
    var i = 0
    while i < bytes.length do
      val symbol = bytes(i) & 0xff
      val length = HuffmanLengths(symbol).toInt
      pending = (pending << length) | (HuffmanCodes(symbol).toLong & ((1L << length) - 1))
      held += length
      while held >= 8 do
        out.write((pending >>> (held - 8)).toInt & 0xff)
        held -= 8
      i += 1
    if held > 0 then out.write(((pending << (8 - held)) | ((1 << (8 - held)) - 1)).toInt & 0xff)

  /** What the `length` bytes of `bytes` from `from` are the code of. */
  def huffmanDecode(bytes: Array[Byte], from: Int, length: Int): Array[Byte] =
    val out = new ByteArrayOutputStream(length * 2)
    var node = 0
    var since = 0 // the bits read since the last symbol
    var ones = true // whether they were all ones
    var i = from
    while i < from + length do
      val byte = bytes(i) & 0xff
      var bit = 7
      while bit >= 0 do
        val one = (byte >>> bit) & 1
        val next = tree(2 * node + one)
        since += 1
        ones &&= one == 1
        if next < 0 then
          val symbol = -next - 1
          if symbol == 256 then throw new HpackException("A string with its end written in it")
          out.write(symbol)
          node = 0
          since = 0
          ones = true
        else if next == 0 then throw new HpackException("A string in a code that is not the code")
        else node = next
        bit -= 1
      i += 1
    // What is left over fills the last byte: less than a byte of it, and all ones.
    if since > 7 || !ones then throw new HpackException("A string that does not end as the code ends")
    out.toByteArray

  // ---- The tables

  private val staticFields: Map[(String, String), Int] =
    Static.indices.reverse.map(i => Static(i) -> (i + 1)).toMap
  private val staticNames: Map[String, Int] =
    Static.indices.reverse.map(i => Static(i)._1 -> (i + 1)).toMap

  /** The headers whose values are not to be kept in a table by whoever passes them on. */
  private val Secret = Set("authorization", "proxy-authorization", "cookie", "set-cookie")

  // ---- Writing

  /** Writes `value` as an integer that begins in the low `prefix` bits of a byte whose high bits are `high`. */
  private def putInt(out: ByteArrayOutputStream, high: Int, prefix: Int, value: Int): Unit =
    val most = (1 << prefix) - 1
    if value < most then out.write(high | value)
    else
      out.write(high | most)
      var rest = value - most
      while rest >= 128 do
        out.write((rest & 0x7f) | 0x80)
        rest >>>= 7
      out.write(rest)

  private def putString(out: ByteArrayOutputStream, text: String): Unit =
    val bytes = text.getBytes(ISO_8859_1)
    val coded = huffmanSize(bytes)
    if coded < bytes.length then
      putInt(out, 0x80, 7, coded)
      huffmanEncode(bytes, out)
    else
      putInt(out, 0, 7, bytes.length)
      out.write(bytes, 0, bytes.length)

  /** Writes blocks of headers. It keeps no table of its own, which is always allowed: a field is a reference to one
    * known from the start, or is written out, by its name's reference where its name is known.
    */
  final class Encoder:
    /** `headers` as a block, their names in lower case as HTTP/2 has them. */
    def encode(headers: Seq[Header]): Array[Byte] =
      val out = new ByteArrayOutputStream(256)
      headers.foreach { header =>
        val name = header.name.toLowerCase
        staticFields.get((name, header.value)) match
          case Some(index) => putInt(out, 0x80, 7, index)
          case None        =>
            // Never kept in a table (0001), or not kept in one (0000): with the name's reference, or the name.
            val kind = if Secret(name) then 0x10 else 0x00
            staticNames.get(name) match
              case Some(index) => putInt(out, kind, 4, index)
              case None        =>
                out.write(kind)
                putString(out, name)
            putString(out, header.value)
      }
      out.toByteArray

  // ---- Reading

  /** Reads blocks of headers, in the order they were written, and keeps the table they refer to: of `limit` bytes at
    * most, which is what the peer was told it may use (`SETTINGS_HEADER_TABLE_SIZE`). A list of headers of more than
    * `maxList` bytes, counted as a table counts them, is refused.
    */
  final class Decoder(limit: Int = 4096, maxList: Int = 64 * 1024):
    private val table = new ArrayDeque[(String, String)]() // the newest first
    private var size = 0
    private var capacity = limit

    private var block: Array[Byte] = Array.emptyByteArray
    private var at = 0

    private def evict(): Unit =
      while size > capacity do
        val (name, value) = table.pollLast()
        size -= name.length + value.length + Overhead

    private def add(name: String, value: String): Unit =
      size += name.length + value.length + Overhead
      table.addFirst((name, value))
      evict() // which leaves the table empty for a field larger than it

    private def field(index: Int): (String, String) =
      if index <= 0 then throw new HpackException("A header that is a reference to nothing")
      else if index <= Static.length then Static(index - 1)
      else if index - Static.length <= table.size then
        // Not often, nor far: the table is short, and what is referred to is mostly the newest.
        val entries = table.iterator()
        var skip = index - Static.length - 1
        while skip > 0 do
          entries.next()
          skip -= 1
        entries.next()
      else throw new HpackException("A header that is a reference to what is not in the table")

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
        if coded then new String(huffmanDecode(block, at, length), ISO_8859_1)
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
            val (name, value) = field(int(7))
            emit(name, value)
            began = true
          else if (first & 0xc0) == 0x40 then
            // Written out, and added to the table.
            val index = int(6)
            val name = if index == 0 then string() else field(index)._1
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
            val name = if index == 0 then string() else field(index)._1
            emit(name, string())
            began = true
        headers.result()
      finally block = Array.emptyByteArray
