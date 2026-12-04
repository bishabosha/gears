package gears.async.tls

import java.io.IOException

/** What is not a certificate, or not one this reads: its encoding is wrong, or is of a kind left out here. */
final class MalformedCertificate(what: String) extends IOException(what)

/** DER, as much of it as a certificate takes: elements of a tag, a definite length and their contents, read in place.
  */
private[tls] object Der:
  inline val Integer = 0x02
  inline val ObjectId = 0x06
  inline val Utf8String = 0x0c
  inline val PrintableString = 0x13
  inline val TeletexString = 0x14
  inline val Ia5String = 0x16
  inline val UtcTime = 0x17
  inline val GeneralizedTime = 0x18
  inline val BmpString = 0x1e
  inline val Sequence = 0x30
  inline val Set = 0x31

  /** A context tag that holds other elements, as `[0]` does a certificate's version. */
  inline def context(number: Int): Int = 0xa0 | number

  /** One element of `bytes`: it begins at `start`, with its tag, and its contents lie between `from` and `until`. */
  final class Element(val bytes: Array[Byte], val start: Int, val tag: Int, val from: Int, val until: Int):

    /** How many bytes its contents are. */
    def size: Int = until - from

    /** The element, tag and length with it, copied. */
    def encoded: Array[Byte] = java.util.Arrays.copyOfRange(bytes, start, until)

    /** The first of the elements it holds. */
    def first: Element = read(bytes, from, until)

    /** The element after this one, in what holds them both, which ends at `limit`. */
    def next(limit: Int): Element = read(bytes, until, limit)

    /** This element, which must be of `tag`. */
    def as(tag: Int, what: String): Element =
      if this.tag != tag then throw new MalformedCertificate(s"$what has tag ${this.tag}, not $tag")
      this

  /** The element that begins at `at`, and ends by `limit`. Only what DER allows: a tag of one byte, and a length that
    * is given, in no more than four bytes.
    */
  def read(bytes: Array[Byte], at: Int, limit: Int): Element =
    if at + 2 > limit then throw new MalformedCertificate(s"An element at $at, which ends at $limit")
    val tag = bytes(at) & 0xff
    if (tag & 0x1f) == 0x1f then throw new MalformedCertificate(s"A tag of more than a byte at $at")
    val first = bytes(at + 1) & 0xff
    var from = at + 2
    var length = first
    if first >= 0x80 then
      val count = first & 0x7f
      if count == 0 || count > 4 then throw new MalformedCertificate(s"A length of $count bytes at $at")
      if from + count > limit then throw new MalformedCertificate(s"A length at $at that runs past $limit")
      length = 0
      var i = 0
      while i < count do
        length = (length << 8) | (bytes(from + i) & 0xff)
        i += 1
      from += count
      if length < 0 then throw new MalformedCertificate(s"A length too large at $at")
    if length > limit - from then throw new MalformedCertificate(s"An element of $length bytes at $at, past $limit")
    new Element(bytes, at, tag, from, from + length)

  /** An object identifier as its numbers, with dots between. */
  def objectId(element: Element): String =
    val text = new StringBuilder
    var i = element.from
    var value = 0L
    var first = true
    while i < element.until do
      val byte = element.bytes(i) & 0xff
      value = (value << 7) | (byte & 0x7f)
      if (byte & 0x80) == 0 then
        if first then
          // The first two numbers share one: 40 times the first, plus the second.
          val top = if value < 80 then value / 40 else 2
          text.append(top).append('.').append(value - top * 40)
          first = false
        else text.append('.').append(value)
        value = 0
      i += 1
    text.toString

  /** A string of any of the kinds a name's attribute is written in. */
  def text(element: Element): String =
    import java.nio.charset.StandardCharsets.*
    val charset = element.tag match
      case Utf8String                  => UTF_8
      case PrintableString | Ia5String => US_ASCII
      case TeletexString               => ISO_8859_1 // what is written in it in practice
      case BmpString                   => UTF_16BE
      case other                       => throw new MalformedCertificate(s"A string of tag $other")
    new String(element.bytes, element.from, element.size, charset)

  /** A time, of either kind a certificate's validity is written in, in seconds since 1970. */
  def time(element: Element): Long =
    val digits = element.tag match
      case UtcTime         => 2
      case GeneralizedTime => 4
      case other           => throw new MalformedCertificate(s"A time of tag $other")
    // Year, month, day, hour, minute, second, and `Z`: the only form a certificate may have.
    if element.size != digits + 11 || element.bytes(element.until - 1) != 'Z' then
      throw new MalformedCertificate("A time that is not whole seconds of UTC")
    def number(at: Int, count: Int): Int =
      var value = 0
      var i = 0
      while i < count do
        val digit = element.bytes(element.from + at + i) - '0'
        if digit < 0 || digit > 9 then throw new MalformedCertificate("A time with what is not a digit")
        value = value * 10 + digit
        i += 1
      value
    val written = number(0, digits)
    // Two digits are a year from 1950 to 2049.
    val year = if digits == 4 then written else if written >= 50 then 1900 + written else 2000 + written
    val month = number(digits, 2)
    val day = number(digits + 2, 2)
    val hour = number(digits + 4, 2)
    val minute = number(digits + 6, 2)
    val second = number(digits + 8, 2)
    if month < 1 || month > 12 || day < 1 || day > 31 || hour > 23 || minute > 59 || second > 60 then
      throw new MalformedCertificate("A time out of range")
    daysSince1970(year, month, day) * 86400L + hour * 3600L + minute * 60L + second

  /** The days from the first of 1970 to a date of the Gregorian calendar. */
  private def daysSince1970(year: Int, month: Int, day: Int): Long =
    // Years counted from March, so that the leap day is a year's last.
    val y = if month <= 2 then year - 1 else year
    val era = Math.floorDiv(y, 400)
    val yearOfEra = y - era * 400
    val dayOfYear = (153 * (if month > 2 then month - 3 else month + 9) + 2) / 5 + day - 1
    val dayOfEra = yearOfEra * 365 + yearOfEra / 4 - yearOfEra / 100 + dayOfYear
    era * 146097L + dayOfEra - 719468L
