package gears.async.http

/** Deflate with no wrapping over a window smaller than the largest: which the JDK's `Deflater` cannot be asked for. */
private[http] object RawDeflate:
  val windows = false

  def apply(bits: Int): Zlib.Coder =
    throw new UnsupportedOperationException(s"The JDK writes deflate over a window of 15 bits, and not of $bits")
