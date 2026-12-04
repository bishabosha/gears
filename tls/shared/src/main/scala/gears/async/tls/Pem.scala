package gears.async.tls

import java.util.Base64

/** PEM: encodings written as text, each between a line that says what begins and one that says it has ended. */
private[tls] object Pem:
  private inline val Begin = "-----BEGIN CERTIFICATE-----"
  private inline val End = "-----END CERTIFICATE-----"

  /** The certificates in `text`, each as it is encoded, in the order they are written. What lies between them, and
    * blocks of any other kind, are passed over, as a bundle's comments and a key beside its certificate are. A block
    * that begins and does not end, or is not Base64, fails with a `MalformedCertificate`.
    */
  def certificates(text: String): List[Array[Byte]] =
    val found = List.newBuilder[Array[Byte]]
    var begin = text.indexOf(Begin)
    while begin >= 0 do
      val from = begin + Begin.length
      val end = text.indexOf(End, from)
      if end < 0 then throw new MalformedCertificate("A certificate that begins and does not end")
      // The line breaks taken out first: the decoder that passes over them passes over anything that is not Base64.
      try found += Base64.getDecoder().decode(text.substring(from, end).filterNot(_.isWhitespace))
      catch case _: IllegalArgumentException => throw new MalformedCertificate("A certificate that is not Base64")
      begin = text.indexOf(Begin, end + End.length)
    found.result()

  /** A certificate's encoding as text, in lines of 64 characters. */
  def encode(der: Array[Byte]): String =
    val body = Base64.getMimeEncoder(64, Array[Byte]('\n')).encodeToString(der)
    s"$Begin\n$body\n$End\n"
