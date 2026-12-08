package gears.async.tls

import scala.scalajs.js

/** What only this platform makes a `TlsContext` of: on Node.js one of its secure contexts. */
private[tls] trait TlsContextPlatform:

  /** A secure context of the application's own, as `tls.createSecureContext` made it, in place of PEM text. It says
    * what it trusts and who it is, and the context made of it takes neither again. Whether a peer may ask to negotiate
    * a connection of its again is the application's to say too, as it is made: the contexts made here refuse
    * (`secureOptions`, with OpenSSL's `SSL_OP_NO_RENEGOTIATION`).
    */
  def apply(secureContext: js.Object): TlsContext = TlsContext.of(secureContext)
