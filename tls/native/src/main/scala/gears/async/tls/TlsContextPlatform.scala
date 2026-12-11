package gears.async.tls

/** What only this platform makes a `TlsContext` of: on Scala Native nothing, as OpenSSL is set up from PEM text. */
private[tls] trait TlsContextPlatform
