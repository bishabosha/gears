# TODO

What is open after the TLS module and the buffer work, in the order it is best done. Written 2026-12-04.

## Next

1. ~~Cross-platform TLS test.~~ Done: `tlsInteropJVM/testFull` runs every pair of the three as processes.
2. ~~HTTP/1 building blocks in streams.~~ Done: `ByteReader` (numbers, exact counts, lines, bounded sub-sources),
   `ByteWriter` (the same written, kept until flushed) and `ByteChunk.masked`. Not done, as they are a protocol's own
   and not a stream's: chunked bodies, HPACK, and the SHA-1 and Base64 of WebSocket's handshake, which Scala Native
   and Scala.js do not have in their Java libraries.
3. ~~Decide the OpenSSL version range on Native.~~ Done: 3 and 4, each tested with `tlsNativeOpenssl <major>`; a
   later major is refused when compiling. The CI jobs for it (`test-tls`, `test-tls-native`) have never been run.

## TLS gaps

4. Client certificates.
5. Session resumption.
6. Choosing a server certificate by the name the client asks for, and reloading certificates.
7. JVM differences: half-close fails after a TLS 1.2 peer ends its output, and TLS 1.2 renegotiation is not switched
   off.
8. Native default trust on macOS is OpenSSL's bundle file, not the keychain.
9. Linux has never been run for the Native glue.

## Performance

10. Release-mode numbers. Every Native figure so far is a debug link and every Node figure a fast link.
11. Check whether the Node TLS driver's reliance on `setImmediate` turns holds under load, or find a firmer signal.

## Scala Native

12. When scala-native/scala-native#5485 is in a release, upgrade and set the starvation budget
    (`FailsOnStarvation.DefaultBudgetMillis`) back to zero. Optionally build the branch locally first to confirm it
    fixes the timers test.
13. The nightly switch and snapshot guard in `project/plugins.sbt` and `ioCapBench` look obsolete since the move to
    0.5.13.

## Design follow-ups

14. Capture-checking annotation on buffer lending (`ByteSource.readBuffer`, `ByteSink.writeBuffer`), now that it is
    `private[async]` with TLS as its one user.
15. QUIC client: revisit once TLS is settled. OpenSSL has its own QUIC, and the callbacks for a third-party one.

## Housekeeping

16. Uninstall Homebrew's `s2n`, left from the spike.
17. Push `gears-tls`: its latest commits are local only.
