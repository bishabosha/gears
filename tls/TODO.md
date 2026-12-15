# TODO

What is open after the TLS module and the buffer work, in the order it is best done. Written 2026-12-04.

## Next

1. ~~Cross-platform TLS test.~~ Done: `tlsInteropJVM/testFull` runs every pair of the three as processes.
2. ~~HTTP/1 building blocks in streams.~~ Withdrawn: a buffered reader and writer were written and taken out again,
   as they were shaped by one protocol. What a protocol needs to read is left to the work on that protocol.
3. ~~Decide the OpenSSL version range on Native.~~ Done: 3 and 4, each tested with `tlsNativeOpenssl <major>`; a
   later major is refused when compiling. CI runs both (`test-tls`, `test-tls-native`): Linux with 3, macOS with 3 and
   4, when GitHub has a macOS runner to give.

## TLS gaps

4. ~~Client certificates.~~ Done: a server's context that is `requiringClientCertificate`, and a client's context
   that says who it is. Not done: asking without requiring, and telling the application whose certificate it was. On Node a
   certificate that is not trusted is refused by asking the socket's handle (`ssl.verifyError`), which is not of
   Node's documented interface: the suites fail if a Node no longer has it.
5. Session resumption. Tried and parked on the branch `gears-tls-session-resumption`: the three libraries have no
   way in common to keep a client's sessions (the JDK's `SSLContext` keeps its own and hands none over; OpenSSL and
   Node hand each one to the caller to keep). A server on every platform already gives its clients sessions to come
   back with: it is a client of this library that always does a whole handshake.
6. ~~Choosing a server certificate by the name the client asks for, and reloading certificates.~~ Done:
   `identityFor` on a context, on every platform: on the JVM by key managers of the library's own. Names are matched
   whole: no patterns. Reloading is a new `Tls.server`, with nothing changed in one that is in use.
7. ~~JVM difference: half-close fails after a TLS 1.2 peer ends its output.~~ Done, as a rule of every platform:
   with TLS 1.2 a peer's end of output ends ours too, as the JDK has it, and with TLS 1.3 each direction ends on its
   own. And a peer that asks to negotiate a TLS 1.2 connection again is refused on every platform: told no by
   OpenSSL, on Native and within Node, and on the JVM, whose engine can't say no, by failing the connection. Native's
   refusal has no test: nothing there can ask. On Node a secure context of the application's own must say so itself.
8. Native default trust on macOS is OpenSSL's bundle file, not the keychain.
9. ~~Linux has never been run for the Native glue.~~ Done: CI runs it.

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
