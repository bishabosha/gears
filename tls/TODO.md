# TODO

What is open after the TLS module and the buffer work, in the order it is best done. Written 2026-12-04.

## Next

1. **Cross-platform TLS test.** A JVM client against a Native server, and Node against both, over loopback. Each
   engine has only talked to itself and to public servers.
2. **HTTP/1 building blocks in streams.** A buffered reader (a line, exactly N bytes), a bounded sub-stream for
   bodies, and a flushing writer.
3. **Decide the OpenSSL version range on Native.** The glue built against 4.1.1 because its check only rejects
   versions below 3.0. Either test and declare 4.x supported, or cap it.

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
