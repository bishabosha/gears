# io-bench: one source of the handles for the JVM and Scala Native

- machine: Apple M3 Max, Darwin 27.2.0
- date: 2026-11-26
- Scala Native `0.5.14-varhandleopt-v2-SNAPSHOT`, a local build, with sbt 2.1.1; kqueue backend, release-fast

Microseconds per op, lower is better. Three binaries of the native bench, all linked with that Scala Native:

- **Atomic classes**: `97a4a1c1`
- **VarHandle, macro and plain methods**: the commit before this one: on Scala Native the lookup written by a macro,
  the accessors plain methods
- **VarHandle, one inline source**: this commit: `jvm-native/src/main/scala/async/internal/Fields.scala` for both
  platforms, the lookup an inline method (the class from `summonInline[ClassTag[C]].runtimeClass`, the name from
  `constValue[N]`), the accessors inline, and no macro

It compiles and links as it is on the JVM. Each binary was run 7 times at scale 1.0 for each worker count, the three
interleaved: the median. In a heap fixed at 512 MiB the new one makes 17 collections, as the others do.

`pipe-pingpong` with 4 workers has two modes on every binary, about 2.2 and about 7: the one inline source fell in the
slow one here, and without that scenario its geometric mean with 4 workers is 0.997.

## 1 worker

Runs completed: Atomic classes 7, VarHandle, macro and plain methods 7, VarHandle, one inline source 7.

| scenario | Atomic classes | VarHandle, macro and plain methods | VarHandle, one inline source | VarHandle, macro and plain methods / Atomic | VarHandle, one inline source / Atomic |
|---|---:|---:|---:|---:|---:|
| pipe-pingpong | 2.18 | 2.22 | 2.22 | 1.02 | 1.02 |
| pipe-concurrent | 2.03 | 2.03 | 2.05 | 1.00 | 1.01 |
| pipe-stream | 4.61 | 4.63 | 4.55 | 1.00 | 0.99 |
| tcp-pingpong | 21.11 | 20.92 | 21.17 | 0.99 | 1.00 |
| tcp-concurrent | 8.24 | 8.26 | 8.44 | 1.00 | 1.02 |
| tcp-stream | 8.08 | 8.14 | 8.12 | 1.01 | 1.00 |
| tcp-connect | 58.35 | 59.09 | 55.94 | 1.01 | 0.96 |
| tcp-realistic | 10.41 | 10.26 | 10.29 | 0.99 | 0.99 |
| tcp-realistic-bulk | 2.46 | 2.44 | 2.42 | 0.99 | 0.98 |
| tcp-realistic-gather | 2.73 | 2.75 | 2.71 | 1.00 | 0.99 |
| work-realistic | 1.44 | 1.45 | 1.41 | 1.01 | 0.98 |
| unix-pingpong | 2.32 | 2.30 | 2.31 | 0.99 | 1.00 |
| unix-concurrent | 2.14 | 2.16 | 2.19 | 1.01 | 1.02 |
| unix-stream | 16.98 | 17.10 | 17.20 | 1.01 | 1.01 |
| unix-connect | 7.68 | 7.47 | 7.67 | 0.97 | 1.00 |
| udp-pingpong | 27.04 | 27.23 | 27.44 | 1.01 | 1.01 |
| udp-concurrent | 15.73 | 15.68 | 15.56 | 1.00 | 0.99 |
| udp-connected | 22.55 | 22.70 | 22.61 | 1.01 | 1.00 |
| udg-pingpong | 7.42 | 7.60 | 7.63 | 1.02 | 1.03 |
| udg-concurrent | 7.46 | 7.54 | 7.40 | 1.01 | 0.99 |
| fifo-pingpong | 4.35 | 4.40 | 4.40 | 1.01 | 1.01 |
| file-read | 3.86 | 4.01 | 3.85 | 1.04 | 1.00 |
| file-write | 11.84 | 12.13 | 11.96 | 1.02 | 1.01 |
| file-concurrent | 1.29 | 1.16 | 1.13 | 0.89 | 0.88 |
| file-open | 19.71 | 19.57 | 19.57 | 0.99 | 0.99 |
| blocking | 3.85 | 4.25 | 4.09 | 1.10 | 1.06 |
| blocking-concurrent | 1.86 | 1.72 | 1.64 | 0.93 | 0.88 |
| resolve | 0.89 | 0.95 | 0.92 | 1.06 | 1.03 |
| timer-zero | 0.82 | 0.83 | 0.83 | 1.01 | 1.01 |
| timers | 1.11 | 1.11 | 1.11 | 1.00 | 1.00 |
| geometric mean | | | | 1.003 | 0.995 |
| geometric mean without udg-pingpong | | | | 1.002 | 0.994 |

## 4 workers

Runs completed: Atomic classes 7, VarHandle, macro and plain methods 7, VarHandle, one inline source 7.

| scenario | Atomic classes | VarHandle, macro and plain methods | VarHandle, one inline source | VarHandle, macro and plain methods / Atomic | VarHandle, one inline source / Atomic |
|---|---:|---:|---:|---:|---:|
| pipe-pingpong | 2.20 | 2.25 | 6.84 | 1.03 | 3.11 |
| pipe-concurrent | 1.41 | 1.36 | 1.25 | 0.97 | 0.89 |
| pipe-stream | 4.66 | 4.68 | 4.66 | 1.00 | 1.00 |
| tcp-pingpong | 20.89 | 20.82 | 21.27 | 1.00 | 1.02 |
| tcp-concurrent | 6.50 | 6.34 | 6.33 | 0.97 | 0.97 |
| tcp-stream | 8.45 | 8.39 | 8.86 | 0.99 | 1.05 |
| tcp-connect | 58.66 | 58.52 | 57.82 | 1.00 | 0.99 |
| tcp-realistic | 6.20 | 6.34 | 6.38 | 1.02 | 1.03 |
| tcp-realistic-bulk | 0.72 | 0.72 | 0.73 | 1.01 | 1.01 |
| tcp-realistic-gather | 0.79 | 0.81 | 0.82 | 1.03 | 1.04 |
| work-realistic | 1.44 | 1.47 | 1.47 | 1.02 | 1.02 |
| unix-pingpong | 2.31 | 2.37 | 2.36 | 1.03 | 1.02 |
| unix-concurrent | 1.16 | 1.23 | 1.16 | 1.06 | 1.00 |
| unix-stream | 17.12 | 17.49 | 17.24 | 1.02 | 1.01 |
| unix-connect | 7.62 | 7.83 | 7.91 | 1.03 | 1.04 |
| udp-pingpong | 27.56 | 27.41 | 27.42 | 0.99 | 1.00 |
| udp-concurrent | 6.10 | 6.61 | 6.35 | 1.08 | 1.04 |
| udp-connected | 22.88 | 23.02 | 23.14 | 1.01 | 1.01 |
| udg-pingpong | 13.19 | 13.44 | 12.44 | 1.02 | 0.94 |
| udg-concurrent | 3.18 | 3.12 | 3.22 | 0.98 | 1.01 |
| fifo-pingpong | 10.51 | 10.72 | 10.52 | 1.02 | 1.00 |
| file-read | 3.94 | 3.99 | 3.87 | 1.01 | 0.98 |
| file-write | 12.19 | 11.92 | 12.22 | 0.98 | 1.00 |
| file-concurrent | 1.34 | 1.29 | 1.32 | 0.96 | 0.99 |
| file-open | 19.73 | 19.59 | 19.69 | 0.99 | 1.00 |
| blocking | 4.13 | 4.20 | 4.19 | 1.02 | 1.01 |
| blocking-concurrent | 0.74 | 0.66 | 0.63 | 0.90 | 0.86 |
| resolve | 0.97 | 0.92 | 1.00 | 0.96 | 1.04 |
| timer-zero | 0.83 | 0.84 | 0.83 | 1.01 | 1.00 |
| timers | 1.13 | 1.14 | 1.13 | 1.01 | 1.00 |
| geometric mean | | | | 1.003 | 1.036 |
| geometric mean without udg-pingpong | | | | 1.003 | 1.040 |
