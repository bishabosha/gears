# io-bench: the atomic fields on a Scala Native whose optimizer knows VarHandles

- machine: Apple M3 Max, Darwin 27.2.0
- date: 2026-11-26
- Scala Native `0.5.14-varhandleopt-SNAPSHOT`, a local build (`~/.ivy2/local`), with sbt 2.1.1, which its plugin is
  built for; kqueue backend, release-fast

Microseconds per op, lower is better. Three binaries of the native bench, all linked with that Scala Native:

- **Atomic classes**: `97a4a1c1`, each field an `AtomicInteger` or the like beside its object
- **intrinsics**: `dfcdb051`, the fields in their objects, each use the atomic instruction on the field's address, in a
  small method of its own
- **VarHandle**: this commit, the fields in their objects behind the handles of `gears.async.internal`, each a
  `VarHandle` in a `@static val`, its lookup written by a macro, its accessors plain methods that pass the receiver as
  `AnyRef`

Each binary was run 7 times at scale 1.0 for each worker count, the three interleaved: the median. In a heap fixed at
512 MiB each of the three makes 17 collections over the scenarios, with 1 worker and with 4.

On Scala Native 0.5.13 the same VarHandle design was 1.035 of the Atomic classes with 1 worker and 0.987 with 4
(`2026-11-25-native-atomic-fields.md`): `pipe-pingpong` 1.12 there and 1.03 here, `unix-pingpong` 1.09 and 1.05,
`timer-zero` 1.07 and 1.04, `file-concurrent` 1.14 and 0.90.

## 1 worker

Runs completed: atomic 7, intrinsics 7, varhandle-opt 7.

| scenario | Atomic classes | intrinsics | VarHandle | intrinsics / Atomic | VarHandle / Atomic |
|---|---:|---:|---:|---:|---:|
| pipe-pingpong | 2.23 | 2.19 | 2.29 | 0.98 | 1.03 |
| pipe-concurrent | 2.17 | 2.00 | 2.13 | 0.92 | 0.98 |
| pipe-stream | 4.83 | 4.56 | 4.80 | 0.95 | 1.00 |
| tcp-pingpong | 20.79 | 20.84 | 21.11 | 1.00 | 1.02 |
| tcp-concurrent | 8.75 | 8.55 | 8.86 | 0.98 | 1.01 |
| tcp-stream | 9.21 | 8.29 | 8.99 | 0.90 | 0.98 |
| tcp-connect | 58.98 | 60.57 | 58.45 | 1.03 | 0.99 |
| tcp-realistic | 11.28 | 10.80 | 11.27 | 0.96 | 1.00 |
| tcp-realistic-bulk | 2.54 | 2.60 | 2.60 | 1.02 | 1.02 |
| tcp-realistic-gather | 2.96 | 2.87 | 2.98 | 0.97 | 1.01 |
| work-realistic | 1.48 | 1.45 | 1.48 | 0.98 | 1.00 |
| unix-pingpong | 2.33 | 2.33 | 2.44 | 1.00 | 1.05 |
| unix-concurrent | 2.16 | 2.17 | 2.22 | 1.01 | 1.03 |
| unix-stream | 17.33 | 16.90 | 17.57 | 0.97 | 1.01 |
| unix-connect | 7.77 | 7.60 | 7.73 | 0.98 | 1.00 |
| udp-pingpong | 27.90 | 27.64 | 28.43 | 0.99 | 1.02 |
| udp-concurrent | 15.91 | 15.75 | 16.41 | 0.99 | 1.03 |
| udp-connected | 22.74 | 22.76 | 23.13 | 1.00 | 1.02 |
| udg-pingpong | 7.68 | 7.59 | 7.85 | 0.99 | 1.02 |
| udg-concurrent | 7.64 | 7.50 | 7.70 | 0.98 | 1.01 |
| fifo-pingpong | 4.49 | 4.45 | 4.46 | 0.99 | 0.99 |
| file-read | 3.90 | 3.97 | 3.95 | 1.02 | 1.01 |
| file-write | 12.06 | 12.13 | 12.37 | 1.01 | 1.03 |
| file-concurrent | 1.29 | 1.25 | 1.16 | 0.97 | 0.90 |
| file-open | 19.99 | 19.72 | 19.86 | 0.99 | 0.99 |
| blocking | 4.13 | 4.12 | 4.09 | 1.00 | 0.99 |
| blocking-concurrent | 1.79 | 1.86 | 1.82 | 1.04 | 1.02 |
| resolve | 0.90 | 0.93 | 0.99 | 1.03 | 1.10 |
| timer-zero | 0.83 | 0.83 | 0.86 | 1.00 | 1.04 |
| timers | 1.11 | 1.10 | 1.10 | 0.99 | 0.99 |
| geometric mean | | | | 0.987 | 1.009 |

## 4 workers

Runs completed: atomic 7, intrinsics 7, varhandle-opt 7.

| scenario | Atomic classes | intrinsics | VarHandle | intrinsics / Atomic | VarHandle / Atomic |
|---|---:|---:|---:|---:|---:|
| pipe-pingpong | 7.19 | 7.28 | 7.08 | 1.01 | 0.98 |
| pipe-concurrent | 1.58 | 1.76 | 1.48 | 1.12 | 0.94 |
| pipe-stream | 4.78 | 4.87 | 4.77 | 1.02 | 1.00 |
| tcp-pingpong | 20.94 | 20.92 | 20.86 | 1.00 | 1.00 |
| tcp-concurrent | 6.96 | 6.83 | 7.06 | 0.98 | 1.01 |
| tcp-stream | 10.29 | 8.89 | 9.09 | 0.86 | 0.88 |
| tcp-connect | 61.73 | 60.14 | 61.13 | 0.97 | 0.99 |
| tcp-realistic | 7.12 | 6.81 | 6.92 | 0.96 | 0.97 |
| tcp-realistic-bulk | 0.78 | 0.78 | 0.77 | 1.01 | 1.00 |
| tcp-realistic-gather | 0.85 | 0.87 | 0.87 | 1.01 | 1.02 |
| work-realistic | 1.50 | 1.50 | 1.48 | 0.99 | 0.98 |
| unix-pingpong | 2.36 | 2.40 | 2.46 | 1.02 | 1.04 |
| unix-concurrent | 1.81 | 1.66 | 1.81 | 0.92 | 1.00 |
| unix-stream | 17.53 | 17.37 | 18.04 | 0.99 | 1.03 |
| unix-connect | 8.13 | 7.80 | 8.00 | 0.96 | 0.98 |
| udp-pingpong | 31.37 | 29.56 | 28.10 | 0.94 | 0.90 |
| udp-concurrent | 7.79 | 7.50 | 7.23 | 0.96 | 0.93 |
| udp-connected | 23.43 | 23.07 | 23.17 | 0.98 | 0.99 |
| udg-pingpong | 13.59 | 13.46 | 13.38 | 0.99 | 0.99 |
| udg-concurrent | 3.45 | 3.51 | 3.40 | 1.02 | 0.99 |
| fifo-pingpong | 10.88 | 10.95 | 10.67 | 1.01 | 0.98 |
| file-read | 4.06 | 3.92 | 3.95 | 0.97 | 0.97 |
| file-write | 12.51 | 12.12 | 12.23 | 0.97 | 0.98 |
| file-concurrent | 1.43 | 1.34 | 1.29 | 0.93 | 0.90 |
| file-open | 20.08 | 19.82 | 19.88 | 0.99 | 0.99 |
| blocking | 4.31 | 4.05 | 4.29 | 0.94 | 1.00 |
| blocking-concurrent | 0.71 | 0.73 | 0.72 | 1.04 | 1.02 |
| resolve | 1.06 | 1.08 | 0.99 | 1.02 | 0.94 |
| timer-zero | 0.84 | 0.83 | 0.85 | 0.98 | 1.01 |
| timers | 1.13 | 1.13 | 1.12 | 1.00 | 1.00 |
| geometric mean | | | | 0.984 | 0.979 |
