# io-bench: the atomic fields on the second Scala Native that knows VarHandles

- machine: Apple M3 Max, Darwin 27.2.0
- date: 2026-11-26
- Scala Native `0.5.14-varhandleopt-v2-SNAPSHOT`, a local build (`~/.ivy2/local`), with sbt 2.1.1; kqueue backend,
  release-fast

Microseconds per op, lower is better. Three binaries of the native bench linked with that Scala Native, and the fourth
from the run before, for comparison in the same rounds:

- **Atomic classes**: `97a4a1c1`
- **intrinsics**: `dfcdb051`, each use the atomic instruction on the field's address, in a small method of its own
- **VarHandle, v2**: `8776a96a` with only the version changed: handles of `gears.async.internal`, each a `VarHandle`
  in a `@static val`, its lookup written by a macro, its accessors plain methods
- **VarHandle, previous snapshot**: the binary of `2026-11-26-native-varhandle-optimizer.md`, linked with
  `0.5.14-varhandleopt-SNAPSHOT`

Each binary was run 7 times at scale 1.0 for each worker count, the four interleaved: the median. In a heap fixed at
512 MiB each of the three new ones makes 17 collections over the scenarios, with 1 worker and with 4. Nothing failed
to compile or to link.

`udg-pingpong` with 4 workers has two modes on every binary, about 7.5 and about 13: without it the geometric means
with 4 workers are 0.980 for the intrinsics, 1.018 for the VarHandles on v2 and 0.995 on the previous snapshot; with 1
worker, 0.981, 1.001 and 1.005.

`ioPollerNative/test` in a debug build still fails with "a worker was starved during the test": 6 tests in a first run,
and "a run ending with many timers pending cancels them" alone when the failed ones are run again.

## 1 worker

Runs completed: Atomic classes 7, intrinsics 7, VarHandle, v2 7, VarHandle, previous snapshot 7.

| scenario | Atomic classes | intrinsics | VarHandle, v2 | VarHandle, previous snapshot | intrinsics / Atomic | VarHandle, v2 / Atomic | VarHandle, previous snapshot / Atomic |
|---|---:|---:|---:|---:|---:|---:|---:|
| pipe-pingpong | 2.22 | 2.12 | 2.26 | 2.24 | 0.96 | 1.02 | 1.01 |
| pipe-concurrent | 2.01 | 1.98 | 2.03 | 2.04 | 0.98 | 1.01 | 1.01 |
| pipe-stream | 4.50 | 4.42 | 4.58 | 4.67 | 0.98 | 1.02 | 1.04 |
| tcp-pingpong | 21.03 | 20.74 | 21.20 | 21.18 | 0.99 | 1.01 | 1.01 |
| tcp-concurrent | 8.27 | 8.15 | 8.35 | 8.29 | 0.99 | 1.01 | 1.00 |
| tcp-stream | 8.43 | 8.14 | 8.07 | 8.09 | 0.97 | 0.96 | 0.96 |
| tcp-connect | 59.64 | 58.64 | 58.16 | 59.62 | 0.98 | 0.98 | 1.00 |
| tcp-realistic | 10.55 | 10.33 | 10.69 | 10.46 | 0.98 | 1.01 | 0.99 |
| tcp-realistic-bulk | 2.47 | 2.42 | 2.57 | 2.45 | 0.98 | 1.04 | 0.99 |
| tcp-realistic-gather | 2.77 | 2.76 | 2.77 | 2.83 | 0.99 | 1.00 | 1.02 |
| work-realistic | 1.45 | 1.44 | 1.44 | 1.46 | 0.99 | 0.99 | 1.01 |
| unix-pingpong | 2.30 | 2.19 | 2.35 | 2.40 | 0.95 | 1.02 | 1.04 |
| unix-concurrent | 2.15 | 2.14 | 2.17 | 2.21 | 0.99 | 1.01 | 1.03 |
| unix-stream | 17.15 | 16.49 | 17.07 | 17.51 | 0.96 | 1.00 | 1.02 |
| unix-connect | 7.62 | 7.39 | 7.64 | 7.53 | 0.97 | 1.00 | 0.99 |
| udp-pingpong | 27.20 | 27.32 | 27.02 | 27.09 | 1.00 | 0.99 | 1.00 |
| udp-concurrent | 15.59 | 15.36 | 15.55 | 15.64 | 0.99 | 1.00 | 1.00 |
| udp-connected | 22.83 | 22.54 | 22.46 | 22.68 | 0.99 | 0.98 | 0.99 |
| udg-pingpong | 7.66 | 7.41 | 7.69 | 7.57 | 0.97 | 1.00 | 0.99 |
| udg-concurrent | 7.43 | 7.31 | 7.32 | 7.31 | 0.98 | 0.99 | 0.98 |
| fifo-pingpong | 4.30 | 4.24 | 4.39 | 4.46 | 0.98 | 1.02 | 1.04 |
| file-read | 3.77 | 4.02 | 3.92 | 3.90 | 1.07 | 1.04 | 1.03 |
| file-write | 11.75 | 11.63 | 11.78 | 11.83 | 0.99 | 1.00 | 1.01 |
| file-concurrent | 1.21 | 1.10 | 1.18 | 1.19 | 0.90 | 0.97 | 0.98 |
| file-open | 19.38 | 19.70 | 19.62 | 19.51 | 1.02 | 1.01 | 1.01 |
| blocking | 3.99 | 4.00 | 4.12 | 4.12 | 1.00 | 1.03 | 1.03 |
| blocking-concurrent | 2.02 | 1.80 | 1.67 | 1.81 | 0.89 | 0.83 | 0.90 |
| resolve | 0.88 | 0.88 | 0.95 | 0.92 | 1.00 | 1.08 | 1.04 |
| timer-zero | 0.82 | 0.81 | 0.84 | 0.85 | 0.98 | 1.02 | 1.04 |
| timers | 1.11 | 1.11 | 1.11 | 1.11 | 1.00 | 1.00 | 1.00 |
| geometric mean | | | | | 0.980 | 1.000 | 1.004 |

## 4 workers

Runs completed: Atomic classes 7, intrinsics 7, VarHandle, v2 7, VarHandle, previous snapshot 7.

| scenario | Atomic classes | intrinsics | VarHandle, v2 | VarHandle, previous snapshot | intrinsics / Atomic | VarHandle, v2 / Atomic | VarHandle, previous snapshot / Atomic |
|---|---:|---:|---:|---:|---:|---:|---:|
| pipe-pingpong | 2.17 | 2.15 | 2.26 | 2.31 | 0.99 | 1.04 | 1.06 |
| pipe-concurrent | 1.25 | 1.19 | 1.39 | 1.23 | 0.95 | 1.11 | 0.98 |
| pipe-stream | 4.66 | 4.50 | 4.79 | 4.69 | 0.97 | 1.03 | 1.01 |
| tcp-pingpong | 21.01 | 21.09 | 21.30 | 21.41 | 1.00 | 1.01 | 1.02 |
| tcp-concurrent | 6.26 | 6.28 | 6.42 | 6.57 | 1.00 | 1.03 | 1.05 |
| tcp-stream | 7.91 | 8.23 | 8.64 | 8.06 | 1.04 | 1.09 | 1.02 |
| tcp-connect | 57.98 | 58.17 | 58.98 | 58.43 | 1.00 | 1.02 | 1.01 |
| tcp-realistic | 6.23 | 6.25 | 6.69 | 6.33 | 1.00 | 1.07 | 1.02 |
| tcp-realistic-bulk | 0.73 | 0.69 | 0.75 | 0.69 | 0.95 | 1.02 | 0.95 |
| tcp-realistic-gather | 0.84 | 0.78 | 0.83 | 0.78 | 0.92 | 0.99 | 0.93 |
| work-realistic | 1.47 | 1.42 | 1.47 | 1.45 | 0.97 | 1.00 | 0.98 |
| unix-pingpong | 2.28 | 2.21 | 2.37 | 2.35 | 0.97 | 1.04 | 1.03 |
| unix-concurrent | 1.21 | 1.20 | 1.39 | 1.14 | 0.99 | 1.14 | 0.94 |
| unix-stream | 16.88 | 16.66 | 17.18 | 17.05 | 0.99 | 1.02 | 1.01 |
| unix-connect | 7.93 | 7.49 | 7.62 | 7.93 | 0.94 | 0.96 | 1.00 |
| udp-pingpong | 26.99 | 27.13 | 28.43 | 27.31 | 1.01 | 1.05 | 1.01 |
| udp-concurrent | 5.96 | 5.68 | 6.17 | 6.17 | 0.95 | 1.04 | 1.04 |
| udp-connected | 22.79 | 22.93 | 23.09 | 23.04 | 1.01 | 1.01 | 1.01 |
| udg-pingpong | 12.94 | 7.48 | 13.31 | 13.33 | 0.58 | 1.03 | 1.03 |
| udg-concurrent | 3.25 | 3.21 | 3.05 | 3.15 | 0.99 | 0.94 | 0.97 |
| fifo-pingpong | 10.79 | 10.79 | 10.66 | 10.43 | 1.00 | 0.99 | 0.97 |
| file-read | 3.98 | 3.91 | 3.93 | 3.90 | 0.98 | 0.99 | 0.98 |
| file-write | 11.88 | 11.73 | 11.79 | 11.84 | 0.99 | 0.99 | 1.00 |
| file-concurrent | 1.32 | 1.32 | 1.35 | 1.33 | 1.00 | 1.02 | 1.01 |
| file-open | 19.75 | 19.66 | 19.95 | 19.74 | 1.00 | 1.01 | 1.00 |
| blocking | 4.16 | 4.17 | 4.17 | 4.25 | 1.00 | 1.00 | 1.02 |
| blocking-concurrent | 0.70 | 0.65 | 0.69 | 0.66 | 0.93 | 0.98 | 0.94 |
| resolve | 1.09 | 0.99 | 1.02 | 0.99 | 0.91 | 0.94 | 0.91 |
| timer-zero | 0.81 | 0.81 | 0.84 | 0.82 | 0.99 | 1.03 | 1.01 |
| timers | 1.13 | 1.13 | 1.13 | 1.13 | 1.00 | 1.00 | 1.00 |
| geometric mean | | | | | 0.962 | 1.019 | 0.996 |
