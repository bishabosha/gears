# io-bench: the atomic fields on Scala Native, as Atomic classes, VarHandles and intrinsics

- machine: Apple M3 Max, Darwin 27.2.0
- date: 2026-11-25
- Scala Native 0.5.13, kqueue backend, release-fast

Microseconds per op, lower is better. Three binaries of the native bench:

- **Atomic classes**: `97a4a1c1`, each field an `AtomicInteger` or the like beside its object
- **VarHandle**: `e418ce35`, the fields in their objects, each use a call of a `VarHandle` in a static field
- **intrinsics**: `22db6a78`, the fields in their objects, each use the atomic instruction on the field's address

Each binary was run 7 times at scale 1.0 for each worker count, the three interleaved: the median. `udg-pingpong` with
4 workers has two modes on every binary, about 8 and about 13, so its ratio there says which mode the median fell in.

A loop over 1024 objects, the same three ways (nanoseconds per op, release-fast, one thread):

| operation | Atomic classes | VarHandle | intrinsics |
|---|---:|---:|---:|
| getAndIncrement | 1.0 | 4.3 | 0.8 |
| get and compareAndSet | 1.9 | 13.0 | 1.6 |
| getAndSet of a reference | 1.4 | 4.7 | 0.8 |

## 1 worker

Runs completed: atomic 7, varhandle 7, intrinsics 7.

| scenario | Atomic classes | VarHandle | intrinsics | VarHandle / Atomic | intrinsics / Atomic |
|---|---:|---:|---:|---:|---:|
| pipe-pingpong | 2.12 | 2.38 | 2.27 | 1.12 | 1.07 |
| pipe-concurrent | 1.99 | 2.12 | 2.06 | 1.07 | 1.03 |
| pipe-stream | 4.44 | 4.66 | 4.48 | 1.05 | 1.01 |
| tcp-pingpong | 21.06 | 21.18 | 21.19 | 1.01 | 1.01 |
| tcp-concurrent | 7.84 | 8.28 | 8.08 | 1.06 | 1.03 |
| tcp-stream | 7.75 | 8.00 | 8.71 | 1.03 | 1.12 |
| tcp-connect | 57.93 | 59.29 | 58.44 | 1.02 | 1.01 |
| tcp-realistic | 10.23 | 10.24 | 10.19 | 1.00 | 1.00 |
| tcp-realistic-bulk | 2.41 | 2.45 | 2.44 | 1.01 | 1.01 |
| tcp-realistic-gather | 2.69 | 2.71 | 2.71 | 1.01 | 1.01 |
| work-realistic | 1.42 | 1.44 | 1.43 | 1.01 | 1.01 |
| unix-pingpong | 2.23 | 2.44 | 2.37 | 1.09 | 1.06 |
| unix-concurrent | 2.14 | 2.25 | 2.19 | 1.05 | 1.03 |
| unix-stream | 16.65 | 17.71 | 17.20 | 1.06 | 1.03 |
| unix-connect | 7.57 | 7.74 | 7.55 | 1.02 | 1.00 |
| udp-pingpong | 27.14 | 27.11 | 26.89 | 1.00 | 0.99 |
| udp-concurrent | 15.18 | 15.73 | 15.29 | 1.04 | 1.01 |
| udp-connected | 22.00 | 22.23 | 22.31 | 1.01 | 1.01 |
| udg-pingpong | 7.54 | 7.81 | 7.66 | 1.04 | 1.02 |
| udg-concurrent | 7.27 | 7.53 | 7.39 | 1.03 | 1.02 |
| fifo-pingpong | 4.19 | 4.43 | 4.37 | 1.06 | 1.04 |
| file-read | 3.79 | 4.03 | 3.95 | 1.06 | 1.04 |
| file-write | 12.04 | 12.24 | 11.97 | 1.02 | 0.99 |
| file-concurrent | 1.17 | 1.34 | 1.27 | 1.14 | 1.08 |
| file-open | 19.38 | 19.82 | 19.45 | 1.02 | 1.00 |
| blocking | 4.11 | 4.15 | 4.11 | 1.01 | 1.00 |
| blocking-concurrent | 1.97 | 1.96 | 1.91 | 0.99 | 0.97 |
| resolve | 1.02 | 1.00 | 1.03 | 0.98 | 1.01 |
| timer-zero | 0.80 | 0.86 | 0.85 | 1.07 | 1.05 |
| timers | 1.17 | 1.15 | 1.17 | 0.99 | 1.00 |
| geometric mean | | | | 1.035 | 1.022 |

## 4 workers

Runs completed: atomic 7, varhandle 7, intrinsics 7.

| scenario | Atomic classes | VarHandle | intrinsics | VarHandle / Atomic | intrinsics / Atomic |
|---|---:|---:|---:|---:|---:|
| pipe-pingpong | 7.13 | 6.71 | 6.43 | 0.94 | 0.90 |
| pipe-concurrent | 1.20 | 1.18 | 1.18 | 0.99 | 0.98 |
| pipe-stream | 4.48 | 4.69 | 4.57 | 1.05 | 1.02 |
| tcp-pingpong | 21.01 | 21.16 | 20.98 | 1.01 | 1.00 |
| tcp-concurrent | 6.16 | 6.15 | 6.14 | 1.00 | 1.00 |
| tcp-stream | 7.83 | 8.27 | 8.37 | 1.06 | 1.07 |
| tcp-connect | 58.00 | 59.18 | 58.22 | 1.02 | 1.00 |
| tcp-realistic | 6.08 | 5.99 | 5.98 | 0.99 | 0.98 |
| tcp-realistic-bulk | 0.68 | 0.67 | 0.67 | 0.99 | 0.99 |
| tcp-realistic-gather | 0.77 | 0.77 | 0.79 | 0.99 | 1.02 |
| work-realistic | 1.42 | 1.43 | 1.45 | 1.00 | 1.02 |
| unix-pingpong | 2.25 | 2.48 | 2.36 | 1.11 | 1.05 |
| unix-concurrent | 1.14 | 1.10 | 1.10 | 0.96 | 0.96 |
| unix-stream | 16.65 | 17.90 | 17.20 | 1.07 | 1.03 |
| unix-connect | 7.67 | 7.87 | 7.67 | 1.03 | 1.00 |
| udp-pingpong | 26.63 | 27.28 | 26.73 | 1.02 | 1.00 |
| udp-concurrent | 5.68 | 5.83 | 5.73 | 1.03 | 1.01 |
| udp-connected | 22.90 | 22.66 | 22.64 | 0.99 | 0.99 |
| udg-pingpong | 12.84 | 7.98 | 13.21 | 0.62 | 1.03 |
| udg-concurrent | 3.13 | 3.11 | 3.08 | 0.99 | 0.98 |
| fifo-pingpong | 10.66 | 9.82 | 10.47 | 0.92 | 0.98 |
| file-read | 4.11 | 4.00 | 3.98 | 0.97 | 0.97 |
| file-write | 12.19 | 12.18 | 12.09 | 1.00 | 0.99 |
| file-concurrent | 1.34 | 1.34 | 1.35 | 1.00 | 1.01 |
| file-open | 19.59 | 19.50 | 19.62 | 1.00 | 1.00 |
| blocking | 4.34 | 4.25 | 4.21 | 0.98 | 0.97 |
| blocking-concurrent | 0.78 | 0.74 | 0.71 | 0.95 | 0.91 |
| resolve | 1.02 | 1.00 | 1.05 | 0.98 | 1.03 |
| timer-zero | 0.80 | 0.86 | 0.84 | 1.07 | 1.04 |
| timers | 1.23 | 1.22 | 1.23 | 0.99 | 1.00 |
| geometric mean | | | | 0.987 | 0.998 |

## Memory

Measured 2026-11-26, over all the scenarios at scale 1.0, each figure the same in every one of 3 runs unless a range is given.

Scala Native, the three binaries built again with the collector's statistics (`-DGC_ENABLE_STATS`), in a heap fixed at
512 MiB (`GC_INITIAL_HEAP_SIZE` and `GC_MAXIMUM_HEAP_SIZE`), so that the number of collections follows what is allocated:

| | Atomic classes | VarHandle | intrinsics |
|---|---:|---:|---:|
| collections, 1 worker | 17 | 17 | 20 |
| collections, 4 workers | 17 | 17 | 20 |
| time in collections, 1 worker (ms) | 27–29 | 27–33 | 30–32 |
| time in collections, 4 workers (ms) | 30–32 | 30–32 | 35–36 |
| peak resident memory, 1 worker, heap not fixed (MiB) | 170 | 170 | 170 |

With 4 workers and the heap not fixed, the peak is 227 or 307 MiB on every binary, from one run to the next.

The JVM, `97a4a1c1` (Atomic classes) against `22db6a78` (VarHandles), 4 workers, one pass of the scenarios, the parallel
collector with a young generation fixed at 64 MiB, 2 runs each:

| | Atomic classes | VarHandle |
|---|---:|---:|
| young collections, NIO pool | 41, 41 | 41, 40 |
| young collections, NIO threads | 36, 36 | 36, 37 |

## Where the intrinsics' allocation came from

Measured 2026-11-26. Four more builds of the native bench at `22db6a78` or from it, with the collector's statistics, in a
heap fixed at 512 MiB, over all the scenarios (the same count with 1 worker and with 4, in every run):

| build | collections |
|---|---:|
| Atomic classes (`97a4a1c1`) | 17 |
| intrinsics, through the handles' inline methods (`22db6a78`) | 20 |
| intrinsics written out in each class, with no handle, each use inlined (`@alwaysinline`) | 20 |
| intrinsics written out in each class, each operation a small method of its own | 17 |
| intrinsics through the handles, each use a call of a small local method (the commit after `560573c1`) | 17 |

Written straight into a larger method, the `Ptr` made of the field's address is allocated at every use; in a method
that does nothing else the optimizer takes it out. The handles are not what costs.

Times, microseconds per op, 1 worker, 7 runs interleaved, the median, on the scenarios where the difference showed:

| scenario | Atomic classes | intrinsics inlined | intrinsics in small methods | inlined / Atomic | small methods / Atomic |
|---|---:|---:|---:|---:|---:|
| pipe-pingpong | 2.21 | 2.32 | 2.21 | 1.05 | 1.00 |
| pipe-concurrent | 2.07 | 2.14 | 2.07 | 1.04 | 1.00 |
| unix-pingpong | 2.34 | 2.45 | 2.33 | 1.05 | 0.99 |
| fifo-pingpong | 4.52 | 4.71 | 4.50 | 1.04 | 1.00 |
| file-concurrent | 1.34 | 1.38 | 1.30 | 1.03 | 0.97 |
| timer-zero | 0.84 | 0.88 | 0.84 | 1.05 | 1.00 |
| geometric mean | | | | 1.043 | 0.994 |

Over all 30 scenarios, the intrinsics written out in each class, 7 runs interleaved with the Atomic classes: inlined,
1.007 with 1 worker and 1.008 with 4; in small methods, 1.000 and 1.010.
