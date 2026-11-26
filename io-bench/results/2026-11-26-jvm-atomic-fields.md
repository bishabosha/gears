# io-bench: the atomic fields on the JVM, as Atomic classes and as VarHandles

- machine: Apple M3 Max, Darwin 27.2.0
- JVM: openjdk 25.0.2, `-Xms1g -Xmx1g --add-opens=java.base/java.lang=ALL-UNNAMED`
- date: 2026-11-26

Microseconds per op, lower is better. Two builds of the JVM bench:

- **Atomic classes**: `97a4a1c1`, each field an `AtomicInteger` or the like beside its object
- **VarHandle**: `dfcdb051`, the fields in their objects, each use a call of a `VarHandle` in a `static final` field

Each configuration is a process that runs the scenarios 4 times at scale 1.0, the first 2 dropped as warm-up. Each was
run 4 times for each build, the two builds in turn and their order swapped from one round to the next: the figure is the
median of the 8 passes kept. The last column is in how many of the 4 rounds the VarHandle build's passes were the
faster on average. One machine, with other programs running.

`pipe-pingpong` on NIO pool with 4 workers has two modes, about 2.9 and about 6.2: without it the geometric mean of that
table is 0.962.

### NIO pool, 1 worker

| scenario | Atomic classes | VarHandle | ratio | rounds VarHandle faster |
|---|---:|---:|---:|---:|
| pipe-pingpong | 2.86 | 2.76 | 0.97 | 4/4 |
| pipe-concurrent | 2.95 | 2.83 | 0.96 | 4/4 |
| pipe-stream | 5.56 | 5.45 | 0.98 | 4/4 |
| tcp-pingpong | 22.95 | 23.14 | 1.01 | 2/4 |
| tcp-concurrent | 9.80 | 9.54 | 0.97 | 3/4 |
| tcp-stream | 10.51 | 10.66 | 1.01 | 1/4 |
| tcp-connect | 74.74 | 76.13 | 1.02 | 1/4 |
| tcp-realistic | 10.55 | 9.80 | 0.93 | 2/4 |
| tcp-realistic-bulk | 0.92 | 0.87 | 0.95 | 2/4 |
| tcp-realistic-gather | 0.98 | 0.93 | 0.95 | 2/4 |
| work-realistic | 0.12 | 0.12 | 0.99 | 4/4 |
| unix-pingpong | 2.87 | 2.83 | 0.98 | 3/4 |
| unix-concurrent | 3.04 | 2.91 | 0.96 | 4/4 |
| unix-stream | 21.93 | 21.49 | 0.98 | 4/4 |
| unix-connect | 15.37 | 14.67 | 0.95 | 4/4 |
| udp-pingpong | 27.88 | 27.19 | 0.98 | 3/4 |
| udp-concurrent | 16.21 | 15.87 | 0.98 | 2/4 |
| udp-connected | 23.22 | 23.07 | 0.99 | 4/4 |
| file-read | 10.57 | 9.87 | 0.93 | 4/4 |
| file-write | 16.48 | 15.66 | 0.95 | 4/4 |
| file-concurrent | 0.99 | 0.89 | 0.90 | 3/4 |
| file-open | 23.65 | 23.30 | 0.99 | 3/4 |
| blocking | 9.61 | 9.74 | 1.01 | 3/4 |
| blocking-concurrent | 0.83 | 0.77 | 0.93 | 4/4 |
| resolve | 0.42 | 0.35 | 0.82 | 4/4 |
| timer-zero | 1.09 | 1.04 | 0.96 | 3/4 |
| timers | 1.94 | 1.87 | 0.97 | 3/4 |
| geometric mean | | | 0.963 | 84/108 |

### NIO pool, 4 workers

| scenario | Atomic classes | VarHandle | ratio | rounds VarHandle faster |
|---|---:|---:|---:|---:|
| pipe-pingpong | 6.21 | 2.90 | 0.47 | 3/4 |
| pipe-concurrent | 2.70 | 2.02 | 0.75 | 2/4 |
| pipe-stream | 5.81 | 5.50 | 0.95 | 4/4 |
| tcp-pingpong | 23.98 | 22.99 | 0.96 | 3/4 |
| tcp-concurrent | 7.46 | 6.75 | 0.90 | 3/4 |
| tcp-stream | 10.77 | 10.63 | 0.99 | 3/4 |
| tcp-connect | 74.50 | 73.11 | 0.98 | 3/4 |
| tcp-realistic | 7.00 | 6.77 | 0.97 | 2/4 |
| tcp-realistic-bulk | 0.45 | 0.45 | 0.99 | 2/4 |
| tcp-realistic-gather | 0.49 | 0.48 | 0.98 | 2/4 |
| work-realistic | 0.12 | 0.12 | 1.02 | 0/4 |
| unix-pingpong | 2.95 | 2.92 | 0.99 | 4/4 |
| unix-concurrent | 2.31 | 2.40 | 1.04 | 2/4 |
| unix-stream | 22.30 | 22.13 | 0.99 | 2/4 |
| unix-connect | 15.73 | 15.40 | 0.98 | 3/4 |
| udp-pingpong | 28.99 | 26.71 | 0.92 | 4/4 |
| udp-concurrent | 7.63 | 7.67 | 1.00 | 2/4 |
| udp-connected | 23.98 | 22.77 | 0.95 | 3/4 |
| file-read | 9.92 | 9.94 | 1.00 | 3/4 |
| file-write | 16.23 | 15.25 | 0.94 | 3/4 |
| file-concurrent | 1.36 | 1.42 | 1.04 | 1/4 |
| file-open | 23.06 | 22.94 | 0.99 | 3/4 |
| blocking | 9.82 | 9.68 | 0.99 | 2/4 |
| blocking-concurrent | 0.67 | 0.60 | 0.89 | 3/4 |
| resolve | 0.39 | 0.35 | 0.89 | 2/4 |
| timer-zero | 1.10 | 1.06 | 0.96 | 4/4 |
| timers | 1.52 | 1.54 | 1.01 | 1/4 |
| geometric mean | | | 0.937 | 69/108 |

### NIO threads, 1 worker

| scenario | Atomic classes | VarHandle | ratio | rounds VarHandle faster |
|---|---:|---:|---:|---:|
| pipe-pingpong | 17.61 | 18.12 | 1.03 | 2/4 |
| pipe-concurrent | 6.04 | 6.30 | 1.04 | 0/4 |
| pipe-stream | 12.40 | 13.90 | 1.12 | 0/4 |
| tcp-pingpong | 36.23 | 37.50 | 1.04 | 1/4 |
| tcp-concurrent | 12.22 | 12.66 | 1.04 | 1/4 |
| tcp-stream | 9.87 | 13.77 | 1.40 | 0/4 |
| tcp-connect | 106.96 | 113.93 | 1.07 | 0/4 |
| tcp-realistic | 12.57 | 13.40 | 1.07 | 0/4 |
| tcp-realistic-bulk | 0.78 | 0.87 | 1.11 | 1/4 |
| tcp-realistic-gather | 0.82 | 0.87 | 1.05 | 2/4 |
| work-realistic | 0.12 | 0.12 | 1.01 | 1/4 |
| unix-pingpong | 18.26 | 18.81 | 1.03 | 1/4 |
| unix-concurrent | 6.32 | 6.32 | 1.00 | 2/4 |
| unix-stream | 33.77 | 43.67 | 1.29 | 1/4 |
| unix-connect | 61.85 | 61.31 | 0.99 | 3/4 |
| udp-pingpong | 41.59 | 44.24 | 1.06 | 1/4 |
| udp-concurrent | 12.05 | 12.10 | 1.00 | 2/4 |
| udp-connected | 29.83 | 30.87 | 1.03 | 1/4 |
| file-read | 0.42 | 0.39 | 0.93 | 3/4 |
| file-write | 4.68 | 4.67 | 1.00 | 2/4 |
| file-concurrent | 1.08 | 1.07 | 0.99 | 3/4 |
| file-open | 10.93 | 11.40 | 1.04 | 1/4 |
| blocking | 0.16 | 0.13 | 0.84 | 4/4 |
| blocking-concurrent | 0.02 | 0.01 | 0.84 | 3/4 |
| resolve | 0.46 | 0.45 | 0.98 | 3/4 |
| timer-zero | 0.48 | 0.64 | 1.33 | 1/4 |
| timers | 2.09 | 2.25 | 1.08 | 1/4 |
| geometric mean | | | 1.046 | 40/108 |

### NIO threads, 4 workers

| scenario | Atomic classes | VarHandle | ratio | rounds VarHandle faster |
|---|---:|---:|---:|---:|
| pipe-pingpong | 17.29 | 17.27 | 1.00 | 2/4 |
| pipe-concurrent | 5.63 | 5.46 | 0.97 | 3/4 |
| pipe-stream | 12.04 | 11.32 | 0.94 | 3/4 |
| tcp-pingpong | 38.66 | 36.61 | 0.95 | 4/4 |
| tcp-concurrent | 10.81 | 10.44 | 0.97 | 4/4 |
| tcp-stream | 12.35 | 11.83 | 0.96 | 2/4 |
| tcp-connect | 104.08 | 105.38 | 1.01 | 2/4 |
| tcp-realistic | 10.66 | 10.55 | 0.99 | 3/4 |
| tcp-realistic-bulk | 0.68 | 0.67 | 0.99 | 3/4 |
| tcp-realistic-gather | 0.70 | 0.69 | 0.98 | 3/4 |
| work-realistic | 0.12 | 0.12 | 1.00 | 2/4 |
| unix-pingpong | 18.31 | 17.94 | 0.98 | 3/4 |
| unix-concurrent | 5.45 | 5.35 | 0.98 | 2/4 |
| unix-stream | 28.74 | 34.66 | 1.21 | 1/4 |
| unix-connect | 57.68 | 58.82 | 1.02 | 1/4 |
| udp-pingpong | 44.97 | 43.38 | 0.96 | 3/4 |
| udp-concurrent | 6.76 | 6.69 | 0.99 | 2/4 |
| udp-connected | 30.99 | 30.82 | 0.99 | 2/4 |
| file-read | 0.43 | 0.45 | 1.04 | 1/4 |
| file-write | 4.81 | 4.62 | 0.96 | 2/4 |
| file-concurrent | 1.06 | 1.10 | 1.04 | 0/4 |
| file-open | 11.34 | 11.08 | 0.98 | 3/4 |
| blocking | 0.15 | 0.16 | 1.04 | 2/4 |
| blocking-concurrent | 0.02 | 0.01 | 0.94 | 3/4 |
| resolve | 0.43 | 0.47 | 1.10 | 1/4 |
| timer-zero | 0.45 | 0.56 | 1.25 | 0/4 |
| timers | 1.58 | 1.57 | 0.99 | 2/4 |
| geometric mean | | | 1.006 | 59/108 |
