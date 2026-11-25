# io-bench: the IP socket scenarios across stacks

- gears: `e418ce35`
- machine: Apple M3 Max, Darwin 27.2.0
- JVM: openjdk version "25.0.2" 2026-01-20 LTS
- date: 2026-11-25

Microseconds per op, lower is better. A dash is a scenario the stack was not run for, or has no way to do. Each column is one process that runs the scenarios 5 times at scale 1.0: the median of the last 3. What each scenario does is in `io-bench/stacks/README.md`.

## 1 thread, and the stacks that have only one

| scenario | gears kqueue | gears NIO pool | gears NIO threads | gears on Node.js |
|---|---:|---:|---:|---:|
| tcp-pingpong | 20.75 | 22.22 | 34.74 | 27.29 |
| tcp-concurrent | 8.13 | 8.82 | 11.21 | 14.65 |
| tcp-stream | 7.99 | 9.11 | 8.57 | 21.37 |
| tcp-connect | 59.52 | 77.89 | 107.00 | 78.24 |
| udp-pingpong | 27.19 | 26.41 | 41.50 | 37.33 |
| udp-concurrent | 15.53 | 15.61 | 12.02 | 25.74 |
| udp-connected | 22.53 | 22.51 | 27.19 | 29.53 |

## 4 threads

| scenario | gears kqueue | gears NIO pool | gears NIO threads |
|---|---:|---:|---:|
| tcp-pingpong | 20.96 | 22.11 | 34.99 |
| tcp-concurrent | 6.09 | 6.21 | 9.88 |
| tcp-stream | 8.44 | 8.70 | 8.39 |
| tcp-connect | 60.03 | 76.80 | 103.57 |
| udp-pingpong | 31.65 | 26.48 | 40.39 |
| udp-concurrent | 6.11 | 5.50 | 6.52 |
| udp-connected | 22.51 | 22.80 | 27.66 |

## The stacks

- **gears kqueue**: `EventPollingBackend`, Scala Native 0.5.13, release build
- **gears NIO pool**: `NioPoolBackend`, with `--add-opens java.base/java.lang=ALL-UNNAMED`
- **gears NIO threads**: `NioBackend`, its futures on the JDK's virtual threads
- **gears on Node.js**: `NodeBackend`, Scala.js on WebAssembly with JSPI, Node.js v26.5.0
