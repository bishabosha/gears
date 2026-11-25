# io-bench: the IP socket scenarios across stacks

- gears: `22db6a78`
- machine: Apple M3 Max, Darwin 27.2.0
- JVM: openjdk version "25.0.2" 2026-01-20 LTS
- date: 2026-11-25

Microseconds per op, lower is better. A dash is a scenario the stack was not run for, or has no way to do. Each column is one process that runs the scenarios 5 times at scale 1.0: the median of the last 3. What each scenario does is in `io-bench/stacks/README.md`.

## 1 thread, and the stacks that have only one

| scenario | gears kqueue |
|---|---:|
| tcp-pingpong | 20.76 |
| tcp-concurrent | 8.24 |
| tcp-stream | 8.67 |
| tcp-connect | 59.54 |
| udp-pingpong | 26.98 |
| udp-concurrent | 15.71 |
| udp-connected | 22.65 |

## 4 threads

| scenario | gears kqueue |
|---|---:|
| tcp-pingpong | 20.82 |
| tcp-concurrent | 6.22 |
| tcp-stream | 8.43 |
| tcp-connect | 60.46 |
| udp-pingpong | 27.11 |
| udp-concurrent | 5.97 |
| udp-connected | 22.55 |

## The stacks

- **gears kqueue**: `EventPollingBackend`, Scala Native 0.5.13, release build
