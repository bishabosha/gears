# HTTP benchmark: baseline

At bc98702c, before the HTTP code was moved onto shared stream pieces. The median of the last three rounds of each
scenario (`httpBench`), on one machine (Apple silicon, macOS, loopback); JVM is Zulu 27, Native is 0.5 release-fast,
JS is Node with Wasm (half the sizes). Between two runs of the same code the JVM's figures move by up to a tenth,
and its `multipart` and `hpack` by more.

## jvm

```
scenario                         base
tcp-echo             50.9 us/op
h1-get               66.1 us/op
h1-get-16            15.4 us/op
h2-get               90.6 us/op
h2-get-16            57.8 us/op
h1-download         785.3 MB/s
h1-chunked          528.4 MB/s
h2-download         466.7 MB/s
h1-upload           714.1 MB/s
h2-upload           386.8 MB/s
gzip-download       186.0 MB/s
sse                  10.5 us/op
ws-small             51.4 us/op
ws-large            572.8 MB/s
ws-compressed        66.5 us/op
multipart           775.7 MB/s
hpack                 4.9 us/op
```

## native

```
scenario                         base
tcp-echo             33.7 us/op
h1-get               57.0 us/op
h1-get-16            12.6 us/op
h2-get               76.7 us/op
h2-get-16            42.3 us/op
h1-download        1020.6 MB/s
h1-chunked          662.9 MB/s
h2-download         578.5 MB/s
h1-upload           713.8 MB/s
h2-upload           476.1 MB/s
gzip-download       226.7 MB/s
sse                  21.4 us/op
ws-small             39.7 us/op
ws-large            427.5 MB/s
ws-compressed        76.7 us/op
multipart           692.3 MB/s
hpack                10.2 us/op
```

## js

```
scenario                         base
tcp-echo             48.6 us/op
h1-get               79.7 us/op
h1-get-16            62.6 us/op
h2-get               97.3 us/op
h2-get-16            90.6 us/op
h1-download         297.4 MB/s
h1-chunked          216.9 MB/s
h2-download         191.3 MB/s
h1-upload           243.1 MB/s
h2-upload           178.8 MB/s
gzip-download        39.3 MB/s
sse                  15.9 us/op
ws-small             57.9 us/op
ws-large            208.6 MB/s
ws-compressed       246.1 us/op
multipart           537.1 MB/s
hpack                14.9 us/op
```
