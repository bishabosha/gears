# HTTP benchmark: after the move onto streams

At 4b55bc7d, against the baseline (bc98702c, `baseline.md`): the same machine, runs and reading of them. The
percentage is how much more is done in the same time.

Where the gains came from, largest first: connections that read and write 64 KB at a time and bodies conflated to
that on their way out, HTTP/2 writing all the frames its windows have room for as one write, a body of events
written many to a write, multipart read by search and not a byte at a time, HPACK decoded four bits at a time and
encoded with the table its reader keeps, and a small message's head and body written as one.

What did not move is what is not HTTP's: a request and its answer over a connection that is otherwise idle
(`h1-get`, `h2-get`, `ws-small`) cost little more than the round trip of the connection itself (`tcp-echo`), and
what is compressed (`gzip-download`, `ws-compressed`) costs what deflate does. On Node a body's bytes are copied
between arrays and buffers an element at a time, which is most of what its transfers cost.

In the run of Scala Native below, `ws-small` and `ws-compressed` read slower than the baseline: run alone they are
as they were (38.8 us and 76 to 86 us), so it is of what ran before them and not of the code.

## jvm

```
scenario                         base                 after
tcp-echo             50.9 us/op   +0%      46.7 us/op   +9%
h1-get               66.1 us/op   +0%      55.9 us/op  +18%
h1-get-16            15.4 us/op   +0%       9.3 us/op  +65%
h2-get               90.6 us/op   +0%      74.3 us/op  +22%
h2-get-16            57.8 us/op   +0%      22.3 us/op +159%
h1-download         785.3 MB/s    +0%    2963.9 MB/s  +277%
h1-chunked          528.4 MB/s    +0%    2000.4 MB/s  +279%
h2-download         466.7 MB/s    +0%    1951.9 MB/s  +318%
h1-upload           714.1 MB/s    +0%    2807.4 MB/s  +293%
h2-upload           386.8 MB/s    +0%    1791.5 MB/s  +363%
gzip-download       186.0 MB/s    +0%     210.4 MB/s   +13%
sse                  10.5 us/op   +0%       0.7 us/op+1314%
ws-small             51.4 us/op   +0%      50.8 us/op   +1%
ws-large            572.8 MB/s    +0%    2005.6 MB/s  +250%
ws-compressed        66.5 us/op   +0%      65.8 us/op   +1%
multipart           775.7 MB/s    +0%    4003.6 MB/s  +416%
hpack                 4.9 us/op   +0%       1.1 us/op +346%
```

## native

```
scenario                         base                 after
tcp-echo             33.7 us/op   +0%      33.3 us/op   +1%
h1-get               57.0 us/op   +0%      50.7 us/op  +13%
h1-get-16            12.6 us/op   +0%       8.6 us/op  +47%
h2-get               76.7 us/op   +0%      60.6 us/op  +27%
h2-get-16            42.3 us/op   +0%      20.2 us/op +109%
h1-download        1020.6 MB/s    +0%    4610.3 MB/s  +352%
h1-chunked          662.9 MB/s    +0%    2880.6 MB/s  +335%
h2-download         578.5 MB/s    +0%    2798.4 MB/s  +384%
h1-upload           713.8 MB/s    +0%    3938.8 MB/s  +452%
h2-upload           476.1 MB/s    +0%    2251.0 MB/s  +373%
gzip-download       226.7 MB/s    +0%     336.8 MB/s   +49%
sse                  21.4 us/op   +0%      11.2 us/op  +91%
ws-small             39.7 us/op   +0%      53.1 us/op  -25%
ws-large            427.5 MB/s    +0%    1067.0 MB/s  +150%
ws-compressed        76.7 us/op   +0%      89.5 us/op  -14%
multipart           692.3 MB/s    +0%     997.3 MB/s   +44%
hpack                10.2 us/op   +0%       4.4 us/op +130%
```

## js

```
scenario                         base                 after
tcp-echo             48.6 us/op   +0%      46.9 us/op   +4%
h1-get               79.7 us/op   +0%      71.0 us/op  +12%
h1-get-16            62.6 us/op   +0%      53.2 us/op  +18%
h2-get               97.3 us/op   +0%      78.2 us/op  +24%
h2-get-16            90.6 us/op   +0%      54.7 us/op  +65%
h1-download         297.4 MB/s    +0%     379.1 MB/s   +27%
h1-chunked          216.9 MB/s    +0%     350.8 MB/s   +62%
h2-download         191.3 MB/s    +0%     327.3 MB/s   +71%
h1-upload           243.1 MB/s    +0%     362.9 MB/s   +49%
h2-upload           178.8 MB/s    +0%     312.1 MB/s   +75%
gzip-download        39.3 MB/s    +0%      39.7 MB/s    +1%
sse                  15.9 us/op   +0%       3.2 us/op +393%
ws-small             57.9 us/op   +0%      58.6 us/op   -1%
ws-large            208.6 MB/s    +0%     328.5 MB/s   +57%
ws-compressed       246.1 us/op   +0%     230.1 us/op   +7%
multipart           537.1 MB/s    +0%    1069.9 MB/s   +99%
hpack                14.9 us/op   +0%       7.0 us/op +115%
```

