# 2.12.4 against 3.0.0-rc.2, 2026-12-31

- Brokers: 3 x c4-standard-24-lssd (24 vCPU, 88 GB, 4 local SSDs in RAID 0), one raft group. Loader: c4-highcpu-48. europe-west1-b.
- Both brokers are the ones of the published linux/amd64 images: 2.12.4 (md5 c85d935e), 3.0.0-rc.2 (8dbc1d58).
- Load: 3M msg/s offered, 256 bytes, 100 messages a push, dedup window 3600 s, 16 qload processes, 120 s. Two rounds, the second
  reversed. Every run starts on an empty cluster, a trimmed disk and an empty page cache. The load of `../2026-12-28-ab-alpha4`.

```
partitions round version  consumed/s  shed  err push p50     p99  e2e p50     p99 lead cores foll cores  lead GB  foll GB  result
1k         1     2.12.4    2,999,882     0    0      4.0  1654.8      8.6  2654.2       13.5        6.0     13.6      8.8  OK
1k         1     rc.2      2,999,934     0    0      3.7    11.4      7.7    22.3       13.1        6.8     14.5      7.8  OK
1k         2     2.12.4    2,999,975     0    0      4.0  1671.2      8.6  2752.5       13.2        6.7     13.8      8.8  OK
1k         2     rc.2      2,999,978     0    0      3.6    11.3      7.5    22.0       13.1        6.7     14.5      7.7  OK
10m        1     2.12.4    2,999,983     0    0      3.7     9.3      8.0    19.7       13.8        6.1     26.0     16.2  OK
10m        1     rc.2      2,999,989     0    0      3.7    10.6      7.9    22.3       13.6        7.0     27.3     17.8  OK
10m        2     2.12.4    2,999,944     0    0      3.7    10.4      7.7    21.5       13.4        7.0     24.9     17.3  OK
10m        2     rc.2      2,999,995     0    0      3.7    10.1      7.8    21.0       13.5        7.0     26.8     17.3  OK
```

Both rounds together, push latency in ms:

| Partitions | Version | p50 | p99 | p99.9 |
|---|---|---|---|---|
| 1,000 | 2.12.4 | 4.0 | 1,671 | 1,966 |
| 1,000 | 3.0.0-rc.2 | 3.6 | 11.3 | 17.2 |
| 10M | 2.12.4 | 3.7 | 9.9 | 16.4 |
| 10M | 3.0.0-rc.2 | 3.7 | 10.4 | 15.9 |

- 1,000 partitions: 2.12.4 stops once in every run, 50 to 70 s in, in all 16 load processes (`ctl/check.py`). 2.12.3 did the same on
  2026-12-24 and 28. rc.2 has no such stop.
- 10M partitions: the same. The p99 of the four runs is 9.3 to 10.6 ms, and the two versions overlap.
- The leader of rc.2 uses 5 to 8% more memory (0.7 to 1.9 GB) and the same CPU.
- Not measured: runs longer than 120 s, a page cache that is full from the start, sub-clusters, the highest rate.

Latency per 10 seconds and disks (`ctl/check.py`):

```
a1-old-1k   push p99 per 10 s: 13 86 9 10 10 1729 301 10 10 10 10 10 5 | processes over 200 ms: 0 0 0 0 0 16 16 0 0 0 0 0 0
            n1 539 MB/s 0.07 ms 40% free 52 GB | n2 532 MB/s 0.07 ms 37% free 56 GB | n3 532 MB/s 0.07 ms 36% free 56 GB
a2-old-1k   push p99 per 10 s: 8 93 9 8 11 1860 717 10 10 11 9 10 5 | processes over 200 ms: 0 0 0 0 0 16 16 0 0 0 0 0 0
            n1 530 MB/s 0.07 ms 36% free 57 GB | n2 531 MB/s 0.07 ms 36% free 56 GB | n3 540 MB/s 0.07 ms 39% free 51 GB
a1-new-1k   push p99 per 10 s: 11 12 13 9 10 10 11 9 9 12 13 13 4 | processes over 200 ms: 0 0 0 0 0 0 0 0 0 0 0 0 0
            n1 544 MB/s 0.07 ms 40% free 58 GB | n2 545 MB/s 0.07 ms 40% free 58 GB | n3 554 MB/s 0.06 ms 43% free 51 GB
a2-new-1k   push p99 per 10 s: 11 11 12 11 11 8 14 10 9 12 13 13 4 | processes over 200 ms: 0 0 0 0 0 0 0 0 0 0 0 0 0
            n1 547 MB/s 0.07 ms 39% free 58 GB | n2 555 MB/s 0.06 ms 42% free 51 GB | n3 548 MB/s 0.06 ms 37% free 58 GB
a1-old-10m  push p99 per 10 s: 10 9 9 9 8 9 11 9 10 9 10 11 4 | processes over 200 ms: 0 0 0 0 0 0 0 0 0 0 0 0 0
            n1 541 MB/s 0.06 ms 40% free 25 GB | n2 535 MB/s 0.06 ms 38% free 39 GB | n3 535 MB/s 0.06 ms 37% free 39 GB
a2-old-10m  push p99 per 10 s: 13 12 10 10 10 10 11 11 10 9 9 12 4 | processes over 200 ms: 0 0 0 0 0 0 0 0 0 0 0 0 0
            n1 537 MB/s 0.06 ms 39% free 34 GB | n2 539 MB/s 0.06 ms 38% free 40 GB | n3 545 MB/s 0.06 ms 42% free 32 GB
a1-new-10m  push p99 per 10 s: 13 11 10 10 11 11 9 10 11 13 9 12 5 | processes over 200 ms: 0 0 0 0 0 0 0 0 0 0 0 0 0
            n1 539 MB/s 0.06 ms 38% free 33 GB | n2 539 MB/s 0.06 ms 38% free 40 GB | n3 545 MB/s 0.06 ms 41% free 28 GB
a2-new-10m  push p99 per 10 s: 11 10 9 12 11 9 8 10 10 9 11 9 3 | processes over 200 ms: 0 0 0 0 0 0 0 0 0 0 0 0 0
            n1 540 MB/s 0.06 ms 39% free 34 GB | n2 539 MB/s 0.06 ms 39% free 38 GB | n3 546 MB/s 0.06 ms 42% free 28 GB
```

The raw files and the scripts are not in the repository.
