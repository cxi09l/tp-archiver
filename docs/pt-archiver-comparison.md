# Comparison with pt-archiver

How fast is tp-archiver next to pt-archiver 3.7.2, the archiving tool in Percona Toolkit,
on the same MySQL table?

## Conclusions

- **When pt-archiver is tuned, the two are close.** Comparing the fastest setup of each,
  one tp-archiver worker took 15 to 29% less time than one pt-archiver process. Part of
  that is concurrency: one worker reads ahead on a second connection, while one process
  does one thing at a time.
- **With four at once on old rows stored together, there is no clear winner.** The ranges
  of the runs overlap. pt-archiver has no option for this: it was started four times, each
  with its own date range.
- **pt-archiver was faster at walking the date index for spread-out rows,** in all four
  comparisons: 20.7 s against 25.4 s for a purge and 21.5 s against 24.9 s for an archive,
  and with four at once 16.6 s against 21.4 s and 16.5 s against 21.5 s. With one worker,
  tp-archiver read about twice as much from disk, because it
  [reads while it deletes](#why-the-date-index-was-slower-for-spread-out-rows). Both tools
  have a faster setup for this job.
- **With default options the gap is large:** 20.2 s against 273.7 s for the oldest 10%.
  pt-archiver deletes and commits one row at a time unless told otherwise.
- **Both were correct.** In all 118 runs, no row was lost, archived twice, or deleted
  without matching.

| Job | Fastest pt-archiver, 1 process | Fastest tp-archiver, 1 worker |
|---|---|---|
| Purge the oldest 10% | 15.1 s (14.7 to 16.4) | 12.4 s (12.1 to 13.1) |
| Archive the oldest 10% | 17.1 s (16.7 to 17.2) | 14.6 s (14.4 to 15.3) |
| Purge 1%, spread out | 13.2 s (12.9 to 16.1) | 9.6 s (9.4 to 10.2) |
| Archive 1%, spread out | 14.2 s (13.5 to 15.3) | 10.0 s (9.5 to 10.6) |

## Differences that affect the numbers

- When archiving, tp-archiver syncs each chunk to disk, reads it back to compare
  checksums, and saves its progress before it deletes. pt-archiver documents that it
  flushes its file. The archive times do not buy the same guarantees.
- Every pt-archiver archive run except the default one used `--buffer`, which flushes the
  file once per commit instead of after every row. Its manual says that this is faster but
  can lose data in a crash.
- pt-archiver wrote tab-separated text. tp-archiver wrote JSON lines, or Parquet by default.

## Tuning pt-archiver

- Set `--limit` and `--commit-each`. The defaults are one row per query and per commit.
- For old rows stored together, add `--bulk-delete`, and `i=` with the date index. These
  cut the purge from 70.3 s to 21.0 s and then to 15.1 s.
- For spread-out rows, `--bulk-delete` did not help (16.0 s against 13.2 s), because each
  bulk delete scans the chunk's whole key range again.
- Give `--commit-each` together with `--bulk-delete`. The manual says that the second
  implies the first, but without it 3.7.2 sent an extra statement for every row. In a trial
  on 200,000 rows, adding it cut a purge from 3.7 s to 0.7 s. This is a
  [known report](https://bugs.launchpad.net/bugs/1610259).
- `--primary-key-only` made no measurable difference to these purges.

## Method

- MySQL 8.4.13 on a GitHub Actions runner with 4 CPUs, 28 December 2026.
- The table, the cold start before every run and the server settings are those of the
  [scan benchmarks](benchmarks.md): 5,000,000 rows, 1,223 MB, a 128 MB buffer pool and no
  binary log. Connections are not encrypted.
- pt-archiver is the unmodified program from the `percona/percona-toolkit:3.7.2` image.
  Both tools run in that container and are started in the same way.
- Every pt-archiver run, including "default options", also has `--no-version-check`,
  `--no-check-charset`, `--charset utf8mb4` and `--no-safe-auto-increment`. The last one
  turns off a protection that MySQL 8 does not need, and that tp-archiver skips there too.
- Both use chunks of 1,000 rows, except pt-archiver with default options.
- "Statements" includes preparing and closing prepared statements, so most tp-archiver
  queries count three times and pt-archiver's count once.
- Archives go to a local disk.
- Times are for the whole command. They are medians of three runs, with the fastest and
  slowest in brackets. A run is stopped after 300 s.
- After every run, the rows missing from the table are compared with the rows that should
  have been deleted, and with the rows in the archive, including the payload.

"Date index" means `i=` in pt-archiver's DSN and `order_by` in tp-archiver.

## Results

### Purge, oldest 10% (499,999 rows)

| Setup | Total | Statements | Read from disk |
|---|---|---|---|
| pt-archiver, default options | 273.7 s (267.2 to 274.9) | 1500027 | 1622 MB |
| pt-archiver, 1000 rows per commit | 70.3 s (69.4 to 71.4) | 506024 | 2549 MB |
| pt-archiver, bulk delete | 21.0 s (20.8 to 22.4) | 6525 | 2591 MB |
| pt-archiver, bulk delete, keys only | 20.8 s (19.7 to 21.1) | 6525 | 2601 MB |
| pt-archiver, bulk delete, date index | 15.1 s (14.7 to 16.4) | 6525 | 333 MB |
| pt-archiver, bulk delete, date index, 4 processes | 11.4 s (9.7 to 12.5) | 6598 | 645 MB |
| tp-archiver, default options | 20.2 s (20.1 to 20.6) | 3612 | 1816 MB |
| tp-archiver, 4 workers | 17.6 s (17.3 to 18.7) | 3685 | 2132 MB |
| tp-archiver, date index | 12.4 s (12.1 to 13.1) | 3012 | 417 MB |
| tp-archiver, date index, 4 workers | 10.3 s (10.0 to 11.0) | 3069 | 653 MB |

### Purge, 1% spread out (50,125 rows)

| Setup | Total | Statements | Read from disk |
|---|---|---|---|
| pt-archiver, default options | 30.5 s (29.9 to 31.0) | 150405 | 1359 MB |
| pt-archiver, 1000 rows per commit | 13.2 s (12.9 to 16.1) | 50758 | 1471 MB |
| pt-archiver, bulk delete | 16.0 s (15.6 to 17.1) | 684 | 1800 MB |
| pt-archiver, bulk delete, keys only | 16.0 s (15.1 to 18.1) | 684 | 1805 MB |
| pt-archiver, bulk delete, date index | 20.7 s (20.4 to 21.0) | 684 | 1210 MB |
| pt-archiver, bulk delete, date index, 4 processes | 16.6 s (16.5 to 17.0) | 762 | 2043 MB |
| tp-archiver, default options | 9.6 s (9.4 to 10.2) | 915 | 1528 MB |
| tp-archiver, 4 workers | 9.0 s (8.9 to 10.2) | 939 | 1475 MB |
| tp-archiver, date index | 25.4 s (24.8 to 25.6) | 318 | 2392 MB |
| tp-archiver, date index, 4 workers | 21.4 s (21.4 to 21.5) | 330 | 2144 MB |

### Archive, oldest 10% (499,999 rows)

| Setup | Total | Statements | Read from disk | Archive size |
|---|---|---|---|---|
| pt-archiver, default options | over 300 s (one run) | 1500025 | 1308 MB | 116 MB |
| pt-archiver, 1000 rows per commit | 72.8 s (72.8 to 77.9) | 506024 | 2547 MB | 116 MB |
| pt-archiver, bulk delete | 22.5 s (21.9 to 23.9) | 6525 | 2572 MB | 116 MB |
| pt-archiver, bulk delete, date index | 17.1 s (16.7 to 17.2) | 6525 | 398 MB | 116 MB |
| pt-archiver, bulk delete, date index, 4 processes | 10.9 s (10.7 to 11.7) | 6598 | 593 MB | 116 MB |
| tp-archiver, default options (Parquet) | 22.1 s (21.5 to 22.3) | 3612 | 1730 MB | 18 MB |
| tp-archiver, JSON lines | 21.1 s (20.9 to 22.1) | 3612 | 1715 MB | 145 MB |
| tp-archiver, JSON lines, 4 workers | 18.6 s (18.6 to 18.8) | 3727 | 2116 MB | 145 MB |
| tp-archiver, JSON lines, date index | 14.6 s (14.4 to 15.3) | 3012 | 396 MB | 145 MB |
| tp-archiver, JSON lines, date index, 4 workers | 11.6 s (11.3 to 12.2) | 3121 | 633 MB | 145 MB |

The default pt-archiver run had deleted every row when it was stopped, but had not exited.

### Archive, 1% spread out (50,125 rows)

| Setup | Total | Statements | Read from disk | Archive size |
|---|---|---|---|---|
| pt-archiver, default options | 31.9 s (29.9 to 32.9) | 150405 | 1357 MB | 12 MB |
| pt-archiver, 1000 rows per commit | 14.2 s (13.5 to 15.3) | 50758 | 1432 MB | 12 MB |
| pt-archiver, bulk delete | 16.3 s (15.5 to 17.9) | 684 | 1840 MB | 12 MB |
| pt-archiver, bulk delete, date index | 21.5 s (20.9 to 21.5) | 684 | 1272 MB | 12 MB |
| pt-archiver, bulk delete, date index, 4 processes | 16.5 s (16.4 to 16.7) | 762 | 2016 MB | 12 MB |
| tp-archiver, default options (Parquet) | 10.6 s (9.7 to 10.6) | 915 | 1542 MB | 2 MB |
| tp-archiver, JSON lines | 10.0 s (9.5 to 10.6) | 915 | 1482 MB | 15 MB |
| tp-archiver, JSON lines, 4 workers | 10.0 s (9.0 to 10.0) | 930 | 1480 MB | 15 MB |
| tp-archiver, JSON lines, date index | 24.9 s (24.7 to 26.8) | 318 | 2347 MB | 15 MB |
| tp-archiver, JSON lines, date index, 4 workers | 21.5 s (21.4 to 21.7) | 326 | 2176 MB | 15 MB |

The payload in the test table compresses well, so the Parquet sizes are not typical.

## Why the date index was slower for spread-out rows

A second experiment repeated the 1% purge through the date index, changing one thing at a
time, with three runs each. It ran tp-archiver's code inside a test, which was slower than
the real command (30 to 33 s against 25 s), so compare the rows only with each other.

| Variant | Time, all runs | Read from disk, all runs |
|---|---|---|
| Read the next chunk while deleting (tp-archiver) | 30.1, 32.9, 33.2 s | 2594 to 2615 MB |
| Read and delete in turn | 20.2, 20.2, 26.0 s | 1201 to 1669 MB |
| Read while deleting, by date range instead of by key | 33.1, 33.8, 35.2 s | 2621 to 2724 MB |
| Read while deleting, reader at READ UNCOMMITTED | 30.2, 32.5, 33.9 s | 2573 to 2615 MB |
| Read while deleting, 1 GB buffer pool | 8.3, 8.8, 8.8 s | 700 to 759 MB |
| Read and delete in turn, 1 GB buffer pool | 10.8, 11.7, 11.7 s | 700 to 759 MB |
| pt-archiver, bulk delete | 19.8, 20.3, 31.2 s | 1098 to 2026 MB |

- **Reading during the delete triggers it.** The way rows are deleted and the reader's
  snapshot make no real difference.
- **The extra reads are pages being loaded again,** by the delete and by MySQL's background
  removal of deleted rows. The reader itself hardly reads more. Why the pages leave memory
  so early was not measured.
- **It depends on memory.** With 1 GB, enough for the 700 MB or so that this job touches,
  the extra reads are gone and reading while deleting is the faster way. The
  [sizes in between](#how-much-memory-is-enough) were tested separately.
- **It is not the only trigger.** pt-archiver does one thing at a time, and one of its
  three runs was hit as well.

To avoid it, leave `order_by` out when the matching rows are spread out. That is the
default, and it purged the same rows in 9.6 s.

### How much memory is enough

A third experiment ran the same purge at eight buffer pool sizes, three times each and in
shuffled order.

| Buffer pool | Read while deleting: time | Read | In turn: time | Read |
|---|---|---|---|---|
| 128 MB | 22.4 to 22.9 s | 2141 to 2208 MB | 20.9 to 21.7 s | 1224 to 1379 MB |
| 256 MB | 13.4 to 14.2 s | 891 to 940 MB | 15.2 to 16.2 s | 867 to 942 MB |
| 384 MB | 11.4 to 12.2 s | 796 to 860 MB | 13.1 to 14.0 s | 801 to 870 MB |
| 512 MB | 10.5 to 10.9 s | 806 to 809 MB | 11.5 to 11.9 s | 746 to 748 MB |
| 640 MB | 8.1 to 8.3 s | 711 to 713 MB | 10.1 to 10.2 s | 713 to 714 MB |
| 768 MB | 7.3 to 8.2 s | 699 to 761 MB | 8.9 to 9.4 s | 760 to 761 MB |
| 896 MB | 7.1 to 7.2 s | 699 to 760 MB | 8.3 to 8.9 s | 699 to 760 MB |
| 1024 MB | 7.2 to 7.4 s | 760 MB | 8.2 to 8.9 s | 699 MB |

- **The slowdown ends somewhere between 128 and 256 MB.** From 256 MB up, reading while
  deleting was faster in every run, by 9 to 19% on average. The real tp-archiver command
  was within about 3% of it at every size, on average.
- **The extra reads at 128 MB came back, the lost time mostly did not.** Reading while
  deleting took about 1 s longer here, against about 10 s in the experiment above. Why is
  not known; the two ran on different CI machines.
- **This is not a rule for other tables.** One table, one share of matching rows, one chunk
  size and one worker were tested.

## Limits

- One machine, one table shape and one run of the benchmark, on an idle server.
- The server was on the same machine. With a slower network, every statement costs more,
  which should hurt setups that send one per row.
- For spread-out rows, four pt-archiver processes were tried only on the date index, not on
  separate key ranges, which may be faster. Those rows do not compare the best of each.
- Only one chunk size was tried. Larger chunks may favour either tool.
- Crashes, replication lag, uploads to S3 and archiving into another table were not tested.
- This project is ours, not Percona's. To repeat the measurements, start the **Benchmark
  against pt-archiver** workflow by hand. It takes about 2 hours and 20 minutes, and leaves
  the raw results and pt-archiver's exact commands as an artifact.
