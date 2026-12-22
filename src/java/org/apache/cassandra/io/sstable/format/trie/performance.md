<!---
Copyright IBM Corp.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Performance of the trie sstable format

This file records how the trie sstable format performs next to the `big` and `bti` formats. Every change that is
expected to move these numbers adds a dated entry to [Results](#results), newest first, made with the procedure below,
so that the entries can be compared with each other.

## What is measured

The benchmarks are the JMH ones in `test/microbench/org/apache/cassandra/test/microbench/instance`. Each trial starts a
node inside the benchmark's JVM, writes `count` rows to a new table, flushes it to one sstable (`flush=YES`), and then
measures reads. The table is

```
CREATE TABLE ... (userid bigint, picid bigint, commentid bigint, PRIMARY KEY (userid, picid))
WITH compression = {'enabled': false}
```

| benchmark | data | one operation |
|---|---|---|
| `ReadSmallPartitionsBench` | `count` partitions of one row | 1,000 reads, each of one partition, issued by 32 threads |
| `ReadWidePartitionsBench` | `partitions` partitions of `count / partitions` rows | 1,000 reads, each of one row of a partition, issued by 32 threads |
| `ReadAllBench` | `count / rowsPerPartition` partitions of `rowsPerPartition` rows | one `SELECT count(*)` over the table, by one thread |

The methods of the first two say which key is read:

| method | reads |
|---|---|
| `readFixed` | the same key every time, which is in the table |
| `readRandomInside` | a random key that is in the table |
| `readRandomWOutside` | a random key; about one in seven (small) or one in six (wide) is not in the table |
| `readOutside` | the same key every time, which is not in the table: a missing partition (small), or a missing row of a partition that exists (wide) |
| `readGreaterMatch`, `readGreater` | wide only: the first row after a clustering that is, or is not, in the partition |
| `readReversedMatch`, `readReversed` | wide only: the same, going backwards |

Besides the JMH results, every trial prints to its standard error the time the writes took (`... done in`), the size of
the memtable, the time of the flush (`Flushed in`), the number and total size of the sstables, and the size of each of
their components in bytes (`Components:`).

Not measured: compaction, reads that go to the disk (the data is small enough to stay cached), compressed tables,
deletions, more than one sstable, and rows with many or large columns.

## How to run

```bash
TRIAL_JVM="-Xms16g -Xmx16g -Dcassandra.test.storage_compatibility_mode=NONE -Dcassandra.config.allow_system_properties=true -Dcassandra.settings.memtable_heap_space=8GiB -Dcassandra.settings.memtable_offheap_space=8GiB -Dlogback.configurationFile=test/conf/logback-jmh.xml -Dcassandra.logdir=build/test/logs"
```

```bash
ant microbench -Dbenchmark.name=instance.ReadSmallPartitionsBench -Djmh.args="-p flush=YES -p count=4000000 -p rowsPerPartition=1 -p sstableFormat=big,bti,trie -jvmArgsAppend '$TRIAL_JVM'"
```

```bash
ant microbench -Dbenchmark.name=instance.ReadWidePartitionsBench -Djmh.args="-p flush=YES -p count=4000000 -p rowsPerPartition=1 -p partitions=1000,4 -p sstableFormat=big,bti,trie -jvmArgsAppend '$TRIAL_JVM'"
```

```bash
ant microbench -Dbenchmark.name=instance.ReadAllBench -Djmh.args="-p flush=YES -p count=4000000 -p rowsPerPartition=1,1000 -p sstableFormat=big,bti,trie -jvmArgsAppend '$TRIAL_JVM'"
```

On the machine of the recorded runs these take about 14, 52 and 13 minutes. Each run also writes its results to
`build/test/jmh-result.json`, over those of the run before.

What the options are for:

- `-jvmArgsAppend` gives its options to the JVM of each trial. The `microbench` target runs with a heap of 1 GB, which
  is too small for this data, hence `-Xms16g -Xmx16g`.
- `-Dcassandra.test.storage_compatibility_mode=NONE`: the trie format is registered only when no storage compatibility
  mode is in effect, and the tests run in one by default. Without this, `sstableFormat=trie` fails the trial.
- The two memtable settings let the memtable hold all of the data, so that the only flush is the one the benchmark
  asks for and every format gets one sstable. The limit is a quarter of the heap otherwise.
- `logback-jmh.xml` keeps the debug logging of the tests out of the measurements, and `cassandra.logdir` is where it
  writes its log files.
- `rowsPerPartition=1` for the first two benchmarks: neither uses that parameter (the wide one takes its shape from
  `partitions`), and giving it one value stops JMH from running everything once for each of its default ones.
- To measure with another disk access mode, add `-Dcassandra.settings.disk_access_mode=mmap` (or `standard`) to the
  appended JVM options.

Reading the results: all times are milliseconds per operation, lower is better. The error JMH reports comes from the
variation between the iterations of one trial. The variation between two trials of the same benchmark is larger:
about 10% for the point reads (compare the two runs of the wide benchmark in the first entry). Differences between
formats below that should not be taken as real without repeating the run.

## Results

### 2026-12-22: the minimal format

The format as of "Leave closing the partitions of the trie sstable scanner to its users" (`58b5a4f2a6f`). This is the
minimal format: one data file that holds the page-packed trie of all partitions, written from the rows that flush and
compaction give to an ordinary sstable writer and read back through the interfaces of the other formats, which means
that every row that is read is converted to a B-tree row. Nothing in it has been tuned yet. This entry is the baseline
for what follows.

Setup: Intel Core i7-6700K (4 cores, 8 threads), 64 GB of memory, NVMe disk, Linux 6.8, Oracle JDK 17.0.1 with G1 and
a 16 GB heap. `test/conf/cassandra.yaml` with the two memtable settings above, which means
`disk_access_mode: mmap_index_only`, `column_index_size: 4KiB`, a chunk cache of 2 GiB and the trie memtable with
on-heap buffers. 4,000,000 rows, which are 137.3 MiB of serialized data in the memtable. These runs called
`org.openjdk.jmh.Main` directly with the JVM options above, instead of going through `ant microbench`.

#### Flush time and size

The write time does not depend on the format (37.5 s on average over all trials, between 33 and 45 s). The flush time
is the mean of the trials of that shape, with the range in brackets.

| partitions × rows | | big | bti | trie |
|---|---|---|---|---|
| 4,000,000 × 1 | flush, s (6 trials) | 16.2 (15.5–16.9) | 17.0 (16.2–18.0) | 17.6 (16.7–18.1) |
| | sstable size, MiB | 203.6 | 222.8 | 261.1 |
| | components, MiB | Data 141.0, Index 57.2, Filter 4.8, Summary 0.6 | Data 183.0, Partitions 35.0, Filter 4.8 | Data 256.3, Filter 4.8 |
| | data file bytes per row | 37.0 | 48.0 | 67.2 |
| 4,000 × 1,000 | flush, s (2 trials) | 10.0 (9.7–10.3) | 9.8 (9.8–9.8) | 8.8 (8.7–8.8) |
| | sstable size, MiB | 96.2 | 95.8 | 125.5 |
| | components, MiB | Data 95.3, Index 0.9 | Data 95.4, Rows 0.4 | Data 125.5 |
| | data file bytes per row | 25.0 | 25.0 | 32.9 |
| 1,000 × 4,000 | flush, s (48 trials) | 9.4 (8.2–11.6) | 9.5 (8.4–10.5) | 8.9 (8.2–9.9) |
| | sstable size, MiB | 96.1 | 95.5 | 119.3 |
| | components, MiB | Data 95.3, Index 0.8 | Data 95.3, Rows 0.2 | Data 119.3 |
| | data file bytes per row | 25.0 | 25.0 | 31.3 |
| 4 × 1,000,000 | flush, s (8 trials) | 8.9 (8.1–9.6) | 9.3 (8.6–10.2) | 8.6 (8.3–9.3) |
| | sstable size, MiB | 96.0 | 95.5 | 122.3 |
| | components, MiB | Data 95.3, Index 0.7 | Data 95.3, Rows 0.2 | Data 122.3 |
| | data file bytes per row | 25.0 | 25.0 | 32.1 |

Components smaller than 0.05 MiB are left out. The data file of `bti` is 11 bytes per partition larger than the one of
`big` because the version of `bti` that is written by default (`cc`) stores the partition deletion time in 12 bytes
instead of one.

#### Reads of single-row partitions

`ReadSmallPartitionsBench`, 4,000,000 partitions, ms per 1,000 reads.

| | big | bti | trie | trie / bti | trie / big |
|---|---|---|---|---|---|
| readFixed | 3.13 ± 0.11 | 3.27 ± 0.08 | 4.29 ± 0.08 | 1.31 | 1.37 |
| readRandomInside | 5.32 ± 0.53 | 3.30 ± 0.06 | 4.52 ± 0.15 | 1.37 | 0.85 |
| readRandomWOutside | 4.92 ± 0.88 | 3.09 ± 0.08 | 4.19 ± 0.19 | 1.35 | 0.85 |
| readOutside | 2.56 ± 0.05 | 2.45 ± 0.05 | 2.54 ± 0.16 | 1.04 | 0.99 |

#### Reads in wide partitions

`ReadWidePartitionsBench`, ms per 1,000 reads.

1,000 partitions of 4,000 rows:

| | big | bti | trie | trie / bti | trie / big |
|---|---|---|---|---|---|
| readFixed | 5.88 ± 0.11 | 5.49 ± 0.14 | 4.82 ± 0.11 | 0.88 | 0.82 |
| readRandomInside | 4.70 ± 0.09 | 4.77 ± 0.15 | 5.01 ± 0.13 | 1.05 | 1.06 |
| readRandomWOutside | 4.58 ± 0.09 | 4.75 ± 0.10 | 4.73 ± 0.10 | 1.00 | 1.03 |
| readOutside | 4.95 ± 0.12 | 4.69 ± 0.08 | 3.82 ± 0.07 | 0.82 | 0.77 |
| readGreaterMatch | 4.46 ± 0.17 | 4.82 ± 0.10 | 4.95 ± 0.15 | 1.03 | 1.11 |
| readGreater | 4.57 ± 0.12 | 5.14 ± 0.14 | 4.84 ± 0.10 | 0.94 | 1.06 |
| readReversedMatch | 9.96 ± 0.18 | 5.11 ± 0.10 | 5.16 ± 0.11 | 1.01 | 0.52 |
| readReversed | 9.34 ± 0.29 | 4.82 ± 0.11 | 5.17 ± 0.12 | 1.07 | 0.55 |

4 partitions of 1,000,000 rows:

| | big | bti | trie | trie / bti | trie / big |
|---|---|---|---|---|---|
| readFixed | 5.37 ± 0.13 | 5.62 ± 0.14 | 5.31 ± 0.12 | 0.94 | 0.99 |
| readRandomInside | 5.97 ± 0.10 | 4.77 ± 0.10 | 5.47 ± 0.12 | 1.15 | 0.92 |
| readRandomWOutside | 5.61 ± 0.12 | 4.81 ± 0.09 | 5.18 ± 0.11 | 1.08 | 0.92 |
| readOutside | 4.41 ± 0.08 | 5.39 ± 0.11 | 3.64 ± 0.09 | 0.68 | 0.83 |
| readGreaterMatch | 5.43 ± 0.15 | 4.79 ± 0.13 | 5.29 ± 0.29 | 1.10 | 0.97 |
| readGreater | 5.87 ± 0.15 | 4.45 ± 0.09 | 4.98 ± 0.26 | 1.12 | 0.85 |
| readReversedMatch | 10.77 ± 0.51 | 5.46 ± 0.23 | 5.34 ± 0.13 | 0.98 | 0.50 |
| readReversed | 10.44 ± 0.62 | 5.08 ± 0.11 | 4.84 ± 0.09 | 0.95 | 0.46 |

The 1,000 × 4,000 shape was also run with JMH's default settings (5 forks of 5 iterations of 10 s each, which the
benchmark had before it was given the settings of the small one), which shows how far two runs of the same thing are
from each other:

| | big | bti | trie | trie / bti | trie / big |
|---|---|---|---|---|---|
| readFixed | 5.60 ± 0.16 | 5.29 ± 0.18 | 4.98 ± 0.15 | 0.94 | 0.89 |
| readRandomInside | 5.16 ± 0.16 | 4.86 ± 0.07 | 4.93 ± 0.14 | 1.01 | 0.96 |
| readRandomWOutside | 5.01 ± 0.14 | 4.71 ± 0.15 | 4.82 ± 0.12 | 1.02 | 0.96 |
| readOutside | 4.86 ± 0.17 | 4.74 ± 0.16 | 3.60 ± 0.17 | 0.76 | 0.74 |
| readGreaterMatch | 4.97 ± 0.11 | 5.04 ± 0.19 | 4.96 ± 0.12 | 0.99 | 1.00 |
| readGreater | 4.87 ± 0.18 | 4.90 ± 0.18 | 5.12 ± 0.08 | 1.05 | 1.05 |
| readReversedMatch | 9.57 ± 0.20 | 5.14 ± 0.11 | 5.10 ± 0.10 | 0.99 | 0.53 |
| readReversed | 9.62 ± 0.41 | 4.99 ± 0.09 | 5.01 ± 0.12 | 1.00 | 0.52 |

#### Reads of the whole table

`ReadAllBench.countAll`, ms per read of the 4,000,000 rows. An iteration is one read, so there are five measurements
per number and the errors are large.

| partitions × rows | disk access mode | big | bti | trie | trie / bti | trie / big |
|---|---|---|---|---|---|---|
| 4,000,000 × 1 | mmap_index_only | 8021 ± 3068 | 8683 ± 1382 | 22750 ± 1868 | 2.62 | 2.84 |
| | standard | 8160 ± 3277 | 8143 ± 3043 | 25253 ± 6348 | 3.10 | 3.09 |
| | mmap | 7996 ± 3287 | 9785 ± 7548 | 18928 ± 9096 | 1.93 | 2.37 |
| 4,000 × 1,000 | mmap_index_only | 1897 ± 1123 | 1754 ± 536 | 9731 ± 1662 | 5.55 | 5.13 |
| | standard | 1693 ± 222 | 1778 ± 690 | 9524 ± 1269 | 5.36 | 5.63 |
| | mmap | 1769 ± 341 | 1714 ± 468 | 6463 ± 859 | 3.77 | 3.65 |

The disk access mode matters much less for the point reads of single-row partitions (ms per 1,000 reads):

| | disk access mode | big | bti | trie | trie / bti | trie / big |
|---|---|---|---|---|---|---|
| readFixed | mmap_index_only | 3.13 ± 0.11 | 3.27 ± 0.08 | 4.29 ± 0.08 | 1.31 | 1.37 |
| | standard | 3.23 ± 0.06 | 3.26 ± 0.05 | 4.74 ± 0.07 | 1.46 | 1.47 |
| | mmap | 2.87 ± 0.07 | 3.36 ± 0.08 | 4.31 ± 0.09 | 1.28 | 1.50 |
| readRandomInside | mmap_index_only | 5.32 ± 0.53 | 3.30 ± 0.06 | 4.52 ± 0.15 | 1.37 | 0.85 |
| | standard | 5.49 ± 0.54 | 3.69 ± 0.08 | 4.36 ± 0.15 | 1.18 | 0.80 |
| | mmap | 5.00 ± 0.47 | 3.29 ± 0.07 | 4.38 ± 0.10 | 1.33 | 0.88 |

#### Where the whole-table read spends its time

CPU samples of the reading thread, taken with async-profiler for 20 s of the measurement in the default disk access
mode, as shares of the time of the read. The rows for the trie format overlap: making a cursor includes its chunk
cache lookup, and converting a row includes the cursors it makes.

| share of the read | 4,000,000 × 1 | 4,000 × 1,000 |
|---|---|---|
| reading the sstable, bti | 32% | 50% |
| reading the sstable, trie | 63% | 83% |
| trie: making on-disk cursors | 28% | 44% |
| trie: chunk cache lookups | 16% | 24% |
| trie: of which the hit meter of the chunk cache | 7% | 12% |
| trie: converting rows to B-tree rows | 23% | 55% |

The rest of the time is the query above the sstable, which is the same code for all formats.

The reader makes a new on-disk cursor for every tail trie it takes, and each new cursor looks up its page in the
chunk cache even when it is the page the previous cursor was on. A row of a 1,000-row partition takes four of them:
one for the row's tail when the row iterator reaches it, and three in `TrieBackedRow.toBTreeRow` (the deletion at the
root of the row, the walk of its content, and its liveness info). A single-row partition takes seven: these four, the
partition's tail, the partition's deletion and the start of its row iteration.

#### Observations

- Reads of a row in a wide partition are as fast as with `bti` (within the variation between runs) in both shapes,
  and take 20 to 30% less time when the row is not there.
- Reads of single-row partitions take 1.3 to 1.4 times as long as with `bti`. A partition that is not in the sstable
  costs the same in all formats, as the bloom filter answers.
- Reading the whole table takes 2.6 times as long as with `bti` for single-row partitions and 5.5 times for 1,000-row
  ones. Mapping the data file takes a third off the second number, so the larger part of the gap is not the chunk
  cache but the work done per row: the cursors and the conversion to B-tree rows above.
- Flushing takes 4% longer than with `bti` for single-row partitions and 6 to 10% less for wide ones, with the
  conversion from rows to a trie done on a second thread.
- The data file takes 31 to 33 bytes per row in wide partitions where the other formats take 25, and the sstable is
  25 to 31% larger. For single-row partitions the sstable is 17% larger than the one of `bti` and 28% larger than the
  one of `big`.
