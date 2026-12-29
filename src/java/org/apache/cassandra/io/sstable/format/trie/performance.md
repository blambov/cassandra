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
measures reads; the last benchmark of the table below flushes several sstables and measures their compaction. The
table is

```
CREATE TABLE ... (userid bigint, picid bigint, commentid bigint, PRIMARY KEY (userid, picid))
WITH compression = {'enabled': false}
```

With `extraColumns=N` the table has `N` more `bigint` columns, which the `INSERT` of a row writes together with
`commentid` and with the same value, so that a row has `N + 1` cells with the row's timestamp.

| benchmark | data | one operation |
|---|---|---|
| `ReadSmallPartitionsBench` | `count` partitions of one row | 1,000 reads, each of one partition, issued by 32 threads |
| `ReadWidePartitionsBench` | `partitions` partitions of `count / partitions` rows | 1,000 reads, each of one row of a partition, issued by 32 threads |
| `ReadAllBench` | `count / rowsPerPartition` partitions of `rowsPerPartition` rows | one `SELECT count(*)` over the table, by one thread |
| `MajorCompactionBench` | `sstables` sstables of `count / sstables` rows each, in `count / rowsPerPartition` partitions | one major compaction of the sstables into one, by one thread |

The methods of the first two say which key is read:

| method | reads |
|---|---|
| `readFixed` | the same key every time, which is in the table |
| `readRandomInside` | a random key that is in the table |
| `readRandomWOutside` | a random key; about one in seven (small) or one in six (wide) is not in the table |
| `readOutside` | the same key every time, which is not in the table: a missing partition (small), or a missing row of a partition that exists (wide) |
| `readGreaterMatch`, `readGreater` | wide only: the first row after a clustering that is, or is not, in the partition |
| `readReversedMatch`, `readReversed` | wide only: the same, going backwards |

`MajorCompactionBench` flushes after every `count / sstables` rows, which are consecutive ones. With `overlap=0` the
sstables have different rows: of single-row partitions each sstable has its own, and of wider ones each has a run of
the rows of every partition. With `overlap=1` every sstable has the same `count / sstables` rows, so that the
compaction merges every row, and with `overlap=0.5` each has half of the rows of the one before it. `cursors=false`
makes compaction read the sstables of `big` and `bti` through iterators of rows instead of through the cursors it uses
for them by default. `tries=false` makes it read and write the sstables of the trie format as rows too, through
iterators, instead of merging their tries, which it does by default. With `deleted=D` every sstable but the first also
deletes the share `D` of the rows of the one before it, one row at a time and chosen at random, so that the compaction
has deletions to apply to the data of other sstables: of single-row partitions these are partitions that one sstable
has a row of and the next one a deletion, and wider partitions get a deletion branch in every sstable but the first.
(For the entries before 2026-12-28 every so many rows were deleted, which in wide partitions were all rows of some
and none of the others.) With `rowsPerDeletion=N` these are deletions of ranges of `N` rows. `deletedCells=D`
deletes the values of the rows in place of the rows, and `deletedPartitions=D` deletes partitions, before the
sstable's own rows of them are written. With `ttl=T` the share `expiring` of the rows (all, by default) is written
to expire after `T` seconds, and the compactions wait for that if it takes less than a minute. `gcGraceSeconds=0`
makes them purge the deletions and what has expired, which they do not do with the default of ten days.
`mapEntries=N` gives every row a map of `N` entries that is written whole, i.e. with a deletion of the map that was
there before. `otherFormat=F` writes every second sstable in the format `F`, and `resultFormat=F` makes the
compaction write `F`, i.e. convert what it compacts. With `separatePartitions=true` every partition is written to
one sstable only, so that the sstables have different partitions of `rowsPerPartition` rows each in place of a run
of the rows of every partition (this changes nothing for single-row partitions), and with `separateRanges=true` the
partitions are also written in the order of their tokens, so that every sstable has a range of tokens of its own,
as the sstables of a level or of the shards of a compaction strategy do. `stringKeys=true` makes `userid` a `text`,
with keys of 5 to 30 characters, so that what a partition has is at a different depth of the tries for every one.
`bloomFilterFpChance=1` gives the table no bloom filter, and `copyBranches=false` stops a compaction that is done
with tries from copying what only one of its sources has as that source stores it, and from merging what several of
them have in that form, which it does by default. An iteration is one compaction. After it the table is emptied and
given the sstables it had, from hard links to a snapshot, and their files are read once: a node drops the files of
the sstables that it has compacted from the page cache of the operating system, and these are the same files, so
without this every compaction would read its sources from the disk. (The entries before 2026-12-24 were measured
without it.) A trial prints the sizes of what it compacts and of the result, and the data file breakdown of a
result of the trie format.

Besides the JMH results, every trial prints to its standard error the time the writes took (`... done in`), the size of
the memtable, the time of the flush (`Flushed in`), the number and total size of the sstables, and the size of each of
their components in bytes (`Components:`). For sstables of the trie format it also prints what the bytes of the data
file are used for, in bytes per row (`Data file breakdown`). `TrieDataFileBreakdown` in the benchmarks' directory
makes this list: it visits every node of the trie in the file and counts each byte once, as part of a path, of a node
with content, or of the content itself, and what no node covers is the padding the writer left between pages.
It also prints which pages of the data file the reads of its rows touch (`Pages read`), with every row read once: the
number of pages of 4 KiB that a walk from the root to a row and through everything below it reads from, the number of
runs of adjacent pages that these make, and how many of them a read does not find when the pages that the most reads
touch are kept in memory, for several sizes of what is kept. `TrieDataFilePages` in the same directory works this out
from the files, and can be run on its own on the data files that it is given as arguments.

Not measured: reads that go to the disk (the data is small enough to stay cached), compressed tables, reads of
deleted data or of more than one sstable, rows with large columns, how fast rows with more than one column are read
(only their size is recorded), and compactions that run on several threads or take more than four sstables.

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

The sizes and the data file breakdown are printed while a trial is set up, before anything is measured. The runs that
are made only for them skip the warm-up and measure once (`-wi 0 -i 1`), and take about 5 minutes each:

```bash
ant microbench -Dbenchmark.name=instance.ReadAllBench -Djmh.args="-p flush=YES -p count=4000000 -p rowsPerPartition=1,1000,4000,1000000 -p sstableFormat=trie -wi 0 -i 1 -jvmArgsAppend '$TRIAL_JVM'"
```

```bash
ant microbench -Dbenchmark.name=instance.ReadAllBench -Djmh.args="-p flush=YES -p count=200000,1000000,2500000,8000000 -p rowsPerPartition=1 -p sstableFormat=trie -wi 0 -i 1 -jvmArgsAppend '$TRIAL_JVM'"
```

```bash
ant microbench -Dbenchmark.name=instance.ReadAllBench -Djmh.args="-p flush=YES -p count=2000000 -p rowsPerPartition=1,1000 -p extraColumns=4 -p sstableFormat=big,bti,trie -wi 0 -i 1 -jvmArgsAppend '$TRIAL_JVM'"
```

The compactions, which take about 22 and 27 minutes:

```bash
ant microbench -Dbenchmark.name=instance.MajorCompactionBench -Djmh.args="-p count=4000000 -p rowsPerPartition=1,1000 -p overlap=0,1 -p sstableFormat=trie -p tries=true,false -jvmArgsAppend '$TRIAL_JVM'"
```

```bash
ant microbench -Dbenchmark.name=instance.MajorCompactionBench -Djmh.args="-p count=4000000 -p rowsPerPartition=1,1000 -p overlap=0,1 -p sstableFormat=big,bti -p cursors=true,false -jvmArgsAppend '$TRIAL_JVM'"
```

With deletions, and of sstables of two formats, which take about 9 and 11 minutes:

```bash
ant microbench -Dbenchmark.name=instance.MajorCompactionBench -Djmh.args="-p count=4000000 -p rowsPerPartition=1,1000 -p deleted=0.25 -p sstableFormat=trie,bti -jvmArgsAppend '$TRIAL_JVM'"
```

```bash
ant microbench -Dbenchmark.name=instance.MajorCompactionBench -Djmh.args="-p count=4000000 -p rowsPerPartition=1,1000 -p sstableFormat=trie -p otherFormat=bti -p tries=true,false -jvmArgsAppend '$TRIAL_JVM'"
```

What copying does, in the shapes of sstables with different rows, with the data files mapped, which takes about an
hour in all (`separateRanges` is run on its own for the partitions of 1,000 rows, where it makes
`separatePartitions` mean nothing):

```bash
ant microbench -Dbenchmark.name=instance.MajorCompactionBench -Djmh.args="-p count=4000000 -p rowsPerPartition=1 -p bloomFilterFpChance=-1,1 -p separateRanges=false,true -p copyBranches=true,false -p sstableFormat=trie -wi 3 -i 5 -jvmArgsAppend '$TRIAL_JVM -Dcassandra.settings.disk_access_mode=mmap'"
```

```bash
ant microbench -Dbenchmark.name=instance.MajorCompactionBench -Djmh.args="-p count=4000000 -p rowsPerPartition=1000 -p separatePartitions=false,true -p copyBranches=true,false -p sstableFormat=trie -wi 3 -i 5 -jvmArgsAppend '$TRIAL_JVM -Dcassandra.settings.disk_access_mode=mmap'"
```

```bash
ant microbench -Dbenchmark.name=instance.MajorCompactionBench -Djmh.args="-p count=4000000 -p rowsPerPartition=1000 -p separateRanges=true -p copyBranches=true,false -p sstableFormat=trie -wi 3 -i 5 -jvmArgsAppend '$TRIAL_JVM -Dcassandra.settings.disk_access_mode=mmap'"
```

```bash
ant microbench -Dbenchmark.name=instance.MajorCompactionBench -Djmh.args="-p count=4000000 -p rowsPerPartition=1 -p bloomFilterFpChance=-1,1 -p separateRanges=false,true -p sstableFormat=bti -wi 3 -i 5 -jvmArgsAppend '$TRIAL_JVM -Dcassandra.settings.disk_access_mode=mmap'"
```

```bash
ant microbench -Dbenchmark.name=instance.MajorCompactionBench -Djmh.args="-p count=4000000 -p rowsPerPartition=1000 -p separatePartitions=false,true -p sstableFormat=bti -wi 3 -i 5 -jvmArgsAppend '$TRIAL_JVM -Dcassandra.settings.disk_access_mode=mmap'"
```

```bash
ant microbench -Dbenchmark.name=instance.MajorCompactionBench -Djmh.args="-p count=4000000 -p rowsPerPartition=1000 -p separateRanges=true -p sstableFormat=bti -wi 3 -i 5 -jvmArgsAppend '$TRIAL_JVM -Dcassandra.settings.disk_access_mode=mmap'"
```

Of sstables with the same rows, with the data files mapped, which takes about 25 minutes (`overlap=0.5` and
`extraColumns=4` are given in the same way):

```bash
ant microbench -Dbenchmark.name=instance.MajorCompactionBench -Djmh.args="-p count=4000000 -p rowsPerPartition=1,1000 -p overlap=1 -p stringKeys=false,true -p sstableFormat=trie,bti -wi 3 -i 8 -jvmArgsAppend '$TRIAL_JVM -Dcassandra.settings.disk_access_mode=mmap'"
```

With rows deleted that another sstable has, where the deletions stay and where they are purged (the other parameters for
deletions and expiring rows are given in the same way):

```bash
ant microbench -Dbenchmark.name=instance.MajorCompactionBench -Djmh.args="-p count=2000000 -p rowsPerPartition=1,1000 -p deleted=0.1 -p gcGraceSeconds=-1,0 -p sstableFormat=trie,bti -wi 3 -i 5 -jvmArgsAppend '$TRIAL_JVM -Dcassandra.settings.disk_access_mode=mmap'"
```

The same data written with nothing placed to fit pages, for the sizes and the pages that reads touch, which are to be
compared with the ones of the runs above; any of the other runs can be made with this option as well:

```bash
ant microbench -Dbenchmark.name=instance.ReadAllBench -Djmh.args="-p flush=YES -p count=4000000 -p rowsPerPartition=1,1000,1000000 -p sstableFormat=trie -wi 0 -i 1 -jvmArgsAppend '$TRIAL_JVM -Dcassandra.trie_sstable_straddles_pages=true'"
```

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
- `-Dcassandra.trie_sstable_straddles_pages=true` writes the tries across pages ("Construction across pages" in
  `OnDiskTrie.md`), both what is flushed and what is compacted. The sstables of the two layouts are read alike.
- `-Dcassandra.skip_sync=true` leaves out the sync of the files that are written, which most of the variation of short
  compactions comes from. It is for comparing two versions of the code, not two formats.

Reading the results: all times are milliseconds per operation, lower is better. The error JMH reports comes from the
variation between the iterations of one trial. The variation between two trials of the same benchmark is larger:
about 10% for the point reads (compare the two runs of the wide benchmark in the first entry). Differences between
formats below that should not be taken as real without repeating the run.

Trials made at different times differ by more. With the same code, a compaction of 4,000,000 single-row partitions of
the trie format took 40.4 s in one trial and 33 s in another within the hour, and the read of the whole table took
22.8 s in the runs of the first entry and 25.1 s half a day later. The times of two entries are therefore not to be
compared closer than about 20%. To see what a change does, measure the code before and after it in alternating
trials, and compare entries by their ratios to `bti`, which come from the same run, rather than by their times.

## Results

### 2026-12-29: deletions and expiring data merged as they are stored

The format as of "Write the nodes of merged branches straight into their array". What changed since the entry below:

- Sstables with tombstones and expiring data are also compacted in the form that they are stored in ("With deletion
  branches" and "What has to be looked at" in `OnDiskTrie.md`). All that such an sstable had was walked before.
- The statistics of the sstables tell how much has to be looked at. If by the smallest local deletion time and the
  greatest TTL nothing in an sstable can be purged or has expired, what only this one has is copied. What a deletion of
  another sstable applies to is left out unread if the deletion is as new as the greatest timestamp of its sstable, and
  is copied if the deletion is older than the smallest.
- What may have to be purged is read in one pass over its bytes, and only what changes is merged.

Setup as in the entry below, with 2,000,000 rows and five iterations where there are deletions or expiring rows. The
code of that entry ("before"), this one ("after") and `bti` were run in one night. All times are ms per compaction of
four sstables into one. The deletions in an sstable are of a share of what the one before it has.

#### Compactions that purge nothing

The deletions, and what has expired, are younger than the `gc_grace_seconds` of ten days:

| partitions × rows | each sstable has | before | after | bti, cursors | bti / after |
|---|---|---|---|---|---|
| 2,000,000 × 1 | rows deleted, `deleted=0.1` | 4176 (4103 to 5237) | 451 (434 to 502) | 3265 (3231 to 4245) | 7.2 |
| 2,000 × 1,000 | rows deleted, `deleted=0.1` | 2779 (2412 to 2855) | 393 (362 to 474) | 1469 (1457 to 1606) | 3.7 |
| 2,000 × 1,000 | the same in ranges of 25 rows, `rowsPerDeletion=25` | 2552 (2154 to 2742) | 347 (297 to 378) | 1516 (1459 to 1803) | 4.4 |
| 2,000,000 × 1 | cells deleted, `deletedCells=0.1` | 3912 (3872 to 4591) | 410 (406 to 442) | 3578 (3481 to 3671) | 8.7 |
| 2,000 × 1,000 | cells deleted, `deletedCells=0.1` | 1947 (1945 to 2125) | 280 (246 to 299) | 1721 (1645 to 1953) | 6.1 |
| 2,000,000 × 1 | partitions deleted, `deletedPartitions=0.1` | 4381 (3993 to 5219) | 432 (403 to 633) | 3536 (3285 to 4010) | 8.2 |
| 2,000 × 1,000 | partitions deleted, `deletedPartitions=0.1` | 1621 (1599 to 1979) | 212 (128 to 300) | 1443 (1421 to 1914) | 6.8 |
| 2,000,000 × 1 | a map in every row, `mapEntries=3` | 16441 (16300 to 17826) | 593 (575 to 596) | 6733 (6510 to 7423) | 11.3 |
| 2,000 × 1,000 | a map in every row, `mapEntries=3` | 13041 (11232 to 15716) | 1119 (1111 to 1128) | 4896 (4548 to 6138) | 4.4 |
| 500,000 × 1 | the same with the same rows, `overlap=1` | 10182 (9180 to 11291) | 1162 (1153 to 1201) | 3254 (2988 to 3744) | 2.8 |
| 2,000 × 250 | the same with the same rows, `overlap=1` | 6012 (5689 to 7637) | 1008 (1004 to 1041) | 2103 (2058 to 2343) | 2.1 |
| 2,000,000 × 1 | rows that expire later, `ttl=864000` | 4561 (4430 to 4608) | 354 (325 to 469) | 3447 (3212 to 3621) | 9.7 |
| 2,000 × 1,000 | rows that expire later, `ttl=864000` | 2274 (2175 to 2324) | 172 (120 to 399) | 1821 (1709 to 2161) | 10.6 |
| 2,000 × 1,000 | the same for a tenth of the rows, `expiring=0.1` | 2605 (2221 to 2917) | 118 (113 to 233) | 1601 (1523 to 2140) | 13.6 |
| 500,000 × 1 | the same rows, all of which expire later, `overlap=1` | 2986 (2848 to 3141) | 466 (446 to 548) | 1415 (1371 to 1751) | 3.0 |
| 2,000 × 250 | the same rows, all of which expire later, `overlap=1` | 1177 (1089 to 1397) | 261 (237 to 304) | 872 (835 to 1055) | 3.3 |
| 2,000,000 × 1 | rows that have all expired and become tombstones, `ttl=1` | 4298 (4253 to 4605) | 1348 (1336 to 1371) | 4050 (3540 to 4177) | 3.0 |
| 2,000 × 1,000 | rows that have all expired and become tombstones, `ttl=1` | 2245 (2185 to 3035) | 762 (744 to 833) | 1733 (1674 to 2062) | 2.3 |

#### Compactions that purge

With `gcGraceSeconds=0`:

| partitions × rows | each sstable has | before | after | bti, cursors | bti / after |
|---|---|---|---|---|---|
| 2,000,000 × 1 | rows deleted, `deleted=0.1` | 4400 (3963 to 4774) | 1133 (1130 to 1195) | 3737 (3248 to 4370) | 3.3 |
| 2,000 × 1,000 | rows deleted, `deleted=0.1` | 2290 (2228 to 2371) | 449 (419 to 501) | 1478 (1412 to 1606) | 3.3 |
| 2,000,000 × 1 | cells deleted, `deletedCells=0.1` | 4037 (4020 to 4543) | 595 (591 to 674) | 3256 (3193 to 3657) | 5.5 |
| 2,000 × 1,000 | cells deleted, `deletedCells=0.1` | 1877 (1843 to 2305) | 404 (376 to 443) | 1807 (1733 to 1962) | 4.5 |
| 2,000,000 × 1 | rows expired, `ttl=1`, `expiring=0.1` | 4149 (4063 to 4683) | 1507 (1408 to 1583) | 3406 (3359 to 3465) | 2.3 |
| 2,000 × 1,000 | rows expired, `ttl=1`, `expiring=0.1` | 2458 (2158 to 2675) | 514 (458 to 537) | 1560 (1451 to 1693) | 3.0 |
| 2,000,000 × 1 | few rows deleted, `deleted=0.001` | 3593 (3534 to 4087) | 520 (490 to 546) | 3192 (3183 to 3293) | 6.1 |
| 2,000 × 1,000 | few rows deleted, `deleted=0.001` | 2159 (2007 to 2730) | 244 (222 to 367) | 1784 (1711 to 1889) | 7.3 |
| 2,000,000 × 1 | few cells deleted, `deletedCells=0.001` | 3582 (3505 to 4601) | 508 (501 to 586) | 3678 (3385 to 4060) | 7.2 |
| 2,000 × 1,000 | few cells deleted, `deletedCells=0.001` | 1860 (1714 to 2192) | 210 (187 to 269) | 1463 (1437 to 1963) | 7.0 |

#### Compactions of sstables without deletions

Of 4,000,000 rows; the first four lines and the last but one are of several trials each, in turns:

| partitions × rows of the result | each sstable has | before | after |
|---|---|---|---|
| 1,000,000 × 1 | the same rows (`overlap=1`) | 732 (695 to 849) | 733 (704 to 780) |
| 4,000 × 250 | the same rows | 460 (431 to 542) | 462 (427 to 526) |
| 2,500,000 × 1 | half of the rows of the one before it (`overlap=0.5`) | 971 (935 to 1097) | 980 (946 to 1046) |
| 4,000 × 625 | half of the rows of the one before it | 492 (480 to 566) | 493 (463 to 543) |
| 4,000,000 × 1 | partitions of all tokens | 648 (605 to 682) | 603 (598 to 694) |
| 4,000 × 1,000 | a run of the rows of every partition | 240 (200 to 360) | 204 (200 to 234) |
| 4,000,000 × 1 | a range of tokens (`separateRanges`) | 209 (205 to 210) | 209 (205 to 213) |
| 4,000 × 1,000 | partitions of all tokens (`separatePartitions`) | 150 (141 to 265) | 148 (138 to 226) |
| 4,000 × 1,000 | a range of tokens | 76 (75 to 90) | 76 (72 to 98) |

#### With assertions

| partitions × rows | each sstable has | after | bti, cursors |
|---|---|---|---|
| 2,000,000 × 1 | rows deleted, `deleted=0.1` | 431 (429 to 474) | 3585 (3427 to 3856) |
| 2,000 × 1,000 | rows deleted, `deleted=0.1` | 383 (366 to 434) | 1483 (1426 to 1790) |
| 2,000,000 × 1 | a map in every row, `mapEntries=3` | 591 (584 to 633) | 7018 (6945 to 7476) |
| 2,000,000 × 1 | cells deleted, `deletedCells=0.1`, `gcGraceSeconds=0` | 603 (588 to 651) | 3496 (3482 to 3735) |
| 2,000 × 1,000 | rows deleted, `deleted=0.1`, `gcGraceSeconds=0` | 483 (443 to 496) | 1452 (1419 to 1569) |
| 2,000 × 1,000 | rows that expire later, `ttl=864000` | 156 (122 to 238) | 1754 (1544 to 2141) |

#### The size of what is written

The data file, bytes, and for `bti` also the partition and row indexes:

| partitions × rows | each sstable has | before | after | bti |
|---|---|---|---|---|
| 2,000,000 × 1 | rows deleted, `deleted=0.1` | 114,730,770 | 106,617,882 | 94,850,408 + 16,825,403 |
| 2,000 × 1,000 | rows deleted, `deleted=0.1` | 53,004,939 | 52,976,267 | 48,923,888 + 183,590 |
| 2,000 × 1,000 | the same in ranges of 25 rows, `rowsPerDeletion=25` | 47,210,354 | 48,588,304 | 46,497,179 + 183,590 |
| 2,000,000 × 1 | a map in every row, `mapEntries=3` | 277,733,154 | 254,307,092 | 221,935,534 + 16,928,574 |
| 2,000 × 1,000 | a map in every row, `mapEntries=3` | 303,651,620 | 303,651,626 | 175,990,422 + 446,197 |
| 2,000 × 250 | the same with the same rows, `overlap=1` | 65,873,154 | 65,873,160 | 44,046,000 + 188,901 |
| 2,000,000 × 1 | rows that expire later, `ttl=864000` | 121,966,370 | 113,736,730 | 99,921,076 + 16,833,595 |
| 2,000 × 1,000 | rows that expire later, `ttl=864000` | 51,092,010 | 51,338,569 | 53,965,136 + 199,069 |
| 2,000,000 × 1 | rows that have all expired and become tombstones, `ttl=1` | 97,045,274 | 93,304,850 | 85,917,296 + 16,804,923 |
| 2,000 × 1,000 | rows that have all expired and become tombstones, `ttl=1` | 35,476,750 | 35,202,576 | 39,980,469 + 169,163 |
| 2,000,000 × 1 | rows deleted, `deleted=0.1`, `gcGraceSeconds=0` | 105,262,882 | 99,836,938 | 88,702,721 + 15,492,661 |
| 2,000 × 1,000 | rows deleted, `deleted=0.1`, `gcGraceSeconds=0` | 49,390,783 | 49,376,352 | 46,212,666 + 182,589 |

#### Where the time goes

From CPU profiles of the compaction thread (async-profiler, 1 ms):

- A tenth of the rows of single-row partitions deleted, nothing purged, 0.23 µs per row: 64% to merge the branches (7%
  for the payloads), 16% to merge the filters, 9% to find where the branches begin, 4% to write the nodes above them.
- The same with wide partitions, 0.20 µs per row: 67% to merge the branches (14% for the payloads), 15% to walk what is
  above them, in the partitions and in their deletion branches, 9% to write the nodes there.
- A thousandth of the cells of wide partitions deleted and the deletions purged, 0.11 µs per row: 34% to scan for what
  changes, 29% to merge the branches that have it, 11% to walk what is above them, 8% to write the nodes there.
- Single-row partitions whose rows have all expired, 0.67 µs per row: 83% to merge the branches (24% for the payloads),
  6% for scans.

#### Observations

- As long as nothing can be purged, a row that only one sstable has takes about the same time in sstables with
  deletions and expiring rows as in ones without. Rows with a map gain the most: writing one deletes the map that was
  there before, so that every partition has a deletion branch.
- The gain is smallest where every row changes, i.e. where all have expired, and where single-row partitions are purged:
  the branches that are otherwise copied at once have about 30 partitions, and nearly all of them one that goes.
- To find that something needs no purge takes a scan of it. With a thousandth of the cells deleted, single-row
  partitions took 348 ms (335 to 435) while the deletions were too young to be purged and 541 (514 to 593) when they
  were not, and wide partitions 233 (129 to 267) and 243 (197 to 388). With as many rows deleted it was 389 (336 to 452)
  and 527 (508 to 609), and 253 (206 to 304) and 293 (248 to 400). (Three trials of three iterations each, in turns.)
  Statistics for the branches of a trie, which would tell where there is nothing to purge, could save no more than that.
- The checks for deletions made merges of sstables without any 1 to 4% slower. That nearly all nodes of what is merged
  are now written to its array without calls to an output took as much off them.
- With a map in every row, a third of the data file of wide partitions is padding: 49.7 of the 151.8 bytes per row.
- Not covered, and as slow as before: sstables that lack a column of the result, several versions of the same counter,
  merges in counter tables with deletions, and tables with a row cache if something may be purged.

### 2026-12-27: overwritten rows merged as they are stored

The format as of "Merge rows and cells in trie compactions without deserializing them". What changed since the entry
below:

- What several sstables have for the same rows is merged in the form that it is stored in ("Merging stored branches" in
  `OnDiskTrie.md`): the newest cells and row timestamps are found by comparing flags and times where they are stored,
  and their bytes are copied. Everything that more than one sstable had was walked before, with an object made of every
  content. This is done for sstables without deletions and expiring data that have the columns of the result.
- Where the partitions or rows of several sstables interleave, the lowest of the nodes that they share are made in the
  same way, with everything below them. Each was put together by a walk before, which copied one partition or run of
  rows at a time.
- The assertions that read all of a piece to check that it can be copied are off unless a test turns them on.

Setup as in the entry below, with eight iterations and without the sync of the files. The code of that entry ("before"),
this one ("after") and `bti` were run on one afternoon. All times are ms per compaction of four sstables of 1,000,000
rows each into one.

#### Compactions of sstables with the same rows

| partitions × rows of the result | each sstable has | before | after | bti, cursors | bti / after |
|---|---|---|---|---|---|
| 1,000,000 × 1 | the same rows (`overlap=1`) | 6207 (5884 to 6882) | 773 (716 to 843) | 2661 (2621 to 2744) | 3.4 |
| 4,000 × 250 | the same rows | 2223 (2183 to 2760) | 460 (447 to 513) | 1539 (1356 to 1884) | 3.3 |
| 1,000,000 × 1 | the same rows, `stringKeys` | 7345 (6835 to 8451) | 767 (761 to 840) | 3053 (2944 to 3588) | 4.0 |
| 4,000 × 250 | the same rows, `stringKeys` | 2207 (2116 to 2331) | 465 (448 to 504) | 1404 (1382 to 1937) | 3.0 |
| 1,000,000 × 1 | the same rows, `extraColumns=4` | 10995 (10691 to 14141) | 1419 (1400 to 1468) | 5000 (4765 to 5722) | 3.5 |
| 4,000 × 250 | the same rows, `extraColumns=4` | 7355 (6629 to 8198) | 1095 (1064 to 1174) | 3292 (3258 to 3989) | 3.0 |
| 2,500,000 × 1 | half of the rows of the one before it (`overlap=0.5`) | 8062 (7616 to 9132) | 956 (932 to 1028) | 4843 (4520 to 5617) | 5.1 |
| 4,000 × 625 | half of the rows of the one before it | 2685 (2628 to 2967) | 503 (487 to 594) | 2276 (2175 to 2738) | 4.5 |

#### Compactions of sstables with different rows

| partitions × rows of the result | each sstable has | before | after |
|---|---|---|---|
| 4,000,000 × 1 | partitions of all tokens | 785 (761 to 928) | 612 (604 to 739) |
| 4,000,000 × 1 | the same, without a filter | 634 (627 to 695) | 482 (468 to 611) |
| 4,000,000 × 1 | a range of tokens (`separateRanges`) | 206 (197 to 216) | 210 (200 to 224) |
| 4,000,000 × 1 | the same, without a filter | 181 (176 to 190) | 185 (174 to 203) |
| 4,000 × 1,000 | a run of the rows of every partition | 208 (205 to 273) | 210 (202 to 261) |
| 4,000 × 1,000 | partitions of all tokens (`separatePartitions`) | 160 (145 to 174) | 173 (155 to 207) |
| 4,000 × 1,000 | a range of tokens | 79 (68 to 80) | 78 (69 to 100) |

#### With assertions

The JVMs of the benchmarks run without assertions, but `conf/jvm-server.options` enables them for a node. With `-ea`:

| partitions × rows of the result | each sstable has | before | after | bti, cursors |
|---|---|---|---|---|
| 1,000,000 × 1 | the same rows | 6736 (6193 to 8297) | 726 (698 to 828) | 2832 (2670 to 3166) |
| 4,000 × 250 | the same rows | 2207 (2184 to 2252) | 473 (449 to 548) | 1522 (1497 to 1693) |
| 4,000,000 × 1 | partitions of all tokens | 2200 (2187 to 2346) | 625 (606 to 740) | 6482 (6316 to 7066) |

#### The size of what is written

The data file, bytes, and for `bti` also the partition and row indexes:

| partitions × rows of the result | each sstable has | before | after | bti |
|---|---|---|---|---|
| 1,000,000 × 1 | the same rows | 53,525,018 | 54,154,250 | 48,000,000 + 8,302,398 |
| 4,000 × 250 | the same rows | 25,551,626 | 26,399,858 | 25,092,000 + 246,756 |
| 4,000 × 250 | the same rows, `extraColumns=4` | 82,467,154 | 75,195,146 | 61,092,000 + 311,472 |
| 4,000,000 × 1 | partitions of all tokens | 218,154,770 | 211,594,266 | |
| 4,000 × 1,000 | a run of the rows of every partition | 109,888,537 | 108,918,733 | |

#### Where the time goes

From CPU profiles of the compaction thread (async-profiler, 1 ms):

- The same single-row partitions, 0.77 µs for one that is made of four versions: 78% to merge the branches (24% for the
  payloads, which is choosing the newest one and writing it, and the rest for the nodes), 6% to find where they begin,
  8% to write the nodes above them, 7% to merge the filters.
- The same rows of wide partitions, 0.46 µs for a row that is made of four versions: 79% to merge the branches (23% for
  the payloads), 6% to find where they begin, 7% for the merge to walk the nodes above them, 3% to write these.

#### Observations

- A version of a row that is merged takes 0.19 µs in single-row partitions and 0.12 µs in wide ones, where a row that is
  copied takes 0.15 and 0.05. It took 1.6 and 0.56.
- What the keys of the versions have in common is compared eight bytes at a time, and of the payloads only the flags and
  the times are read, unless these are the same. Neither the keys nor the values are looked at for what they mean.
- A merged branch that does not fit what is left of a page goes on in the next one, unless what is left is no more than
  an eighth of a page, which then stays empty. Of the first file, 3.6% is left empty by this. With a sixteenth of a page
  in place of an eighth the files were 2.5 to 5% smaller, and look-ups read up to 7% more pages.
- Not covered, and as slow as before: sstables with deletions or expiring data, ones that lack a column of the result,
  and several versions of the same counter.

### 2026-12-26: quotient filters that are merged

The format as of "Take whole lanes of quotient filters where only one source has tokens". What changed since the entry
below:

- The filter of a trie sstable is a quotient filter, which is in the order of the tokens ("Make the filters of trie
  sstables quotient filters"). Its file has the first 48 bits of every token: the ones that the chance of a false
  positive asks for are loaded, the rest are an extension that only compactions read. The filter of what a compaction
  writes is merged from the ones of its sources, cut to the range of the result and without the partitions that were
  dropped. The component with the lists of tokens is gone, and so are the bloom filters that were made of them.
- Where only one source has tokens, the lanes of 65,536 tokens that a filter consists of are copied as they are stored
  ("Take whole lanes of quotient filters where only one source has tokens").
- The estimator of the number of keys is no longer given the tokens of the partitions that are copied: it is the union
  of the ones of the sources.

Setup as in the entry below. The code of that entry ("before") and this one ("after") were run in turns.

#### Compactions

Of four sstables of 1,000,000 rows each into one, without the sync of the files, ms:

| partitions × rows | each sstable has | before | after | without a filter |
|---|---|---|---|---|
| 4,000,000 × 1 | partitions of all tokens | 799 (781 to 866) | 761 (734 to 930) | 629 (622 to 731) |
| 4,000,000 × 1 | a range of tokens (`separateRanges`) | 320 (307 to 344) | 209 (197 to 368) | 177 (175 to 197) |
| 4,000 × 1,000 | a run of the rows of every partition | 215 (207 to 284) | 231 (202 to 278) | |
| 4,000 × 1,000 | partitions of all tokens (`separatePartitions`) | 157 (146 to 209) | 153 (146 to 184) | |
| 1,000,000 × 1 | the same rows (`overlap=1`) | 6177 (6006 to 6708) | 6290 (5919 to 7083) | |

The first two lines are of two trials each before and after. The filter thus costs the first compaction 33 ns per
partition over the same one without a filter, where it was 42, and the second 8 where it was 36.

In isolation (`PartitionKeyFilterBench`, 4,000,000 tokens, a chance of 0.01), it takes 25 ns per token to merge the
filters of four sources whose tokens interleave, and 27 to make a filter of keys that are in order. A bloom filter
takes 72.

#### The filter

For 4,000,000 partitions and a chance of 0.01, next to the bloom filter that `bti` has:

| | before | after | bloom filter |
|---|---|---|---|
| in files, bytes | 28,157,590 | 14,579,264 | 5,000,016 |
| in files, bits per partition | 56.3 | 29.2 | 10.0 |
| in memory, bits per partition | 11.0 | 10.2 | 10.0 |
| passes, of the keys that are not there | 0.65% | 0.70% | 0.95% |

Look-ups on one thread, ns:

| keys in the filter | key | before | after | bloom filter |
|---|---|---|---|---|
| 100,000 | not there | 24 | 43 | 56 |
| 100,000 | there | 25 | 50 | 54 |
| 10,000,000 | not there | 80 | 118 to 127 | 111 |
| 10,000,000 | there | 95 | 132 to 143 | 121 |

#### Against `bti`

With the sync of the files, ms:

| partitions × rows | each sstable has | trie | bti, cursors | bti / trie | bti / trie in the entry below |
|---|---|---|---|---|---|
| 4,000,000 × 1 | partitions of all tokens | 888 (865 to 1008) | 6892 (6490 to 7700) | 7.8 | 7.1 |
| 4,000,000 × 1 | a range of tokens | 352 (337 to 577) | 6539 (6363 to 8005) | 19 | 16 |
| 4,000 × 1,000 | a run of the rows of every partition | 282 (264 to 417) | 3164 (2954 to 3373) | 11 | 12 |
| 4,000 × 1,000 | partitions of all tokens | 199 (196 to 206) | 3210 (3049 to 4240) | 16 | 12 |

The trials of the trie format were made after the disk had rested for six minutes. In ones that were made in turns with
the ones of `bti`, it took 916, 686, 273 and 208 ms.

#### Observations

- What was not done in the entry below is what makes the difference: where every sstable has a range of tokens, the
  filter is copied like the data, and the compaction takes a third less. Where the tokens interleave it takes 5% less:
  merging the filters costs little less than merging the lists and making bloom filters of them did.
- The filter takes half of the space that it took with the lists, in one component instead of two.
- Looking up a key takes longer than it did, by 20 to 25 ns where the filter fits the caches and by about 40 where it
  does not, which is about as long as in a bloom filter. A look-up in a trie of 2,000,000 keys that is in memory takes
  1.1 µs.
- The extension, 19 bits per partition, is kept in memory from when the filter is made to when it is saved, which is as
  soon as the last partition is written. The lists were written as they were merged. Where the limit of the memory of
  filters (`cassandra.bf.max_memory_mb`) does not allow for the extension, the filter is saved without it, and the next
  compaction walks all partitions and makes a filter of their keys.
- A compaction whose results can end at any partition, such as the ones of the leveled strategy, walks all partitions,
  and does not gain from this.

### 2026-12-26: filters made of the tokens that the sources keep, and a layout across pages

The format as of "Copy pieces of stored tries that are in two buffers of their file". What changed since the entry
below:

- An sstable that has a bloom filter also keeps the tokens of its partitions, in their order, in a component of its
  own that is not loaded ("Make the filters of compacted trie sstables of the tokens of their sources"). The filter
  of what a compaction writes is made of these lists: the ones of the sources are merged and cut to the range of the
  result, and the tokens of partitions that the compaction dropped are left out. The tokens of the partitions that
  are copied are no longer read from the nodes that lead to them. The filter is made of parts of 65,536 tokens that
  follow each other, each a bloom filter of its own, so it is filled one part at a time and its size is what the
  number of tokens in the result asks for.
- The writer of the tries can place nothing to fit a page (`-Dcassandra.trie_sstable_straddles_pages=true`, off by
  default): the branches that are no bigger than a page are written one after the other in the order that they would
  have with their node, wherever the pages end ("Construction across pages" in `OnDiskTrie.md`).
- A compaction that reads its sources through buffers of a page finds the pieces to copy that are in two of them. It
  walked them before. (The files are mapped in the runs below, which this does not change.)

Setup as in the entry below: JMH called directly, the data files memory-mapped, `-wi 3 -i 8`, and without the sync of
the files (`-Dcassandra.skip_sync=true`) unless said otherwise. The times are medians, with the least and the
greatest of the iterations.

#### The filter

Compactions of four sstables of 1,000,000 rows each into one, ms:

| partitions × rows | each sstable has | before | after | without a filter |
|---|---|---|---|---|
| 4,000,000 × 1 | partitions of all tokens | 973 (915 to 1079) | 804 (787 to 833) | 617 (615 to 645) |
| 4,000,000 × 1 | a range of tokens (`separateRanges`) | 530 (493 to 583) | 331 (314 to 360) | 186 (176 to 204) |

Earlier trials gave the same: the code before had medians of 959, 982 and 984 ms for the first line and 553, 522 and
518 for the second, and this one 801 and 339 in one trial.

The filter thus costs the first compaction 47 ns per partition over the same one without a filter, where it was 89,
and the second 36 where it was 86. What a token costs in isolation, for 4,000,000 tokens of four sources, in ns:

| | |
|---|---|
| reading the lists of the sources and merging them, tokens interleaved | 9.0 |
| the same, a range of tokens each | 4.0 |
| the estimator of the number of keys | 6.3 |
| the bits of the filter, for a chance of 0.01 | 19 |
| writing the list | 9.0 |

The bits took 25 ns before when nothing else was done and 58 within the compaction, where the filter's blocks were
fetched from memory for every token; the block of a token is now in the part that is being filled, which fits the
caches. The tokens had to be read from the nodes that lead to the partitions, which took 15 ns.

The list takes 5.7 bytes per partition for 4,000,000 partitions (22,656,546 bytes, next to 5,501,044 of the filter and
218,150,674 of data): the distance between two tokens takes 42 bits on average, and the encoding adds about 3. It
shrinks by a bit for every doubling of the number of partitions. For partitions of 1,000 rows it is 0.03% of the data.

The filter passes what the one before did: 5.8%, 0.65% and 0.09% of the tokens that are not there for chances of 0.1,
0.01 and 0.001, with 6, 11 and 16 bits per token, at 4,000,000 tokens as at 30,000. This does not change with the number
of compactions that the tokens have been through: the lists have all bits of the tokens, and a filter is always made
of the ones that its sstable has.

#### The layout across pages

Flushed sstables of 4,000,000 rows (2,000,000 for the ones with five columns), written with branches kept within pages
and across pages. A read of a row is counted as the pages of 4 KiB that a walk from the root to the row and everything
below it touch (`Pages read` of the trials, new with this entry); "in a row" is the number of runs of adjacent pages
that these make. The last two columns are for a cache that keeps the 0.2% and the 5% of the pages that the most reads
touch: how many pages a read does not find in it.

| partitions × rows, columns | layout | data file, bytes | bytes per row | pages per read | in a row | not found, 0.2% kept | not found, 5% kept |
|---|---|---|---|---|---|---|---|
| 4,000,000 × 1, 1 | within pages | 268,443,426 | 67.1 | 3.01 | 2.99 | 1.01 | 0.94 |
| | across pages | 209,295,350 | 52.3 | 3.54 | 2.99 | 1.43 | 1.33 |
| 4,000 × 1,000, 1 | within pages | 104,354,570 | 26.1 | 3.72 | 3.69 | 2.34 | 1.47 |
| | across pages | 100,656,682 | 25.2 | 3.98 | 3.47 | 2.45 | 1.48 |
| 4 × 1,000,000, 1 | within pages | 128,158,002 | 32.0 | 3.74 | 3.73 | 1.19 | 0.95 |
| | across pages | 94,011,715 | 23.5 | 4.84 | 3.74 | 1.30 | 1.14 |
| 2,000,000 × 1, 5 | within pages | 262,881,058 | 131.4 | 3.04 | 3.03 | 1.05 | 0.94 |
| | across pages | 201,202,376 | 100.6 | 3.54 | 3.02 | 1.43 | 1.31 |
| 2,000 × 1,000, 5 | within pages | 246,063,882 | 123.0 | 3.44 | 3.40 | 1.43 | 0.94 |
| | across pages | 146,176,436 | 73.1 | 3.91 | 3.35 | 1.75 | 1.31 |

- The files are 22%, 4%, 27%, 23% and 41% smaller: what is left out is the padding.
- What has to be kept for a read to find everything but the branch that it ends in does not grow: for the first shape
  78 pages leave 1.05 to be read within pages, and 103 leave 1.43 across pages, which nothing but keeping a good part
  of the file makes less. What is left to read is thus up to a half of a page more, and that is next to the page
  that is read anyway: the number of places in the file that a read goes to is the same or less. For partitions of
  1,000 rows of one column, whose upper levels are a larger part of the file, the two layouts leave the same from
  0.5% on.
- A look-up of a random key in a trie of 2,000,000 keys that is in memory and mapped takes the same: 1.12 µs with
  either layout (one thread, the two files in turns). Read a page at a time from the page cache of the operating
  system, all levels of the trie included, it takes 9.4 µs across pages and 7.5 within.
- The flushes took the same: 10.1 and 10.2 s for the first shape, 4.5 and 4.5, 3.6 and 3.5, 8.4 and 8.5, 5.5 and 5.3
  for the others.

Compactions of sstables that were written with the same layout as the result, ms, medians, with the ones of earlier
trials in brackets:

| partitions × rows | each sstable has | filter | within pages | across pages |
|---|---|---|---|---|
| 4,000,000 × 1 | partitions of all tokens | yes | 804 | 765 |
| 4,000,000 × 1 | partitions of all tokens | no | 617 (653, 618) | 594 (611, 612) |
| 4,000,000 × 1 | a range of tokens | yes | 331 | 296 |
| 4,000 × 1,000 | a run of the rows of every partition | yes | 222 (246, 226) | 194 (203, 195) |
| 4,000 × 1,000 | partitions of all tokens (`separatePartitions`) | yes | 161 (182, 157) | 151 (176, 155) |
| 1,000,000 × 1 | the same rows (`overlap=1`) | yes | 6304 (6800, 6164) | 6566 (6805, 6615) |

Where the sstables have the same rows, every node is walked and made anew. In a profile of that, the merge of the
sources takes 71 to 75% of the time and the writer 17 to 20%, with either layout: 7 to 9% for the content, 6% to write
the nodes, and 4% to calculate their sizes. The sizes are all that a writer has to know only because of the pages, so
no layout can make this much faster.

A variant that writes the largest child that fits what is left of a page first, as the layout within pages does, and
lets one cross the page end only where none fits, was tried as well. Its reads touch fewer pages (3.32 per read of the
first shape, 1.26 with the upper levels kept), its files have the same size, and its compactions take as long as the
ones within pages: the children of a node are not in their order then, and what is copied is in more pieces. Not kept.

#### Against `bti`

With the sync of the files, as in the entry below, ms. Every trial writes a few GB, and after half an hour of them the
disk was slower to sync: the trie format then took 689 and 673 ms for the ranges of tokens and 1201 and 316 for the
partitions of all tokens in the fourth line. Its trials of these two lines were therefore made again an hour later, as
were all of the last line, during whose first ones another program was running.

| partitions × rows | each sstable has | trie, within pages | trie, across pages | bti, cursors | bti / within | bti / across | bti / trie in the entry below |
|---|---|---|---|---|---|---|---|
| 4,000,000 × 1 | partitions of all tokens | 1017 (965 to 1625) | 875 (864 to 951) | 7238 (7036 to 7310) | 7.1 | 8.3 | 6.3 |
| 4,000,000 × 1 | a range of tokens | 471 (459 to 512) | 408 (390 to 2414) | 7742 (7679 to 8081) | 16 | 19 | 7.9 |
| 4,000 × 1,000 | a run of the rows of every partition | 301 (279 to 351) | 266 (258 to 287) | 3468 (3420 to 3687) | 12 | 13 | 11 |
| 4,000 × 1,000 | partitions of all tokens | 277 (207 to 322) | 202 (190 to 215) | 3301 (3299 to 3414) | 12 | 16 | 15 |
| 1,000,000 × 1 | the same rows | 6764 (5985 to 8527) | 6594 (5935 to 8731) | 3008 (2889 to 3495) | 0.44 | 0.46 | 0.46 |

#### Observations

- The filter costs a compaction that copies partitions 47 ns each where the tokens of the sstables interleave and 36
  where they do not, about a half of what it did, and the whole compaction of single-row partitions takes 17% and 38%
  less. About a half of what is left are the bits of the filter, and the rest the lists and the estimator.
- The price is a component that is a tenth of the data where partitions are as small as they get. It is not read by
  anything but compactions and an sstable that is opened without its filter.
- What writing across pages gives is size: the compactions that copy take 4 to 13% less as well, as there is less to
  copy, in longer pieces. It does not make a trie faster to build where there is nothing to copy: hardly any of that
  time goes to the layout.
- What it costs is a part of a page per read that has nothing but the upper levels in memory, next to the page that
  is read anyway.
- Not done: where one sstable alone has all the tokens of a part of the filter, the part and its stretch of the list
  could be copied as they are, which would leave little of the cost of the filter for ranges of tokens. Not measured:
  reads from a disk with either layout.

### 2026-12-25: nodes made from the nodes of several sources

The format as of "Make the nodes that several stored tries have from their nodes". What changed since the entry
below:

- The nodes of an on-disk trie that are not the end of one piece of the file with everything below them say so: by
  a relay or a span node as before, and otherwise by a marker of one byte ("Mark the nodes of on-disk tries that do
  not end one piece"). A writer that takes a piece no longer reads all of it to make sure that it is one: it
  follows one child of every node to where the piece begins.
- Where several sources of a compaction have a node, which is the case for every node above partitions or rows that
  interleave, the writer makes that node from theirs: the children that one source has are copied as that source
  stores them, and only the children that several have are walked. Before, nothing was copied below such a node but
  what a walk of all of its children found to be one source's, child by child. Where the children of a node take
  more than half a page together they are written as they are taken, in the order that their source has them in, so
  that the ones next to each other go in one write, and the node is written after them with a span node, by which
  the next compaction can take all of it; otherwise they are kept and laid out with the node ("Copying stored
  branches" in `OnDiskTrie.md`).
- The tokens of the partitions that are copied whole are read from the nodes of the paths that lead to them, without
  a cursor.

Setup as in the entry below: JMH called directly, the data files memory-mapped (`disk_access_mode: mmap`),
`-wi 3 -i 8`. All times are ms per compaction of four sstables of 1,000,000 rows each into one: the median of the
eight iterations, with the least and the greatest, because the sync of the result makes single iterations take two
or three times as long. Both formats were measured in one session; the ratios of the entry below are next to the
ones of this one, as the times of two entries are not to be compared.

#### Compaction of sstables with different rows

| partitions × rows | each sstable has | filter | trie | bti, cursors | bti / trie | bti / trie in the entry below |
|---|---|---|---|---|---|---|
| 4,000,000 × 1 | partitions of all tokens | yes | 1116 (1074 to 1218) | 7034 (6761 to 7463) | 6.3 | 3.6 |
| 4,000,000 × 1 | partitions of all tokens | no | 823 (750 to 3251) | 6309 (5924 to 8802) | 7.7 | 4.1 |
| 4,000,000 × 1 | a range of tokens (`separateRanges`) | yes | 898 (679 to 952) | 7125 (7057 to 7947) | 7.9 | 7.7 |
| 4,000,000 × 1 | a range of tokens | no | 328 (318 to 342) | 5838 (5568 to 6472) | 18 |  |
| 4,000 × 1,000 | a run of the rows of every partition | yes | 277 (258 to 302) | 3010 (2791 to 3513) | 11 | 7.5 |
| 4,000 × 1,000 | partitions of all tokens (`separatePartitions`) | yes | 206 (191 to 238) | 3092 (2953 to 3384) | 15 | 16 |
| 4,000 × 1,000 | a range of tokens | yes | 219 (123 to 282) | 2909 (2801 to 3284) | 13 | 21 |

The sync makes the trials differ as well: one made an hour earlier, with code that differed only in when the
attempts described below are made, took 1115, 959, 671, 321, 300, 304 and 140 ms for the seven lines. Without the
sync (`-Dcassandra.skip_sync=true`), where trials differ by a few percent, the code of the entry below and this one
took 1857 and 988 ms for the first line, 1320 and 635 for the second, 737 and 545 for the third, 397 and 209 for
the runs of rows, and 148 and 159 for the partitions of 1,000 rows of all tokens.

#### Compaction of sstables with the same rows

Nothing is copied here: every position has all four sources.

| partitions × rows of the table | trie | bti, cursors | bti / trie | bti / trie in the entry below |
|---|---|---|---|---|
| 1,000,000 × 1 | 6162 (5888 to 8066) | 2823 (2769 to 3562) | 0.46 | 0.64 |
| 4,000 × 250 | 2552 (2225 to 2615) | 1443 (1413 to 1697) | 0.57 | 0.66 |

The trie format takes what it took: in alternating trials without the sync, the code of the entry below took 5956
and 5700 ms for the first line and this one 6035 and 5983, and 2285 and 2108 against 2251 and 2281 for the second.
The ratios differ from the ones of the entry below because the times of `bti` do (3691 ± 1462 and 1528 ± 226
there).

An attempt to make a node from the nodes of the sources costs more than the walk of a position, and takes nothing
at most positions of such sstables, and at every position inside a chain. Made at every position it added a half
to the time of the first line (8787 ms). After every attempt that takes nothing twice as many positions of that
depth are therefore left alone as after the one before, up to 63.

#### The size of what is written

The results of the trials above, in bytes, with the ones of the entry below: 218,150,674 from 268,430,106
(single-row partitions of all tokens), 268,901,146 from 268,909,338 (ranges of tokens), 109,765,657 from 105,720,054
(runs of rows), 88,235,063 from 88,430,830 (partitions of 1,000 rows of all tokens), 89,032,937 from 88,294,534
(ranges of tokens).

The single-row partitions of all tokens take 19% less: their copies are written one after the other, where each was
a branch of its own before, laid out with the nodes above it in a page that it rarely filled. Of the 67.1 bytes per
row 14.8 were padding, and 2.1 of 54.5 are now. The spans of the nodes that are written after their children take
0.11 bytes per row and their relays 0.05. The runs of rows take 4% more: what is written as it is taken is padded
so that no copy crosses a page (1.8 bytes per row against 0.7).

#### Where the time goes

From CPU profiles of the compaction thread (async-profiler, 1 ms) without the sync, and from trials with parts of
the work left out:

- Single-row partitions of all tokens without a filter, 0.16 µs per partition: 62% to take the children of the
  nodes that the sstables share (13% is the copying, 7% the listing of the children of the four sources, 7% the
  nodes made of chains that part, and the rest what is done for every child), 21% to write these nodes when they are
  complete, 8% for the merge to walk the nodes above them, and 3% the checksum.
- The same with a filter takes 0.09 µs per partition more: 58 ns to add the token to the filter, 15 ns to read it
  from the path, and 10 ns for the estimator of the number of keys. Adding the tokens of this table to a filter
  takes 25 ns each when nothing else is done; the rest is the blocks of the filter being fetched from memory, as
  the data that is copied in between drives them out of the caches. With blocks chosen by the order of the tokens
  in place of a hash of the token (tried without the lookups that it would need, to see what there is to gain) it
  took 13 ns.
- Ranges of tokens of single-row partitions with a filter: 78% for the tokens (the filter 36%, the walk of the paths
  30%, which is also where the sources are first read, the estimator 11%), 12% the copying, 7% the writes. The walk
  of the paths was a walk with a cursor before, which took twice as long.
- The same rows: 71% for the merge to advance its four sources, 21% for the writer.

#### What was tried and did not help

- Reading the transitions of a chain with one read in place of eight: nothing, like finding the start of a piece
  without reading it. What reads bytes that are copied next costs what bringing them into the cache does, and the
  copy then finds them there.
- Putting the tokens of a batch in the order of the regions of the filter that their blocks are in, and setting
  their bits a region at a time: 5% of the compaction with a filter, and 40% more for the filter alone. Not kept.

#### Observations

- Single-row partitions whose tokens interleave are now compacted 6 to 8 times as fast as `bti` compacts them,
  where it was 3.6 to 4.1 times, and runs of rows 11 times, from 7.5. What is left is per partition: the filter
  first, then the bookkeeping of a child that is taken and the writing of the nodes above the children.
- Ranges of tokens of single-row partitions are compacted 8 to 11 times as fast with a filter, of which the tokens
  are three quarters of the time, and 18 times without one.
- Where whole partitions of 1,000 rows or ranges of them are copied nothing changed in what is done, and a good
  part of the time is the sync of the result, with which the trials vary.
- Where the sstables have the same rows nothing is copied, and the compaction takes what it took: about twice the
  time of `bti`.
- Not done: sources with tombstones or data that expires are walked whole; a filter that can be given tokens at the
  speed that they are copied; what is copied is not counted in the numbers of rows and partitions that a compaction
  reports, and its rows and cells in the statistics of the result are estimates; compactions of what such
  compactions wrote were not measured.

### 2026-12-24: compaction that copies what one source has, and a bloom filter of tokens

The format as of "Copy whole partitions in compactions of trie sstables that have a filter". What changed since the
entry below:

- A writer of on-disk tries can take a branch of a stored trie as the bytes that it is, in place of walking it: a
  branch that was written as one piece of a page, or the children of a node that were laid out away from it, whose
  span the writer of trie sstables now records in a node of 7 bytes ("Let the writers of on-disk tries copy what a
  cursor has in stored form", and "Copying stored branches" in `OnDiskTrie.md`).
- A compaction of trie sstables takes in this way what only one of its sources has, from the sources that have no
  tombstones and nothing that expires: parts of partitions, and whole partitions where no switch to another result
  sstable can fall among them ("Copy what only one source has in compactions of trie sstables"). What is copied
  was encoded against the payloads that its source had above it; where the result has others there, a payload
  that only gives that context is put above the copy.
- The bloom filter of a trie sstable is one of the tokens of its partitions and no longer of their keys, where the
  tokens are longs, so that the tokens of the partitions that are copied whole can be read from the paths that lead
  to them ("Make the bloom filter of trie sstables one of tokens"). Its bits for a token are all in one block of
  512 bits, and it is sized for 0.6 times the chance of a false positive that the table asks for, to make up for
  what the blocks cost (`TokenFilter`).
- The benchmark reads its inputs back into the page cache before every compaction (see "What is measured"). The
  entries below were measured with sources that were read from the disk, and their times of all formats are higher
  for it.

Setup as in the entries below, with JMH called directly and `-wi 3 -i 5`. The data files are memory-mapped
(`disk_access_mode: mmap`) unless said otherwise. All times are ms per compaction of four sstables of 1,000,000 rows
each into one.

#### Compaction of sstables with different rows

"Walking" is the same code with `copyBranches=false`, measured before the filter was changed (with the filter of
tokens the first line was 9003 ± 2108). The lines without a filter have `bloomFilterFpChance=1`.

| partitions × rows | each sstable has | filter | trie, copying | trie, walking | bti, cursors | bti / trie, copying |
|---|---|---|---|---|---|---|
| 4,000,000 × 1 | partitions of all tokens | yes | 2109 ± 527 | 10291 ± 405 | 7668 ± 2211 | 3.6 |
| 4,000,000 × 1 | partitions of all tokens | no | 1725 ± 317 | 9444 ± 433 | 7033 ± 5518 | 4.1 |
| 4,000,000 × 1 | a range of tokens (`separateRanges`) | yes | 863 ± 83 | 9247 ± 1897 | 6625 ± 630 | 7.7 |
| 4,000,000 × 1 | a range of tokens | no | 323 ± 81 | 9587 ± 287 | | |
| 4,000 × 1,000 | a run of the rows of every partition | yes | 421 ± 12 | 4723 ± 391 | 3138 ± 1269 | 7.5 |
| 4,000 × 1,000 | partitions of all tokens (`separatePartitions`) | yes | 200 ± 48 | 5378 ± 205 | 3264 ± 576 | 16 |
| 4,000 × 1,000 | a range of tokens | yes | 130 ± 16 | 5682 ± 2896 | 2705 ± 393 | 21 |

The third line is a trial of eight iterations (820 to 954). Another trial of it had three iterations of 0.9 s
followed by two of 1.8 and 2.0 s (1317 ± 2105), and the first line had such trials too while the filter was being
changed (2030 to 5020 in one). What makes an iteration take twice as long was not found; the log of the compiler
shows nothing deoptimized during the measured iterations of the trial of eight.

With the filter of keys that the format had before, the partitions of the first and the third line were walked to
their keys and only what is below a key was copied: 7261 ± 5425 and 5091 ± 803.

Without mapping the data files (`mmap_index_only`, the default of the tests), where the cursors of a trie read through
the chunk cache and the compaction of `bti` reads its sources without it:

| partitions × rows | each sstable has | filter | trie, copying | bti, cursors | bti / trie |
|---|---|---|---|---|---|
| 4,000,000 × 1 | partitions of all tokens | yes | 3843 ± 5090 (2551 to 5546) | 7079 ± 1294 | 1.8 |
| 4,000,000 × 1 | partitions of all tokens | no | 1812 ± 252 | 6600 ± 1767 | 3.6 |
| 4,000,000 × 1 | a range of tokens | yes | 1558 ± 286 | 6923 ± 1458 | 4.4 |
| 4,000 × 1,000 | a run of the rows of every partition | yes | 611 ± 88 | 3253 ± 705 | 5.3 |
| 4,000 × 1,000 | partitions of all tokens | yes | 249 ± 38 | 3045 ± 885 | 12 |
| 4,000 × 1,000 | a range of tokens | yes | 236 ± 17 | 3338 ± 1455 | 14 |

(The last three lines and the second were measured before the filter was changed.)

#### Compaction of sstables with the same rows

Nothing is copied here: every position has all four sources.

| partitions × rows of the table | trie | bti, cursors | bti / trie |
|---|---|---|---|
| 1,000,000 × 1 | 5781 ± 822 | 3691 ± 1462 | 0.64 |
| 4,000 × 250 | 2298 ± 735 | 1528 ± 226 | 0.66 |

#### The size of what is written

The results of the trials above, in bytes, copying and walking: 268,430,106 for both (single-row partitions of all
tokens), 268,909,338 and 268,454,682 (ranges of tokens), 105,720,054 and 104,357,602 (runs of rows), 88,430,830 and
88,427,519 (partitions of 1,000 rows of all tokens), 88,294,534 and 88,229,090 (ranges of tokens). A copy is thus at
most 1.3% larger than what a walk writes. The span nodes take 0.014 to 0.028 bytes per row, and the payloads that give
a context to what is copied 0.62 bytes per row (0.088 payloads of 7 bytes) where runs of rows are copied into
partitions that other sstables also have rows of.

#### The filter

The share of 4,000,000 tokens that a filter of 4,000,000 others passes, and what it takes, next to a bloom filter of
the other formats for the same chance:

| chance asked for | passed | bits per partition | of the other formats | hashes | of the other formats |
|---|---|---|---|---|---|
| 0.1 | 0.058 | 6 | 5 | 4 | 3 |
| 0.01 | 0.0065 | 11 | 10 | 6 | 5 |
| 0.001 | 0.0009 | 16 | 15 | 8 | 7 |

The filter component of the 4,000,000 single-row partitions is 5,536,672 bytes, where the filter of keys was
5,112,032.

#### Where the time goes

From CPU and wall-clock profiles of the compaction thread (async-profiler, 1 ms):

- Ranges of tokens of partitions of 1,000 rows, 130 ms: reading 88 MB from the mapped sources, their checksum, the
  writes and the sync of the file. Nothing in it is per partition or per row.
- Ranges of tokens of single-row partitions with a filter, 863 ms: about 320 ms of the same for 268 MB (the line
  without a filter), and the rest for the tokens: the walk of the paths of what is copied down to the end of the
  token, the filter and the estimator of the number of keys, about 135 ns per partition in all. Adding a token to a
  bloom filter of the other formats' kind took 175 ns here, of 1.1 s for the whole compaction: every bit is a place
  in memory that is not in the cache, because the copying moves all the data through it between two additions. With
  the bits of a token in one block it took 120 ns, and with the blocks of 256 tokens read before any is written
  about 30 ns.
- Single-row partitions of all tokens, 1.7 s without a filter: the tokens of the four sstables interleave, so every
  partition is a piece of its own of about 50 bytes, and takes 0.35 µs: 40% of it for the writer to complete and
  lay out the nodes above the pieces, 28% to take a piece (the scan that finds where it begins, and the copy), 21%
  to skip it in the merge and in the cursor of its source.
- Runs of rows, 421 ms: a row `i` is in the partition `i % 4000` with the clustering `i`, so the clusterings of a
  partition are 4,000 apart, and its 1,000 rows hang off about 62 nodes of 16 rows each, which are the children of
  one node that all four sstables have children of. A run of 250 rows is 15 of these nodes, each of which is found
  to be one sstable's by a walk and copied by itself, and the rows of the three nodes in which two runs meet, about
  48 of a partition, are copied one row at a time: 88 pieces for a partition, each with a payload for its context.
- With the filter of keys (5.3 s in the profiled trial of the first line): 20% to put the keys together, hash them
  and add them to the filter and to the estimator of keys, and most of the rest to walk and write the paths of all
  partitions.

#### Observations

- Where whole partitions or ranges of tokens are copied, a compaction takes what moving the bytes takes: 16 to 21
  times less than the compaction of `bti` with cursors for partitions of 1,000 rows, and 7.7 times less for
  single-row partitions in ranges of tokens, where giving the filter and the estimator the tokens is now most of the
  time (without a filter it is 20 times less than `bti` takes with one).
- Where the sstables have single-row partitions of all tokens there is a piece to copy for every partition, and the
  compaction takes 3.6 to 4.1 times less than that of `bti`; where they have runs of rows that end in the middle of
  the nodes of the trie, 7.5 times less.
- Where they have the same rows nothing is copied, and the compaction takes 1.5 times as long as that of `bti`, as
  before.
- Without mapping the data file the same compactions take up to 1.8 times as long: the cursors read every page
  through the chunk cache.
- Not done: sources with tombstones or data that expires are walked whole; a run of children of one node that come
  from one source is copied child by child; what is copied is not counted in the numbers of rows and partitions
  that a compaction reports, and its rows and cells in the statistics of the result are estimates (the times are
  bounds, and the partitions are counted where the filter is one of tokens).

### 2026-12-23: payloads encoded against the payloads above them

The format as of "Encode the payloads of partition tries against the payloads above them". What changed since the
entry below is the form of the payloads of the trie (`PartitionTriePayloads`):

- A payload starts with one byte of flags, which say what it is and which of its times follow. It had a tag, and a
  cell or a row marker a byte of flags after it.
- A timestamp is the difference from the one of the closest payload above: of a cell from its row's, of a row from
  the one that the marker of its partition carries, which is the first that was needed below it, as the difference
  from a fixed epoch. A timestamp that is the same as the one above is not written. Before, every timestamp was
  written as the difference from the smallest one of the sstable. TTLs and local deletion times are left out in the
  same way, where they are the TTL given above and the second of the timestamp plus the TTL.
- To read this, the cursors of on-disk tries keep what the payloads on their path give to the ones below them ("Let
  the content of on-disk tries depend on the content above it").

Nothing in an sstable is encoded against the statistics of its header any more, so the bytes of a partition are the
same in every sstable that it is written to with the same columns.

Setup as in the entries below, with JMH called directly. The code before (its classes, as of "Record the compaction
with the merge of basic cursors in performance.md", put first on the class path) and the code after were run in
turns.

#### What the bytes of the data file are used for

The `Data file breakdown` of `ReadAllBench` trials (`-wi 0 -i 1`), in bytes per row, for 4,000,000 rows of one
`bigint` column. The lines "before" are from the entry of 2026-12-22 that has the same table, whose files the code
before still writes, to within a page.

| partitions × rows | 4,000,000 × 1 | 4,000 × 1,000 | 1,000 × 4,000 | 4 × 1,000,000 |
|---|---|---|---|---|
| partition key path | 20.57 | 0.02 | 0.01 | 0.00 |
| partition marker | 10.00 | 0.01 | 0.00 | 0.00 |
| clustering path | 6.74 | 6.15 | 5.54 | 4.54 |
| row marker | 3.00 | 6.97 | 6.97 | 6.97 |
| column path | 2.00 | 2.00 | 2.00 | 2.00 |
| cell | 10.00 | 10.00 | 10.00 | 10.00 |
| all of the above | 52.31 | 25.15 | 24.52 | 23.50 |
| all of the above, before | 55.29 | 31.14 | 30.51 | 29.50 |
| padding | 14.81 | 0.92 | 6.75 | 8.54 |
| padding, before | 11.89 | 1.75 | 0.76 | 2.56 |
| total | 67.11 | 26.07 | 31.27 | 32.04 |
| total, before | 67.18 | 32.89 | 31.27 | 32.06 |
| data file, bytes | 268,443,398 | 104,291,809 | 125,088,919 | 128,157,969 |
| data file, bytes, before | 268,720,901 | 131,568,387 | 125,082,147 | 128,246,983 |

What changed in the lines:

- Cell, 15.0 to 10.0: a node code, the flags and the 8 bytes of the value. The tag and the 4 bytes of the timestamp
  are gone: the cell has the timestamp of its row, which the flags say by not saying otherwise. This is what a cell
  takes in the row formats, plus the node code; the 2 bytes of its column path come on top.
- Row marker, 8.0 to 7.0 in the partitions with many rows: a node code, the length of the content, the flags and the
  timestamp. The timestamp still takes 4 bytes, now as the difference from the timestamp of the first row of the
  partition that the writer got to, for rows that were written within a few seconds of it. Where a partition has one
  row the marker has no timestamp, and takes 3.0.
- Partition marker, 3.0 to 10.0: it carries the timestamp for its rows, in 7 bytes. A single-row partition is thus
  3 bytes smaller in all, and a row of a wide partition 6.

Only one of the four files is smaller by that much (21%); the other three are the size that they were, to within
0.1%, with the bytes that the payloads no longer take left empty. This is the page-aware layout: a branch that fits a
page is kept in one, so a page holds a whole number of the branches of some level of the trie, and that number is
the same as before for these three. The 61 single-row partitions that share the first two bytes of a token take
3.1 KiB together where they took 3.3, and get a page to themselves either way (the file has 65,538 pages for 65,536
such groups). In the partitions of 4,000 and of 1,000,000 rows the rows hang in groups of 64 off the nodes above
them, a group takes 1.5 KiB where it took 1.9, and a page holds two of them, not three.

With four more `bigint` columns (`extraColumns=4`, 2,000,000 rows), in bytes per row:

| | 2,000,000 × 1, before | 2,000,000 × 1, after | 2,000 × 1,000, before | 2,000 × 1,000, after |
|---|---|---|---|---|
| row marker | 7.96 | 3.00 | 7.98 | 6.95 |
| the five cells | 74.79 | 50.00 | 74.89 | 50.00 |
| partition marker | 3.00 | 10.00 | 0.00 | 0.01 |
| paths | 37.89 | 37.56 | 16.12 | 16.12 |
| all of the above | 123.64 | 100.56 | 98.99 | 73.07 |
| padding | 14.09 | 30.88 | 28.13 | 49.95 |
| total | 137.72 | 131.44 | 127.11 | 123.02 |

In the same run the rows of the single-row partitions took 88.11 bytes in `big` and 92.42 in `bti`, and the ones of
the wide partitions 61.45 and 61.16, data file and index together. Without the padding a row of five columns in a
wide partition is thus at 1.19 times what it takes in `bti`, where it was at 1.62 times. The file is at 2.01 times
(2.08 before): here the rows hang in groups of 32, a group takes 2.3 KiB where it took 3.1, and each is alone in
its page. The padding is now 41% of this file.

The same holds for what a compaction writes: its results for the trials below are 268,430,085 bytes where they were
268,720,901 (4,000,000 single-row partitions), 104,297,219 for 131,568,387 (4,000 partitions of 1,000 rows),
53,524,997 for 56,476,419 and 25,528,121 for 31,921,968 (the two where the sstables have the same rows). The size of
a file now varies a little from trial to trial with the times at which the rows of a partition were written (the
result with deletions in partitions of 1,000 rows was 100,958,979 and 100,893,443 bytes in two trials).

#### Reads of the whole table, and flush

`ReadAllBench`, ms per `SELECT count(*)` over 4,000,000 rows, and the seconds that the flush of the memtable took in
the same trial. Two rounds of the code before and after in turns, with the two numbers of a cell being the two
rounds; `bti` from one trial of the same session.

| partitions × rows | before | after | after / before | bti |
|---|---|---|---|---|
| read, 4,000,000 × 1 | 21743 ± 2223, 20633 ± 4743 | 23730 ± 3365, 25367 ± 5830 | 1.16 | 8311 ± 3233 |
| read, 4,000 × 1,000 | 7674 ± 824, 8326 ± 1291 | 8663 ± 1662, 8920 ± 1431 | 1.10 | 2045 ± 1705 |
| flush, 4,000,000 × 1 | 9.97, 10.07 | 10.95, 11.68 | 1.13 | 17.09 |
| flush, 4,000 × 1,000 | 4.14, 3.91 | 4.17, 4.63 | 1.09 | 9.76 |

The reads are slower by more than the trials differ among themselves only if all of them are taken together: two
earlier rounds, made with the first version of the change (which kept the contexts of a cursor in two arrays where
there is now one, and measured the same in these two rounds), gave 21349 and 22395 before against 24481 and 23032
after for the single-row partitions and 8378 and 8112 against 8962 and 9080 for the wide ones, i.e. 1.03 to 1.23 in
eight pairs, 1.11 on average. Two more trials of the wide shape that were made to take a CPU profile gave 8306 ±
2410 before and 8407 ± 1611 after. In the profile of the code after, the frames that are new (reading a payload
with its context, and the copy of the context) have about 4% of the samples of the reading thread, and the creation
of the cursors of tails, which now also take a context, has 37% of all samples where it had 32%, most of it in the
look-up of the chunk as before. What a cursor does for every payload it reads is the one known addition, and a read
makes four cursors for every row.

The flushes of the two rounds above came out 9 to 13% slower, and the ones of the two earlier rounds less so or not
at all (10.83 and 10.68 s before against 10.67 and 10.25 after for the single-row partitions, 4.10 and 3.87 against
4.23 and 4.50 for the wide ones): 0.96 to 1.18 in eight pairs, 1.07 on average. A flush now tells the serializer
of every payload as it reaches it, and serializes the times of a cell in fewer bytes.

#### Compaction

`MajorCompactionBench`, ms per compaction of four sstables of 1,000,000 rows each into one, two rounds as above.
These were measured with the first version of the change; a compaction makes one cursor for each of its sources,
so the later one makes no difference to it.

| partitions × rows of the table | the four sstables have | before | after | after / before | bti, cursors |
|---|---|---|---|---|---|
| 4,000,000 × 1 | different rows | 12291, 12067 | 12059, 12356 | 1.00 | 7215 ± 1246 |
| 1,000,000 × 1 | the same rows | 9217, 10452 | 9527, 9898 | 0.99 | 3074 ± 630 |
| 4,000 × 1,000 | different rows | 6234, 6018 | 6762, 5838 | 1.03 | 3184 ± 425 |
| 4,000 × 250 | the same rows | 4231, 6096 | 4381, 3973 | 0.81 | 1738 ± 850 |
| 4,000,000 × 1 | different rows, and deletions of a quarter of them | 19097, 17147 | 16878, 16824 | 0.93 | 7382 ± 982 |
| 4,000 × 1,000 | different rows, and deletions of a quarter of them | 7583, 6972 | 7927, 7168 | 1.04 | 3385 ± 1255 |

No difference can be told from these: the two rounds of the same code are further apart than the code before and
after in most lines (the 0.81 is one slow trial of the code before). Against `bti` the trie format is at 1.7 to 3.2
times the time, as it was.

#### Point reads

One trial of each, ms per 1,000 reads, before and after (the first version of the change):

| `ReadSmallPartitionsBench`, 4,000,000 partitions | before | after |
|---|---|---|
| `readFixed` | 4.8 ± 0.1 | 4.5 ± 0.1 |
| `readRandomInside` | 4.5 ± 0.2 | 5.1 ± 0.1 |
| `readRandomWOutside` | 4.1 ± 0.1 | 4.5 ± 0.1 |
| `readOutside` | 2.3 ± 0.1 | 2.8 ± 0.1 |

| `ReadWidePartitionsBench`, 1,000 partitions of 4,000 rows | before | after |
|---|---|---|
| `readFixed` | 5.0 ± 0.1 | 5.0 ± 0.1 |
| `readRandomInside` | 4.9 ± 0.1 | 4.9 ± 0.1 |
| `readRandomWOutside` | 4.5 ± 0.1 | 5.2 ± 0.2 |
| `readOutside` | 3.6 ± 0.1 | 3.4 ± 0.1 |
| `readGreaterMatch` | 4.7 ± 0.1 | 5.2 ± 0.1 |
| `readGreater` | 5.0 ± 0.3 | 5.0 ± 0.2 |
| `readReversedMatch` | 4.9 ± 0.1 | 5.1 ± 0.1 |
| `readReversed` | 4.9 ± 0.1 | 5.1 ± 0.1 |

The largest difference is in `readOutside` of the single-row partitions, which reads no payload at all (the key is
not in the sstable, and the bloom filter says so), so the differences here are those between two trials.

#### Observations

- What is written for a row is smaller by 5 bytes for every cell and by one for the row, less 7 for every partition:
  by 19% for a row of one column in a wide partition and by 26% for one of five columns, which is then at 1.19 times
  the size that it has in `bti` where it was at 1.62 times.
- The files are smaller by 21% in one of the six shapes measured and by 0 to 5% in the others, because the page-aware
  layout gives a whole number of branches to a page and leaves the rest of it empty. The padding is now 22 to 41% of
  five of the six files, and is the first thing to deal with for the size of the data.
- Reading the whole table takes about 1.1 times as long as before, as far as trials that differ by as much among
  themselves can tell, and a flush about 1.07 times. Compactions and point reads take the same time.
- Nothing makes use yet of what the change is for: that a merge can read the times of a payload without building
  what it stands for, and that the branch of a partition can be copied as it is.

### 2026-12-23: compaction with the merge of basic cursors

The format as of "Compact sstables of other formats together with tries as tries". Nothing has changed in the files
or in how they are read and flushed since the entry below; what has is how a compaction merges its sources, and
which sources it can take as tries:

- The merge is one of basic cursors ("Merge basic deletion-aware tries in one walk", "Compact trie sstables with the
  merge of basic cursors"): each source is walked once, with its deletions among its live data. Before, the deletion
  branches that the sources have for a partition were merged into one, which was walked in step with the live data to
  apply the deletions, and walked again to be written.
- Trie sstables that list different columns are compacted as tries, with the indexes of the columns of the ones that
  list fewer replaced as they are walked ("Compact trie sstables that list different columns as tries"). They were
  compacted as rows.
- Sstables of other formats that are compacted together with trie sstables are read as rows, and each is presented
  as a trie to the same merge ("Compact sstables of other formats together with tries as tries"). Before, the trie
  sstables of such a compaction were read as rows too.

Setup as in the entries below, with JMH called directly. `MajorCompactionBench` has three more parameters for this:
`deleted`, `otherFormat` and `resultFormat` (see "What is measured").

#### Compaction of trie sstables, the two merges

ms per compaction of four sstables of 1,000,000 rows each into one, by one thread, mean of five compactions that
follow three for warm-up. The code before (its classes, as of "Record the flush and compaction of tries in
performance.md", put first on the class path) and the code after were run in turns, two rounds of each, and the two
numbers of a cell are the two rounds. In the last two lines every sstable but the first also deletes a quarter of
the rows of the sstable before it (`deleted=0.25`), row by row, and the times of `bti` are for the same data.

| partitions × rows of the table | the four sstables have | merge of full cursors | merge of basic cursors | basic / full | bti, cursors |
|---|---|---|---|---|---|
| 4,000,000 × 1 | different rows | 14075, 12354 | 12946, 12350 | 0.96 | |
| 1,000,000 × 1 | the same rows | 10043, 9123 | 11809, 8810 | 1.08 | |
| 4,000 × 1,000 | different rows | 7661, 6781 | 7304, 6147 | 0.93 | |
| 4,000 × 250 | the same rows | 4690, 4321 | 6014, 4199 | 1.13 | |
| 4,000,000 × 1 | different rows, and deletions of a quarter of them | 17480, 19451 | 14925, 15027 | 0.81 | 7655 ± 659 |
| 4,000 × 1,000 | different rows, and deletions of a quarter of them | 8494, 9082 | 7815, 7988 | 0.90 | 3090 ± 300 |

Without deletions the two merges cannot be told apart by these trials: the same code differs between its two rounds
by more (up to 43%, the second round being the faster one for both) than the two differ in either round, and the
order of the two is not the same in both rounds. This is what is to be expected, as there is no deletion branch for
the old merge to walk twice. Where the sstables have the same rows, each source is now walked through one more
wrapper per position, which may be what the first round shows.

With deletions the basic merge is the faster one in both rounds, by 15% and 23% for the single-row partitions, of
which the deleted ones are in two sstables each, and by 8% and 12% for the partitions of 1,000 rows, where every
partition has a deletion branch in three of the sstables. Against `bti` the trie format is at 1.96 and 2.56 times
the time for this data, where it was at 1.96 and 1.82 without the deletions in the entry below.

The results are the same files as before: 268,720,901, 56,476,419, 131,568,387 and 31,921,968 bytes of data in the
order of the table for the first four lines, both ways. With the deletions they are 268,733,189 and 130,355,971
bytes both ways (one trial of the code before gave a page less for the former: the times that a trial writes are its
own).

#### Compaction of sstables of other formats into a trie sstable

ms per compaction of four sstables of 1,000,000 different rows each into one trie sstable. "As tries" reads the
`bti` sstables as rows on the compacting thread, presents each as a trie and merges the tries. "As rows" is what was
done before: the compaction merges rows, read through cursors when all sources are `bti` and through iterators when
one of them is a trie, and pushes them to the writer, which makes a trie of them on its own thread.

| partitions × rows of the table | the four sstables are | as tries | as rows | as tries / as rows |
|---|---|---|---|---|
| 4,000,000 × 1 | two trie, two bti | 13112 ± 2407 | 24770 ± 1415 | 0.53 |
| 4,000 × 1,000 | two trie, two bti | 6071 ± 1633 | 8880 ± 1723 | 0.68 |
| 4,000,000 × 1 | bti | 11059 ± 929 | 7844 ± 1737 | 1.41 |
| 4,000 × 1,000 | bti | 6407 ± 3422 | 3789 ± 1746 | 1.69 |

The first two lines are `sstableFormat=trie otherFormat=bti tries=true,false`. The last two were measured with
`sstableFormat=bti resultFormat=trie tries=true,false` before the compaction was made to require a trie among its
sources to be done with tries, which they are the reason for: with nothing but `bti` to read, the cursors read it
faster than the iterators that the view of a trie is made from, and the work is on two threads. With the code as
it is now, `tries` makes no difference to a compaction of `bti` sstables alone. The results are the same files as the
ones of four trie sstables.

#### Observations

- The merge of basic cursors takes 0.8 to 0.9 of the time of the merge it replaces when the sstables have deletions
  for each other's data, and the same time, as far as these trials can tell, when they have none.
- Deletions cost the trie format more than they cost `bti`: a compaction of the data with deletions takes 2.0 to 2.6
  times as long as one of `bti`. Where the time goes in it has not been profiled.
- A compaction of trie sstables together with sstables of another format takes 0.5 to 0.7 of the time it took.
- The times of this entry that were measured again without a change of code (the first four lines of the first
  table) are within the variation between trials of the ones of the entry below.

### 2026-12-22: tries written and compacted as tries

The format as of "Compact trie sstables as tries". Two things changed since the entry below, and nothing in how
sstables are read:

- A flush gives the writer the trie of the memtable, which is written as it is by the thread that flushes ("Flush
  memtables into trie sstables as one trie"). Before, every row of the memtable was made, pushed through a pipe to a
  helper thread and viewed as a trie again.
- A compaction of trie sstables that number their columns the same way merges their tries, purges what it walks and
  writes the result as tries, on the compacting thread ("Compact trie sstables as tries"). Before, it read every row
  of the sources, merged the rows, and wrote them like the flush did.

Setup as in the entry below, with JMH called directly. To compare the code before and after:

- Flush: three rounds, each of them a trial of the code before the two changes (its classes, as of "Name commits by
  subject and note run-to-run variation in performance.md", put first on the class path), followed by trials of the
  current code for the trie format and for `bti`. The trials are `ReadAllBench` ones without warm-up
  (`-wi 0 -i 1`), which print the flush time while they are set up.
- Compaction: `tries=true,false`, whose trials for a shape follow each other, and `bti` after them.

#### Flush time and size

Seconds per flush of the 4,000,000 rows, mean of the three trials with the range in brackets.

| partitions × rows | trie, before | trie | bti | trie / trie before | trie before / bti | trie / bti |
|---|---|---|---|---|---|---|
| 4,000,000 × 1 | 17.4 (17.3–17.5) | 10.2 (9.7–10.9) | 17.3 (16.9–17.6) | 0.59 | 1.01 | 0.59 |
| 4,000 × 1,000 | 9.0 (8.6–9.4) | 4.2 (4.1–4.3) | 10.9 (10.5–11.4) | 0.47 | 0.83 | 0.39 |

The data files are the same but for one page: 268,724,997 bytes instead of 268,720,901 for the single-row partitions,
and 131,564,291 instead of 131,568,387 for the wide ones. What the bytes are used for is as in the entry below.

The same trials read the whole table once, without warm-up, which is no measurement of the read but shows that it
has not moved: 20.8 to 24.4 s for the single-row partitions (23.8 to 26.4 s with the sstable written by the code
before), 9.0 to 9.8 s for the wide ones (9.7 to 10.0 s), and for `bti` 8.9 to 9.7 s and 2.4 to 3.0 s.

#### Compaction

`MajorCompactionBench.compact`, ms per compaction of four sstables of 1,000,000 rows each into one, by one thread.
Each number is the mean of five compactions that follow three for warm-up. "Trie, as rows" is `tries=false`, which is
how the format was compacted before.

| partitions × rows of the table | the four sstables have | trie | trie, as rows | bti, cursors | as rows / trie | trie / bti | trie as rows / bti |
|---|---|---|---|---|---|---|---|
| 4,000,000 × 1 | different rows | 13785 ± 6558 | 32765 ± 1276 | 7018 ± 545 | 2.38 | 1.96 | 4.67 |
| 1,000,000 × 1 | the same rows | 9184 ± 432 | 24390 ± 2814 | 2920 ± 1294 | 2.66 | 3.14 | 8.35 |
| 4,000 × 1,000 | different rows | 6328 ± 1012 | 13753 ± 2211 | 3481 ± 886 | 2.17 | 1.82 | 3.95 |
| 4,000 × 250 | the same rows | 4250 ± 417 | 12744 ± 1213 | 1594 ± 107 | 3.00 | 2.67 | 7.99 |

The five compactions of the first line took 16.2, 14.9, 12.6, 12.5 and 12.8 s: three were not enough to warm it up,
and a trial that was run later for the profile below took 11.8 to 12.5 s.

In rows read per second, the trie format is now compacted at 290,000 in the first shape and 632,000 in the third,
where it was at 99,000 and 227,000 in the entry below, and `bti` through cursors is at 570,000 and 1,149,000.

The results are the same files whichever way they are made: 268,720,901, 56,476,419, 131,568,387 and 31,921,968
bytes of data in the order of the table.

Where the compaction spends its time now, from CPU samples of 30 s of the compactions of different rows, taken with
async-profiler. One thread does all of it. The shares are of the samples of that thread inside the compaction, and
each sample is counted once.

| share of the compaction | 4,000,000 × 1 | 4,000 × 1,000 |
|---|---|---|
| walking the merged trie of the sources | 41% | 44% |
| of which the cursors of the four on-disk tries | 21% | 25% |
| of which merging them | 5% | 4% |
| of which reading the content | 5% | 6% |
| of which starting a partition: its key from the path, and what the purge needs | 7% | 0% |
| of which purging | 2% | 4% |
| of which dividing the walk among the sstables | 2% | 4% |
| completing the nodes of the result | 57% | 53% |
| of which laying out and writing the nodes | 31% | 31% |
| of which serializing the content | 9% | 14% |
| of which the bloom filter and the estimate of the number of keys | 12% | 0% |
| of which the statistics | 4% | 6% |
| of which deciding whether a marker has anything below it | 1% | 2% |

No single thing stands out. What the two tables of the entry below are made of is gone: the cursors that were made
for every partition and row to read them as rows, the conversion to B-tree rows, and the hand-over of every row
between the compaction thread and the writer's.

#### Observations

- A flush of the trie format is now 0.4 to 0.6 of a flush of `bti`, where it was about the same. What is left of it
  has not been profiled.
- A compaction takes 0.33 to 0.46 of the time it takes as rows, and 1.8 to 3.1 times as long as one of `bti` through
  cursors, where compacting as rows takes 4 to 8.4 times as long. It is furthest from `bti` where the sstables have
  the same rows, i.e. where most of what is read is merged away.
- What still reads rows is the queries, which this does not change. They were not measured again, beyond the single
  reads above.

### 2026-12-22: the minimal format

The format as of "Leave closing the partitions of the trie sstable scanner to its users". This is the minimal format:
one data file that holds the page-packed trie of all partitions, written from the rows that flush and compaction give
to an ordinary sstable writer and read back through the interfaces of the other formats, which means that every row
that is read is converted to a B-tree row. Nothing in it has been tuned yet. This entry is the baseline for what
follows.

Setup: Intel Core i7-6700K (4 cores, 8 threads), 64 GB of memory, NVMe disk, Linux 6.8, Oracle JDK 17.0.1 with G1 and
a 16 GB heap. `test/conf/cassandra.yaml` with the two memtable settings above, which means
`disk_access_mode: mmap_index_only`, `column_index_size: 4KiB`, a chunk cache of 2 GiB and the trie memtable with
on-heap buffers. 4,000,000 rows, which are 137.3 MiB of serialized data in the memtable. These runs called
`org.openjdk.jmh.Main` directly with the JVM options above, instead of going through `ant microbench`.

The breakdown of the data files and the compactions were measured later, on "Revert "Make TrieTailsIterator closeable
and leave closing it to its users"", which differs from the above in when a walk of a trie releases its cursor and
writes the same files.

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

#### What the bytes of the data file are used for

The `Data file breakdown` of `ReadAllBench` trials, in bytes per row. The files are the same as in the table above:
their sizes agree to the byte.

4,000,000 rows of one `bigint` column:

| partitions × rows | 4,000,000 × 1 | 4,000 × 1,000 | 1,000 × 4,000 | 4 × 1,000,000 |
|---|---|---|---|---|
| partition key path | 20.60 | 0.02 | 0.01 | 0.00 |
| partition marker | 3.00 | 0.00 | 0.00 | 0.00 |
| clustering path | 6.74 | 6.15 | 5.54 | 4.54 |
| row marker | 7.98 | 7.98 | 7.98 | 7.98 |
| column path | 2.00 | 2.00 | 2.00 | 2.00 |
| cell | 14.98 | 14.98 | 14.98 | 14.98 |
| padding | 11.89 | 1.75 | 0.76 | 2.56 |
| total | 67.18 | 32.89 | 31.27 | 32.06 |

What the lines are made of:

- Partition key path: the key of a partition takes 21 bytes of path, which are a separator, the 8 bytes of the token,
  a separator, the 8 bytes of the key with one more for its run of zeros and one for its end, and a terminator. With
  4,000,000 partitions 17.0 of them are not shared with another partition. The rest of the line is node codes (1.1),
  pointers (1.9) and the bitmaps of bitmap nodes (0.5).
- Partition marker: a node code, the length of the content, and the tag that is the content.
- Clustering path: 5.7 transition bytes and a node code where the partition has one row. The rows of a wide partition
  share all but the end of the path, and a row has 1.0 to 3.0 transition bytes, 2.0 bytes of pointers (the nodes
  that list rows use two-byte pointers), 1.0 of node codes and up to 0.5 of bitmaps.
- Row marker: a node code, the length of the content, a tag, the flag that says whether the row expires, and the
  timestamp in 4.0 bytes.
- Column path: the byte of the column and the code of the chain node that holds it.
- Cell: a node code, a tag, a byte of flags, the timestamp in 4.0 bytes, and the 8 bytes of the value.
- Padding: what the writer skips to start a page. It is not a cost per row, see below.

Timestamps are written as differences from the smallest timestamp of the sstable, which is in its header, like in
the other formats; local deletion times and TTLs, of which this data has none, are written in the same way. They take
4 bytes here because the writes of a trial span less than a minute. By the sizes of the encoding, an sstable whose
timestamps span more than 4.5 minutes needs 5 bytes for them, and 6 beyond 9.5 hours.

The same row takes 25 bytes in the row formats, as measured, which by their serializers are: a byte of flags, the
clustering in 9 bytes (the 8 of the value and a header byte), the size of the row and of the row before it in 2, the
timestamp in 4, and for the cell a byte of flags and the 8 bytes of the value. The cell has no timestamp: one of its
flags says that it is the row's. A partition adds its key with a length (10 bytes), its deletion time (1 byte, and
12 in the version `cc` of `bti`) and a byte for its end, and has 15.1 bytes in the index and summary of `big` or 9.2
in the index of `bti`. Side by side for the 1,000 × 4,000 shape, in bytes per row:

| | big, bti | trie |
|---|---|---|
| value | 8 | 8 |
| timestamp of the row | 4.0 | 4.0 |
| timestamp of the cell | | 4.0 |
| clustering | 9 | 5.5 |
| the rest of the row (flags and sizes; node code, length, tag and flag) | 3 | 4 |
| the rest of the cell (flags; column path, node code, tag and flags) | 1 | 5 |
| padding | | 0.8 |
| total | 25.0 | 31.3 |

and for the 4,000,000 single-row partitions, in bytes per partition without the bloom filter:

| | big | bti | trie |
|---|---|---|---|
| partition key | 10.0, and 15.1 in the index and summary | 10.0, and 9.2 in the index | 20.6 |
| deletion time and end of the partition; partition marker | 2 | 13 | 3.0 |
| row | 25.0 | 25.0 | 31.7 |
| padding | | | 11.9 |
| total | 52.1 | 57.2 | 67.2 |

The padding depends on how the sizes of the branches of the trie relate to the page size. A branch that fits a page
is kept inside one page, so where the branches of a level of the trie are between half a page and a page in size,
each of them gets a page of its own. With 4,000,000 single-row partitions the 61 partitions that share the first two
bytes of the token take about 3.3 KiB together, and the file has 65,606 pages for the 65,536 such groups. Single-row
partitions of one column, by their number:

| partitions | data file, bytes per row | of which padding | padding, share of the file |
|---|---|---|---|
| 200,000 | 54.39 | 0.34 | 0.6% |
| 1,000,000 | 56.27 | 1.31 | 2.3% |
| 2,500,000 | 62.11 | 6.70 | 10.8% |
| 4,000,000 | 67.18 | 11.89 | 17.7% |
| 8,000,000 | 56.31 | 0.39 | 0.7% |

A table with one column other than its key hides the cost of a cell, which is 9 bytes besides its value where the
row formats spend one. With five `bigint` columns (`extraColumns=4`) and 2,000,000 rows:

| partitions × rows | 2,000,000 × 1 | 2,000 × 1,000 |
|---|---|---|
| big, sstable without the bloom filter, bytes per row | 88.1 | 61.5 |
| bti, the same | 92.4 | 61.2 |
| trie, the same | 137.7 | 127.1 |
| trie: partition key path | 21.42 | 0.02 |
| trie: partition marker | 3.00 | 0.00 |
| trie: clustering path | 6.47 | 6.09 |
| trie: row marker | 7.96 | 7.98 |
| trie: column path | 10.00 | 10.00 |
| trie: cells | 74.79 | 74.89 |
| trie: padding | 14.09 | 28.13 |
| trie: data file | 137.72 | 127.11 |

The five cells take 15 bytes each as before, and the node that lists them takes 10: its code, a byte for each column
and a one-byte pointer for each but the first. The row formats write this row in 61 bytes: the 16 of a row with its
clustering and timestamp, and 9 for each cell.

In the 2,000 × 1,000 shape the 33 rows that share all but the last two bytes of the clustering take 3.2 KiB, which
again gives them a page each.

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

#### Compaction

`MajorCompactionBench.compact`, ms per compaction of four sstables of 1,000,000 rows each into one, by one thread.
Each number is the mean of five compactions that follow three for warm-up. `big` and `bti` are compacted through
cursors, which is what they get by default, and through iterators of rows, which is the only way the trie format can
be read at present.

| partitions × rows of the table | the four sstables have | big, cursors | big, iterators | bti, cursors | bti, iterators | trie | trie / bti, cursors | trie / bti, iterators |
|---|---|---|---|---|---|---|---|---|
| 4,000,000 × 1 | different rows | 8076 ± 1171 | 11561 ± 879 | 7369 ± 551 | 10689 ± 741 | 40403 ± 885 | 5.48 | 3.78 |
| 1,000,000 × 1 | the same rows | 3462 ± 283 | 5765 ± 175 | 3309 ± 194 | 5594 ± 377 | 27879 ± 2214 | 8.43 | 4.98 |
| 4,000 × 1,000 | different rows | 3635 ± 317 | 3938 ± 514 | 3455 ± 325 | 3966 ± 379 | 17643 ± 1165 | 5.11 | 4.45 |
| 4,000 × 250 | the same rows | 1806 ± 133 | 2629 ± 249 | 1656 ± 224 | 2726 ± 809 | 17260 ± 1099 | 10.42 | 6.33 |

In rows read per second, the trie format is compacted at 99,000 in the first shape and 227,000 in the third, and
`bti` through cursors at 543,000 and 1,158,000.

The data files, in MiB, of the four sstables together and of the result:

| partitions × rows of the table | the four sstables have | big | bti | trie |
|---|---|---|---|---|
| 4,000,000 × 1 | different rows | 140.3 → 141.1 | 182.3 → 183.0 | 216.8 → 256.3 |
| 1,000,000 × 1 | the same rows | 140.4 → 35.3 | 182.3 → 45.8 | 213.8 → 53.9 |
| 4,000 × 1,000 | different rows | 94.8 → 95.4 | 95.0 → 95.4 | 120.3 → 125.5 |
| 4,000 × 250 | the same rows | 94.8 → 23.9 | 95.0 → 23.9 | 119.4 → 30.4 |

A compaction writes the file that a flush of the same rows writes: the results for different rows have the sizes of
the flushed sstables above to the byte, with the same breakdown. The trie file for 4,000,000 single-row partitions is
larger than the four it was made of because of its padding, which is 17.7% of it where a file of 1,000,000 such
partitions has 2.3%.

Where the compaction of the trie format spends its time, from CPU samples of 30 s of the compactions of different
rows, taken with async-profiler. Two threads do the work: the compaction thread reads and merges the sstables and
gives the rows to the writer of the new sstable, whose own thread makes the trie from them and writes it. The rows
under a thread are shares of that thread's samples, and those of the compaction thread overlap as in the profile of
the whole-table read.

| | 4,000,000 × 1 | 4,000 × 1,000 |
|---|---|---|
| compaction thread: share of the time it is running | 85% | 89% |
| making on-disk cursors | 25% | 31% |
| chunk cache lookups | 18% | 23% |
| converting rows to B-tree rows | 23% | 44% |
| passing partitions and rows to the writer's thread | 23% | 12% |
| writer's thread: share of the time it is running | 46% | 48% |
| taking partitions and rows from the compaction thread | 45% | 41% |
| building and writing the nodes of the trie | 31% | 36% |

The compaction of `bti` through cursors is the work of one thread.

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
- The difference in size is not in how timestamps are encoded, which is the same as in the other formats, but in
  three things. Every cell has its own timestamp, where a cell of the row formats refers to the row's. Every row and
  every cell has a few bytes that say what it is and how long: a node code, a tag, flags, and for the row a length.
  And the writer pads pages. Against that, the clustering takes less, because rows share most of its path.
- A cell costs 9 bytes besides its value, against one in the row formats, so the difference grows with the number
  of columns: with five `bigint` columns a row of a wide partition takes 99 bytes before padding where the row formats
  take 61.
- Padding is between 0.6% and 22% of the data file in what was measured, and changes with the number and the size
  of the partitions rather than with anything a user chooses. The cases with the most are those where the branches
  of some level of the trie take most of a page each, and so get one each.
- Compacting sstables of the trie format takes 5.1 to 5.5 times as long as compacting those of `bti` when the
  sstables have different rows, and 8.4 to 10.4 times when they have the same rows. Against `bti` read through
  iterators, which is how the trie format is read, it is 3.8 to 6.3 times.
- The time of a trie compaction follows the rows it reads more than those it writes: in the wide shape, compacting
  four sstables with the same rows takes as long as compacting four with different ones and writes a quarter of
  them. The compaction thread, which reads, runs 85 to 89% of the time, and the thread of the writer half of it. The
  reading costs what it costs in the whole-table read: a new on-disk cursor for every tail trie, with its chunk
  cache lookup, and the conversion of every row to a B-tree row.
- Passing the rows from the compaction thread to the thread of the writer takes 12 to 23% of the first one's time
  and over 40% of the second one's.
