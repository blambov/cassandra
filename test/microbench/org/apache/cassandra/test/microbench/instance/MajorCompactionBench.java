/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.test.microbench.instance;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;
import org.apache.commons.lang3.ArrayUtils;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.FBUtilities;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

/// Compacts all the sstables of the table into one, to measure how fast a compaction reads, merges and writes the
/// sstables of a format.
///
/// The `count` rows are written in `sstables` equal parts with a flush after each, so the memtable has to be large
/// enough to hold one part. Row `i` goes to partition `i % partitions` with the clustering `i`. With `overlap=0` the
/// sstables have different rows: for single-row partitions each has its own partitions, which the compaction
/// interleaves by token, and for wider ones each has a run of the rows of every partition, which it puts one after
/// the other. With a larger `overlap` an sstable starts that share of its rows before the end of the previous one, so
/// that the compaction also has rows to merge, and the table has fewer rows than `count`.
///
/// One operation is one major compaction, done by one thread ([ColumnFamilyStore#forceMajorCompaction(int)] with a
/// parallelism of 1). An iteration is one operation; after it the table is emptied and given the sstables it had
/// before, from hard links to a snapshot of them, and the files are read once to bring them back into the page cache
/// of the operating system, so that every compaction opens them anew and finds them there.
@BenchmarkMode(Mode.SingleShotTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3)
@Measurement(iterations = 5)
@Fork(value = 1)
@Threads(1)
@State(Scope.Benchmark)
public class MajorCompactionBench extends SimpleTableWriter
{
    private static final String SNAPSHOT = "inputs";

    /// The number of sstables to compact.
    @Param({"4"})
    int sstables = 4;

    /// The share of the rows of an sstable that the next one writes again, between 0 and 1.
    @Param({"0"})
    double overlap = 0;

    /// The share of the rows of an sstable that the next one deletes, between 0 and 1, each with a deletion of the
    /// row. This gives the compaction deletions to apply to the data of other sstables, in every partition when they
    /// have many rows.
    @Param({"0"})
    double deleted = 0;

    /// The number of rows of the previous sstable that each of these deletions is for: with more than one they are
    /// deletions of ranges, for which partitions must have that many rows.
    @Param({"1"})
    int rowsPerDeletion = 1;

    /// The share of the rows of an sstable whose value the next one deletes, between 0 and 1, each with a deletion of
    /// the cell.
    @Param({"0"})
    double deletedCells = 0;

    /// The share of the partitions of an sstable that the next one deletes, between 0 and 1. It does so before it
    /// writes its own rows, which are thus not deleted.
    @Param({"0"})
    double deletedPartitions = 0;

    /// The time to live in seconds of the rows that are written to expire, see `expiring`.
    @Param({"0"})
    int ttl = 0;

    /// The share of the rows that are written with `ttl`, between 0 and 1. The compactions start when all of them
    /// have expired if this takes less than a minute.
    @Param({"1"})
    double expiring = 1;

    /// The `gc_grace_seconds` of the table, if it is to be other than the default one. With 0 a compaction drops the
    /// deletions and what has expired.
    @Param({"-1"})
    int gcGraceSeconds = -1;

    /// The format of every second sstable that is compacted, if they are not all to be of the same format
    /// (`sstableFormat`, which the first one has).
    @Param({""})
    String otherFormat = "";

    /// The format of the sstable that the compaction writes, if it is to be another one than the format of the
    /// sstables that it compacts (`sstableFormat`), i.e. if the compaction is to convert them.
    @Param({""})
    String resultFormat = "";

    /// Whether the compaction may read the sstables through cursors instead of iterators of rows, which it does by
    /// default for the formats that support it.
    @Param({"true"})
    boolean cursors = true;

    /// Whether the compaction may be done with tries, which it is by default when its sources and its result are
    /// sstables of a format that supports it.
    @Param({"true"})
    boolean tries = true;

    /// Whether each partition is written to one sstable only: the sstables then have the same number of partitions,
    /// in the order of their numbers, in place of a share of the rows of every partition. This makes no difference
    /// when a partition has one row.
    @Param({"false"})
    boolean separatePartitions = false;

    /// Whether each sstable has a range of tokens of its own: the partitions are then written in the order of their
    /// tokens, each to one sstable, as with `separatePartitions`. This is what the sstables of a level or of the
    /// shards of a compaction strategy are to each other.
    @Param({"false"})
    boolean separateRanges = false;

    /// Whether the keys of the partitions are strings, of 5 to 30 characters, and not numbers. What a partition has is
    /// then at a different depth of a trie for every one.
    @Param({"false"})
    boolean stringKeys = false;

    /// The numbers of the partitions in the order of their tokens, if `separateRanges` is set.
    private long[] partitionsByToken;

    /// The `bloom_filter_fp_chance` of the table, if it is to be other than the default one. With 1 the sstables
    /// have no bloom filter.
    @Param({"-1"})
    double bloomFilterFpChance = -1;

    /// Whether a compaction that is done with tries may copy what only one of its sources has in the form that the
    /// source stores it in, which it does by default.
    @Param({"true"})
    boolean copyBranches = true;

    private long rows;
    private List<File> inputFiles;
    private boolean reported;

    @Setup(Level.Trial)
    public void setup() throws Throwable
    {
        if (sstables < 1 || !isShare(overlap) || !isShare(deleted) || !isShare(deletedCells) || !isShare(deletedPartitions) || !isShare(expiring))
            throw new IllegalArgumentException("Invalid parameters:" + extraInfo());

        super.commonSetup();
        CassandraRelevantProperties.ALLOW_CURSOR_COMPACTION.setBoolean(cursors);
        CassandraRelevantProperties.ALLOW_TRIE_COMPACTION.setBoolean(tries);
        CassandraRelevantProperties.TRIE_COMPACTION_COPIES_STORED_BRANCHES.setBoolean(copyBranches);
        if (bloomFilterFpChance >= 0)
            execute("ALTER TABLE " + table + " WITH bloom_filter_fp_chance = " + bloomFilterFpChance);
        if (gcGraceSeconds >= 0)
            execute("ALTER TABLE " + table + " WITH gc_grace_seconds = " + gcGraceSeconds);
        DatabaseDescriptor.setCompactionThroughputMebibytesPerSec(0);
        // Emptying the table writes to the system tables every time; keep their compactions out of the measurements.
        Keyspace.system().forEach(system -> system.getColumnFamilyStores().forEach(ColumnFamilyStore::disableAutoCompaction));

        if (separateRanges)
        {
            IPartitioner partitioner = cfs.getPartitioner();
            Long[] keys = new Long[partitions];
            for (int i = 0; i < partitions; ++i)
                keys[i] = (long) i;
            DecoratedKey[] decorated = new DecoratedKey[partitions];
            for (int i = 0; i < partitions; ++i)
                decorated[i] = partitioner.decorateKey(stringKeys ? UTF8Type.instance.decompose(stringKey(i))
                                                                  : LongType.instance.decompose((long) i));
            Arrays.sort(keys, Comparator.comparing(key -> decorated[key.intValue()]));
            partitionsByToken = new long[partitions];
            for (int i = 0; i < partitions; ++i)
                partitionsByToken[i] = keys[i];
        }

        int rowsPerSSTable = count / sstables;
        long step = Math.round(rowsPerSSTable * (1 - overlap));
        rows = step * (sstables - 1) + rowsPerSSTable;
        System.err.format("Writing %d sstables of %d rows, %d rows in all%n", sstables, rowsPerSSTable, rows);
        long writeStart = System.currentTimeMillis();
        SSTableFormat<?, ?> firstFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        SSTableFormat<?, ?> secondFormat = otherFormat.isEmpty() ? firstFormat : format(otherFormat);
        for (int sstable = 0; sstable < sstables; ++sstable)
        {
            DatabaseDescriptor.setSelectedSSTableFormat(sstable % 2 == 0 ? firstFormat : secondFormat);
            long start = sstable * step;
            long end = start + rowsPerSSTable;
            if (sstable > 0)
                deletePartitions(start - step, rowsPerSSTable);
            for (long i = start; i < end; i += BATCH)
                performWrite(i, (int) Math.min(BATCH, end - i));
            if (sstable > 0)
            {
                deleteRows(start - step, rowsPerSSTable);
                deleteCells(start - step, rowsPerSSTable);
            }
            cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.USER_FORCED);
        }
        System.err.format("... done in %.3f s.%n", (System.currentTimeMillis() - writeStart) / 1000.0);

        if (cfs.getLiveSSTables().size() != sstables)
            throw new IllegalStateException("The table has " + cfs.getLiveSSTables().size() + " sstables instead of " + sstables +
                                            ": the memtable must be large enough for " + rowsPerSSTable + " rows");
        printSSTables("Compacting");

        DatabaseDescriptor.setSelectedSSTableFormat(resultFormat.isEmpty() ? firstFormat : format(resultFormat));

        if (ttl > 0 && ttl < 60)
            Uninterruptibles.sleepUninterruptibly(ttl + 2, TimeUnit.SECONDS);

        cfs.snapshot(SNAPSHOT);
        inputFiles = cfs.getDirectories().sstableLister(Directories.OnTxnErr.IGNORE).snapshots(SNAPSHOT).listFiles();
    }

    private static SSTableFormat<?, ?> format(String name)
    {
        SSTableFormat<?, ?> format = DatabaseDescriptor.getSSTableFormats().get(name);
        if (format == null)
            throw new IllegalArgumentException("The sstable format " + name + " is not among the registered ones: " +
                                               DatabaseDescriptor.getSSTableFormats().keySet());
        return format;
    }

    private static boolean isShare(double value)
    {
        return value >= 0 && value <= 1;
    }

    /// What a share of the rows is chosen for. The choices do not depend on each other.
    private enum Choice
    {
        DELETED, CELL_DELETED, EXPIRING
    }

    /// Whether the row with the given number is among the given share of the rows. They are spread at random, for every
    /// partition with many rows to have some of them.
    private static boolean isChosen(long i, Choice choice, double share)
    {
        return new SplittableRandom(i * Choice.values().length + choice.ordinal()).nextDouble() < share;
    }

    /// Deletes the configured share of the given rows, spread among them, one by one or in ranges.
    private void deleteRows(long start, int count) throws Throwable
    {
        if (rowsPerDeletion == 1)
        {
            executeForChosen("DELETE FROM " + table + " WHERE userid = ? AND picid = ?", start, count, Choice.DELETED, deleted);
            return;
        }

        long toDelete = Math.round(count * deleted / rowsPerDeletion);
        if (toDelete == 0)
            return;

        // The rows of a partition are next to each other, or one in each run of as many rows as there are partitions.
        boolean separate = separatePartitions || separateRanges;
        String statement = "DELETE FROM " + table + " WHERE userid = ? AND picid >= ? AND picid < ?";
        for (long n = 0; n < toDelete; ++n)
        {
            long first = n * count / toDelete;
            if (!separate)
            {
                // from the first of a range in each partition to the ones that start further on in it
                long ranges = Math.max(1, toDelete / partitions);
                first = n % partitions + n / partitions * (count / partitions / ranges) * partitions;
            }
            long i = start + first;
            execute(statement, keyOf(partitionOf(i)), i, i + (long) rowsPerDeletion * (separate ? 1 : partitions));
        }
    }

    /// Deletes the value of the configured share of the given rows, spread among them.
    private void deleteCells(long start, int count) throws Throwable
    {
        executeForChosen("DELETE commentid FROM " + table + " WHERE userid = ? AND picid = ?", start, count, Choice.CELL_DELETED, deletedCells);
    }

    private void executeForChosen(String statement, long start, int count, Choice choice, double share) throws Throwable
    {
        if (share == 0)
            return;
        for (long i = start; i < start + count; ++i)
            if (isChosen(i, choice, share))
                execute(statement, keyOf(partitionOf(i)), i);
    }

    /// Deletes the configured share of the partitions that the given rows are in, spread evenly among them.
    private void deletePartitions(long start, int count) throws Throwable
    {
        boolean separate = separatePartitions || separateRanges;
        long written = separate ? count / rowsPerPartition : Math.min(partitions, count);
        long toDelete = Math.round(written * deletedPartitions);
        String statement = "DELETE FROM " + table + " WHERE userid = ?";
        for (long n = 0; n < toDelete; ++n)
            execute(statement, keyOf(partitionOf(start + n * written / toDelete * (separate ? rowsPerPartition : 1))));
    }

    private void printSSTables(String what)
    {
        Set<SSTableReader> live = cfs.getLiveSSTables();
        long size = 0;
        Set<String> formats = new TreeSet<>();
        for (SSTableReader sstable : live)
        {
            size += sstable.onDiskLength();
            formats.add(sstable.descriptor.getFormat().name() + ' ' + sstable.descriptor.version);
        }
        System.err.format("%s %d sstables (%s), total %s%n",
                          what,
                          live.size(),
                          String.join(", ", formats),
                          FBUtilities.prettyPrintMemory(size));
        System.err.format("Components: %s%n", componentSizes());
    }

    /// The partition that the row with the given number is in.
    private long partitionOf(long i)
    {
        if (separateRanges)
            return partitionsByToken[(int) (i / rowsPerPartition)];
        return separatePartitions ? i / rowsPerPartition : i % partitions;
    }

    private Object keyOf(long partition)
    {
        return stringKeys ? stringKey(partition) : (Object) partition;
    }

    private static String stringKey(long partition)
    {
        String number = Long.toString(partition, 36);
        int length = 5 + new Random(partition).nextInt(26);
        return "-".repeat(Math.max(0, length - number.length())) + number;
    }

    @Override
    String keyType()
    {
        return stringKeys ? "text" : "bigint";
    }

    @Override
    String writeOptions()
    {
        return ttl > 0 ? " USING TTL ?" : "";
    }

    @Override
    public Object[] writeArguments(long i)
    {
        return new Object[] { keyOf(partitionOf(i)), i, i };
    }

    @Override
    Object[] writeValues(long i)
    {
        Object[] values = super.writeValues(i);
        if (ttl == 0)
            return values;
        // No time to live is one of 0.
        return ArrayUtils.add(values, isChosen(i, Choice.EXPIRING, expiring) ? ttl : 0);
    }

    @Benchmark
    public void compact()
    {
        cfs.forceMajorCompaction(1);
    }

    /// Puts the sstables that the compaction started with in the place of its result.
    @TearDown(Level.Invocation)
    public void restoreSSTables() throws IOException
    {
        if (cfs.getLiveSSTables().size() >= sstables && sstables > 1)
            throw new IllegalStateException("Nothing was compacted: the table has " + cfs.getLiveSSTables().size() + " sstables");
        if (!reported)
        {
            reported = true;
            printSSTables("Compacted into");
            printDataFileBreakdown(rows);
        }

        cfs.truncateBlocking();
        LifecycleTransaction.waitForDeletions();
        if (!cfs.getLiveSSTables().isEmpty())
            throw new IllegalStateException("Truncation left " + cfs.getLiveSSTables().size() + " sstables");

        for (File directory : cfs.getDirectories().getCFDirectories())
            for (File file : directory.tryList())
                if (!file.isDirectory())
                    FileUtils.delete(file);

        for (File file : inputFiles)
            FileUtils.createHardLink(file, new File(file.parent().parent().parent(), file.name()));
        cfs.loadNewSSTables();

        if (cfs.getLiveSSTables().size() != sstables)
            throw new IllegalStateException("Restored " + cfs.getLiveSSTables().size() + " sstables of " + sstables);
        readInputs();
    }

    /// Reads the files of the sstables that are to be compacted, for every compaction to find them in the page cache
    /// of the operating system: a node drops the files of the sstables that it has compacted from that cache, and
    /// the ones that are restored are the same files.
    private void readInputs() throws IOException
    {
        byte[] buffer = new byte[1 << 20];
        for (SSTableReader sstable : cfs.getLiveSSTables())
            for (Component component : sstable.components())
                try (InputStream in = Files.newInputStream(sstable.descriptor.fileFor(component).toPath()))
                {
                    while (in.read(buffer) >= 0)
                    {
                    }
                }
    }

    @Override
    void doExtraChecks()
    {
    }

    @Override
    String extraInfo()
    {
        return String.format(" sstables %d%s overlap %s deleted %s%s%s%s%s%s cursors %s tries %s%s%s%s%s%s",
                             sstables,
                             otherFormat.isEmpty() ? "" : ", every second one " + otherFormat,
                             overlap, deleted,
                             rowsPerDeletion > 1 ? " in ranges of " + rowsPerDeletion : "",
                             deletedCells > 0 ? " deleted cells " + deletedCells : "",
                             deletedPartitions > 0 ? " deleted partitions " + deletedPartitions : "",
                             ttl > 0 ? " ttl " + ttl + " of " + expiring : "",
                             gcGraceSeconds >= 0 ? " gc grace " + gcGraceSeconds : "",
                             cursors, tries,
                             resultFormat.isEmpty() ? "" : " into " + resultFormat,
                             separateRanges ? " separate ranges of tokens" : separatePartitions ? " separate partitions" : "",
                             bloomFilterFpChance >= 0 ? " bloom filter fp chance " + bloomFilterFpChance : "",
                             copyBranches ? "" : " no copying of branches",
                             stringKeys ? " string keys" : "");
    }
}
