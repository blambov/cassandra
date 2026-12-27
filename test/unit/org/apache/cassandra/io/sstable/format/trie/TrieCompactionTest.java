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

package org.apache.cassandra.io.sstable.format.trie;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.google.common.util.concurrent.RateLimiter;
import com.google.common.util.concurrent.Uninterruptibles;
import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.compaction.AbstractCompactionTask;
import org.apache.cassandra.db.compaction.CompactionController;
import org.apache.cassandra.db.compaction.CompactionInterruptedException;
import org.apache.cassandra.db.compaction.CompactionProgress;
import org.apache.cassandra.db.compaction.CompactionTask;
import org.apache.cassandra.db.compaction.CompactionTasks;
import org.apache.cassandra.db.compaction.CompactionTrie;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.compaction.TableOperation;
import org.apache.cassandra.db.compaction.TableOperationObserver;
import org.apache.cassandra.db.context.CounterContext;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.PartitionTrieSections;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.format.FilterComponent;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableReaderWithFilter;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.BloomFilter;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.CounterId;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.FilterFactory;
import org.apache.cassandra.utils.IFilter;
import org.apache.cassandra.utils.QuotientFilter;
import org.apache.cassandra.utils.QuotientFilterTest;
import org.apache.cassandra.utils.MurmurHash;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/// Tests of the compaction that is done with tries ([org.apache.cassandra.db.compaction.CompactionTrie]), which is
/// what writes trie sstables when their sources permit it: it must produce what the compaction with iterators makes
/// of the same sstables, which the tests get by putting the same sstables back and compacting them again with tries
/// switched off.
public class TrieCompactionTest extends CQLTester
{
    private static final String SNAPSHOT = "inputs";

    private SSTableFormat<?, ?> selectedBefore;

    @BeforeClass
    public static void registerTrieFormat()
    {
        CQLTester.setUpClass();
        // for the local ranges, which the shards of the unified compaction strategy are made of
        StorageService.instance.initServer();

        TrieSSTableTest.registerTrieFormat();
        OnDiskCursor.verifyPieces = true;
    }

    @Before
    public void selectTrieFormat()
    {
        selectedBefore = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(TrieFormat.getInstance());
    }

    @After
    public void restoreSettings()
    {
        DatabaseDescriptor.setSelectedSSTableFormat(selectedBefore);
        CassandraRelevantProperties.ALLOW_TRIE_COMPACTION.setBoolean(true);
        CassandraRelevantProperties.TRIE_COMPACTION_COPIES_STORED_BRANCHES.setBoolean(true);
    }

    private static final String COLUMNS = "(pk int, ck int, s int static, v text, w int, m map<int, text>, PRIMARY KEY (pk, ck))";
    private static final String ALL_ROWS = "SELECT pk, ck, s, v, w, m, writetime(v), writetime(w) FROM %s";
    private static final int PARTITIONS = 40;

    private ColumnFamilyStore cfs()
    {
        return getCurrentColumnFamilyStore();
    }

    /// Four sstables whose partitions and rows overlap, with every kind of deletion among them, some of them of data
    /// in an earlier sstable, some of data in a later one, and some of nothing.
    private void populate() throws Throwable
    {
        for (int pk = 0; pk < PARTITIONS; ++pk)
            for (int ck = 0; ck < 6; ++ck)
                execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, ?, ?, ?) USING TIMESTAMP ?", pk, ck, "a" + pk + '.' + ck, ck, 1000L + pk);
        execute("INSERT INTO %s (pk, s) VALUES (3, 33) USING TIMESTAMP 1500");
        execute("UPDATE %s USING TIMESTAMP 1600 SET m = {1: 'one', 2: 'two', 3: 'three'} WHERE pk = 11 AND ck = 0");
        execute("DELETE FROM %s USING TIMESTAMP 1700 WHERE pk = 20 AND ck >= 1 AND ck < 4");
        flush();

        for (int pk = 0; pk < PARTITIONS; pk += 2)
            for (int ck = 1; ck < 8; ck += 2)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?) USING TIMESTAMP ?", pk, ck, "b" + pk + '.' + ck, 2000L + pk);
        // older than what the first sstable has
        for (int pk = 0; pk < PARTITIONS; pk += 5)
            execute("UPDATE %s USING TIMESTAMP 500 SET w = 77, v = 'old' WHERE pk = ? AND ck = 2", pk);
        execute("INSERT INTO %s (pk, s) VALUES (3, 34) USING TIMESTAMP 2500");
        execute("INSERT INTO %s (pk, s) VALUES (4, 44) USING TIMESTAMP 2500");
        execute("UPDATE %s USING TIMESTAMP 2600 SET m = m + {3: 'drei', 4: 'vier'} WHERE pk = 11 AND ck = 0");
        execute("UPDATE %s USING TIMESTAMP 2600 SET m = {5: 'five'} WHERE pk = 12 AND ck = 0");
        execute("DELETE FROM %s USING TIMESTAMP 2700 WHERE pk = 7");
        execute("DELETE FROM %s USING TIMESTAMP 2700 WHERE pk = 8 AND ck = 2");
        execute("DELETE FROM %s USING TIMESTAMP 2700 WHERE pk = 9 AND ck > 1 AND ck < 4");
        execute("DELETE FROM %s USING TIMESTAMP 2700 WHERE pk = 20 AND ck >= 3 AND ck <= 5");
        execute("DELETE v FROM %s USING TIMESTAMP 2700 WHERE pk = 13 AND ck = 1");
        execute("DELETE m[2] FROM %s USING TIMESTAMP 2700 WHERE pk = 11 AND ck = 0");
        // deletions of data that is only in later sstables, and of nothing
        execute("DELETE FROM %s USING TIMESTAMP 2700 WHERE pk = 14");
        execute("DELETE FROM %s USING TIMESTAMP 2700 WHERE pk = 1000");
        execute("DELETE FROM %s USING TIMESTAMP 2700 WHERE pk = 1001 AND ck = 2");
        execute("DELETE FROM %s USING TIMESTAMP 2700 WHERE pk = 1002 AND ck > 2");
        flush();

        for (int pk = 0; pk < PARTITIONS; pk += 3)
            execute("UPDATE %s USING TIMESTAMP ? SET w = ? WHERE pk = ? AND ck = 0", 3000L + pk, 300 + pk, pk);
        execute("INSERT INTO %s (pk, ck, v) VALUES (7, 1, 'again') USING TIMESTAMP 3100");
        execute("INSERT INTO %s (pk, ck, v) VALUES (14, 1, 'after') USING TIMESTAMP 3100");
        execute("INSERT INTO %s (pk, ck, v) VALUES (14, 2, 'before') USING TIMESTAMP 2100");
        // not new enough to delete anything
        execute("DELETE FROM %s USING TIMESTAMP 900 WHERE pk = 15");
        execute("DELETE FROM %s USING TIMESTAMP 900 WHERE pk = 16 AND ck = 3");
        execute("DELETE FROM %s USING TIMESTAMP 3200 WHERE pk = 20 AND ck > 4");
        execute("DELETE FROM %s USING TIMESTAMP 3200 WHERE pk = 21 AND ck < 2");
        execute("DELETE s FROM %s USING TIMESTAMP 3200 WHERE pk = 4");
        execute("DELETE FROM %s USING TIMESTAMP 3200 WHERE pk = 22 AND ck = 0");
        execute("DELETE FROM %s USING TIMESTAMP 3200 WHERE pk = 23");
        flush();

        execute("INSERT INTO %s (pk, ck, v) VALUES (22, 0, 'resurrected') USING TIMESTAMP 4000");
        execute("INSERT INTO %s (pk, ck, v, w) VALUES (2000, 1, 'new', 1) USING TIMESTAMP 4000");
        execute("INSERT INTO %s (pk, ck, v, w) VALUES (24, 1, 'expiring', 1) USING TIMESTAMP 4000 AND TTL 100000");
        execute("UPDATE %s USING TIMESTAMP 4000 SET m = m - {1} WHERE pk = 11 AND ck = 0");
        flush();
    }

    private Object[][] allRows() throws Throwable
    {
        return getRows(execute(cfs().metadata().isCounter() ? "SELECT * FROM %s" : ALL_ROWS));
    }

    private List<SSTableReader> liveSSTables()
    {
        List<SSTableReader> sstables = new ArrayList<>(cfs().getLiveSSTables());
        sstables.sort(Comparator.comparing(SSTableReader::getFirst).thenComparing(sstable -> sstable.descriptor.id.toString()));
        return sstables;
    }

    /// Everything that an sstable has, with all the details of it.
    private static String content(SSTableReader sstable)
    {
        TableMetadata metadata = sstable.metadata();
        StringBuilder content = new StringBuilder();
        try (ISSTableScanner scanner = sstable.getScanner())
        {
            while (scanner.hasNext())
            {
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    content.append("pk=").append(metadata.partitionKeyType.getString(partition.partitionKey().getKey()))
                           .append(' ').append(partition.partitionLevelDeletion()).append('\n');
                    if (!partition.staticRow().isEmpty())
                        content.append("  ").append(partition.staticRow().toString(metadata, true)).append('\n');
                    while (partition.hasNext())
                        content.append("  ").append(partition.next().toString(metadata, true)).append('\n');
                }
            }
        }
        return content.toString();
    }

    private static List<Integer> keys(SSTableReader sstable)
    {
        List<Integer> keys = new ArrayList<>();
        try (ISSTableScanner scanner = sstable.getScanner())
        {
            while (scanner.hasNext())
            {
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    keys.add(Int32Type.instance.compose(partition.partitionKey().getKey()));
                }
            }
        }
        return keys;
    }

    /// What is recorded of the content that does not depend on how it was collected.
    private static String statistics(SSTableReader sstable)
    {
        StatsMetadata stats = sstable.getSSTableMetadata();
        return String.format("timestamps %d to %d, TTLs %d to %d, deletion times %d to %d, partition deletions %s, %d partitions from %s to %s",
                             stats.minTimestamp, stats.maxTimestamp,
                             stats.minTTL, stats.maxTTL,
                             stats.minLocalDeletionTime, stats.maxLocalDeletionTime,
                             stats.hasPartitionLevelDeletions,
                             stats.estimatedPartitionSize.count(),
                             sstable.getFirst(), sstable.getLast());
    }

    /// The filter of the sstable, if it has one, has all of its partitions and few others, and what it has for the
    /// filters of the compactions of the sstable are the tokens of its partitions, and no others.
    private static void assertFilterHasPartitions(SSTableReader sstable)
    {
        IFilter filter = ((SSTableReaderWithFilter) sstable).getFilter();
        if (!filter.isInformative())
            return;

        int partitions = 0;
        Set<Long> tokens = new LinkedHashSet<>();
        try (ISSTableScanner scanner = sstable.getScanner())
        {
            while (scanner.hasNext())
            {
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    assertTrue("Filter of " + sstable + " lacks " + partition.partitionKey(), filter.isPresent(partition.partitionKey()));
                    assertTrue(sstable.mayContainAssumingKeyIsInRange(partition.partitionKey()));
                    ++partitions;
                    tokens.add(partition.partitionKey().getToken().getLongValue() & (-1L << (Long.SIZE - QuotientFilter.PRECISION)));
                }
            }
        }
        assertThat(filter).isInstanceOf(QuotientFilter.class);
        assertArrayEquals(tokens.stream().mapToLong(Long::longValue).toArray(), filterTokens(sstable));
        // What was copied is counted by its tokens.
        assertThat(sstable.getSSTableMetadata().estimatedPartitionSize.count()).isBetween((long) tokens.size(), (long) partitions);
        // What is copied has all keys of its sources counted, but no more than the partitions of the result.
        assertThat(SSTableReader.getApproximateKeyCount(List.of(sstable))).isBetween(tokens.size() * 9L / 10 - 1, (long) partitions);

        // No table of these tests has keys this large.
        int others = 2000;
        int passed = 0;
        for (int pk = 0; pk < others; ++pk)
            if (filter.isPresent(sstable.getPartitioner().decorateKey(Int32Type.instance.decompose(1_000_000_000 + pk))))
                ++passed;
        assertThat(passed).as("Keys that %s does not have and its filter passes, of %d", sstable, others).isLessThan(others / 10);
    }

    /// What the filter of the sstable has of the tokens of its partitions for the filters of its compactions.
    private static long[] filterTokens(SSTableReader sstable)
    {
        return QuotientFilterTest.tokens(filterFile(sstable));
    }

    private static File filterFile(SSTableReader sstable)
    {
        return sstable.descriptor.fileFor(SSTableFormat.Components.FILTER);
    }

    /// What a compaction made of the sstables of the table.
    private static class Result
    {
        final List<String> contents = new ArrayList<>();
        final List<String> statistics = new ArrayList<>();
        /// The classes of the operations of the compaction's tasks.
        final List<String> operations;
        final Object[][] rows;
        final Map<Integer, Long> partitionsMerged;
        /// The number of rows that were in as many sstables as the index plus one.
        final long[] rowsMerged;
        /// The number of partitions that the compaction reports to have written.
        final long partitionsWritten;

        Result(List<SSTableReader> sstables, List<String> operations, Object[][] rows, Map<Integer, Long> partitionsMerged, long[] rowsMerged, long partitionsWritten)
        {
            for (SSTableReader sstable : sstables)
            {
                assertTrue(sstable instanceof TrieTableReader);
                assertFilterHasPartitions(sstable);
                contents.add(content(sstable));
                statistics.add(TrieCompactionTest.statistics(sstable));
                // A trie that is written as it is does not show its clusterings
                if (operations.contains("CompactionOperationTrie"))
                    assertEquals(Slice.ALL, sstable.getSSTableMetadata().coveredClustering);
            }
            this.operations = operations;
            this.rows = rows;
            this.partitionsMerged = partitionsMerged;
            this.rowsMerged = rowsMerged;
            this.partitionsWritten = partitionsWritten;
        }

        /// The tasks that are parts of one compaction show the progress that they share, which does not tell.
        void assertCompactedByTries(boolean byTries)
        {
            assertFalse(operations.isEmpty());
            for (String operation : operations)
                if (!operation.equals("SharedCompactionProgress"))
                    assertEquals(operation, byTries, operation.equals("CompactionOperationTrie"));
        }
    }

    private void snapshotInputs()
    {
        // without what an earlier snapshot of the test has left
        cfs().clearSnapshot(SNAPSHOT);
        cfs().snapshot(SNAPSHOT);
    }

    /// Puts the sstables that [#snapshotInputs] saw in the place of the ones that the table has now.
    private void restoreInputs()
    {
        ColumnFamilyStore cfs = cfs();
        List<File> inputFiles = cfs.getDirectories().sstableLister(Directories.OnTxnErr.IGNORE).snapshots(SNAPSHOT).listFiles();
        cfs.truncateBlockingWithoutSnapshot();
        LifecycleTransaction.waitForDeletions();
        assertTrue(cfs.getLiveSSTables().isEmpty());
        for (File directory : cfs.getDirectories().getCFDirectories())
            for (File file : directory.tryList())
                if (!file.isDirectory())
                    FileUtils.delete(file);

        for (File file : inputFiles)
            FileUtils.createHardLink(file, new File(file.parent().parent().parent(), file.name()));
        cfs.loadNewSSTables();
    }

    private Map<Integer, Long> lastPartitionsMerged() throws Throwable
    {
        UntypedResultSet history = execute(String.format("SELECT compacted_at, rows_merged FROM %s.%s WHERE keyspace_name = ? AND columnfamily_name = ? ALLOW FILTERING",
                                                         SchemaConstants.SYSTEM_KEYSPACE_NAME, SystemKeyspace.COMPACTION_HISTORY),
                                           KEYSPACE, currentTable());
        Map<Integer, Long> merged = new TreeMap<>();
        long last = Long.MIN_VALUE;
        for (UntypedResultSet.Row row : history)
        {
            long at = row.getTimestamp("compacted_at").getTime();
            if (at < last)
                continue;
            if (at > last)
                merged.clear();
            last = at;
            if (row.has("rows_merged"))
                row.getMap("rows_merged", Int32Type.instance, org.apache.cassandra.db.marshal.LongType.instance)
                   .forEach((sources, count) -> merged.merge(sources, count, Long::sum));
        }
        return merged;
    }

    /// Compacts the sstables that the given predicate accepts, all in one compaction, with or without tries.
    private Result compact(boolean byTries, Predicate<SSTableReader> which, boolean major) throws Throwable
    {
        CassandraRelevantProperties.ALLOW_TRIE_COMPACTION.setBoolean(byTries);
        ColumnFamilyStore cfs = cfs();
        List<SSTableReader> before = liveSSTables();
        List<SSTableReader> inputs = before.stream().filter(which).collect(Collectors.toList());
        assertFalse(inputs.isEmpty());
        if (major)
            assertEquals(before.size(), inputs.size());

        List<String> operations = new ArrayList<>();
        Set<CompactionProgress> progress = Collections.newSetFromMap(new IdentityHashMap<>());
        ListAppender<ILoggingEvent> log = new ListAppender<>();
        log.start();
        Logger logger = (Logger) LoggerFactory.getLogger(CompactionTask.class);
        logger.addAppender(log);
        long gcBefore = cfs.gcBefore(FBUtilities.nowInSeconds());
        try (CompactionTasks tasks = major ? cfs.getCompactionStrategy().getMaximalTasks(gcBefore, false, Integer.MAX_VALUE)
                                           : cfs.getCompactionStrategy().getUserDefinedTasks(inputs, gcBefore))
        {
            assertFalse(tasks.isEmpty());
            // the tasks that are parts of one compaction must have the same observer
            TableOperationObserver observer = operation -> {
                operations.add(operation.getProgress().getClass().getSimpleName());
                progress.add((CompactionProgress) operation.getProgress());
                return () -> {};
            };
            for (AbstractCompactionTask task : tasks)
            {
                task.setOpObserver(observer);
                task.execute();
            }
        }
        finally
        {
            logger.detachAppender(log);
        }

        long[] rowsMerged = new long[inputs.size()];
        for (CompactionProgress operation : progress)
            for (int i = 0; i < operation.rowsHistogram().length; ++i)
                rowsMerged[i] += operation.rowsHistogram()[i];
        // "... total partitions merged to {}. Partition merge counts were {}."
        long partitionsWritten = 0;
        for (ILoggingEvent event : log.list)
            if (event.getMessage().startsWith("Compacted ("))
                partitionsWritten += (Long) event.getArgumentArray()[event.getArgumentArray().length - 2];

        List<SSTableReader> results = liveSSTables();
        results.removeAll(before);
        for (SSTableReader input : inputs)
            assertFalse(cfs.getLiveSSTables().contains(input));
        return new Result(results, operations, allRows(), lastPartitionsMerged(), rowsMerged, partitionsWritten);
    }

    /// Compacts the sstables that the given predicate accepts with tries, and then the same sstables with iterators.
    /// Checks that the two produce the same, and returns what it is.
    private Result compactBothWays(Predicate<SSTableReader> which, boolean major) throws Throwable
    {
        snapshotInputs();
        Object[][] rowsBefore = allRows();

        Result fromTries = compact(true, which, major);
        restoreInputs();
        assertRowsEqual(rowsBefore, allRows());
        Result fromIterators = compact(false, which, major);

        assertEquals(fromIterators.contents, fromTries.contents);
        assertEquals(fromIterators.statistics, fromTries.statistics);
        assertEquals(fromIterators.partitionsMerged, fromTries.partitionsMerged);
        assertRowsEqual(rowsBefore, fromIterators.rows);
        assertRowsEqual(rowsBefore, fromTries.rows);
        fromTries.assertCompactedByTries(true);
        fromIterators.assertCompactedByTries(false);
        return fromTries;
    }

    private static void assertRowsEqual(Object[][] expected, Object[][] actual)
    {
        assertEquals(expected.length, actual.length);
        for (int i = 0; i < expected.length; ++i)
            assertThat(actual[i]).as("row %d", i).isEqualTo(expected[i]);
    }

    /// Versions of rows, deletions of all kinds and data that they do and do not delete, in four sstables: what the
    /// compaction with tries makes of them is what the compaction with iterators does, in content and in what is
    /// recorded of it.
    @Test
    public void testMerge() throws Throwable
    {
        createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie'");
        disableCompaction();
        populate();
        assertEquals(4, liveSSTables().size());

        Result result = compactBothWays(sstable -> true, true);
        assertEquals(1, result.contents.size());
        // nothing is old enough to be purged
        assertThat(result.contents.get(0)).contains("pk=1000 ").contains("pk=15 deletedAt=900");
        // every partition is counted once, by the number of sstables that had it
        assertEquals(PARTITIONS + 4, result.partitionsMerged.values().stream().mapToLong(Long::longValue).sum());
        assertThat(result.partitionsMerged.keySet()).containsExactly(1, 2, 3, 4);
    }

    /// Tombstones and expired data that are old enough are purged, and the partitions and rows that are left with
    /// nothing are gone.
    @Test
    public void testPurge() throws Throwable
    {
        createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie' AND gc_grace_seconds = 0");
        disableCompaction();
        populate();
        execute("INSERT INTO %s (pk, ck, v, w) VALUES (3000, 1, 'expired', 1) USING TIMESTAMP 4000 AND TTL 1");
        execute("INSERT INTO %s (pk, ck, v, w) VALUES (25, 1, 'expired', 1) USING TIMESTAMP 4000 AND TTL 1");
        flush();
        Uninterruptibles.sleepUninterruptibly(2100, TimeUnit.MILLISECONDS);

        List<Integer> keysBefore = liveSSTables().stream().flatMap(sstable -> keys(sstable).stream()).distinct().collect(Collectors.toList());
        assertThat(keysBefore).contains(7, 23, 1000, 1001, 1002, 3000);

        Result result = compactBothWays(sstable -> true, true);
        assertEquals(1, result.contents.size());
        assertThat(result.contents.get(0)).doesNotContain("deletedAt").doesNotContain("expired");

        List<Integer> keys = keys(liveSSTables().get(0));
        // the deleted partition that got a row later is still there
        assertThat(keys).contains(7, 14, 25).doesNotContain(23, 1000, 1001, 1002, 3000);
        assertEquals(keys.size(), liveSSTables().get(0).getSSTableMetadata().estimatedPartitionSize.count());
    }

    /// Expired data that is not old enough to be purged is turned into tombstones.
    @Test
    public void testExpiredDataThatMustStay() throws Throwable
    {
        createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie'");
        disableCompaction();
        populate();
        execute("INSERT INTO %s (pk, ck, v, w) VALUES (3000, 1, 'expired', 1) USING TIMESTAMP 4000 AND TTL 1");
        execute("INSERT INTO %s (pk, ck, v, w) VALUES (25, 1, 'expired', 1) USING TIMESTAMP 5000 AND TTL 1");
        flush();
        Uninterruptibles.sleepUninterruptibly(2100, TimeUnit.MILLISECONDS);

        assertThat(liveSSTables().stream().map(TrieCompactionTest::content).collect(Collectors.joining())).contains("expired");
        Result result = compactBothWays(sstable -> true, true);
        assertEquals(1, result.contents.size());
        assertThat(result.contents.get(0)).contains("pk=3000 ").doesNotContain("expired");
    }

    /// A tombstone can only be purged if no sstable outside the compaction can have older data of its partition.
    @Test
    public void testPurgeHeldBackByOtherSSTables() throws Throwable
    {
        createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie' AND gc_grace_seconds = 0");
        disableCompaction();
        populate();
        Uninterruptibles.sleepUninterruptibly(1100, TimeUnit.MILLISECONDS);

        // all but the first sstable, which has the data that the deletions of partitions 7, 8, 9 and 20 are of
        Result result = compactBothWays(sstable -> sstable.getMaxTimestamp() > 2000, false);
        assertEquals(1, result.contents.size());
        assertThat(result.contents.get(0)).contains("pk=7 deletedAt=2700").contains("pk=23 deletedAt=3200");
        assertEquals(2, liveSSTables().size());

        // The deletions of partitions that the first sstable does not have are purged, unless its filter takes it
        // to have them.
        SSTableReader first = liveSSTables().stream().filter(sstable -> sstable.getMaxTimestamp() <= 2000).findFirst().get();
        int purged = 0;
        for (int pk = 1000; pk <= 1002; ++pk)
        {
            if (first.mayContainAssumingKeyIsInRange(first.getPartitioner().decorateKey(Int32Type.instance.decompose(pk))))
                continue;
            assertThat(result.contents.get(0)).doesNotContain("pk=" + pk + ' ');
            ++purged;
        }
        assertThat(purged).isGreaterThan(0);
    }

    /// The result is divided among the shards of the unified compaction strategy, each sstable being the trie of the
    /// partitions of its shard: one compaction writes the tries one after the other from one walk of its sources.
    @Test
    public void testResultSplitByShards() throws Throwable
    {
        Result result = testResultSplitByShards(false);
        assertThat(result.operations).containsExactly("CompactionOperationTrie");
    }

    /// As above, with a compaction for each shard, which takes its range of tokens of the sources.
    @Test
    public void testResultSplitByShardsInParallel() throws Throwable
    {
        Result result = testResultSplitByShards(true);
        // which the observer sees as one operation
        assertThat(result.operations).containsOnly("SharedCompactionProgress");
    }

    private Result testResultSplitByShards(boolean parallel) throws Throwable
    {
        createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie' AND gc_grace_seconds = 0 AND compaction = " +
                    "{'class': 'UnifiedCompactionStrategy', 'base_shard_count': '4', 'min_sstable_size': '0B', 'sstable_growth': '0', " +
                    "'parallelize_output_shards': '" + parallel + "'}");
        disableCompaction();
        populate();
        // Leave the lowest tokens without anything: the first sstables that the compaction starts are left empty
        ColumnFamilyStore cfs = cfs();
        List<Token> tokens = new ArrayList<>();
        for (int pk = 0; pk < PARTITIONS; ++pk)
            tokens.add(cfs.getPartitioner().decorateKey(Int32Type.instance.decompose(pk)).getToken());
        tokens.sort(Comparator.naturalOrder());
        Token lowest = tokens.get(PARTITIONS / 3);
        for (int pk : new int[]{ 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29,
                                 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 1000, 1001, 1002, 2000 })
            if (cfs.getPartitioner().decorateKey(Int32Type.instance.decompose(pk)).getToken().compareTo(lowest) <= 0)
                execute("DELETE FROM %s USING TIMESTAMP 9000 WHERE pk = ?", pk);
        flush();
        Uninterruptibles.sleepUninterruptibly(1100, TimeUnit.MILLISECONDS);

        Result result = compactBothWays(sstable -> true, true);
        assertThat(result.contents.size()).isGreaterThan(1);
        List<SSTableReader> sstables = liveSSTables();
        assertEquals(result.contents.size(), sstables.size());
        DecoratedKey last = null;
        for (SSTableReader sstable : sstables)
        {
            if (last != null)
                assertThat(sstable.getFirst()).isGreaterThan(last);
            last = sstable.getLast();
            assertThat(sstable.getFirst().getToken()).isGreaterThan(lowest);
        }
        return result;
    }

    /// The sstables written before columns were added to a table do not list them, and key the columns that they have
    /// by other indexes than the result of a compaction with newer sstables does. They are compacted as tries, with
    /// the indexes replaced.
    @Test
    public void testSSTablesWithDifferentColumns() throws Throwable
    {
        createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie'");
        disableCompaction();
        populate();
        // New columns before, between and after the ones of each kind that the sstables have: the static s, the simple
        // v and w, and the complex m (which follow the simple ones).
        execute("ALTER TABLE %s ADD (a int, n text, z int, k set<int>, o list<int>, r int static, t text static)");
        for (int pk = 0; pk < PARTITIONS; pk += 4)
            execute("INSERT INTO %s (pk, ck, a, n, w, z, k) VALUES (?, 1, ?, ?, ?, ?, {1, 2}) USING TIMESTAMP ?", pk, pk, "n" + pk, 500 + pk, -pk, 5000L + pk);
        execute("INSERT INTO %s (pk, r, s, t) VALUES (3, 1, 35, 't') USING TIMESTAMP 5000");
        execute("INSERT INTO %s (pk, r, t) VALUES (5, 2, 'u') USING TIMESTAMP 5000");
        execute("UPDATE %s USING TIMESTAMP 5100 SET m = {7: 'seven'}, k = {3}, o = [1, 2] WHERE pk = 11 AND ck = 0");
        execute("UPDATE %s USING TIMESTAMP 5100 SET m = m + {8: 'eight'} WHERE pk = 12 AND ck = 0");
        execute("DELETE w, n FROM %s USING TIMESTAMP 5100 WHERE pk = 13 AND ck = 2");
        execute("DELETE FROM %s USING TIMESTAMP 5100 WHERE pk = 16 AND ck = 3");
        execute("DELETE FROM %s USING TIMESTAMP 5100 WHERE pk = 17 AND ck >= 2");
        execute("DELETE FROM %s USING TIMESTAMP 5100 WHERE pk = 18");
        flush();
        // and an sstable with yet another list of them
        execute("ALTER TABLE %s ADD b int");
        execute("INSERT INTO %s (pk, ck, a, b, v) VALUES (1, 1, 1, 2, 'ab') USING TIMESTAMP 6000");
        execute("INSERT INTO %s (pk, ck, b, z) VALUES (18, 1, 3, 4) USING TIMESTAMP 6000");
        flush();
        assertEquals(6, liveSSTables().size());
        String allColumns = "SELECT * FROM %s";
        Object[][] rows = getRows(execute(allColumns));

        Result result = compactBothWays(sstable -> true, true);
        assertEquals(1, result.contents.size());
        assertRowsEqual(rows, getRows(execute(allColumns)));
        assertThat(result.contents.get(0)).contains("n=n12").contains("b=3").contains("t=u").contains("seven");

        // the result has the columns of all its sources, and is like any other sstable for the next compaction
        execute("INSERT INTO %s (pk, ck, b, z) VALUES (19, 1, 5, 6) USING TIMESTAMP 7000");
        flush();
        rows = getRows(execute(allColumns));
        result = compactBothWays(sstable -> true, true);
        assertEquals(1, result.contents.size());
        assertRowsEqual(rows, getRows(execute(allColumns)));
    }

    /// The sstables of other formats that are compacted together with tries are read as rows and presented as tries,
    /// with the columns numbered as in the result. Without a trie among the sources, the compaction is not done with
    /// tries.
    @Test
    public void testSSTablesOfOtherFormats() throws Throwable
    {
        createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie'");
        disableCompaction();
        DatabaseDescriptor.setSelectedSSTableFormat(BtiFormat.getInstance());
        populate();
        execute("ALTER TABLE %s ADD (a int, k set<int>, r int static)");
        execute("INSERT INTO %s (pk, ck, a, w, k) VALUES (1, 1, 2, 3, {4}) USING TIMESTAMP 5000");
        execute("INSERT INTO %s (pk, r) VALUES (3, 1) USING TIMESTAMP 5000");
        flush();
        DatabaseDescriptor.setSelectedSSTableFormat(TrieFormat.getInstance());
        assertEquals(5, liveSSTables().size());
        assertThat(liveSSTables()).noneMatch(sstable -> sstable instanceof TrieTableReader);

        // some of the sstables of the other format, which do not have the new columns: not with tries
        // (told by their lowest timestamps, as the test loads the sstables again)
        Set<Long> some = liveSSTables().stream()
                                       .filter(sstable -> !sstable.header.columns().contains(getColumn("a")))
                                       .limit(2)
                                       .map(SSTableReader::getMinTimestamp)
                                       .collect(Collectors.toSet());
        assertEquals(2, some.size());
        String allColumns = "SELECT * FROM %s";
        Object[][] rows = getRows(execute(allColumns));
        Result result = compact(true, sstable -> some.contains(sstable.getMinTimestamp()), false);
        result.assertCompactedByTries(false);
        assertEquals(1, result.contents.size());
        assertRowsEqual(rows, getRows(execute(allColumns)));

        // the trie that this gave with some of the others, which have other columns
        long trie = liveSSTables().stream().filter(sstable -> sstable instanceof TrieTableReader).findFirst().get().getMinTimestamp();
        long other = liveSSTables().stream().filter(sstable -> sstable.header.columns().contains(getColumn("a"))).findFirst().get().getMinTimestamp();
        result = compactBothWays(sstable -> sstable.getMinTimestamp() == trie || sstable.getMinTimestamp() == other, false);
        assertEquals(1, result.contents.size());
        assertRowsEqual(rows, getRows(execute(allColumns)));

        // tries that are not like each other, and what is left of the other format
        execute("INSERT INTO %s (pk, ck, v, a) VALUES (1, 4, 'trie', 5) USING TIMESTAMP 6000");
        execute("DELETE FROM %s USING TIMESTAMP 6000 WHERE pk = 2 AND ck > 3");
        execute("DELETE FROM %s USING TIMESTAMP 6000 WHERE pk = 5");
        flush();
        assertEquals(2, liveSSTables().stream().filter(sstable -> sstable instanceof TrieTableReader).count());
        assertEquals(2, liveSSTables().stream().filter(sstable -> !(sstable instanceof TrieTableReader)).count());
        rows = getRows(execute(allColumns));
        result = compactBothWays(sstable -> true, true);
        assertEquals(1, result.contents.size());
        assertRowsEqual(rows, getRows(execute(allColumns)));
        assertThat(result.contents.get(0)).contains("a=5").contains("k=");
    }

    /// The tries that have data of columns that the table no longer has are compacted with iterators, as is
    /// everything that is written in other formats.
    @Test
    public void testSSTablesThatCannotBeCompactedAsTries() throws Throwable
    {
        createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie'");
        disableCompaction();
        populate();
        execute("ALTER TABLE %s ADD added int");
        execute("INSERT INTO %s (pk, ck, added) VALUES (1, 1, 11) USING TIMESTAMP 5000");
        flush();
        Object[][] rows = allRows();

        // a new column
        Result result = compact(true, sstable -> true, true);
        result.assertCompactedByTries(true);
        assertRowsEqual(rows, result.rows);

        // a column that the table no longer has
        execute("INSERT INTO %s (pk, ck, added) VALUES (1, 3, 13) USING TIMESTAMP 5000");
        flush();
        execute("ALTER TABLE %s DROP added");
        flush();
        rows = allRows();
        result = compact(true, sstable -> true, true);
        result.assertCompactedByTries(false);
        assertRowsEqual(rows, result.rows);

        // nor with an sstable of another format: the result of the last compaction still lists the column
        DatabaseDescriptor.setSelectedSSTableFormat(BtiFormat.getInstance());
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 4, 'bti') USING TIMESTAMP 5000");
        flush();
        DatabaseDescriptor.setSelectedSSTableFormat(TrieFormat.getInstance());
        rows = allRows();
        result = compact(true, sstable -> true, true);
        result.assertCompactedByTries(false);
        assertRowsEqual(rows, result.rows);

        // a result of another format
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 5, 'trie') USING TIMESTAMP 5000");
        flush();
        rows = allRows();
        DatabaseDescriptor.setSelectedSSTableFormat(BtiFormat.getInstance());
        cfs().forceMajorCompaction();
        assertEquals(1, liveSSTables().size());
        assertFalse(liveSSTables().get(0) instanceof TrieTableReader);
        assertRowsEqual(rows, allRows());
    }

    /// A compaction that is stopped leaves its sources as they were, and nothing of what it was writing.
    @Test
    public void testStoppedCompaction() throws Throwable
    {
        createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie'");
        disableCompaction();
        populate();
        Object[][] rows = allRows();
        ColumnFamilyStore cfs = cfs();
        List<SSTableReader> inputs = liveSSTables();
        Collection<File> filesBefore = dataFiles(cfs);

        long gcBefore = cfs.gcBefore(FBUtilities.nowInSeconds());
        try (CompactionTasks tasks = cfs.getCompactionStrategy().getUserDefinedTasks(inputs, gcBefore))
        {
            assertEquals(1, tasks.size());
            for (AbstractCompactionTask task : tasks)
            {
                task.setOpObserver(operation -> {
                    operation.stop(TableOperation.StopTrigger.UNIT_TESTS);
                    return () -> {};
                });
                assertThatThrownBy(task::execute).isInstanceOf(CompactionInterruptedException.class);
            }
        }

        LifecycleTransaction.waitForDeletions();
        assertEquals(inputs, liveSSTables());
        assertEquals(filesBefore, dataFiles(cfs));
        assertRowsEqual(rows, allRows());

        // and can be compacted
        Result result = compact(true, sstable -> true, true);
        result.assertCompactedByTries(true);
        assertRowsEqual(rows, result.rows);
        assertNotEquals(inputs, liveSSTables());
    }

    /// The number of times that the compactions so far have copied something as it is stored: with whole
    /// partitions in it, and as a part of a partition; and the number of rows that they have merged as they are stored.
    private static long[] copied()
    {
        return new long[]{ CompactionTrie.STORED_TAKEN_WITH_PARTITIONS.get(),
                           CompactionTrie.STORED_TAKEN_IN_PARTITIONS.get(),
                           CompactionTrie.STORED_ROWS_MERGED.get() };
    }

    /// Compacts all sstables of the table three times from the same state: with tries that copy what they can in
    /// the form that it is stored in, with tries that walk everything, and with iterators. The three must make the
    /// same of them. Returns the result of the first, the number of times that it copied whole partitions and parts
    /// of partitions with the number of rows that it merged as they are stored, and the result of the last.
    private Object[] compactCopying() throws Throwable
    {
        for (SSTableReader sstable : liveSSTables())
            assertFalse(sstable.mayHaveTombstones());
        snapshotInputs();
        Object[][] rowsBefore = allRows();

        long[] before = copied();
        CassandraRelevantProperties.TRIE_COMPACTION_COPIES_STORED_BRANCHES.setBoolean(true);
        Result copying = compact(true, sstable -> true, true);
        long[] after = copied();
        copying.assertCompactedByTries(true);
        assertRowsEqual(rowsBefore, copying.rows);
        // what is copied can be copied again
        List<SSTableReader> results = liveSSTables();
        if (results.size() == 1)
        {
            Result again = compact(true, sstable -> true, true);
            assertEquals(copying.contents, again.contents);
            assertRowsEqual(rowsBefore, again.rows);
        }

        restoreInputs();
        long[] beforeWalking = copied();
        CassandraRelevantProperties.TRIE_COMPACTION_COPIES_STORED_BRANCHES.setBoolean(false);
        Result walking = compact(true, sstable -> true, true);
        walking.assertCompactedByTries(true);
        assertArrayEquals(beforeWalking, copied());

        restoreInputs();
        Result fromIterators = compact(false, sstable -> true, true);
        fromIterators.assertCompactedByTries(false);

        assertEquals(fromIterators.contents, walking.contents);
        assertEquals(fromIterators.statistics, walking.statistics);
        assertEquals(fromIterators.contents, copying.contents);
        assertEquals(fromIterators.partitionsMerged, walking.partitionsMerged);
        // The same is reported of what several sstables have. What is copied is not counted.
        for (int versions = 2; versions <= walking.rowsMerged.length; ++versions)
        {
            assertEquals(walking.partitionsMerged.get(versions), copying.partitionsMerged.get(versions));
            assertEquals(walking.rowsMerged[versions - 1], copying.rowsMerged[versions - 1]);
        }
        assertThat(copying.partitionsMerged.getOrDefault(1, 0L)).isLessThanOrEqualTo(walking.partitionsMerged.getOrDefault(1, 0L));
        assertThat(copying.rowsMerged[0]).isLessThanOrEqualTo(walking.rowsMerged[0]);
        assertEquals(copying.partitionsMerged.values().stream().mapToLong(Long::longValue).sum(), copying.partitionsWritten);
        assertRowsEqual(rowsBefore, fromIterators.rows);
        return new Object[]{ copying, new long[]{ after[0] - before[0], after[1] - before[1], after[2] - before[2] }, fromIterators };
    }

    /// Sstables without deletions or expiring data whose partitions have many rows: a compaction copies the runs of
    /// rows that only one of them has as they are stored, whether they are a part of a partition that the others
    /// also have rows of, where what is copied was written against another context than the result gives, or a
    /// partition that no other sstable has, which is longer than what is stored in one piece.
    @Test
    public void testCopiedPartsOfPartitions() throws Throwable
    {
        createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie'");
        disableCompaction();
        for (int sstable = 0; sstable < 4; ++sstable)
        {
            long timestamp = 10_000L * (sstable + 1);
            // partitions that all sstables have a run of rows of, one after the other
            for (int pk = 0; pk < 6; ++pk)
                for (int ck = sstable * 400; ck < sstable * 400 + 400; ++ck)
                    execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, ?, ?, ?) USING TIMESTAMP ?", pk, ck, "v" + ck, ck, timestamp + ck % 7);
            // a partition that only this one has
            for (int ck = 0; ck < 2500; ++ck)
                execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, ?, ?, ?) USING TIMESTAMP ?", 100 + sstable, ck, "only" + ck, ck, timestamp + ck % 3);
            // a partition whose rows they all have, in versions of which the last is to be left
            for (int ck = 0; ck < 100; ++ck)
                execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, ?, ?, ?) USING TIMESTAMP ?", 200, ck, "version" + sstable, sstable, timestamp);
            // rows with a column each, and a static row
            for (int ck = 0; ck < 50; ++ck)
                execute("UPDATE %s USING TIMESTAMP ? SET w = ? WHERE pk = ? AND ck = ?", timestamp, ck, 300, sstable * 50 + ck);
            execute("INSERT INTO %s (pk, s) VALUES (?, ?) USING TIMESTAMP ?", 300 + sstable, sstable, timestamp);
            flush();
        }
        assertEquals(4, liveSSTables().size());

        Object[] results = compactCopying();
        Result copying = (Result) results[0];
        long[] copied = (long[]) results[1];
        Result fromIterators = (Result) results[2];
        assertEquals(1, copying.contents.size());
        // Some of the partitions that only one sstable has are copied whole, the others in parts.
        assertThat(copied[0]).isBetween(1L, 8L);
        assertThat(copied[1]).isGreaterThan(20);
        // The rows that they all have are merged as they are stored, except where they are next to what ends a piece.
        assertThat(copied[2]).isBetween(80L, 100L);
        // The partitions are counted, and the times of what is copied are within the ones of its sstable.
        assertEquals(fromIterators.statistics, copying.statistics);
        assertThat(execute("SELECT v, writetime(v) FROM %s WHERE pk = 200 AND ck = 7").one().getString("v")).isEqualTo("version3");
        assertThat(execute("SELECT count(*) FROM %s WHERE pk = 102 AND ck >= 1000 AND ck < 2000").one().getLong("count")).isEqualTo(1000);
    }

    /// New versions of rows that other sstables have are merged with them in the form that they are stored in. This
    /// makes of them what a walk and the iterators do, and reports the same partitions and rows as merged: for cells that
    /// were written together with their row, by themselves or as a part of a collection, with the same and with different
    /// timestamps, for static rows, and where not all of the sstables have a partition, a row or a column.
    @Test
    public void testOverwrites() throws Throwable
    {
        createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie'");
        disableCompaction();
        Random rand = new Random(1);
        // The first partition is always walked. It is in one sstable only.
        int first = 0;
        for (int pk = 1; pk < 3000; ++pk)
            if (cfs().getPartitioner().getToken(Int32Type.instance.decompose(pk)).compareTo(cfs().getPartitioner().getToken(Int32Type.instance.decompose(first))) < 0)
                first = pk;
        execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, 1, 'first', 1) USING TIMESTAMP 1000", first);
        for (int sstable = 0; sstable < 4; ++sstable)
        {
            for (int pk = 0; pk < 3000; ++pk)
            {
                if (pk == first)
                    continue;
                if (pk % 20 == 0)
                    execute("INSERT INTO %s (pk, s) VALUES (?, ?) USING TIMESTAMP ?", pk, rand.nextInt(100), 1000L + rand.nextInt(4));
                for (int ck = pk % 100 == 0 ? 60 : pk % 3; ck >= 0; --ck)
                {
                    switch (rand.nextInt(5))
                    {
                        case 0:
                            break;
                        case 1:
                            execute("UPDATE %s USING TIMESTAMP ? SET v = ? WHERE pk = ? AND ck = ?", 1000L + rand.nextInt(4), "updated" + rand.nextInt(100), pk, ck);
                            break;
                        case 2:
                            execute("UPDATE %s USING TIMESTAMP ? SET m = m + ? WHERE pk = ? AND ck = ?", 1000L + rand.nextInt(4), Map.of(rand.nextInt(4), "entry" + rand.nextInt(100)), pk, ck);
                            break;
                        default:
                            execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, ?, ?, ?) USING TIMESTAMP ?", pk, ck, "inserted" + sstable, rand.nextInt(100), 1000L + 2 * sstable);
                    }
                }
            }
            flush();
        }
        assertEquals(4, liveSSTables().size());

        Object[] results = compactCopying();
        Result copying = (Result) results[0];
        long[] copied = (long[]) results[1];
        Result fromIterators = (Result) results[2];
        assertEquals(1, copying.contents.size());
        assertThat(copied[2]).isGreaterThan(5000);
        assertThat(copying.partitionsMerged.get(1)).isPositive();
        for (int versions = 2; versions <= 4; ++versions)
            assertThat(copying.partitionsMerged.get(versions)).isGreaterThan(100);
        // The partitions are counted by the tokens of the filter, and the first and the last are the same.
        String exact = fromIterators.statistics.get(0);
        assertThat(copying.statistics.get(0)).endsWith(exact.substring(exact.indexOf(", partition deletions ")));
    }

    /// Different versions of a counter have to be added up, which is done by walking them.
    @Test
    public void testOverwrittenCounters() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, c counter, d counter, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        TableMetadata metadata = cfs().metadata();
        ColumnMetadata column = metadata.getColumn(ByteBufferUtil.bytes("c"));
        for (int sstable = 0; sstable < 3; ++sstable)
        {
            for (int pk = 0; pk < 300; ++pk)
            {
                // what another node has added to the counter
                ByteBuffer context = CounterContext.instance().createGlobal(CounterId.fromInt(sstable + 1), 1, pk);
                Row row = BTreeRow.singleCellRow(Clustering.make(Int32Type.instance.decompose(1)), BufferCell.live(column, 1000 + sstable, context));
                new Mutation(PartitionUpdate.singleRowUpdate(metadata, metadata.partitioner.decorateKey(Int32Type.instance.decompose(pk)), row)).applyUnsafe();
                // counters that only one of the sstables has, some of them in a row that all have
                execute("UPDATE %s SET d = d + ? WHERE pk = ? AND ck = ?", (long) sstable, pk, pk % 3 == sstable ? 1 : 2 + sstable);
            }
            flush();
        }
        assertEquals(3, liveSSTables().size());

        Object[] results = compactCopying();
        assertEquals(1, ((Result) results[0]).contents.size());
        assertThat(execute("SELECT c FROM %s WHERE pk = 100 AND ck = 1").one().getLong("c")).isEqualTo(300);
        assertThat(execute("SELECT d FROM %s WHERE pk = 101 AND ck = 1").one().getLong("d")).isEqualTo(2);
    }

    /// Without a bloom filter nothing needs the keys of the partitions, and what only one sstable has is copied
    /// with whole partitions in it. The first and the last key of the result are then read from what was written,
    /// and its statistics are bounds and estimates made from the ones of the sstables.
    @Test
    public void testCopiedPartitions() throws Throwable
    {
        testCopiedPartitions(" AND bloom_filter_fp_chance = 1");
    }

    /// With filters the same is copied, and the filter of the result is made of the ones of the sources: it has every
    /// partition of the result, whose partitions are counted by its tokens.
    @Test
    public void testCopiedPartitionsWithFilter() throws Throwable
    {
        testCopiedPartitions("");
    }

    /// As above, with the result divided among sstables at the boundaries of the shards of the compaction strategy:
    /// nothing that one of them falls into is copied.
    @Test
    public void testCopiedPartitionsSplitByShards() throws Throwable
    {
        testCopiedPartitions(" AND bloom_filter_fp_chance = 1" + SHARDED);
    }

    @Test
    public void testCopiedPartitionsWithFilterSplitByShards() throws Throwable
    {
        testCopiedPartitions(SHARDED);
    }

    private static final String SHARDED = " AND compaction = {'class': 'UnifiedCompactionStrategy', 'base_shard_count': '4', " +
                                          "'min_sstable_size': '0B', 'sstable_growth': '0', 'parallelize_output_shards': 'false'}";

    private void testCopiedPartitions(String options) throws Throwable
    {
        createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie'" + options);
        disableCompaction();
        ColumnFamilyStore cfs = cfs();
        boolean filter = !options.contains("bloom_filter_fp_chance");
        // The first two sstables have the partitions of the lower tokens between them, their keys mixed, and the
        // other two a half of the rest each, i.e. ranges of tokens of their own.
        int partitions = 12000;
        List<Integer> byToken = new ArrayList<>();
        for (int pk = 0; pk < partitions; ++pk)
            byToken.add(pk);
        byToken.sort(Comparator.comparing(pk -> cfs.getPartitioner().decorateKey(Int32Type.instance.decompose(pk))));
        for (int sstable = 0; sstable < 4; ++sstable)
        {
            for (int i = 0; i < partitions; ++i)
            {
                int source = i < partitions / 2 ? i % 2 : 2 + (i - partitions / 2) / (partitions / 4);
                if (Math.min(source, 3) != sstable)
                    continue;
                int pk = byToken.get(i);
                execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, ?, ?, ?) USING TIMESTAMP ?", pk, 1, "v" + pk, pk, 10_000L * (sstable + 1) + pk % 5);
                if (pk % 10 == 0)
                    execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?) USING TIMESTAMP ?", pk, 2, "second", 10_000L * (sstable + 1));
            }
            flush();
        }
        assertEquals(4, liveSSTables().size());
        for (SSTableReader sstable : liveSSTables())
        {
            assertEquals(filter, ((SSTableReaderWithFilter) sstable).getFilter().isInformative());
            assertFilterHasPartitions(sstable);
        }

        Object[] results = compactCopying();
        Result copying = (Result) results[0];
        long[] copied = (long[]) results[1];
        Result fromIterators = (Result) results[2];
        assertThat(copied[0]).isGreaterThan(100);

        // The same partitions in the same sstables, which thus begin and end with the same keys. Their number is
        // an estimate, unless they were counted by the tokens given to the filter.
        assertEquals(fromIterators.contents.size(), copying.contents.size());
        if (options.contains("base_shard_count"))
            assertThat(copying.contents.size()).isGreaterThan(1);
        String compared = filter ? ", partition deletions " : " partitions from ";
        for (int i = 0; i < copying.statistics.size(); ++i)
        {
            String exact = fromIterators.statistics.get(i);
            String estimated = copying.statistics.get(i);
            assertEquals(exact.substring(exact.indexOf(compared)), estimated.substring(estimated.indexOf(compared)));
        }

        // The filters are what they were when the sstables are opened again.
        snapshotInputs();
        restoreInputs();
        assertEquals(copying.contents.size(), liveSSTables().size());
        for (SSTableReader sstable : liveSSTables())
        {
            assertEquals(filter, ((SSTableReaderWithFilter) sstable).getFilter().isInformative());
            assertFilterHasPartitions(sstable);
        }
    }

    /// The partitions that only one sstable has below a node are copied when the compaction reaches the node, before
    /// it walks the partitions that the sstables share below the same node, whichever of them come first. The last
    /// key of the result is the last one also where its partition was copied before the one that precedes it was
    /// walked.
    @Test
    public void testKeysOfResultAroundCopiedPartitions() throws Throwable
    {
        testKeysOfResultAroundCopiedPartitions(" AND bloom_filter_fp_chance = 1");
    }

    @Test
    public void testKeysOfResultAroundCopiedPartitionsWithFilter() throws Throwable
    {
        testKeysOfResultAroundCopiedPartitions("");
    }

    private void testKeysOfResultAroundCopiedPartitions(String options) throws Throwable
    {
        createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie'" + options);
        disableCompaction();
        ColumnFamilyStore cfs = cfs();
        // Keys in the order of their tokens, of which the last two have tokens that begin with the same two bytes:
        // the node at which their paths part is not one that the last token of all is below, under which nothing
        // is copied from above, as the writer could be switched there.
        List<Integer> candidates = new ArrayList<>();
        for (int pk = 0; pk < 200_000; ++pk)
            candidates.add(pk);
        Function<Integer, Long> token = pk -> cfs.getPartitioner().decorateKey(Int32Type.instance.decompose(pk)).getToken().getLongValue();
        candidates.sort(Comparator.comparing(token));
        int partitions = 3000;
        int last = partitions;
        while (token.apply(candidates.get(last)) >> 48 != token.apply(candidates.get(last - 1)) >> 48
               || token.apply(candidates.get(last)) >> 56 == Byte.MAX_VALUE)
            ++last;
        List<Integer> byToken = candidates.subList(last + 1 - partitions, last + 1);

        // One sstable has all partitions, and the other only the ones next to the first and to the last of them.
        for (int pk : byToken)
            execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, ?, ?, ?) USING TIMESTAMP ?", pk, 1, "v" + pk, pk, 10_000L + pk % 5);
        flush();
        for (int i : new int[]{ 1, partitions - 2 })
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?) USING TIMESTAMP ?", byToken.get(i), 2, "second", 20_000L);
        flush();
        assertEquals(2, liveSSTables().size());

        Object[] results = compactCopying();
        Result copying = (Result) results[0];
        long[] copied = (long[]) results[1];
        Result fromIterators = (Result) results[2];
        assertThat(copied[0]).isGreaterThan(10);
        assertEquals(1, copying.statistics.size());
        String exact = fromIterators.statistics.get(0);
        String estimated = copying.statistics.get(0);
        assertEquals(exact.substring(exact.indexOf(" partitions from ")), estimated.substring(estimated.indexOf(" partitions from ")));
    }

    /// The first partition of an sstable is deleted in another, and the deletion is old enough for nothing to be
    /// left of the two: the first key of the result is the one of a partition that is copied, and is read from
    /// what was written.
    @Test
    public void testFirstKeyOfResultAfterPurgedPartition() throws Throwable
    {
        createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie' AND gc_grace_seconds = 0");
        disableCompaction();
        ColumnFamilyStore cfs = cfs();
        int partitions = 3000;
        List<Integer> byToken = new ArrayList<>();
        for (int pk = 0; pk < partitions; ++pk)
            byToken.add(pk);
        byToken.sort(Comparator.comparing(pk -> cfs.getPartitioner().decorateKey(Int32Type.instance.decompose(pk))));
        for (int pk : byToken)
            execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, ?, ?, ?) USING TIMESTAMP ?", pk, 1, "v" + pk, pk, 10_000L + pk % 5);
        flush();
        execute("DELETE FROM %s USING TIMESTAMP 20000 WHERE pk = ?", byToken.get(0));
        flush();
        assertEquals(2, liveSSTables().size());
        Uninterruptibles.sleepUninterruptibly(2100, TimeUnit.MILLISECONDS);

        snapshotInputs();
        long[] before = copied();
        CassandraRelevantProperties.TRIE_COMPACTION_COPIES_STORED_BRANCHES.setBoolean(true);
        Result copying = compact(true, sstable -> true, true);
        copying.assertCompactedByTries(true);
        assertThat(copied()[0] - before[0]).isGreaterThan(10);
        assertEquals(1, liveSSTables().size());
        assertEquals(cfs.getPartitioner().decorateKey(Int32Type.instance.decompose(byToken.get(1))), liveSSTables().get(0).getFirst());
        assertEquals(cfs.getPartitioner().decorateKey(Int32Type.instance.decompose(byToken.get(partitions - 1))), liveSSTables().get(0).getLast());
        assertThat(execute("SELECT v FROM %s WHERE pk = ?", byToken.get(1)).size()).isEqualTo(1);
        assertThat(execute("SELECT v FROM %s WHERE pk = ?", byToken.get(0)).size()).isEqualTo(0);

        restoreInputs();
        Result fromIterators = compact(false, sstable -> true, true);
        fromIterators.assertCompactedByTries(false);
        assertEquals(fromIterators.contents, copying.contents);
        assertRowsEqual(fromIterators.rows, copying.rows);
        String exact = fromIterators.statistics.get(0);
        String estimated = copying.statistics.get(0);
        assertEquals(exact.substring(exact.indexOf(", partition deletions ")), estimated.substring(estimated.indexOf(", partition deletions ")));
    }

    /// Partitions of an sstable are deleted in another, and the deletions are old enough for nothing to be left of
    /// them, while the rest of the first sstable is copied as it is stored: the filter of the result is made of
    /// the one of the first sstable, without the partitions that are gone.
    @Test
    public void testFilterOfResultWithoutPurgedPartitions() throws Throwable
    {
        createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie' AND gc_grace_seconds = 0");
        disableCompaction();
        ColumnFamilyStore cfs = cfs();
        int partitions = 6000;
        for (int pk = 0; pk < partitions; ++pk)
            execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, ?, ?, ?) USING TIMESTAMP ?", pk, 1, "v" + pk, pk, 10_000L + pk % 5);
        flush();
        // every seventh, runs of them, and the last ones by token, after which nothing is written
        List<Integer> byToken = new ArrayList<>();
        for (int pk = 0; pk < partitions; ++pk)
            byToken.add(pk);
        byToken.sort(Comparator.comparing(pk -> cfs.getPartitioner().decorateKey(Int32Type.instance.decompose(pk))));
        Set<Integer> deleted = new HashSet<>();
        for (int i = 0; i < partitions; ++i)
            if (i % 7 == 0 || i >= 1000 && i < 1100 || i >= partitions - 3)
                deleted.add(byToken.get(i));
        for (int pk : deleted)
            execute("DELETE FROM %s USING TIMESTAMP 20000 WHERE pk = ?", pk);
        // and partitions that only the second sstable has, which are walked
        for (int pk = partitions; pk < partitions + 500; ++pk)
            execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, ?, ?, ?) USING TIMESTAMP ?", pk, 1, "v" + pk, pk, 20_000L);
        flush();
        assertEquals(2, liveSSTables().size());
        Uninterruptibles.sleepUninterruptibly(2100, TimeUnit.MILLISECONDS);

        snapshotInputs();
        long[] before = copied();
        CassandraRelevantProperties.TRIE_COMPACTION_COPIES_STORED_BRANCHES.setBoolean(true);
        Result copying = compact(true, sstable -> true, true);
        copying.assertCompactedByTries(true);
        assertThat(copied()[0] - before[0]).isGreaterThan(10);
        assertEquals(1, liveSSTables().size());

        // The filter has the tokens of the partitions of the result and no others (see Result), so it passes the
        // keys of the ones that are gone as rarely as any that it does not have.
        SSTableReader result = liveSSTables().get(0);
        assertEquals(partitions + 500 - deleted.size(), filterTokens(result).length);
        IFilter filter = ((SSTableReaderWithFilter) result).getFilter();
        int passed = 0;
        for (int pk : deleted)
            if (filter.isPresent(cfs.getPartitioner().decorateKey(Int32Type.instance.decompose(pk))))
                ++passed;
        assertThat(passed).isLessThan(deleted.size() / 20);

        restoreInputs();
        Result fromIterators = compact(false, sstable -> true, true);
        fromIterators.assertCompactedByTries(false);
        assertEquals(fromIterators.contents, copying.contents);
        assertRowsEqual(fromIterators.rows, copying.rows);
    }

    /// Partitions whose tokens have most of their bytes in common, and different partitions with the same token:
    /// what the sstables share are then the nodes inside the tokens, down to their last bytes, and the partitions
    /// below the node of one token. What one sstable has there is copied when the walk reaches the node, ahead of
    /// partitions with lower tokens, and the result still has the tokens of its partitions, all of them and no
    /// others.
    @Test
    public void testTokensThatShareBytes() throws Throwable
    {
        testTokensThatShareBytes(false, "");
    }

    @Test
    public void testTokensThatShareBytesWithPurgedPartitions() throws Throwable
    {
        testTokensThatShareBytes(true, "");
    }

    @Test
    public void testTokensThatShareBytesSplitByShards() throws Throwable
    {
        testTokensThatShareBytes(false, SHARDED);
        testTokensThatShareBytes(true, SHARDED);
    }

    private void testTokensThatShareBytes(boolean deletions, String options) throws Throwable
    {
        createTable("CREATE TABLE %s " + COLUMNS.replace("pk int", "pk blob") + " WITH memtable = 'trie' AND gc_grace_seconds = 0" + options);
        disableCompaction();
        Random rand = new Random(deletions ? 31 : 32);
        // Groups of up to 8 tokens that differ in their last byte, or in the last two, which filters do not keep, or
        // in the byte before these, with up to 3 keys each.
        Map<ByteBuffer, Integer> keys = new LinkedHashMap<>();
        for (int group = 0; group < 2500; ++group)
        {
            int groupBits = 8 * (1 + rand.nextInt(3));
            long base = rand.nextLong() & -1L << groupBits;
            for (int i = 1 + rand.nextInt(8); i > 0; --i)
            {
                long token = base | rand.nextInt(1 << groupBits);
                for (int j = rand.nextInt(4) == 0 ? 1 + rand.nextInt(3) : 1; j > 0; --j)
                {
                    // the sstables that have the partition, as bits, of which one is the most common
                    keys.put(keyWithToken(token, j), rand.nextInt(3) > 0 ? 1 << rand.nextInt(2) : 1 + rand.nextInt(3));
                }
            }
        }

        for (int sstable = 0; sstable < 2; ++sstable)
        {
            for (Map.Entry<ByteBuffer, Integer> key : keys.entrySet())
            {
                if ((key.getValue() & 1 << sstable) == 0)
                    continue;
                execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, ?, ?, ?) USING TIMESTAMP ?", key.getKey(), sstable, "v" + sstable, 1, 10_000L + sstable);
                // a partition that is larger than a page now and then, which is not copied as one piece
                if (rand.nextInt(50) == 0)
                    for (int ck = 10; ck < 80; ++ck)
                        execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, ?, ?, ?) USING TIMESTAMP ?", key.getKey(), ck, "a value of a larger partition " + ck, ck, 10_000L);
            }
            flush();
        }
        if (!deletions)
        {
            Object[] results = compactCopying();
            assertThat(((long[]) results[1])[0]).isGreaterThan(500);
            return;
        }

        Set<ByteBuffer> deleted = new HashSet<>();
        for (ByteBuffer key : keys.keySet())
            if (rand.nextInt(4) == 0)
            {
                execute("DELETE FROM %s USING TIMESTAMP 20000 WHERE pk = ?", key);
                deleted.add(key);
            }
        flush();
        Uninterruptibles.sleepUninterruptibly(2100, TimeUnit.MILLISECONDS);

        snapshotInputs();
        long[] before = copied();
        CassandraRelevantProperties.TRIE_COMPACTION_COPIES_STORED_BRANCHES.setBoolean(true);
        Result copying = compact(true, sstable -> true, true);
        copying.assertCompactedByTries(true);
        assertThat(copied()[0] - before[0]).isGreaterThan(500);
        assertEquals(keys.size() - deleted.size(), execute("SELECT DISTINCT pk FROM %s").size());

        restoreInputs();
        Result fromIterators = compact(false, sstable -> true, true);
        fromIterators.assertCompactedByTries(false);
        assertEquals(fromIterators.contents, copying.contents);
        assertRowsEqual(fromIterators.rows, copying.rows);
    }

    /// The n-th of the keys that have the given token.
    private ByteBuffer keyWithToken(long token, int n)
    {
        long[] hash = MurmurHash.inv_hash3_x64_128(new long[]{ token, n });
        ByteBuffer key = ByteBuffer.allocate(16);
        key.putLong(hash[0]).putLong(hash[1]).flip();
        assertEquals(token, cfs().getPartitioner().getToken(key).getLongValue());
        return key;
    }

    /// Several partitions with the same token that both sstables have, and are thus walked, next to partitions that
    /// one of them has, which are copied: more partitions are walked than the result has tokens. What is recorded of
    /// the partitions of a result is still about the ones that it has, and not about all that the sstables have.
    @Test
    public void testResultsWithFewerTokensThanPartitions() throws Throwable
    {
        createTable("CREATE TABLE %s " + COLUMNS.replace("pk int", "pk blob") + " WITH memtable = 'trie'" + SHARDED);
        disableCompaction();
        Random rand = new Random(33);
        List<ByteBuffer> shared = new ArrayList<>();
        for (int i = 0; i < 2000; ++i)
        {
            long token = rand.nextLong();
            for (int n = 1; n <= 4; ++n)
                shared.add(keyWithToken(token, n));
        }
        List<ByteBuffer> single = new ArrayList<>();
        for (int i = 0; i < 1000; ++i)
            single.add(keyWithToken(rand.nextLong(), 1));
        for (int sstable = 0; sstable < 2; ++sstable)
        {
            for (ByteBuffer key : shared)
                execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, ?, ?, ?) USING TIMESTAMP ?", key, sstable, "v" + sstable, 1, 10_000L);
            for (int i = sstable; i < single.size(); i += 2)
                execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, ?, ?, ?) USING TIMESTAMP ?", single.get(i), sstable, "v" + sstable, 1, 10_000L);
            flush();
        }

        // the results are checked as they are made (see Result)
        Object[] results = compactCopying();
        assertThat(((Result) results[0]).contents.size()).isGreaterThan(1);
        assertThat(((long[]) results[1])[0]).isGreaterThan(100);
    }

    /// A compaction takes partitions in the form that they are stored in only if the filters of their sstables can be
    /// merged. If one of these was written when the table had no filter, has lost it, or has it damaged, all
    /// partitions are walked, and their keys make the filter of the result.
    @Test
    public void testSourcesWithoutFilters() throws Throwable
    {
        for (String state : new String[]{ "never written", "lost", "damaged" })
        {
            boolean lost = !state.equals("never written");
            createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie'" + (lost ? "" : " AND bloom_filter_fp_chance = 1"));
            disableCompaction();
            int partitions = 4000;
            for (int sstable = 0; sstable < 2; ++sstable)
            {
                if (sstable == 1 && !lost)
                    alterTable("ALTER TABLE %s WITH bloom_filter_fp_chance = 0.01");
                insertEveryOther(sstable, partitions);
            }
            List<SSTableReader> sources = liveSSTables();
            assertEquals(2, sources.size());
            sources.sort(Comparator.comparing(sstable -> sstable.descriptor.id.toString()));
            File filter = filterFile(sources.get(0));
            assertEquals(state, lost, filter.exists());
            if (state.equals("lost"))
                filter.delete();
            else if (state.equals("damaged"))
                damage(filter, 0);
            assertTrue(filterFile(sources.get(1)).exists());

            assertCompactionWalksPartitions(state, partitions);
            assertCompactionTakesPartitions(partitions, 100);
        }
    }

    /// Damage of a filter that is only found when the part of it is read which has it, after partitions were taken without
    /// their keys, does not stop the compaction. Its result has no filter, and what is made of that has one again.
    @Test
    public void testSourceWithDamagedPartOfFilter() throws Throwable
    {
        createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie'");
        disableCompaction();
        int partitions = 4000;
        for (int sstable = 0; sstable < 2; ++sstable)
            insertEveryOther(sstable, partitions);
        File filter = filterFile(liveSSTables().get(0));
        damage(filter, filter.length() - 100);

        long[] before = copied();
        CassandraRelevantProperties.TRIE_COMPACTION_COPIES_STORED_BRANCHES.setBoolean(true);
        Result result = compact(true, sstable -> true, true);
        result.assertCompactedByTries(true);
        assertThat(copied()[0] - before[0]).isGreaterThan(10);
        assertEquals(1, liveSSTables().size());
        SSTableReaderWithFilter sstable = (SSTableReaderWithFilter) liveSSTables().get(0);
        assertSame(FilterFactory.AlwaysPresent, sstable.getFilter());
        assertFalse(filterFile(sstable).exists());
        assertThat(sstable.getSSTableMetadata().estimatedPartitionSize.count()).isBetween(partitions * 9L / 10, partitions * 11L / 10);
        assertEquals(partitions, execute("SELECT pk FROM %s").size());

        assertCompactionWalksPartitions("without filter", partitions);
        assertCompactionTakesPartitions(partitions, 100);
    }

    /// Filters that are of no use for a result are not merged: the ones of sstables that end before it, and all of them if
    /// the result can end at any partition, as nothing is taken without its key then.
    @Test
    public void testFiltersThatAreNotNeeded() throws Throwable
    {
        for (boolean leveled : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie'" +
                        (leveled ? " AND compaction = {'class': 'LeveledCompactionStrategy'}" : SHARDED));
            disableCompaction();
            int partitions = 4000;
            for (int sstable = 0; sstable < 2; ++sstable)
                insertEveryOther(sstable, partitions);
            // This one only has partitions of the first shard.
            Set<SSTableReader> longer = cfs().getLiveSSTables();
            for (int pk = 0; pk < partitions; pk += 5)
                if (cfs().decorateKey(Int32Type.instance.decompose(pk)).getToken().getLongValue() < Long.MIN_VALUE / 2)
                    execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, ?, ?, ?) USING TIMESTAMP ?", pk, 2, "v" + pk, pk, 10_000L);
            flush();
            for (SSTableReader sstable : liveSSTables())
                if (leveled)
                    damage(filterFile(sstable), filterFile(sstable).length() - 100);
                else if (!longer.contains(sstable))
                    filterFile(sstable).delete();

            long[] before = copied();
            CassandraRelevantProperties.TRIE_COMPACTION_COPIES_STORED_BRANCHES.setBoolean(true);
            Result result = compact(true, sstable -> true, true);
            result.assertCompactedByTries(true);
            assertEquals(!leveled, copied()[0] - before[0] > 10);
            assertEquals(leveled ? 1 : 4, liveSSTables().size());
            for (SSTableReader sstable : liveSSTables())
                assertTrue(((SSTableReaderWithFilter) sstable).getFilter().isInformative());
            assertEquals(partitions, execute("SELECT DISTINCT pk FROM %s").size());
        }
    }

    /// A writer can be given another section after one of which nothing was left. The filters of the sources are merged
    /// from where that one begins.
    @Test
    public void testSectionAfterOneWithoutData() throws Throwable
    {
        createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie' AND gc_grace_seconds = 0");
        disableCompaction();
        int partitions = 1000;
        for (int sstable = 0; sstable < 2; ++sstable)
            insertEveryOther(sstable, partitions);
        List<Integer> byToken = new ArrayList<>();
        for (int pk = 0; pk < partitions; ++pk)
            byToken.add(pk);
        byToken.sort(Comparator.comparing(pk -> cfs().decorateKey(Int32Type.instance.decompose(pk))));
        int purged = 10;
        for (int pk : byToken.subList(0, purged))
            execute("DELETE FROM %s USING TIMESTAMP 20000 WHERE pk = ?", pk);
        flush();

        Set<SSTableReader> sources = cfs().getLiveSSTables();
        long now = FBUtilities.nowInSeconds() + 1000;
        SSTableReader result;
        try (LifecycleTransaction txn = cfs().getTracker().tryModify(sources, OperationType.COMPACTION);
             CompactionController controller = new CompactionController(cfs(), sources, now);
             CompactionTrie trie = new CompactionTrie(OperationType.COMPACTION, sources, null, controller,
                                                      RateLimiter.create(Double.MAX_VALUE), now, (key, written) -> {}))
        {
            Descriptor descriptor = cfs().newSSTableDescriptor(cfs().getDirectories().getDirectoryForNewSSTables());
            try (SSTableWriter writer = descriptor.getFormat().getWriterFactory().builder(descriptor)
                                                  .setKeyCount(partitions)
                                                  .setTableMetadataRef(cfs().metadata)
                                                  .setMetadataCollector(new MetadataCollector(sources, cfs().metadata().comparator))
                                                  .setSerializationHeader(SerializationHeader.make(cfs().metadata(), sources))
                                                  .addDefaultComponents(Collections.emptySet())
                                                  .setSecondaryIndexGroups(Collections.emptySet())
                                                  .build(txn, cfs()))
            {
                PartitionTrieSections sections = trie.partitions();
                DecoratedKey second = cfs().decorateKey(Int32Type.instance.decompose(byToken.get(purged)));
                List<DecoratedKey> shown = new ArrayList<>();
                writer.append(sections, endBefore(second, shown));
                assertEquals(second, sections.nextKey());
                assertEquals(purged, shown.size());
                assertEquals(0, writer.getFilePointer());

                shown.clear();
                writer.append(sections, endBefore(null, shown));
                assertFalse(sections.hasNext());
                assertThat(shown.size()).isLessThan(partitions / 10);
                result = writer.finish(true, null);
            }
            try
            {
                assertEquals(partitions - purged, filterTokens(result).length);
                assertFilterHasPartitions(result);
            }
            finally
            {
                result.selfRef().release();
            }
            txn.abort();
        }
    }

    /// The end of a section before the given partition, or if there is none, after the last one. Lists the partitions that
    /// it is shown.
    private static PartitionTrieSections.SectionEnd endBefore(DecoratedKey next, List<DecoratedKey> shown)
    {
        byte[] nextPath = next == null ? null : ByteSourceInverse.readBytes(next.asComparableBytes(TrieBackedPartition.BYTE_COMPARABLE_VERSION));
        return new PartitionTrieSections.SectionEnd()
        {
            @Override
            public boolean endsBefore(DecoratedKey key)
            {
                shown.add(key);
                return key.equals(next);
            }

            @Override
            public boolean needsPartitionsUnder(byte[] keyPrefix, int length)
            {
                return nextPath != null && length <= nextPath.length && Arrays.equals(keyPrefix, 0, length, nextPath, 0, length);
            }
        };
    }

    private void insertEveryOther(int start, int end) throws Throwable
    {
        for (int pk = start; pk < end; pk += 2)
            execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, ?, ?, ?) USING TIMESTAMP ?", pk, 1, "v" + pk, pk, 10_000L);
        flush();
    }

    private void assertCompactionWalksPartitions(String state, int partitions) throws Throwable
    {
        long[] before = copied();
        CassandraRelevantProperties.TRIE_COMPACTION_COPIES_STORED_BRANCHES.setBoolean(true);
        Result result = compact(true, sstable -> true, true);
        result.assertCompactedByTries(true);
        // nothing with whole partitions in it, and every partition as what it has below its root
        assertEquals(state, before[0], copied()[0]);
        assertThat(copied()[1] - before[1]).isGreaterThanOrEqualTo(partitions);
        assertEquals(1, liveSSTables().size());
        assertEquals(partitions, filterTokens(liveSSTables().get(0)).length);
        assertEquals(partitions, execute("SELECT pk FROM %s").size());
        for (int pk = 0; pk < partitions; pk += 97)
            assertEquals(1, execute("SELECT v FROM %s WHERE pk = ?", pk).size());
    }

    /// Adds an sstable with the given number of partitions to the one with the given number of them, and compacts the two.
    private void assertCompactionTakesPartitions(int partitions, int added) throws Throwable
    {
        for (int pk = partitions; pk < partitions + added; ++pk)
            execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, ?, ?, ?) USING TIMESTAMP ?", pk, 1, "v" + pk, pk, 10_000L);
        flush();
        long[] before = copied();
        Result result = compact(true, sstable -> true, true);
        result.assertCompactedByTries(true);
        assertThat(copied()[0] - before[0]).isGreaterThan(10);
        assertEquals(partitions + added, filterTokens(liveSSTables().get(0)).length);
    }

    private static void damage(File file, long position) throws IOException
    {
        try (FileChannel channel = FileChannel.open(file.toPath(), StandardOpenOption.READ, StandardOpenOption.WRITE))
        {
            ByteBuffer damaged = ByteBuffer.allocate(1);
            assertEquals(1, channel.read(damaged, position));
            damaged.put(0, (byte) (damaged.get(0) ^ 1)).flip();
            assertEquals(1, channel.write(damaged, position));
        }
    }

    /// Two sstables whose partitions alternate in the order of their tokens: no branch of the trie above the
    /// partitions is one sstable's alone, and the partitions are copied as the children of the nodes that the two
    /// share. They are counted, and the times of the result are bounds of what it has.
    @Test
    public void testCopiedPartitionsBelowSharedNodes() throws Throwable
    {
        createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie'");
        disableCompaction();
        ColumnFamilyStore cfs = cfs();
        int partitions = 6000;
        List<Integer> byToken = new ArrayList<>();
        for (int pk = 0; pk < partitions; ++pk)
            byToken.add(pk);
        byToken.sort(Comparator.comparing(pk -> cfs.getPartitioner().decorateKey(Int32Type.instance.decompose(pk))));
        for (int sstable = 0; sstable < 2; ++sstable)
        {
            for (int i = sstable; i < partitions; i += 2)
                execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, ?, ?, ?) USING TIMESTAMP ?", byToken.get(i), 1, "v" + i, i, 10_000L * (sstable + 1) + i % 5);
            flush();
        }
        assertEquals(2, liveSSTables().size());

        Object[] results = compactCopying();
        Result copying = (Result) results[0];
        long[] copied = (long[]) results[1];
        Result fromIterators = (Result) results[2];
        // once for every node that had children taken
        assertThat(copied[0]).isGreaterThan(200);
        assertEquals(1, copying.statistics.size());
        String exact = fromIterators.statistics.get(0);
        String estimated = copying.statistics.get(0);
        assertEquals(exact.substring(exact.indexOf(", partition deletions ")), estimated.substring(estimated.indexOf(", partition deletions ")));
        java.util.regex.Pattern timestamps = java.util.regex.Pattern.compile("timestamps (\\d+) to (\\d+),");
        java.util.regex.Matcher exactTimes = timestamps.matcher(exact);
        java.util.regex.Matcher estimatedTimes = timestamps.matcher(estimated);
        assertTrue(exact, exactTimes.find());
        assertTrue(estimated, estimatedTimes.find());
        assertThat(Long.parseLong(estimatedTimes.group(1))).isLessThanOrEqualTo(Long.parseLong(exactTimes.group(1)));
        assertThat(Long.parseLong(estimatedTimes.group(2))).isGreaterThanOrEqualTo(Long.parseLong(exactTimes.group(2)));
    }

    /// A filter that is loaded some time after its sstable was opened.
    @Test
    public void testFilterLoadedLater() throws Throwable
    {
        createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie'");
        disableCompaction();
        for (int pk = 0; pk < 3000; ++pk)
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, 1, "v" + pk);
        flush();
        assertThat(((SSTableReaderWithFilter) liveSSTables().get(0)).getFilter()).isInstanceOf(QuotientFilter.class);

        CassandraRelevantProperties.BLOOM_FILTER_LAZY_LOADING.setBoolean(true);
        CassandraRelevantProperties.BLOOM_FILTER_LAZY_LOADING_THRESHOLD.setInt(0);
        try
        {
            snapshotInputs();
            restoreInputs();
            SSTableReaderWithFilter sstable = (SSTableReaderWithFilter) liveSSTables().get(0);
            assertSame(FilterFactory.AlwaysPresentForLazyLoading, sstable.getFilter());
            // The first use of the filter has it loaded.
            assertTrue(sstable.mayContainAssumingKeyIsInRange(sstable.getFirst()));
            Awaitility.await("the filter of " + sstable).atMost(30, TimeUnit.SECONDS).until(() -> sstable.getFilter().isInformative());
            assertThat(sstable.getFilter()).isInstanceOf(QuotientFilter.class);
            assertFilterHasPartitions(sstable);
            assertRows(execute("SELECT v FROM %s WHERE pk = 1234"), row("v1234"));
            assertEmpty(execute("SELECT v FROM %s WHERE pk = 123456"));
        }
        finally
        {
            CassandraRelevantProperties.BLOOM_FILTER_LAZY_LOADING.reset();
            CassandraRelevantProperties.BLOOM_FILTER_LAZY_LOADING_THRESHOLD.reset();
        }
    }

    /// A filter that was made for another chance than the table now asks for is made again when the sstable is opened, if the
    /// node is set to do that, and is as good for compactions as before. One that is missing passes everything.
    @Test
    public void testFilterForNewChance() throws Throwable
    {
        createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie'");
        disableCompaction();
        int partitions = 3000;
        for (int pk = 0; pk < partitions; ++pk)
            execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, ?, ?, ?) USING TIMESTAMP ?", pk, 1, "v" + pk, pk, 10_000L);
        flush();
        SSTableReaderWithFilter flushed = (SSTableReaderWithFilter) liveSSTables().get(0);
        long size = flushed.getFilter().offHeapSize();
        alterTable("ALTER TABLE %s WITH bloom_filter_fp_chance = 0.0001");
        for (boolean recreate : new boolean[]{ false, true })
        {
            CassandraRelevantProperties.BF_RECREATE_ON_FP_CHANCE_CHANGE.setBoolean(recreate);
            try
            {
                // the second time with the filter that was made the first time
                for (int i = 0; i < 2; ++i)
                {
                    snapshotInputs();
                    restoreInputs();
                    SSTableReaderWithFilter reopened = (SSTableReaderWithFilter) liveSSTables().get(0);
                    if (recreate)
                        assertThat(reopened.getFilter().offHeapSize()).isGreaterThan(size * 3 / 2);
                    else
                        assertEquals(size, reopened.getFilter().offHeapSize());
                    assertFilterHasPartitions(reopened);
                    assertEquals(partitions, execute("SELECT pk FROM %s").size());
                }
            }
            finally
            {
                CassandraRelevantProperties.BF_RECREATE_ON_FP_CHANCE_CHANGE.reset();
            }
        }

        snapshotInputs();
        for (File file : cfs().getDirectories().sstableLister(Directories.OnTxnErr.IGNORE).snapshots(SNAPSHOT).listFiles())
            if (file.name().endsWith("Filter.db"))
                file.delete();
        restoreInputs();
        SSTableReaderWithFilter withoutFilter = (SSTableReaderWithFilter) liveSSTables().get(0);
        assertSame(FilterFactory.AlwaysPresent, withoutFilter.getFilter());
        assertEmpty(execute("SELECT v FROM %s WHERE pk = 123456"));
        assertFalse(filterFile(withoutFilter).exists());
        assertCompactionWalksPartitions("missing", partitions);
        assertCompactionTakesPartitions(partitions, 100);
    }

    /// The filter that an sstable has is used if there is no memory to make one for the chance that the table now asks for,
    /// and if it does not have what it takes to make another of it. If there is no memory for that one, everything passes.
    @Test
    public void testFilterWithoutMemory() throws Throwable
    {
        createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie'");
        disableCompaction();
        // enough for the filters of system tables that come and go to make no difference
        int partitions = 30000;
        for (int pk = 0; pk < partitions; ++pk)
            execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, ?, ?, ?) USING TIMESTAMP ?", pk, 1, "v" + pk, pk, 10_000L);
        flush();
        SSTableReader sstable = liveSSTables().get(0);
        long size = ((SSTableReaderWithFilter) sstable).getFilter().offHeapSize();
        long length = filterFile(sstable).length();
        alterTable("ALTER TABLE %s WITH bloom_filter_fp_chance = 0.0001");
        CassandraRelevantProperties.BF_RECREATE_ON_FP_CHANCE_CHANGE.setBoolean(true);
        try
        {
            // The new filter has no extension with the first of these limits, and does not fit in the second one. Neither
            // filter fits in the last one.
            long[] limits = { 7 * size / 3, 4 * size / 3, size / 2 };
            for (int i = 0; i < limits.length; ++i)
            {
                // for the memory of other tests and of the previous reader
                LifecycleTransaction.waitForDeletions();
                long errors = FilterFactory.metrics.oomErrors();
                long taken = BloomFilter.memoryLimiter.maxMemory - BloomFilter.memoryLimiter.memoryAllocated() - limits[i];
                BloomFilter.memoryLimiter.increment(taken, false);
                SSTableReaderWithFilter reopened;
                try
                {
                    reopened = (SSTableReaderWithFilter) SSTableReader.open(cfs(), sstable.descriptor);
                }
                finally
                {
                    BloomFilter.memoryLimiter.decrement(taken);
                }

                try
                {
                    assertEquals(i, FilterFactory.metrics.oomErrors() - errors);
                    assertEquals(i < 2 ? size : 0, reopened.getFilter().offHeapSize());
                    assertEquals(length, filterFile(reopened).length());
                    assertFilterHasPartitions(reopened);
                }
                finally
                {
                    reopened.selfRef().close();
                }
            }
            assertCompactionTakesPartitions(partitions, 100);
            partitions += 100;

            // without the extension
            sstable = liveSSTables().get(0);
            try (IFilter filter = FilterComponent.load(sstable.descriptor))
            {
                FilterComponent.save(filter, sstable.descriptor, false);
                size = filter.offHeapSize();
            }
            alterTable("ALTER TABLE %s WITH bloom_filter_fp_chance = 0.01");
            snapshotInputs();
            restoreInputs();
            SSTableReaderWithFilter reopened = (SSTableReaderWithFilter) liveSSTables().get(0);
            assertEquals(size, reopened.getFilter().offHeapSize());
            assertCompactionWalksPartitions("without extension", partitions);
        }
        finally
        {
            CassandraRelevantProperties.BF_RECREATE_ON_FP_CHANCE_CHANGE.reset();
        }
    }

    /// Nothing is copied from sstables that have deletions or data that expires.
    @Test
    public void testNothingCopiedFromSSTablesWithDeletions() throws Throwable
    {
        createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie' AND bloom_filter_fp_chance = 1");
        disableCompaction();
        populate();
        for (SSTableReader sstable : liveSSTables())
            assertTrue(sstable.mayHaveTombstones());
        long[] before = copied();
        compactBothWays(sstable -> true, true);
        assertArrayEquals(before, copied());
    }

    private static Collection<File> dataFiles(ColumnFamilyStore cfs)
    {
        List<File> files = new ArrayList<>();
        for (File directory : cfs.getDirectories().getCFDirectories())
            for (File file : directory.tryList())
                if (!file.isDirectory())
                    files.add(file);
        files.sort(Comparator.naturalOrder());
        return files;
    }
}
