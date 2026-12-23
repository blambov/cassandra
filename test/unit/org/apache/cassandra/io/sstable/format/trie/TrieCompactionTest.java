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

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.compaction.AbstractCompactionTask;
import org.apache.cassandra.db.compaction.CompactionInterruptedException;
import org.apache.cassandra.db.compaction.CompactionTasks;
import org.apache.cassandra.db.compaction.TableOperation;
import org.apache.cassandra.db.compaction.TableOperationObserver;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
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
        return getRows(execute(ALL_ROWS));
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
                    content.append("pk=").append(Int32Type.instance.compose(partition.partitionKey().getKey()))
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

    /// What a compaction made of the sstables of the table.
    private static class Result
    {
        final List<String> contents = new ArrayList<>();
        final List<String> statistics = new ArrayList<>();
        /// The classes of the operations of the compaction's tasks.
        final List<String> operations;
        final Object[][] rows;
        final Map<Integer, Long> partitionsMerged;

        Result(List<SSTableReader> sstables, List<String> operations, Object[][] rows, Map<Integer, Long> partitionsMerged)
        {
            for (SSTableReader sstable : sstables)
            {
                assertTrue(sstable instanceof TrieTableReader);
                contents.add(content(sstable));
                statistics.add(TrieCompactionTest.statistics(sstable));
                // A trie that is written as it is does not show its clusterings
                if (operations.contains("CompactionOperationTrie"))
                    assertEquals(Slice.ALL, sstable.getSSTableMetadata().coveredClustering);
            }
            this.operations = operations;
            this.rows = rows;
            this.partitionsMerged = partitionsMerged;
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
        long gcBefore = cfs.gcBefore(FBUtilities.nowInSeconds());
        try (CompactionTasks tasks = major ? cfs.getCompactionStrategy().getMaximalTasks(gcBefore, false, Integer.MAX_VALUE)
                                           : cfs.getCompactionStrategy().getUserDefinedTasks(inputs, gcBefore))
        {
            assertFalse(tasks.isEmpty());
            // the tasks that are parts of one compaction must have the same observer
            TableOperationObserver observer = operation -> {
                operations.add(operation.getProgress().getClass().getSimpleName());
                return () -> {};
            };
            for (AbstractCompactionTask task : tasks)
            {
                task.setOpObserver(observer);
                task.execute();
            }
        }

        List<SSTableReader> results = liveSSTables();
        results.removeAll(before);
        for (SSTableReader input : inputs)
            assertFalse(cfs.getLiveSSTables().contains(input));
        return new Result(results, operations, allRows(), lastPartitionsMerged());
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
        assertThat(result.contents.get(0)).contains("pk=7 deletedAt=2700").contains("pk=23 deletedAt=3200")
                                          .doesNotContain("pk=1000 ").doesNotContain("pk=1001 ").doesNotContain("pk=1002 ");
        assertEquals(2, liveSSTables().size());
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
