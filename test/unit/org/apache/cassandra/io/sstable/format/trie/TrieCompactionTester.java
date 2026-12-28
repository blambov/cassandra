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
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.compaction.AbstractCompactionTask;
import org.apache.cassandra.db.compaction.CompactionProgress;
import org.apache.cassandra.db.compaction.CompactionTask;
import org.apache.cassandra.db.compaction.CompactionTasks;
import org.apache.cassandra.db.compaction.CompactionTrie;
import org.apache.cassandra.db.compaction.TableOperationObserver;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableReaderWithFilter;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.IFilter;
import org.apache.cassandra.utils.QuotientFilter;
import org.apache.cassandra.utils.QuotientFilterTest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/// What the tests of the compaction that is done with tries ([org.apache.cassandra.db.compaction.CompactionTrie]) have in
/// common: they put the same sstables back and compact them again in another way, and compare the results.
public abstract class TrieCompactionTester extends CQLTester
{
    static final String SNAPSHOT = "inputs";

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

    static final String COLUMNS = "(pk int, ck int, s int static, v text, w int, m map<int, text>, PRIMARY KEY (pk, ck))";
    static final String ALL_ROWS = "SELECT pk, ck, s, v, w, m, writetime(v), writetime(w) FROM %s";

    ColumnFamilyStore cfs()
    {
        return getCurrentColumnFamilyStore();
    }

    Object[][] allRows() throws Throwable
    {
        return getRows(execute(cfs().metadata().isCounter() ? "SELECT * FROM %s" : ALL_ROWS));
    }

    List<SSTableReader> liveSSTables()
    {
        List<SSTableReader> sstables = new ArrayList<>(cfs().getLiveSSTables());
        sstables.sort(Comparator.comparing(SSTableReader::getFirst).thenComparing(sstable -> sstable.descriptor.id.toString()));
        return sstables;
    }

    /// Everything that an sstable has, with all the details of it.
    static String content(SSTableReader sstable)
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

    static List<Integer> keys(SSTableReader sstable)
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
    static String statistics(SSTableReader sstable)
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
    static void assertFilterHasPartitions(SSTableReader sstable)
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
    static long[] filterTokens(SSTableReader sstable)
    {
        return QuotientFilterTest.tokens(filterFile(sstable));
    }

    static File filterFile(SSTableReader sstable)
    {
        return sstable.descriptor.fileFor(SSTableFormat.Components.FILTER);
    }

    /// A writer for what a compaction of the given sstables gives.
    SSTableWriter newWriter(LifecycleTransaction txn, Set<SSTableReader> sources) throws IOException
    {
        Descriptor descriptor = cfs().newSSTableDescriptor(cfs().getDirectories().getDirectoryForNewSSTables());
        return descriptor.getFormat().getWriterFactory().builder(descriptor)
                         .setKeyCount(SSTableReader.getApproximateKeyCount(sources))
                         .setTableMetadataRef(cfs().metadata)
                         .setMetadataCollector(new MetadataCollector(sources, cfs().metadata().comparator))
                         .setSerializationHeader(SerializationHeader.make(cfs().metadata(), sources))
                         .addDefaultComponents(Collections.emptySet())
                         .setSecondaryIndexGroups(Collections.emptySet())
                         .build(txn, cfs());
    }

    /// What a compaction made of the sstables of the table.
    static class Result
    {
        final List<String> contents = new ArrayList<>();
        final List<String> statistics = new ArrayList<>();
        final List<StatsMetadata> metadata = new ArrayList<>();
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
                statistics.add(TrieCompactionTester.statistics(sstable));
                metadata.add(sstable.getSSTableMetadata());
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

        /// The number of partitions that were counted as merged and left out of the result.
        long partitionsDropped()
        {
            return partitionsMerged.values().stream().mapToLong(Long::longValue).sum() - partitionsWritten;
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

    void snapshotInputs()
    {
        // without what an earlier snapshot of the test has left
        cfs().clearSnapshot(SNAPSHOT);
        cfs().snapshot(SNAPSHOT);
    }

    /// Puts the sstables that [#snapshotInputs] saw in the place of the ones that the table has now.
    void restoreInputs()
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

    Map<Integer, Long> lastPartitionsMerged() throws Throwable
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
    Result compact(boolean byTries, Predicate<SSTableReader> which, boolean major) throws Throwable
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

    /// Compacts the sstables that the given predicate accepts with tries, and the same sstables with iterators. Checks that
    /// the two produce the same, and returns what the tries make of them when they are walked.
    Result compactBothWays(Predicate<SSTableReader> which, boolean major) throws Throwable
    {
        return (Result) compactCopying(which, major)[3];
    }

    static void assertRowsEqual(Object[][] expected, Object[][] actual)
    {
        assertEquals(expected.length, actual.length);
        for (int i = 0; i < expected.length; ++i)
            assertThat(actual[i]).as("row %d", i).isEqualTo(expected[i]);
    }

    /// The bounds that an sstable with copied content has are the ones of its sources, and thus include the exact ones.
    private static void assertBoundsInclude(StatsMetadata bounds, StatsMetadata exact)
    {
        assertThat(bounds.minTimestamp).isLessThanOrEqualTo(exact.minTimestamp);
        assertThat(bounds.maxTimestamp).isGreaterThanOrEqualTo(exact.maxTimestamp);
        assertThat(bounds.minLocalDeletionTime).isLessThanOrEqualTo(exact.minLocalDeletionTime);
        assertThat(bounds.maxLocalDeletionTime).isGreaterThanOrEqualTo(exact.maxLocalDeletionTime);
        assertThat(bounds.minTTL).isLessThanOrEqualTo(exact.minTTL);
        assertThat(bounds.maxTTL).isGreaterThanOrEqualTo(exact.maxTTL);
        assertTrue(bounds.hasPartitionLevelDeletions || !exact.hasPartitionLevelDeletions);
    }

    /// The number of times that the compactions so far have copied something as it is stored: with whole
    /// partitions in it, and as a part of a partition; and the number of rows that they have merged as they are stored.
    static long[] copied()
    {
        return new long[]{ CompactionTrie.STORED_TAKEN_WITH_PARTITIONS.get(),
                           CompactionTrie.STORED_TAKEN_IN_PARTITIONS.get(),
                           CompactionTrie.STORED_ROWS_MERGED.get() };
    }

    /// See below, for all sstables of the table.
    Object[] compactCopying() throws Throwable
    {
        return compactCopying(sstable -> true, true);
    }

    /// Compacts the sstables that the given predicate accepts three times from the same state: with tries that copy what
    /// they can in the form that it is stored in, with tries that walk everything, and with iterators. The three must make
    /// the same of them. Returns the result of the first, the number of times that it copied whole partitions and parts
    /// of partitions with the number of rows that it merged as they are stored, the result of the iterators, and the one
    /// of the walk.
    Object[] compactCopying(Predicate<SSTableReader> which, boolean major) throws Throwable
    {
        snapshotInputs();
        Object[][] rowsBefore = allRows();

        long[] before = copied();
        CassandraRelevantProperties.TRIE_COMPACTION_COPIES_STORED_BRANCHES.setBoolean(true);
        Result copying = compact(true, which, major);
        long[] after = copied();
        copying.assertCompactedByTries(true);
        assertRowsEqual(rowsBefore, copying.rows);
        // what is copied can be copied again
        List<SSTableReader> results = liveSSTables();
        if (major && results.size() == 1)
        {
            Result again = compact(true, sstable -> true, true);
            assertEquals(copying.contents, again.contents);
            assertRowsEqual(rowsBefore, again.rows);
        }

        restoreInputs();
        boolean haveDeletions = false;
        for (SSTableReader sstable : liveSSTables())
            haveDeletions |= sstable instanceof TrieTableReader && ((TrieTableReader) sstable).trie().deletionOnlyTrie().entryIterator().hasNext();
        long[] beforeWalking = copied();
        CassandraRelevantProperties.TRIE_COMPACTION_COPIES_STORED_BRANCHES.setBoolean(false);
        Result walking = compact(true, which, major);
        walking.assertCompactedByTries(true);
        assertArrayEquals(beforeWalking, copied());

        restoreInputs();
        Result fromIterators = compact(false, which, major);
        fromIterators.assertCompactedByTries(false);

        assertEquals(fromIterators.contents, walking.contents);
        assertEquals(fromIterators.statistics, walking.statistics);
        assertEquals(fromIterators.contents, copying.contents);
        assertEquals(fromIterators.partitionsMerged, walking.partitionsMerged);
        // The same is reported of what several sstables have, except that the versions of a row which a deletion leaves
        // nothing of need not be counted. What is copied is not counted.
        long rowsWalked = 0;
        long rowsCopying = 0;
        for (int versions = walking.rowsMerged.length; versions > 1; --versions)
        {
            assertEquals(walking.partitionsMerged.get(versions), copying.partitionsMerged.get(versions));
            rowsWalked += walking.rowsMerged[versions - 1];
            rowsCopying += copying.rowsMerged[versions - 1];
            if (haveDeletions)
                assertThat(rowsCopying).isLessThanOrEqualTo(rowsWalked);
            else
                assertEquals(rowsWalked, rowsCopying);
        }
        assertThat(copying.partitionsMerged.getOrDefault(1, 0L)).isLessThanOrEqualTo(walking.partitionsMerged.getOrDefault(1, 0L));
        assertThat(copying.rowsMerged[0]).isLessThanOrEqualTo(walking.rowsMerged[0]);
        assertEquals(walking.partitionsDropped(), copying.partitionsDropped());
        for (int i = 0; i < copying.metadata.size(); ++i)
            assertBoundsInclude(copying.metadata.get(i), fromIterators.metadata.get(i));
        assertRowsEqual(rowsBefore, walking.rows);
        assertRowsEqual(rowsBefore, fromIterators.rows);
        return new Object[]{ copying, new long[]{ after[0] - before[0], after[1] - before[1], after[2] - before[2] }, fromIterators, walking };
    }
}
