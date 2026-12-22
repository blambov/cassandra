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
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.batchlog.Batch;
import org.apache.cassandra.batchlog.BatchlogManager;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.Partition;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.SSTableMultiWriter;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.TimeUUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

/// Tests of how a memtable is flushed into sstables of the trie format: as its own trie if it gives one
/// ([Memtable.TrieFlushablePartitionSet]), which the trie memtable does, and through a view of its partitions as a
/// trie otherwise. In both cases the thread that flushes writes the trie, and nothing can be appended after it.
public class TrieFlushTest extends CQLTester
{
    private SSTableFormat<?, ?> selectedBefore;

    @BeforeClass
    public static void registerTrieFormat()
    {
        // for the flushes that are split by shards, as in ShardedMultiWriterTest
        CassandraRelevantProperties.UCS_L0_SHARDS_ENABLED.setBoolean(true);
        CQLTester.setUpClass();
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
    public void restoreSelectedFormat()
    {
        DatabaseDescriptor.setSelectedSSTableFormat(selectedBefore);
    }

    private static final String COLUMNS = "(pk int, ck int, s int static, unused int, v text, m map<int, text>, PRIMARY KEY (pk, ck))";

    private void populate() throws Throwable
    {
        for (int pk = 0; pk < 20; ++pk)
            for (int ck = 0; ck < 5; ++ck)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?) USING TIMESTAMP ?", pk, ck, "v" + pk + '.' + ck, 1000L + pk);
        execute("INSERT INTO %s (pk, s) VALUES (3, 33) USING TIMESTAMP 5000");
        execute("DELETE FROM %s USING TIMESTAMP 6000 WHERE pk = 7");
        execute("DELETE FROM %s USING TIMESTAMP 6100 WHERE pk = 8 AND ck = 2");
        execute("DELETE FROM %s USING TIMESTAMP 6200 WHERE pk = 9 AND ck > 1 AND ck < 4");
        execute("INSERT INTO %s (pk, ck, v) VALUES (10, 9, 'expiring') USING TIMESTAMP 7000 AND TTL 100000");
        execute("UPDATE %s USING TIMESTAMP 7100 SET m = m + {1: 'one', 2: 'two'} WHERE pk = 11 AND ck = 0");
        execute("DELETE v FROM %s USING TIMESTAMP 7200 WHERE pk = 12 AND ck = 1");
    }

    private static final String ALL_ROWS = "SELECT pk, ck, s, unused, v, m, writetime(v) FROM %s";

    private Object[][] allRows() throws Throwable
    {
        return getRows(execute(ALL_ROWS));
    }

    private Set<SSTableReader> liveSSTables()
    {
        return getCurrentColumnFamilyStore().getLiveSSTables();
    }

    /// Flushes the current table, and returns the sstables this made in the order of their keys.
    private List<SSTableReader> flushed() throws Throwable
    {
        Set<SSTableReader> before = liveSSTables();
        flush();
        List<SSTableReader> flushed = new ArrayList<>(liveSSTables());
        flushed.removeAll(before);
        flushed.sort(Comparator.comparing(SSTableReader::getFirst));
        return flushed;
    }

    private static List<DecoratedKey> keys(SSTableReader sstable)
    {
        List<DecoratedKey> keys = new ArrayList<>();
        try (ISSTableScanner scanner = sstable.getScanner())
        {
            while (scanner.hasNext())
            {
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    assertFalse(partition.isEmpty());
                    keys.add(partition.partitionKey());
                }
            }
        }
        return keys;
    }

    private static Set<Thread> writerThreads()
    {
        return Thread.getAllStackTraces().keySet().stream()
                     .filter(thread -> thread.isAlive() && thread.getName().startsWith("TrieTableWriter:"))
                     .collect(Collectors.toSet());
    }

    /// What a flush records of the content that does not depend on how it was collected.
    private static String statistics(SSTableReader sstable)
    {
        StatsMetadata stats = sstable.getSSTableMetadata();
        return String.format("timestamps %d to %d, TTLs %d to %d, deletion times%s, partition deletions %s, %d partitions from %s to %s",
                             stats.minTimestamp, stats.maxTimestamp,
                             stats.minTTL, stats.maxTTL,
                             stats.minLocalDeletionTime == Long.MAX_VALUE ? " none" : " some",
                             stats.hasPartitionLevelDeletions,
                             stats.estimatedPartitionSize.count(),
                             sstable.getFirst(), sstable.getLast());
    }

    /// The trie memtable is flushed as its trie, which numbers the columns by all the columns of the table: they are
    /// the ones of the sstable's header, where a memtable without a trie has the ones that were written. The sstable
    /// reads like the memtable did, and has the statistics that the other ways of flushing collect.
    @Test
    public void testTrieMemtableIsFlushedAsItsTrie() throws Throwable
    {
        createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie'");
        disableCompaction();
        populate();
        Object[][] expected = allRows();
        assertEquals(100 - 5 - 1 - 2 + 1, expected.length);

        List<SSTableReader> flushed = flushed();
        assertEquals(1, flushed.size());
        SSTableReader fromTrie = flushed.get(0);
        assertTrue(fromTrie instanceof TrieTableReader);
        assertEquals("[unused v m]", fromTrie.header.columns().regulars.toString());
        assertEquals("[s]", fromTrie.header.columns().statics.toString());
        // the clusterings are not seen when a trie is written as it is
        assertEquals(Slice.ALL, fromTrie.getSSTableMetadata().coveredClustering);
        assertRows(execute(ALL_ROWS), expected);
        assertEquals(20, keys(fromTrie).size());
        for (int pk = 0; pk < 20; ++pk)
            assertEquals(pk == 7 ? 0 : pk == 9 ? 3 : pk == 8 ? 4 : pk == 10 ? 6 : 5, execute("SELECT * FROM %s WHERE pk = ?", pk).size());
        assertEquals(0, execute("SELECT * FROM %s WHERE pk = 100").size());

        // the same from a memtable that has no trie, which is flushed through a view of its partitions
        createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'skiplist'");
        disableCompaction();
        populate();
        flushed = flushed();
        assertEquals(1, flushed.size());
        SSTableReader fromPartitions = flushed.get(0);
        assertTrue(fromPartitions instanceof TrieTableReader);
        assertEquals("[v m]", fromPartitions.header.columns().regulars.toString());
        assertEquals("[s]", fromPartitions.header.columns().statics.toString());
        assertNotEquals(Slice.ALL, fromPartitions.getSSTableMetadata().coveredClustering);
        assertRows(execute(ALL_ROWS), expected);
        assertEquals(keys(fromTrie), keys(fromPartitions));

        // and what the row formats collect
        DatabaseDescriptor.setSelectedSSTableFormat(BtiFormat.getInstance());
        createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie'");
        disableCompaction();
        populate();
        flushed = flushed();
        assertEquals(1, flushed.size());
        SSTableReader rows = flushed.get(0);
        assertEquals(BtiFormat.getInstance(), rows.descriptor.getFormat());

        assertEquals(statistics(rows), statistics(fromPartitions));
        assertEquals(statistics(rows), statistics(fromTrie));
        for (SSTableReader sstable : List.of(fromPartitions, fromTrie))
        {
            StatsMetadata stats = sstable.getSSTableMetadata();
            StatsMetadata reference = rows.getSSTableMetadata();
            // the deletions and the expiring row were written at other times
            assertThat(Math.abs(stats.minLocalDeletionTime - reference.minLocalDeletionTime)).isLessThan(60);
            assertThat(Math.abs(stats.maxLocalDeletionTime - reference.maxLocalDeletionTime)).isLessThan(60);
            assertEquals(reference.estimatedCellPerPartitionCount.count(), stats.estimatedCellPerPartitionCount.count());
            assertTrue(stats.totalRows > 0);
        }
    }

    /// With a compaction strategy that splits what is flushed by shards, each sstable gets the part of the flush set
    /// that is in its shard, as a trie of its own.
    @Test
    public void testFlushSplitByShards() throws Throwable
    {
        for (String memtable : new String[]{ "trie", "skiplist" })
        {
            createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = '" + memtable + "' AND compaction = " +
                        "{'class': 'UnifiedCompactionStrategy', 'base_shard_count': '4', 'min_sstable_size': '0B'}");
            disableCompaction();
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            for (int pk = 0; pk < 400; ++pk)
                for (int ck = 0; ck < 3; ++ck)
                    execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, ck, pk * 10 + ck);
            Object[][] expected = getRows(execute("SELECT * FROM %s"));
            assertEquals(1200, expected.length);
            // the size of a flush is only known when it is done; the number of shards is taken from the last one
            cfs.metric.flushSizeOnDisk().update(100L << 20);

            List<SSTableReader> flushed = flushed();
            assertEquals(memtable, 4, flushed.size());
            Set<DecoratedKey> keys = new HashSet<>();
            SSTableReader previous = null;
            for (SSTableReader sstable : flushed)
            {
                assertTrue(sstable instanceof TrieTableReader);
                assertEquals(memtable, memtable.equals("trie"), Slice.ALL.equals(sstable.getSSTableMetadata().coveredClustering));
                if (previous != null)
                    assertTrue(previous.getLast().getToken().compareTo(sstable.getFirst().getToken()) < 0);
                List<DecoratedKey> inSSTable = keys(sstable);
                assertEquals(sstable.getFirst(), inSSTable.get(0));
                assertEquals(sstable.getLast(), inSSTable.get(inSSTable.size() - 1));
                assertThat(inSSTable.size()).isBetween(50, 150);
                assertEquals(inSSTable.size(), sstable.getSSTableMetadata().estimatedPartitionSize.count());
                keys.addAll(inSSTable);
                previous = sstable;
            }
            assertEquals(400, keys.size());
            assertRows(execute("SELECT * FROM %s"), expected);
        }
    }

    /// A flush leaves out the entries of the batchlog that it finds both written and deleted in the memtable (which a
    /// memtable that applies deletions as they come does not show). The flush set of the batchlog table is therefore
    /// one that is flushed through its partitions, and what is written of it is what the other formats write.
    @Test
    public void testBatchlogEntriesThatAreDone() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        ColumnFamilyStore batches = Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(SystemKeyspace.BATCHES);
        batches.disableAutoCompaction();

        List<List<DecoratedKey>> written = new ArrayList<>();
        for (SSTableFormat<?, ?> format : List.of(BtiFormat.getInstance(), TrieFormat.getInstance()))
        {
            DatabaseDescriptor.setSelectedSSTableFormat(format);
            batches.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            Set<SSTableReader> before = batches.getLiveSSTables();

            List<TimeUUID> ids = new ArrayList<>();
            for (int i = 0; i < 10; ++i)
            {
                TimeUUID id = TimeUUID.minAtUnixMillis(1000 + i);
                Mutation mutation = new Mutation(PartitionUpdate.emptyUpdate(currentTableMetadata(), key(i)));
                BatchlogManager.store(Batch.createLocal(id, System.currentTimeMillis() * 1000, Collections.singleton(mutation)));
                ids.add(id);
            }
            for (int i = 0; i < 10; i += 3)
                BatchlogManager.remove(ids.get(i));

            batches.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            Set<SSTableReader> flushed = new HashSet<>(batches.getLiveSSTables());
            flushed.removeAll(before);
            assertEquals(1, flushed.size());
            SSTableReader sstable = flushed.iterator().next();
            assertEquals(format, sstable.descriptor.getFormat());
            // a partition of every entry that is not done at least
            assertThat(keys(sstable).size()).isBetween(6, 10);
            written.add(keys(sstable));
        }
        assertEquals(written.get(0), written.get(1));
    }

    private DecoratedKey key(int pk)
    {
        return getCurrentColumnFamilyStore().decorateKey(Int32Type.instance.decompose(pk));
    }

    /// A writer as a flush makes it for the given set of a memtable, which is still the current one here and has
    /// no upper bound in the commit log to record.
    private static SSTableMultiWriter flushWriter(ColumnFamilyStore cfs, Memtable.FlushablePartitionSet<?> flushSet, LifecycleTransaction txn)
    {
        Descriptor descriptor = cfs.newSSTableDescriptor(cfs.getDirectories().getDirectoryForNewSSTables(), TrieFormat.getInstance());
        RegularAndStaticColumns columns = flushSet instanceof Memtable.TrieFlushablePartitionSet ? flushSet.metadata().regularAndStaticColumns()
                                                                                              : flushSet.columns();
        return cfs.createSSTableMultiWriter(descriptor,
                                            flushSet.partitionCount(),
                                            ActiveRepairService.UNREPAIRED_SSTABLE,
                                            ActiveRepairService.NO_PENDING_REPAIR,
                                            false,
                                            new SerializationHeader(true, flushSet.metadata(), columns, flushSet.encodingStats()),
                                            txn);
    }

    /// The flush set is written by the thread that appends it, with no thread for the writer, and completes the trie:
    /// nothing can be appended after it, and a set that is appended after something else goes partition by partition.
    @Test
    public void testFlushSetsAndPartitions() throws Throwable
    {
        for (String memtable : new String[]{ "trie", "skiplist" })
        {
            createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = '" + memtable + '\'');
            disableCompaction();
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            for (int pk = 0; pk < 50; ++pk)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, 1, ?)", pk, pk);
            Memtable.FlushablePartitionSet<?> flushSet = cfs.getTracker().getView().getCurrentMemtable().getFlushSet(null, null);
            assertEquals(memtable, memtable.equals("trie"), flushSet instanceof Memtable.TrieFlushablePartitionSet);
            List<Partition> partitions = new ArrayList<>();
            flushSet.forEach(partitions::add);
            assertEquals(50, partitions.size());

            // the set, and then a partition
            try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.FLUSH, cfs.metadata))
            {
                SSTableMultiWriter writer = flushWriter(cfs, flushSet, txn);
                assertEquals(0, writer.getBytesWritten());
                writer.append(flushSet, () -> false);
                assertThat(writerThreads()).isEmpty();
                assertThat(writer.getBytesWritten()).isGreaterThan(50 * 20);
                try (UnfilteredRowIterator partition = partitions.get(49).unfilteredIterator())
                {
                    assertThatThrownBy(() -> writer.append(partition)).isInstanceOf(IllegalStateException.class)
                                                                      .hasMessageContaining("written whole");
                }
                Collection<SSTableReader> sstables = writer.finish(true, null);
                try
                {
                    assertEquals(1, sstables.size());
                    assertEquals(50, keys(sstables.iterator().next()).size());
                }
                finally
                {
                    sstables.forEach(sstable -> sstable.selfRef().release());
                }
            }

            // a partition, and then the set: the partitions of the set must follow it
            try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.FLUSH, cfs.metadata))
            {
                SSTableMultiWriter writer = flushWriter(cfs, flushSet, txn);
                try (UnfilteredRowIterator partition = partitions.get(0).unfilteredIterator())
                {
                    writer.append(partition);
                }
                assertThat(writerThreads()).hasSize(1);
                Memtable.FlushablePartitionSet<?> rest = flushSet.subset(partitions.get(0).partitionKey().getToken().maxKeyBound(), null);
                assertEquals(49, rest.partitionCount());
                writer.append(rest, () -> false);
                Collection<SSTableReader> sstables = writer.finish(true, null);
                assertThat(writerThreads()).isEmpty();
                try
                {
                    assertEquals(1, sstables.size());
                    assertEquals(50, keys(sstables.iterator().next()).size());
                }
                finally
                {
                    sstables.forEach(sstable -> sstable.selfRef().release());
                }
            }
        }
    }

    /// A flush that is asked to stop while it writes leaves a writer that can only be aborted, which leaves nothing.
    @Test
    public void testStoppedFlush() throws Throwable
    {
        for (String memtable : new String[]{ "trie", "skiplist" })
        {
            createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = '" + memtable + '\'');
            disableCompaction();
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            for (int pk = 0; pk < 500; ++pk)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, 1, ?)", pk, pk);
            Memtable.FlushablePartitionSet<?> flushSet = cfs.getTracker().getView().getCurrentMemtable().getFlushSet(null, null);

            // The partitions of the set are asked about one by one, which for a set that is written as its trie is
            // once as the keys are collected and once more as each is written.
            int[] stopAts = memtable.equals("trie") ? new int[]{ 0, 100, 700 } : new int[]{ 0, 100, 499 };
            for (int stopAt : stopAts)
            {
                try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.FLUSH, cfs.metadata))
                {
                    SSTableMultiWriter writer = flushWriter(cfs, flushSet, txn);
                    AtomicInteger asked = new AtomicInteger();
                    BooleanSupplier stop = () -> asked.incrementAndGet() > stopAt;
                    writer.append(flushSet, stop);
                    assertEquals(stopAt + 1, asked.get());
                    assertThat(writerThreads()).isEmpty();
                    // a flush that is stopped before it has given anything to an sstable writer leaves it as it was
                    if (stopAt == 0)
                        assertEquals(0, writer.getBytesWritten());
                    else
                        assertThatThrownBy(writer::prepareToCommit).isInstanceOf(IllegalStateException.class)
                                                                   .hasStackTraceContaining("was stopped");
                    assertEquals(null, writer.abort(null));
                }
            }
            assertEquals(0, liveSSTables().size());
            assertThat(cfs.getDirectories().getDirectoryForNewSSTables().tryList(file -> file.name().endsWith(".db"))).isEmpty();

            assertEquals(1, flushed().size());
            assertEquals(500, execute("SELECT * FROM %s").size());
        }
    }

    /// A memtable can hold data of a column that was dropped after the memtable was made, which the partitions of its
    /// flush set leave out and its trie has. The sstable lists the column, and its readers leave the data out.
    @Test
    public void testColumnDroppedBeforeFlush() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, a int, b int, c int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        execute("INSERT INTO %s (pk, ck, a, b, c) VALUES (1, 1, 11, 12, 13) USING TIMESTAMP 1000");
        execute("INSERT INTO %s (pk, ck, b) VALUES (1, 2, 22) USING TIMESTAMP 1000");
        Memtable memtable = cfs.getTracker().getView().getCurrentMemtable();

        // the change of schema flushes the memtable, whose columns are no longer the table's
        Set<SSTableReader> before = liveSSTables();
        execute("ALTER TABLE %s DROP b USING TIMESTAMP 2000");
        assertNotEquals(memtable, cfs.getTracker().getView().getCurrentMemtable());
        // flushes complete in the order they are made
        flush();
        Set<SSTableReader> flushed = new HashSet<>(liveSSTables());
        flushed.removeAll(before);
        assertEquals(1, flushed.size());
        SSTableReader sstable = flushed.iterator().next();
        assertTrue(sstable instanceof TrieTableReader);
        assertEquals("[a b c]", sstable.header.columns().regulars.toString());
        assertEquals(Slice.ALL, sstable.getSSTableMetadata().coveredClustering);

        assertRows(execute("SELECT * FROM %s"), row(1, 1, 11, 13), row(1, 2, null, null));
        execute("ALTER TABLE %s ADD b int");
        assertRows(execute("SELECT pk, ck, a, b, c FROM %s"), row(1, 1, 11, null, 13), row(1, 2, null, null, null));
        execute("INSERT INTO %s (pk, ck, b) VALUES (1, 1, 99) USING TIMESTAMP 3000");
        flush();
        assertRows(execute("SELECT pk, ck, a, b, c FROM %s"), row(1, 1, 11, 99, 13), row(1, 2, null, null, null));
        compact();
        assertEquals(1, liveSSTables().size());
        assertRows(execute("SELECT pk, ck, a, b, c FROM %s"), row(1, 1, 11, 99, 13), row(1, 2, null, null, null));
    }
}
