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

package org.apache.cassandra.db.partitions;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import com.google.common.base.Predicates;
import com.google.common.collect.Iterables;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.tries.BasicCursorWalks;
import org.apache.cassandra.db.tries.BasicCursorWalks.Step;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.InMemoryDeletionAwareTrie;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.index.transactions.UpdateTransaction;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/// Tests that trie memtables can take updates whose deleted cells are stored as deletions (see
/// [TrieTombstoneMarker#cellDeletion]), and give the same content as when they are given the same cells as tombstones
/// in the live branch.
public class TrieMemtableDeletedCellsTest extends CQLTester
{
    /// A trie update with the content of the given update, in which the cells that are deleted at the given time are
    /// stored as deletions.
    static TriePartitionUpdate withDeletedCellsAsDeletions(PartitionUpdate update, long nowInSeconds)
    {
        InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> trie = TrieBackedRow.newTrie();
        try
        {
            trie.mutator(TrieBackedPartition.noConflictInData(),
                         TrieBackedPartition.mergeTombstoneRanges(),
                         TrieBackedPartition.noIncomingSelfDeletion(),
                         TrieBackedPartition.noExistingSelfDeletion(),
                         true,
                         Predicates.alwaysFalse())
                .apply(PartitionUpdateTrieView.of(update, nowInSeconds));
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new AssertionError(e);
        }
        // The counts are as for the update in its usual trie form.
        TriePartitionUpdate counts = TriePartitionUpdate.asTrieUpdate(update);
        return new TriePartitionUpdate(update.metadata(),
                                       update.partitionKey(),
                                       update.columns(),
                                       update.stats(),
                                       counts.rowCountIncludingStatic,
                                       counts.tombstoneCount,
                                       counts.dataSize(),
                                       trie.tailTrie(update.partitionKey()));
    }

    private static int deletedCellsStoredAsDeletions(DeletionAwareTrie<Object, TrieTombstoneMarker> trie)
    {
        int count = 0;
        for (Iterator<TrieTombstoneMarker> it = trie.deletionBranchAtRoot().valueIterator(); it.hasNext();)
            if (it.next().cellDeletion() != null)
                ++count;
        return count;
    }

    private static List<DecoratedKey> keys(TableMetadata metadata, Memtable memtable)
    {
        List<DecoratedKey> keys = new ArrayList<>();
        try (UnfilteredPartitionIterator iterator = memtable.partitionIterator(ColumnFilter.all(metadata),
                                                                               DataRange.allData(metadata.partitioner),
                                                                               SSTableReadsListener.NOOP_LISTENER))
        {
            while (iterator.hasNext())
            {
                try (UnfilteredRowIterator partition = iterator.next())
                {
                    keys.add(partition.partitionKey());
                }
            }
        }
        return keys;
    }

    /// Describes a row by the content of its conversion to the b-tree form.
    private static String describe(TableMetadata metadata, Row row)
    {
        return row == null || row.isEmpty() ? null : BTreeRow.asBTreeRow(row).toString(metadata, true);
    }

    /// Compares what the two memtables give for their rows. If `readUnfiltereds` is true, also what their iterators
    /// give. (This is not done when deletions can have the same timestamp, see
    /// [PartitionUpdateTrieViewMemtableTest#compare].)
    ///
    /// @return the number of deleted cells that the second memtable stores as deletions
    private static int compare(TableMetadata metadata, Memtable cells, Memtable deletions, boolean readUnfiltereds)
    {
        int deletedCells = 0;
        long dataSize = 0;
        List<DecoratedKey> keys = keys(metadata, cells);
        assertEquals(keys, keys(metadata, deletions));
        assertEquals(cells.partitionCount(), deletions.partitionCount());
        for (DecoratedKey key : keys)
        {
            TrieBackedPartition expected = (TrieBackedPartition) cells.getPartition(key);
            TrieBackedPartition actual = (TrieBackedPartition) deletions.getPartition(key);
            for (Step step : BasicCursorWalks.walk(actual.trie().basicCursor()))
                dataSize += dataSize(step.content) + dataSize(step.deletion);
            String message = "Partition " + key + "\nexpected\n" + expected.trie().dump() + "\nactual\n" + actual.trie().dump();
            assertEquals(message, 0, deletedCellsStoredAsDeletions(expected.trie()));
            deletedCells += deletedCellsStoredAsDeletions(actual.trie());

            assertEquals(message, expected.partitionLevelDeletion(), actual.partitionLevelDeletion());
            List<String> expectedRows = new ArrayList<>();
            for (Iterator<Row> it = expected.rowsIncludingStatic(); it.hasNext();)
                expectedRows.add(describe(metadata, it.next()));
            List<String> actualRows = new ArrayList<>();
            for (Iterator<Row> it = actual.rowsIncludingStatic(); it.hasNext();)
                actualRows.add(describe(metadata, it.next()));
            expectedRows.removeIf(Predicates.isNull());
            actualRows.removeIf(Predicates.isNull());
            assertEquals(message, expectedRows, actualRows);

            // Direct lookups of cells.
            for (Iterator<Row> it = expected.rowsIncludingStatic(); it.hasNext();)
            {
                Row row = it.next();
                for (ColumnMetadata column : row.isStatic() ? metadata.staticColumns() : metadata.regularColumns())
                {
                    if (column.isComplex())
                        continue;
                    assertEquals(message + "\n" + row.clustering().toString(metadata) + " " + column,
                                 cells.getCellForKey(key, row.clustering(), column),
                                 deletions.getCellForKey(key, row.clustering(), column));
                }
            }

            if (!readUnfiltereds)
                continue;
            assertEquals(message, unfiltereds(metadata, cells, key), unfiltereds(metadata, deletions, key));
        }
        // The live data size that the memtable tracks must be the size of what it holds.
        assertEquals(((TrieMemtable) deletions).dump(), dataSize, deletions.getLiveDataSize());
        // What is flushed, which is read from the memtable's trie without copying.
        assertEquals(((TrieMemtable) deletions).dump(), flushed(metadata, cells), flushed(metadata, deletions));
        return deletedCells;
    }

    /// The rows that the memtable gives to a flush. These are read through the rows' column iterators, which rely on
    /// the markers of complex columns.
    private static List<String> flushed(TableMetadata metadata, Memtable memtable)
    {
        List<String> list = new ArrayList<>();
        for (Partition partition : memtable.getFlushSet(null, null))
        {
            list.add("partition " + partition.partitionKey() + " deletion " + partition.partitionLevelDeletion());
            List<Row> rows = new ArrayList<>();
            rows.add(partition.staticRow());
            for (Iterator<Row> it = partition.rowIterator(); it.hasNext();)
                rows.add(it.next());
            for (Row row : rows)
            {
                if (row.isEmpty())
                    continue;
                // The serialization of rows relies on these.
                assertEquals(row.toString(metadata, true), Iterables.size(row), row.columnCount());
                assertEquals(row.toString(metadata, true), Iterables.size(row.cells()), row.cellsCount());
                list.add(row.toString(metadata, true));
            }
        }
        return list;
    }

    /// The size of the given content of a memtable's trie, counted as the memtable counts it: cells, primary key
    /// liveness, deleted cells stored as deletions, and one side of every other deletion boundary.
    private static long dataSize(Object content)
    {
        if (content instanceof CellData)
            return ((CellData<?, ?>) content).dataSizeWithoutPath();
        if (content instanceof LivenessInfo)
            return ((LivenessInfo) content).isEmpty() ? 0 : ((LivenessInfo) content).dataSize();
        if (content instanceof TrieTombstoneMarker)
        {
            TrieTombstoneMarker marker = (TrieTombstoneMarker) content;
            if (marker.cellDeletion() != null)
                return marker.cellDeletion().dataSize();
            return marker.isBoundary() && marker.rightDeletion() != null ? marker.rightDeletion().dataSize() : 0;
        }
        return 0;
    }

    /// The content that the memtable gives to readers and to flushes for the given partition.
    private static List<String> unfiltereds(TableMetadata metadata, Memtable memtable, DecoratedKey key)
    {
        List<String> list = new ArrayList<>();
        try (UnfilteredRowIterator iterator = memtable.rowIterator(key))
        {
            list.add("deletion " + iterator.partitionLevelDeletion());
            list.add("static " + describe(metadata, iterator.staticRow()));
            while (iterator.hasNext())
            {
                Unfiltered unfiltered = iterator.next();
                if (unfiltered.isRow())
                {
                    String row = describe(metadata, (Row) unfiltered);
                    if (row != null)
                        list.add(row);
                }
                else
                    list.add(unfiltered.toString(metadata));
            }
        }
        return list;
    }

    @Test
    public void testUpdatesWithDeletedCellsStoredAsDeletions()
    {
        testUpdates(new Random(1), false);
    }

    @Test
    public void testUpdatesWithDeletedCellsStoredAsDeletionsDistinctDeletions()
    {
        testUpdates(new Random(2), true);
    }

    private void testUpdates(Random rand, boolean distinctDeletions)
    {
        createTable("CREATE TABLE %s (" + RandomPartitionUpdates.TABLE_COLUMNS + ") WITH memtable = 'trie'");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata metadata = cfs.metadata();
        RandomPartitionUpdates generator = new RandomPartitionUpdates(metadata, BTreePartitionUpdate.FACTORY, rand, distinctDeletions, true).withExpirationSpread(2);

        int deletedCells = 0;
        for (int round = 0; round < 20; ++round)
        {
            Memtable cells = cfs.createMemtable(new AtomicReference<>(CommitLogPosition.NONE));
            Memtable deletions = cfs.createMemtable(new AtomicReference<>(CommitLogPosition.NONE));
            assertTrue(deletions instanceof TrieMemtable);
            try
            {
                for (int i = 0; i < 100; ++i)
                {
                    PartitionUpdate update = generator.update();
                    // From before the first of the expirations to after the last.
                    long nowInSeconds = RandomPartitionUpdates.EXPIRATION - 3 + rand.nextInt(7);
                    try (OpOrder.Group opGroup = Keyspace.writeOrder.start())
                    {
                        // The same deleted cells, as tombstones in the live branch.
                        cells.put(TrieBackedPartitionDeletedCellsTest.purged(update, nowInSeconds), UpdateTransaction.NO_OP, opGroup);
                        deletions.put(withDeletedCellsAsDeletions(update, nowInSeconds), UpdateTransaction.NO_OP, opGroup);
                    }
                    // Also when the memtables hold little, and little of it is deleted.
                    if (i < 5 || i % 10 == 0)
                        deletedCells += compare(metadata, cells, deletions, distinctDeletions);
                }
                deletedCells += compare(metadata, cells, deletions, distinctDeletions);
            }
            finally
            {
                PartitionUpdateTrieViewMemtableTest.discard(cells);
                PartitionUpdateTrieViewMemtableTest.discard(deletions);
            }
        }
        assertTrue("Deleted cells stored as deletions: " + deletedCells, deletedCells > 100);
    }

    /// Updates in the usual form (i.e. with deleted cells in the live branch) applied over what the memtable has
    /// stored as deletions, and the other way round.
    @Test
    public void testMixedUpdates()
    {
        createTable("CREATE TABLE %s (" + RandomPartitionUpdates.TABLE_COLUMNS + ") WITH memtable = 'trie'");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata metadata = cfs.metadata();
        Random rand = new Random(3);
        RandomPartitionUpdates generator = new RandomPartitionUpdates(metadata, BTreePartitionUpdate.FACTORY, rand, false, true).withExpirationSpread(2);

        int deletedCells = 0;
        for (int round = 0; round < 20; ++round)
        {
            Memtable cells = cfs.createMemtable(new AtomicReference<>(CommitLogPosition.NONE));
            Memtable mixed = cfs.createMemtable(new AtomicReference<>(CommitLogPosition.NONE));
            try
            {
                for (int i = 0; i < 100; ++i)
                {
                    PartitionUpdate update = generator.update();
                    long nowInSeconds = RandomPartitionUpdates.EXPIRATION - 3 + rand.nextInt(7);
                    PartitionUpdate purged = TrieBackedPartitionDeletedCellsTest.purged(update, nowInSeconds);
                    try (OpOrder.Group opGroup = Keyspace.writeOrder.start())
                    {
                        cells.put(purged, UpdateTransaction.NO_OP, opGroup);
                        mixed.put(rand.nextBoolean() ? purged : withDeletedCellsAsDeletions(update, nowInSeconds), UpdateTransaction.NO_OP, opGroup);
                    }
                    if (i < 5 || i % 10 == 0)
                        deletedCells += compare(metadata, cells, mixed, false);
                }
                deletedCells += compare(metadata, cells, mixed, false);
            }
            finally
            {
                PartitionUpdateTrieViewMemtableTest.discard(cells);
                PartitionUpdateTrieViewMemtableTest.discard(mixed);
            }
        }
        assertTrue("Deleted cells stored as deletions: " + deletedCells, deletedCells > 100);
    }

    /// Indexes must be told the same about live data when a deleted cell comes stored as a deletion as when it comes
    /// as a tombstone.
    ///
    /// The tombstones are left out of the comparison: a memtable that has deleted cells as tombstones reports them
    /// among the existing cells of a row when it updates or deletes the row, and one that has them as deletions has
    /// no cells to report. Indexes have no entries for tombstones. That new deleted cells are reported is checked by
    /// [#testIndexCallsForDeletedCells].
    @Test
    public void testIndexCalls()
    {
        for (boolean distinctDeletions : new boolean[] { false, true })
        {
            createTable("CREATE TABLE %s (" + RandomPartitionUpdates.TABLE_COLUMNS + ") WITH memtable = 'trie'");
            String indexName = createIndex("CREATE CUSTOM INDEX ON %s(r1) USING '" + TriePartitionUpdaterLegacyIndexTest.RecordingIndex.class.getName() + "'");
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            TriePartitionUpdaterLegacyIndexTest.RecordingIndex index = (TriePartitionUpdaterLegacyIndexTest.RecordingIndex) cfs.indexManager.getIndexByName(indexName);
            TableMetadata metadata = cfs.metadata();
            Random rand = new Random(4);
            RandomPartitionUpdates generator = new RandomPartitionUpdates(metadata, BTreePartitionUpdate.FACTORY, rand, distinctDeletions, true).withExpirationSpread(2);

            int deletedCells = 0;
            for (int round = 0; round < 10; ++round)
            {
                Memtable cells = cfs.createMemtable(new AtomicReference<>(CommitLogPosition.NONE));
                Memtable deletions = cfs.createMemtable(new AtomicReference<>(CommitLogPosition.NONE));
                try
                {
                    for (int i = 0; i < 100; ++i)
                    {
                        PartitionUpdate update = generator.update();
                        long nowInSeconds = RandomPartitionUpdates.EXPIRATION - 3 + rand.nextInt(7);
                        PartitionUpdate purged = TrieBackedPartitionDeletedCellsTest.purged(update, nowInSeconds);
                        List<String> expected = index.calls(cfs, cells, purged, true, TrieMemtableDeletedCellsTest::withoutTombstones, null, true);
                        List<String> expectedTrace = index.lastTrace;
                        List<String> actual = index.calls(cfs, deletions, withDeletedCellsAsDeletions(update, nowInSeconds), true, TrieMemtableDeletedCellsTest::withoutTombstones, null, true);
                        assertEquals("round " + round + ", update " + i + " at " + nowInSeconds + ": " + update
                                     + "\ntransaction calls with tombstones:\n" + String.join("\n", expectedTrace)
                                     + "\ntransaction calls with deletions:\n" + String.join("\n", index.lastTrace) + "\n",
                                     expected, actual);
                        if (i < 5 || i % 10 == 0)
                            deletedCells += compare(metadata, cells, deletions, distinctDeletions);
                    }
                    deletedCells += compare(metadata, cells, deletions, distinctDeletions);
                }
                finally
                {
                    PartitionUpdateTrieViewMemtableTest.discard(cells);
                    PartitionUpdateTrieViewMemtableTest.discard(deletions);
                }
            }
            assertTrue("Deleted cells stored as deletions: " + deletedCells, deletedCells > 50);
        }
    }

    private static Row withoutTombstones(Row row)
    {
        Row.Builder builder = BTreeRow.sortedBuilder();
        builder.newRow(row.clustering());
        builder.addPrimaryKeyLivenessInfo(row.primaryKeyLivenessInfo());
        builder.addRowDeletion(row.deletion());
        for (Cell<?> cell : row.cells())
            if (!cell.isTombstone())
                builder.addCell(cell);
        return builder.build();
    }

    /// What the index transaction is told for deleted cells that come stored as deletions: the same as for tombstones,
    /// except that a deleted cell that the memtable has stored as a deletion is not given as the existing cell when
    /// something replaces it.
    @Test
    public void testIndexCallsForDeletedCells()
    {
        createTable("CREATE TABLE %s (" + RandomPartitionUpdates.TABLE_COLUMNS + ") WITH memtable = 'trie'");
        String indexName = createIndex("CREATE CUSTOM INDEX ON %s(r1) USING '" + TriePartitionUpdaterLegacyIndexTest.RecordingIndex.class.getName() + "'");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TriePartitionUpdaterLegacyIndexTest.RecordingIndex index = (TriePartitionUpdaterLegacyIndexTest.RecordingIndex) cfs.indexManager.getIndexByName(indexName);
        TableMetadata metadata = cfs.metadata();
        ColumnMetadata r1 = metadata.getColumn(ByteBufferUtil.bytes("r1"));
        ColumnMetadata c1 = metadata.getColumn(ByteBufferUtil.bytes("c1"));
        RandomPartitionUpdates g = new RandomPartitionUpdates(metadata, BTreePartitionUpdate.FACTORY, new Random(6), true);
        DecoratedKey key = g.key(1);
        Clustering<?> clustering = g.clustering(1, 2);
        CellPath path = CellPath.create(ByteBufferUtil.bytes(3));
        long now = RandomPartitionUpdates.NOW;

        for (boolean asDeletions : new boolean[] { false, true })
        {
            Memtable memtable = cfs.createMemtable(new AtomicReference<>(CommitLogPosition.NONE));
            try
            {
                Function<PartitionUpdate, List<String>> cellCalls = update -> {
                    index.calls(cfs, memtable, asDeletions ? withDeletedCellsAsDeletions(update, now) : update, true, Function.identity(), null, true);
                    List<String> calls = new ArrayList<>(index.lastTrace);
                    calls.removeIf(call -> !call.startsWith("onCellUpdate"));
                    return calls;
                };
                String message = asDeletions ? "as deletions" : "as tombstones";

                // a deleted cell where there is nothing
                assertEquals(message,
                             List.of("onCellUpdate null -> [r1=<tombstone> ts=9 ldt=" + now + "]",
                                     "onCellUpdate null -> [c1[3]=<tombstone> ts=9 ldt=" + now + "]"),
                             cellCalls.apply(update(metadata, key, clustering, BufferCell.tombstone(r1, 9, now), BufferCell.tombstone(c1, 9, now, path))));
                // an older one changes nothing
                assertEquals(message,
                             List.of(),
                             cellCalls.apply(update(metadata, key, clustering, BufferCell.tombstone(r1, 8, now), BufferCell.tombstone(c1, 8, now, path))));
                // a cell that replaces the deleted one
                String existingR1 = asDeletions ? "null" : "[r1=<tombstone> ts=9 ldt=" + now + "]";
                assertEquals(message,
                             List.of("onCellUpdate " + existingR1 + " -> [r1=1 ts=10]"),
                             cellCalls.apply(update(metadata, key, clustering, BufferCell.live(r1, 10, ByteBufferUtil.bytes(1)))));
                // deleted cells that replace the cell, and a deleted cell
                String existingC1 = asDeletions ? "null" : "[c1[3]=<tombstone> ts=9 ldt=" + now + "]";
                assertEquals(message,
                             List.of("onCellUpdate [r1=1 ts=10] -> [r1=<tombstone> ts=11 ldt=" + now + "]",
                                     "onCellUpdate " + existingC1 + " -> [c1[3]=<tombstone> ts=11 ldt=" + now + "]"),
                             cellCalls.apply(update(metadata, key, clustering, BufferCell.tombstone(r1, 11, now), BufferCell.tombstone(c1, 11, now, path))));
            }
            finally
            {
                PartitionUpdateTrieViewMemtableTest.discard(memtable);
            }
        }
    }

    /// A deleted cell that comes stored as a deletion replaces an older cell, is replaced by a newer one, and is
    /// removed by a deletion that covers it.
    @Test
    public void testDeletedCellAgainstCells()
    {
        createTable("CREATE TABLE %s (" + RandomPartitionUpdates.TABLE_COLUMNS + ") WITH memtable = 'trie'");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata metadata = cfs.metadata();
        ColumnMetadata r1 = metadata.getColumn(ByteBufferUtil.bytes("r1"));
        ColumnMetadata c1 = metadata.getColumn(ByteBufferUtil.bytes("c1"));
        RandomPartitionUpdates g = new RandomPartitionUpdates(metadata, BTreePartitionUpdate.FACTORY, new Random(5), true);
        DecoratedKey key = g.key(1);
        Clustering<?> clustering = g.clustering(1, 2);
        CellPath path = CellPath.create(ByteBufferUtil.bytes(3));
        long now = RandomPartitionUpdates.NOW;

        Memtable memtable = cfs.createMemtable(new AtomicReference<>(CommitLogPosition.NONE));
        try
        {
            put(memtable, update(metadata, key, clustering, BufferCell.live(r1, 10, ByteBufferUtil.bytes(1)), BufferCell.live(c1, 10, ByteBufferUtil.EMPTY_BYTE_BUFFER, path)), -1);
            Row row = memtable.getPartition(key).getRow(clustering);
            assertFalse(row.getCell(r1).isTombstone());

            // older deleted cells change nothing
            put(memtable, update(metadata, key, clustering, BufferCell.tombstone(r1, 9, now), BufferCell.tombstone(c1, 9, now, path)), now);
            row = memtable.getPartition(key).getRow(clustering);
            assertEquals(10, row.getCell(r1).timestamp());
            assertFalse(row.getCell(r1).isTombstone());
            assertFalse(row.getCell(c1, path).isTombstone());
            assertFalse(memtable.getCellForKey(key, clustering, r1).isTombstone());

            // newer ones replace the cells
            put(memtable, update(metadata, key, clustering, BufferCell.tombstone(r1, 11, now), BufferCell.tombstone(c1, 11, now, path)), now);
            TrieBackedPartition partition = (TrieBackedPartition) memtable.getPartition(key);
            assertEquals(2, deletedCellsStoredAsDeletions(partition.trie()));
            row = partition.getRow(clustering);
            assertTrue(row.getCell(r1).isTombstone());
            assertEquals(11, row.getCell(r1).timestamp());
            assertTrue(row.getCell(c1, path).isTombstone());
            assertEquals(2, row.columnCount());
            assertTrue(memtable.getCellForKey(key, clustering, r1).isTombstone());
            assertEquals(LivenessInfo.EMPTY, row.primaryKeyLivenessInfo());

            // cells that are not newer are deleted when they come
            put(memtable, update(metadata, key, clustering, BufferCell.live(r1, 11, ByteBufferUtil.bytes(2)), BufferCell.live(c1, 10, ByteBufferUtil.EMPTY_BYTE_BUFFER, path)), -1);
            row = memtable.getPartition(key).getRow(clustering);
            assertTrue(row.getCell(r1).isTombstone());
            assertTrue(row.getCell(c1, path).isTombstone());

            // newer ones are not
            put(memtable, update(metadata, key, clustering, BufferCell.live(r1, 12, ByteBufferUtil.bytes(3))), -1);
            row = memtable.getPartition(key).getRow(clustering);
            assertEquals(12, row.getCell(r1).timestamp());
            assertFalse(row.getCell(r1).isTombstone());
            assertTrue(row.getCell(c1, path).isTombstone());
            assertFalse(memtable.getCellForKey(key, clustering, r1).isTombstone());

            // a row deletion removes the deleted cells it covers along with the cells
            Row.Builder rb = BTreeRow.sortedBuilder();
            rb.newRow(clustering);
            rb.addRowDeletion(Row.Deletion.regular(DeletionTime.build(12, now)));
            put(memtable, BTreePartitionUpdate.FACTORY.singleRowUpdate(metadata, key, rb.build()), now);
            partition = (TrieBackedPartition) memtable.getPartition(key);
            assertEquals(0, deletedCellsStoredAsDeletions(partition.trie()));
            row = partition.getRow(clustering);
            assertEquals(0, row.columnCount());
            assertEquals(12, row.deletion().time().markedForDeleteAt());
            assertNull(memtable.getCellForKey(key, clustering, r1));
        }
        finally
        {
            PartitionUpdateTrieViewMemtableTest.discard(memtable);
        }
    }

    private static PartitionUpdate update(TableMetadata metadata, DecoratedKey key, Clustering<?> clustering, Cell<?>... cells)
    {
        Row.Builder rb = BTreeRow.sortedBuilder();
        rb.newRow(clustering);
        for (Cell<?> cell : cells)
            rb.addCell(cell);
        PartitionUpdate.Builder builder = BTreePartitionUpdate.FACTORY.builder(metadata, key, metadata.regularAndStaticColumns(), 1);
        builder.add(rb.build());
        return builder.build();
    }

    /// Applies the update to the memtable, with its deleted cells stored as deletions if a time is given.
    private static void put(Memtable memtable, PartitionUpdate update, long nowInSeconds)
    {
        try (OpOrder.Group opGroup = Keyspace.writeOrder.start())
        {
            memtable.put(nowInSeconds >= 0 ? withDeletedCellsAsDeletions(update, nowInSeconds) : update, UpdateTransaction.NO_OP, opGroup);
        }
    }
}
