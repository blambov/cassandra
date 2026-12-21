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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Random;

import com.google.common.base.Predicates;
import com.google.common.collect.Iterables;
import com.google.common.collect.Iterators;
import com.google.common.collect.Lists;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DeletionPurger;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.Digest;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIteratorSerializer;
import org.apache.cassandra.db.tries.BasicDeletionAwareTrie;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.InMemoryDeletionAwareTrie;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrie;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrieWriter;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.db.tries.TrieUtil;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.memory.HeapCloner;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/// Tests that tries which store deleted cells as deletions (see [TrieTombstoneMarker#cellDeletion]) are read as
/// partitions and rows that have these cells as tombstones.
///
/// The tries are made from the views of updates that [PartitionUpdateTrieView] gives when it is asked to place the
/// deleted cells in the deletion branch. They are compared with tries that have all cells in the live branch, made
/// in the same way from the same updates after their rows are purged without dropping anything, which turns their
/// expired cells into tombstones.
@RunWith(Parameterized.class)
public class TrieBackedPartitionDeletedCellsTest
{
    private static final int ITERATIONS = 400;
    private static final DeletionPurger PURGE_NOTHING = (timestamp, localDeletionTime) -> false;

    enum Storage
    {
        /// An in-memory trie, which drops the level markers that have nothing under them.
        IN_MEMORY(null),
        /// The on-disk format, which keeps everything that the view has.
        ON_DISK(TrieUtil.IMMEDIATE_FORWARD),
        ON_DISK_PAGED(TrieUtil.pageAwareForward(64));

        final TrieUtil.OnDiskWriterKind writerKind;

        Storage(TrieUtil.OnDiskWriterKind writerKind)
        {
            this.writerKind = writerKind;
        }
    }

    @Parameterized.Parameter(0)
    public Storage storage;

    @Parameterized.Parameters(name = "{0}")
    public static List<Object[]> parameters()
    {
        List<Object[]> parameters = new ArrayList<>();
        for (Storage storage : Storage.values())
            parameters.add(new Object[] { storage });
        return parameters;
    }

    static TableMetadata metadata;

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
        // Note: RandomPartitionUpdates expects this layout (see RandomPartitionUpdates.TABLE_COLUMNS).
        metadata = TableMetadata.builder("ks", "tbl")
                                .addPartitionKeyColumn("pk", Int32Type.instance)
                                .addClusteringColumn("ck1", Int32Type.instance)
                                .addClusteringColumn("ck2", Int32Type.instance)
                                .addRegularColumn("r1", Int32Type.instance)
                                .addRegularColumn("r2", UTF8Type.instance)
                                .addRegularColumn("c1", SetType.getInstance(Int32Type.instance, true))
                                .addRegularColumn("c2", SetType.getInstance(Int32Type.instance, true))
                                .addStaticColumn("s1", Int32Type.instance)
                                .addStaticColumn("ss", SetType.getInstance(Int32Type.instance, true))
                                .build();
    }

    /// An update with its content in the two forms that are compared.
    class Sample
    {
        final PartitionUpdate update;
        final long nowInSeconds;
        /// The partition with deleted cells stored as deletions.
        final TrieBackedPartition partition;
        /// The partition with all cells in the live branch, where expired cells have been turned into tombstones.
        final TrieBackedPartition expected;

        Sample(PartitionUpdate update, long nowInSeconds)
        {
            this.update = update;
            this.nowInSeconds = nowInSeconds;
            this.partition = partition(update, PartitionUpdateTrieView.of(update, nowInSeconds));
            PartitionUpdate purged = purged(update, nowInSeconds);
            this.expected = partition(purged, PartitionUpdateTrieView.of(purged));
        }

        /// The rows that the partition must have, including the static one.
        List<Row> expectedRows()
        {
            return withoutEmpty(Lists.newArrayList(expected.rowsIncludingStatic()));
        }

        List<Row> rows()
        {
            return withoutEmpty(Lists.newArrayList(partition.rowsIncludingStatic()));
        }

        @Override
        public String toString()
        {
            return String.format("at %d: %s\ntrie\n%s", nowInSeconds, update, partition.trie().dump());
        }
    }

    /// The update with the cells that have expired by the given time turned into tombstones, as purging does.
    static PartitionUpdate purged(PartitionUpdate update, long nowInSeconds)
    {
        class Purge extends Transformation<UnfilteredRowIterator>
        {
            @Override
            protected Row applyToRow(Row row)
            {
                return row.purge(PURGE_NOTHING, nowInSeconds, false);
            }

            @Override
            protected Row applyToStatic(Row row)
            {
                return row.isEmpty() ? row : row.purge(PURGE_NOTHING, nowInSeconds, false);
            }
        }

        try (UnfilteredRowIterator iterator = Transformation.apply(update.unfilteredIterator(), new Purge()))
        {
            return BTreePartitionUpdate.fromIterator(iterator);
        }
    }

    /// The on-disk format keeps the row markers of rows that turned out to have nothing.
    private static List<Row> withoutEmpty(List<Row> rows)
    {
        rows.removeIf(row -> row == null || row.isEmpty());
        return rows;
    }

    private TrieBackedPartition partition(PartitionUpdate update, BasicDeletionAwareTrie<Object, TrieTombstoneMarker> view)
    {
        DeletionAwareTrie<Object, TrieTombstoneMarker> trie = storage.writerKind == null ? inMemory(view) : onDisk(view, storage.writerKind);
        DeletionAwareTrie<Object, TrieTombstoneMarker> partitionTrie = trie.tailTrie(update.partitionKey());
        // The counts are not used by what we test.
        return new TrieBackedPartition(update.partitionKey(), update.columns(), update.stats(), 1, 0, partitionTrie, metadata);
    }

    private static DeletionAwareTrie<Object, TrieTombstoneMarker> inMemory(BasicDeletionAwareTrie<Object, TrieTombstoneMarker> view)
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
                .apply(view);
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new AssertionError(e);
        }
        return trie;
    }

    private static DeletionAwareTrie<Object, TrieTombstoneMarker> onDisk(BasicDeletionAwareTrie<Object, TrieTombstoneMarker> view, TrieUtil.OnDiskWriterKind kind)
    {
        // Content is written as its index in this list.
        List<Object> written = new ArrayList<>();
        try (DataOutputBuffer out = kind.newOutput())
        {
            long root = OnDiskDeletionAwareTrieWriter.<Object, TrieTombstoneMarker>write(view,
                                                                                         (o, content) -> { o.writeInt(written.size()); written.add(content); },
                                                                                         (o, marker) -> { o.writeInt(written.size()); written.add(marker); },
                                                                                         out,
                                                                                         kind.nodeWriterType);
            return OnDiskDeletionAwareTrie.open(out.asNewBuffer(),
                                                (in, length) -> written.get(in.readInt()),
                                                (in, length) -> (TrieTombstoneMarker) written.get(in.readInt()),
                                                TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                kind.childOrder(),
                                                root);
        }
        catch (IOException e)
        {
            throw new AssertionError(e);
        }
    }

    private Sample sample(Random rand, boolean distinctDeletions)
    {
        RandomPartitionUpdates generator = new RandomPartitionUpdates(metadata, BTreePartitionUpdate.FACTORY, rand, distinctDeletions, true).withExpirationSpread(2);
        // From before the first of the expirations to after the last.
        return new Sample(generator.update(), RandomPartitionUpdates.EXPIRATION - 3 + rand.nextInt(7));
    }

    private static boolean storesDeletedCells(Row row)
    {
        return Iterators.any(((TrieBackedRow) row).trie().deletionBranchAtRoot().valueIterator(), marker -> marker.cellDeletion() != null);
    }

    /// A description of the row that does not depend on how its content is held.
    static List<Object> describe(Row row)
    {
        if (row == null)
            return null;
        List<Object> description = new ArrayList<>();
        description.add(row.clustering().toString(metadata));
        description.add(row.primaryKeyLivenessInfo());
        description.add(DeletionTime.build(row.deletion().time().markedForDeleteAt(), row.deletion().time().localDeletionTime()));
        for (ColumnData cd : row)
        {
            if (cd.column().isSimple())
                description.add(describe((Cell<?>) cd));
            else
                description.addAll(describe((ComplexColumnData) cd, row.deletion().time()));
        }
        return description;
    }

    private static List<Object> describe(ComplexColumnData complex)
    {
        return complex != null ? describe(complex, DeletionTime.LIVE) : null;
    }

    /// Describes what the row gives when asked for the given complex column, with nothing for a column it does not
    /// have.
    private static List<Object> describeLookup(Row row, ColumnMetadata column)
    {
        ComplexColumnData complex = row.getComplexColumnData(column);
        return complex != null ? describe(complex, row.deletion().time()) : new ArrayList<>();
    }

    /// Describes a complex column of a row with the given deletion. Gives nothing for a column that has no cells and
    /// no deletion of its own, as a complex column marker can remain in a trie when the column's content is removed
    /// by a transformation. A complex deletion that does not supersede the row's is taken as none: the merge of rows
    /// in the b-tree form keeps such a deletion, and the one of rows in the trie form does not.
    private static List<Object> describe(ComplexColumnData complex, DeletionTime rowDeletion)
    {
        List<Object> description = new ArrayList<>();
        DeletionTime deletion = complex.complexDeletion();
        if (!deletion.supersedes(rowDeletion))
            deletion = DeletionTime.LIVE;
        if (deletion.isLive() && !complex.hasCells())
            return description;
        description.add(complex.column().name + " deletion " + DeletionTime.build(deletion.markedForDeleteAt(), deletion.localDeletionTime()));
        for (Cell<?> cell : complex)
            description.add(describe(cell));
        return description;
    }

    /// The columns of the row, without the complex ones that have neither cells nor a complex deletion (see
    /// [#describe(ComplexColumnData, DeletionTime)]).
    private static List<ColumnMetadata> nonEmptyColumns(Row row)
    {
        List<ColumnMetadata> columns = new ArrayList<>();
        for (ColumnData cd : row)
            if (cd.column().isSimple() || !describe((ComplexColumnData) cd).isEmpty())
                columns.add(cd.column());
        return columns;
    }

    private static String describe(Cell<?> cell)
    {
        if (cell == null)
            return null;
        return String.format("%s%s ts=%d ttl=%d ldt=%d value=%s",
                             cell.column().name,
                             cell.path() != null ? "[" + ByteBufferUtil.bytesToHex(cell.path().get(0)) + "]" : "",
                             cell.timestamp(),
                             cell.ttl(),
                             cell.localDeletionTime(),
                             ByteBufferUtil.bytesToHex(cell.buffer()));
    }

    private static List<String> describeCells(Iterable<Cell<?>> cells)
    {
        List<String> description = new ArrayList<>();
        for (Cell<?> cell : cells)
            description.add(describe(cell));
        return description;
    }

    private static void assertSameRow(String message, Row expected, Row actual)
    {
        // A row that is left with nothing can be given as null or as an empty row.
        if (expected == null || expected.isEmpty())
        {
            assertTrue(message + "\nexpected nothing but got " + describe(actual), actual == null || actual.isEmpty());
            return;
        }
        assertEquals(message, describe(expected), describe(actual));
    }

    private void checkRow(String message, Row expected, Row actual, long nowInSeconds)
    {
        checkRow(message, expected, actual, nowInSeconds, false);
    }

    /// Checks that the two rows are the same through all the ways in which their content can be read.
    /// The expected row must be one read from the same kind of trie, with all cells in the live branch.
    ///
    /// @param merged whether the rows are the result of a merge. A merged row can retain the deletion of a cell that
    ///               was replaced by a newer one; this deletion is not shown as a cell, but is still a deletion that
    ///               the row holds.
    private void checkRow(String message, Row expected, Row actual, long nowInSeconds, boolean merged)
    {
        assertSameRow(message, expected, actual);
        // Unlike the above, equality takes into account the complex columns that are left with nothing in them.
        if (nonEmptyColumns(expected).size() == Iterables.size(expected) && nonEmptyColumns(actual).size() == Iterables.size(actual))
        {
            assertEquals(message, expected, actual);
            assertEquals(message, actual, expected);
        }

        // Cells and counts.
        assertEquals(message, describeCells(expected.cells()), describeCells(actual.cells()));
        assertEquals(message, expected.cellsCount(), actual.cellsCount());
        assertEquals(message, Iterables.size(actual.cells()), actual.cellsCount());
        // The serialization of rows relies on this.
        assertEquals(message, Iterables.size(actual), actual.columnCount());
        assertEquals(message, Iterables.size(actual), actual.columns().size());
        assertEquals(message, nonEmptyColumns(expected), nonEmptyColumns(actual));
        assertEquals(message, expected.isEmpty(), actual.isEmpty());
        assertEquals(message, expected.hasComplexDeletion(), actual.hasComplexDeletion());
        assertEquals(message, expected.maxTimestamp(), actual.maxTimestamp());
        if (merged)
            assertTrue(message, actual.minTimestamp() <= expected.minTimestamp());
        else
            assertEquals(message, expected.minTimestamp(), actual.minTimestamp());
        if (merged)
            assertTrue(message, actual.hasDeletion(nowInSeconds) || !expected.hasDeletion(nowInSeconds));
        else
            assertEquals(message, expected.hasDeletion(nowInSeconds), actual.hasDeletion(nowInSeconds));
        assertEquals(message, expected.hasLiveData(nowInSeconds, false), actual.hasLiveData(nowInSeconds, false));
        assertEquals(message, expected.hasInvalidDeletions(), actual.hasInvalidDeletions());

        // Lookups.
        for (ColumnMetadata column : expected.isStatic() ? metadata.staticColumns() : metadata.regularColumns())
        {
            if (column.isSimple())
            {
                assertEquals(message, describe(expected.getCell(column)), describe(actual.getCell(column)));
                assertEquals(message, describe((Cell<?>) expected.getColumnData(column)), describe((Cell<?>) actual.getColumnData(column)));
                continue;
            }

            ComplexColumnData expectedComplex = expected.getComplexColumnData(column);
            ComplexColumnData actualComplex = actual.getComplexColumnData(column);
            assertEquals(message, describe(expectedComplex), describe(actualComplex));
            for (int path = 0; path < 9; ++path)
            {
                CellPath cellPath = CellPath.create(ByteBufferUtil.bytes(path));
                String expectedCell = describe(expected.getCell(column, cellPath));
                assertEquals(message, expectedCell, describe(actual.getCell(column, cellPath)));
                if (actualComplex != null)
                    assertEquals(message, expectedCell, describe(actualComplex.getCell(cellPath)));
            }
            if (expectedComplex != null)
                checkComplexColumn(message, expectedComplex, actualComplex);
        }
        // A complex column marker that turned out to have nothing under it is given as a column with nothing in it.
        for (ColumnData cd : actual)
            if (cd.column().isComplex() && !describe((ComplexColumnData) cd).isEmpty())
                checkComplexColumn(message, (ComplexColumnData) Iterables.find(expected, e -> e.column().equals(cd.column())), (ComplexColumnData) cd);

        // Digests must match what other replicas calculate.
        assertTrue(message, Arrays.equals(digest(expected), digest(actual)));
    }

    private static byte[] digest(Row row)
    {
        Digest digest = Digest.forReadResponse();
        row.digest(digest);
        return digest.digest();
    }

    private void checkComplexColumn(String message, ComplexColumnData expected, ComplexColumnData actual)
    {
        assertEquals(message, describe(expected), describe(actual));
        assertEquals(message, expected, actual);
        assertEquals(message, expected.cellsCount(), actual.cellsCount());
        assertEquals(message, Iterators.size(actual.iterator()), actual.cellsCount());
        assertEquals(message, expected.hasCells(), actual.hasCells());
        assertEquals(message, expected.maxTimestamp(), actual.maxTimestamp());
        assertEquals(message, expected.minTimestamp(), actual.minTimestamp());
        List<String> cells = describeCells(actual);
        List<String> reversed = describeCells(actual::reverseIterator);
        Collections.reverse(reversed);
        assertEquals(message, cells, reversed);
        for (int i = 0; i < cells.size(); ++i)
            assertEquals(message, cells.get(i), describe(actual.getCellByIndex(i)));
    }

    @Test
    public void testRows()
    {
        testRows(new Random(1), false);
    }

    @Test
    public void testRowsDistinctDeletions()
    {
        testRows(new Random(2), true);
    }

    private void testRows(Random rand, boolean distinctDeletions)
    {
        int rowsWithDeletedCells = 0;
        for (int i = 0; i < ITERATIONS; ++i)
        {
            Sample sample = sample(rand, distinctDeletions);
            String message = sample.toString();
            List<Row> expected = sample.expectedRows();
            List<Row> actual = sample.rows();
            assertEquals(message, Lists.transform(expected, TrieBackedPartitionDeletedCellsTest::describe), Lists.transform(actual, TrieBackedPartitionDeletedCellsTest::describe));
            for (int r = 0; r < expected.size(); ++r)
            {
                Row expectedRow = expected.get(r);
                Row actualRow = actual.get(r);
                if (storesDeletedCells(actualRow))
                    ++rowsWithDeletedCells;
                // The expected rows have no deleted cells stored as deletions.
                assertFalse(message, storesDeletedCells(expectedRow));
                checkRow(message, expectedRow, actualRow, sample.nowInSeconds);

                // A copy is held in an in-memory trie of its own, which has no unproductive markers.
                Row copy = actualRow.clone(HeapCloner.instance);
                assertEquals(message, storesDeletedCells(actualRow), storesDeletedCells(copy));
                checkRow(message, expectedRow.clone(HeapCloner.instance), copy, sample.nowInSeconds);

                // The conversions to the b-tree form.
                Row expectedBTree = BTreeRow.asBTreeRow(expectedRow);
                assertSameRow(message, expectedBTree, actualRow);
                assertEquals(message, describeCells(expectedBTree.cells()), describeCells(actualRow.cells()));
                assertSameRow(message, expectedBTree, BTreeRow.asBTreeRow(actualRow));
                assertSameRow(message, expectedBTree, TrieBackedRow.toBTreeRow(metadata, actualRow.clustering(), ((TrieBackedRow) actualRow).trie(), HeapCloner.instance));
                assertTrue(message, Arrays.equals(digest(expectedBTree), digest(actualRow)));
                assertEquals(message, expectedBTree.minTimestamp(), actualRow.minTimestamp());
                assertEquals(message, expectedBTree.maxTimestamp(), actualRow.maxTimestamp());
                for (ColumnMetadata column : actualRow.isStatic() ? metadata.staticColumns() : metadata.regularColumns())
                {
                    if (column.isSimple())
                        assertEquals(message, describe(expectedBTree.getCell(column)), describe(actualRow.getCell(column)));
                    else
                        assertEquals(message, describeLookup(expectedBTree, column), describeLookup(actualRow, column));
                }

                // Lookup by clustering.
                if (!actualRow.isStatic())
                    assertSameRow(message, sample.expected.getRow(actualRow.clustering()), sample.partition.getRow(actualRow.clustering()));
            }
        }
        assertTrue("Rows with deleted cells: " + rowsWithDeletedCells, rowsWithDeletedCells > ITERATIONS / 4);
    }

    /// The partition's iterators, and what is read back after their content is serialized, as is done to send it to
    /// another node. The serialization relies on the counts of columns and cells that the rows report.
    @Test
    public void testIterators() throws IOException
    {
        Random rand = new Random(3);
        for (int i = 0; i < ITERATIONS; ++i)
        {
            Sample sample = sample(rand, rand.nextBoolean());
            String message = sample.toString();
            for (boolean reversed : new boolean[] { false, true })
            {
                List<List<Object>> expected = new ArrayList<>();
                List<Object> expectedMarkers = new ArrayList<>();
                Row expectedStatic;
                try (UnfilteredRowIterator iterator = sample.expected.unfilteredIterator(ColumnFilter.all(metadata), Slices.ALL, reversed))
                {
                    expectedStatic = iterator.staticRow();
                    while (iterator.hasNext())
                    {
                        Unfiltered unfiltered = iterator.next();
                        if (!unfiltered.isRow())
                            expectedMarkers.add(unfiltered);
                        else if (!unfiltered.isEmpty())
                            expected.add(describe((Row) unfiltered));
                    }
                }

                List<List<Object>> actual = new ArrayList<>();
                List<Object> actualMarkers = new ArrayList<>();
                try (UnfilteredRowIterator iterator = sample.partition.unfilteredIterator(ColumnFilter.all(metadata), Slices.ALL, reversed))
                {
                    assertSameRow(message, expectedStatic, iterator.staticRow());
                    while (iterator.hasNext())
                    {
                        Unfiltered unfiltered = iterator.next();
                        if (!unfiltered.isRow())
                            actualMarkers.add(unfiltered);
                        else if (!unfiltered.isEmpty())
                            actual.add(describe((Row) unfiltered));
                    }
                }
                assertEquals(message, expected, actual);
                assertEquals(message, expectedMarkers, actualMarkers);
            }

            List<List<Object>> expected = Lists.transform(sample.expectedRows(), TrieBackedPartitionDeletedCellsTest::describe);
            int version = MessagingService.current_version;
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                try (UnfilteredRowIterator iterator = sample.partition.unfilteredIterator())
                {
                    UnfilteredRowIteratorSerializer.serializer.serialize(iterator, null, out, version);
                }
                List<List<Object>> read = new ArrayList<>();
                try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false);
                     UnfilteredRowIterator iterator = UnfilteredRowIteratorSerializer.serializer.deserialize(in, version, metadata, null, DeserializationHelper.Flag.LOCAL))
                {
                    if (!iterator.staticRow().isEmpty())
                        read.add(describe(iterator.staticRow()));
                    while (iterator.hasNext())
                    {
                        Unfiltered unfiltered = iterator.next();
                        if (unfiltered.isRow() && !unfiltered.isEmpty())
                            read.add(describe((Row) unfiltered));
                    }
                }
                assertEquals(message, expected, read);
            }
        }
    }

    /// The serialization of partition updates in the trie form must be able to carry deleted cells stored as
    /// deletions, as it is how the content of tries is written.
    @Test
    public void testPartitionUpdateSerialization() throws IOException
    {
        Random rand = new Random(9);
        int version = MessagingService.current_version;
        for (int i = 0; i < ITERATIONS; ++i)
        {
            Sample sample = sample(rand, rand.nextBoolean());
            String message = sample.toString();
            TriePartitionUpdate update = new TriePartitionUpdate(metadata,
                                                                 sample.update.partitionKey(),
                                                                 sample.update.columns(),
                                                                 sample.update.stats(),
                                                                 1,
                                                                 0,
                                                                 0,
                                                                 sample.partition.trie());
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                long size = TriePartitionUpdateSerializer.serializedSize(update, version);
                TriePartitionUpdateSerializer.serialize(update, out, version);
                assertEquals(message, size, out.getLength());
                try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
                {
                    TriePartitionUpdate read = TriePartitionUpdateSerializer.deserialize(in, version, DeserializationHelper.Flag.LOCAL, metadata);
                    List<Row> rows = withoutEmpty(Lists.newArrayList(read.rowsIncludingStatic()));
                    List<Row> expected = sample.expectedRows();
                    assertEquals(message, Lists.transform(expected, TrieBackedPartitionDeletedCellsTest::describe), Lists.transform(rows, TrieBackedPartitionDeletedCellsTest::describe));
                    for (int r = 0; r < rows.size(); ++r)
                        assertEquals(message, storesDeletedCells(sample.rows().get(r)), storesDeletedCells(rows.get(r)));
                }
            }
        }
    }

    /// Conversions of content that has deleted cells stored as deletions to and from the other forms of the content.
    @Test
    public void testConversions()
    {
        Random rand = new Random(10);
        int storedDeletedCells = 0;
        for (int i = 0; i < ITERATIONS; ++i)
        {
            // The conversions read the partition's range tombstones, which requires deletions with different times.
            Sample sample = sample(rand, true);
            String message = sample.toString();
            List<List<Object>> expected = Lists.transform(sample.expectedRows(), TrieBackedPartitionDeletedCellsTest::describe);
            int deletedCells = deletedCells(sample.partition.trie());
            storedDeletedCells += deletedCells;

            // To the b-tree form, where all cells are in the rows.
            PartitionUpdate btree;
            try (UnfilteredRowIterator iterator = sample.partition.unfilteredIterator())
            {
                btree = BTreePartitionUpdate.fromIterator(iterator);
            }
            assertEquals(message, expected, describeRows(btree));

            // And from it to the trie form, where they are cells in the live branch.
            TriePartitionUpdate fromBTree = TriePartitionUpdate.asTrieUpdate(btree);
            assertEquals(message, expected, describeRows(fromBTree));
            assertEquals(message, 0, deletedCells(fromBTree.trie()));

            // To a trie update made from the partition's rows, which are taken as they are.
            TriePartitionUpdate trie;
            try (UnfilteredRowIterator iterator = sample.partition.unfilteredIterator())
            {
                trie = TriePartitionUpdate.fromIterator(iterator);
            }
            assertEquals(message, expected, describeRows(trie));
            assertEquals(message, deletedCells, deletedCells(trie.trie()));

            // The same through a builder, which also collects the statistics of what it is given.
            PartitionUpdate.Builder builder = TriePartitionUpdate.FACTORY.builder(metadata, sample.update.partitionKey(), sample.update.columns(), 4);
            builder.addPartitionDeletion(sample.partition.partitionLevelDeletion());
            for (Row row : sample.rows())
                builder.add(row);
            TriePartitionUpdate built = (TriePartitionUpdate) builder.build();
            List<List<Object>> builtRows = describeRows(built);
            assertEquals(message, deletedCells, deletedCells(built.trie()));
            for (Iterator<TrieTombstoneMarker> it = built.trie().deletionBranchAtRoot().valueIterator(); it.hasNext();)
            {
                TrieTombstoneMarker.Covering cellDeletion = it.next().cellDeletion();
                if (cellDeletion == null)
                    continue;
                assertTrue(message, built.stats().minTimestamp <= cellDeletion.markedForDeleteAt());
                assertTrue(message, built.stats().minLocalDeletionTime <= cellDeletion.localDeletionTime());
            }
            // This one does not have the partition's range tombstones, which can cover some of the rows.
            if (sample.update.deletionInfo().rangeCount() == 0)
                assertEquals(message, expected, builtRows);

            // A row that is rebuilt cell by cell has the deleted cells as tombstones in the live branch.
            for (Row row : sample.rows())
            {
                Row rebuilt = TrieBackedRow.from(metadata, row);
                assertSameRow(message, row, rebuilt);
                assertFalse(message, storesDeletedCells(rebuilt));
            }
        }
        assertTrue("Deleted cells stored as deletions: " + storedDeletedCells, storedDeletedCells > ITERATIONS / 4);
    }

    private static int deletedCells(DeletionAwareTrie<Object, TrieTombstoneMarker> partitionTrie)
    {
        return Iterators.size(Iterators.filter(partitionTrie.deletionBranchAtRoot().valueIterator(), marker -> marker.cellDeletion() != null));
    }

    private static List<List<Object>> describeRows(PartitionUpdate update)
    {
        List<Row> rows = new ArrayList<>();
        rows.add(update.staticRow());
        Iterators.addAll(rows, update.rowIterator());
        return new ArrayList<>(Lists.transform(withoutEmpty(rows), TrieBackedPartitionDeletedCellsTest::describe));
    }

    /// Transformations of rows that have deleted cells stored as deletions must give what the same transformation
    /// gives for the rows that have them as tombstones.
    @Test
    public void testFilter()
    {
        Random rand = new Random(4);
        List<ColumnMetadata> regulars = Lists.newArrayList(metadata.regularColumns());
        List<ColumnMetadata> statics = Lists.newArrayList(metadata.staticColumns());
        for (int i = 0; i < ITERATIONS; ++i)
        {
            Sample sample = sample(rand, rand.nextBoolean());
            List<Row> expected = sample.expectedRows();
            List<Row> actual = sample.rows();
            for (int r = 0; r < expected.size(); ++r)
            {
                Row expectedRow = expected.get(r);
                Row actualRow = actual.get(r);
                ColumnFilter filter = randomFilter(rand, regulars, statics);
                String message = "filter " + filter + " " + sample;

                assertSameRow(message, expectedRow.filter(filter, metadata), actualRow.filter(filter, metadata));
                Row filtered = actualRow.filter(filter, metadata);
                if (filtered != null && !filtered.isEmpty())
                    checkRow(message, expectedRow.filter(filter, metadata), filtered, sample.nowInSeconds);
                assertSameRow(message, expectedRow.withOnlyQueriedData(filter), actualRow.withOnlyQueriedData(filter));

                // Timestamps are chosen among the ones the generator gives to cells.
                DeletionTime activeDeletion = DeletionTime.build(rand.nextInt(6), RandomPartitionUpdates.NOW - rand.nextInt(2));
                for (boolean setActiveDeletionToRow : new boolean[] { false, true })
                {
                    String deletionMessage = "active deletion " + activeDeletion + " set to row " + setActiveDeletionToRow + " " + message;
                    assertSameRow(deletionMessage,
                                  expectedRow.filter(filter, activeDeletion, setActiveDeletionToRow, metadata),
                                  actualRow.filter(filter, activeDeletion, setActiveDeletionToRow, metadata));
                    assertSameRow(deletionMessage,
                                  expectedRow.filter(ColumnFilter.all(metadata), activeDeletion, setActiveDeletionToRow, metadata),
                                  actualRow.filter(ColumnFilter.all(metadata), activeDeletion, setActiveDeletionToRow, metadata));
                }
            }
        }
    }

    private static ColumnFilter randomFilter(Random rand, List<ColumnMetadata> regulars, List<ColumnMetadata> statics)
    {
        RegularAndStaticColumns.Builder columns = RegularAndStaticColumns.builder();
        for (ColumnMetadata column : Iterables.concat(regulars, statics))
            if (rand.nextBoolean())
                columns.add(column);
        RegularAndStaticColumns selected = columns.build();
        switch (rand.nextInt(4))
        {
            case 0:
                return ColumnFilter.all(metadata);
            case 1:
                // only the selected columns are fetched
                return ColumnFilter.selection(selected);
            case 2:
                // all columns are fetched, only the selected are queried
                return ColumnFilter.selection(metadata, selected, false);
            default:
                // subselections of complex columns
                ColumnFilter.Builder builder = rand.nextBoolean() ? ColumnFilter.allRegularColumnsBuilder(metadata, false) : ColumnFilter.selectionBuilder();
                for (ColumnMetadata column : selected)
                {
                    if (column.isSimple() || rand.nextInt(3) == 0)
                        builder.add(column);
                    else if (rand.nextBoolean())
                        builder.select(column, CellPath.create(ByteBufferUtil.bytes(rand.nextInt(8))));
                    else
                    {
                        int from = rand.nextInt(8);
                        builder.slice(column, CellPath.create(ByteBufferUtil.bytes(from)), CellPath.create(ByteBufferUtil.bytes(from + rand.nextInt(4))));
                    }
                }
                return builder.build();
        }
    }

    @Test
    public void testTransformations()
    {
        Random rand = new Random(5);
        for (int i = 0; i < ITERATIONS; ++i)
        {
            Sample sample = sample(rand, rand.nextBoolean());
            String message = sample.toString();
            List<Row> expected = sample.expectedRows();
            List<Row> actual = sample.rows();
            for (int r = 0; r < expected.size(); ++r)
            {
                Row expectedRow = expected.get(r);
                Row actualRow = actual.get(r);

                // Purging with something to purge. A deleted cell stored as a deletion must go when its tombstone does.
                long purgeTimestamp = rand.nextInt(7);
                long gcBefore = RandomPartitionUpdates.NOW - rand.nextInt(3) * RandomPartitionUpdates.TTL / 2;
                DeletionPurger purger = (timestamp, localDeletionTime) -> timestamp < purgeTimestamp && localDeletionTime < gcBefore;
                assertSameRow("purge " + purgeTimestamp + "/" + gcBefore + " " + message,
                              expectedRow.purge(purger, sample.nowInSeconds, false),
                              actualRow.purge(purger, sample.nowInSeconds, false));
                assertSameRow("purge all " + message,
                              expectedRow.purge(DeletionPurger.PURGE_ALL, sample.nowInSeconds, false),
                              actualRow.purge(DeletionPurger.PURGE_ALL, sample.nowInSeconds, false));
                assertSameRow("purge nothing " + message,
                              expectedRow,
                              actualRow.purge(PURGE_NOTHING, sample.nowInSeconds, false));

                long olderThan = rand.nextInt(7);
                assertSameRow("purge older than " + olderThan + " " + message,
                              expectedRow.purgeDataOlderThan(olderThan, false),
                              actualRow.purgeDataOlderThan(olderThan, false));

                DeletionTime rowDeletion = DeletionTime.build(rand.nextInt(6), RandomPartitionUpdates.NOW - rand.nextInt(2));
                assertSameRow("row deletion " + rowDeletion + " " + message,
                              expectedRow.withRowDeletion(rowDeletion),
                              actualRow.withRowDeletion(rowDeletion));

                // When all timestamps are made the same, the tombstones under a row or complex deletion become
                // shadowed. They are still kept as cells, but dropped as deletions.
                if (expectedRow.deletion().isLive() && !expectedRow.hasComplexDeletion())
                    assertSameRow("update all timestamps " + message,
                                  expectedRow.updateAllTimestamp(1000),
                                  actualRow.updateAllTimestamp(1000));
            }
        }
    }

    /// Merging rows where one or both have deleted cells stored as deletions.
    @Test
    public void testMerge()
    {
        Random rand = new Random(6);
        int merged = 0;
        int mergedWithDeletedCells = 0;
        for (int i = 0; i < ITERATIONS * 4; ++i)
        {
            Sample left = sample(rand, rand.nextBoolean());
            Sample right = new Sample(new RandomPartitionUpdates(metadata, BTreePartitionUpdate.FACTORY, rand, rand.nextBoolean(), true).withExpirationSpread(2).update(),
                                      left.nowInSeconds);
            List<Row> expectedLeft = left.expectedRows();
            List<Row> actualLeft = left.rows();
            List<Row> expectedRight = right.expectedRows();
            List<Row> actualRight = right.rows();
            for (int l = 0; l < expectedLeft.size(); ++l)
            {
                for (int r = 0; r < expectedRight.size(); ++r)
                {
                    if (!expectedLeft.get(l).clustering().equals(expectedRight.get(r).clustering()))
                        continue;

                    String message = "\nleft " + describe(expectedLeft.get(l)) + "\nright " + describe(expectedRight.get(r)) + "\n";
                    Row expected = ((TrieBackedRow) expectedLeft.get(l)).mergeWith(expectedRight.get(r));
                    Row actual = ((TrieBackedRow) actualLeft.get(l)).mergeWith(actualRight.get(r));
                    assertSameRow(message, expected, actual);
                    if (expected != null && !expected.isEmpty())
                        checkRow(message, expected, actual, left.nowInSeconds, true);
                    // Also when only one of the sides has deleted cells stored as deletions.
                    assertSameRow(message, expected, ((TrieBackedRow) expectedLeft.get(l)).mergeWith(actualRight.get(r)));
                    assertSameRow(message, expected, ((TrieBackedRow) actualLeft.get(l)).mergeWith(expectedRight.get(r)));

                    // The same as given by the merge of rows in the b-tree form.
                    assertSameRow(message,
                                  Rows.merge(BTreeRow.asBTreeRow(expectedLeft.get(l)), BTreeRow.asBTreeRow(expectedRight.get(r))),
                                  actual);
                    ++merged;
                    if (storesDeletedCells(actualLeft.get(l)) || storesDeletedCells(actualRight.get(r)))
                        ++mergedWithDeletedCells;
                }
            }
        }
        assertTrue("Merged rows: " + merged + " with deleted cells: " + mergedWithDeletedCells, mergedWithDeletedCells > ITERATIONS / 4);
    }

    /// A complex column whose cells are all deleted has nothing at its root in either branch of an in-memory trie.
    /// It must still be presented as one column.
    @Test
    public void testComplexColumnWithOnlyDeletedCells()
    {
        ColumnMetadata r1 = metadata.getColumn(ByteBufferUtil.bytes("r1"));
        ColumnMetadata c1 = metadata.getColumn(ByteBufferUtil.bytes("c1"));
        ColumnMetadata c2 = metadata.getColumn(ByteBufferUtil.bytes("c2"));
        RandomPartitionUpdates g = new RandomPartitionUpdates(metadata, BTreePartitionUpdate.FACTORY, new Random(7), true);
        long now = RandomPartitionUpdates.NOW;

        Row.Builder rb = BTreeRow.sortedBuilder();
        rb.newRow(g.clustering(1, 2));
        rb.addCell(BufferCell.live(r1, 30, ByteBufferUtil.bytes(1)));
        for (int path = 1; path <= 3; ++path)
            rb.addCell(BufferCell.tombstone(c1, 30 + path, now, CellPath.create(ByteBufferUtil.bytes(path))));
        rb.addCell(BufferCell.expiring(c2, 40, RandomPartitionUpdates.TTL, now - RandomPartitionUpdates.TTL, ByteBufferUtil.EMPTY_BYTE_BUFFER, CellPath.create(ByteBufferUtil.bytes(5))));
        PartitionUpdate.Builder builder = BTreePartitionUpdate.FACTORY.builder(metadata, g.key(1), metadata.regularAndStaticColumns(), 1);
        builder.add(rb.build());

        Sample sample = new Sample(builder.build(), now);
        String message = sample.toString();
        Row row = Iterators.getOnlyElement(sample.rows().iterator());
        assertTrue(message, storesDeletedCells(row));
        checkRow(message, Iterators.getOnlyElement(sample.expectedRows().iterator()), row, now);

        assertEquals(message, 3, row.columnCount());
        assertEquals(message, 5, row.cellsCount());
        assertEquals(message, Arrays.asList(r1, c1, c2), Lists.newArrayList(row.columns()));
        ComplexColumnData complex = row.getComplexColumnData(c1);
        assertEquals(message, 3, complex.cellsCount());
        assertTrue(message, complex.complexDeletion().isLive());
        for (Cell<?> cell : complex)
        {
            assertTrue(message, cell.isTombstone());
            assertEquals(message, now, cell.localDeletionTime());
        }
        // The expired cell is a tombstone made when the cell was written.
        Cell<?> expired = row.getCell(c2, CellPath.create(ByteBufferUtil.bytes(5)));
        assertTrue(message, expired.isTombstone());
        assertEquals(message, 40, expired.timestamp());
        assertEquals(message, now - RandomPartitionUpdates.TTL, expired.localDeletionTime());
        assertNull(message, row.getCell(c2, CellPath.create(ByteBufferUtil.bytes(6))));

        // Nothing of the deleted cells is live.
        assertEquals(message, 1, Iterables.size(Iterables.filter(row.cells(), cell -> cell.isLive(now))));
        assertFalse(message, row.isEmptyAfterDeletion());
        Row onlyDeleted = row.filter(ColumnFilter.selection(RegularAndStaticColumns.of(c1)), metadata);
        assertFalse(message, onlyDeleted.isEmpty());
        assertTrue(message, onlyDeleted.isEmptyAfterDeletion());
        assertEquals(message, 1, onlyDeleted.columnCount());
        assertEquals(message, LivenessInfo.EMPTY, onlyDeleted.primaryKeyLivenessInfo());
    }

    /// The static row and rows that only have deleted cells must be found.
    @Test
    public void testRowsWithOnlyDeletedCells()
    {
        ColumnMetadata r1 = metadata.getColumn(ByteBufferUtil.bytes("r1"));
        ColumnMetadata s1 = metadata.getColumn(ByteBufferUtil.bytes("s1"));
        RandomPartitionUpdates g = new RandomPartitionUpdates(metadata, BTreePartitionUpdate.FACTORY, new Random(8), true);
        long now = RandomPartitionUpdates.NOW;

        PartitionUpdate.Builder builder = BTreePartitionUpdate.FACTORY.builder(metadata, g.key(1), metadata.regularAndStaticColumns(), 3);
        Row.Builder rb = BTreeRow.sortedBuilder();
        rb.newRow(Clustering.STATIC_CLUSTERING);
        rb.addCell(BufferCell.tombstone(s1, 5, now));
        builder.add(rb.build());
        for (int ck = 1; ck <= 2; ++ck)
        {
            rb.newRow(g.clustering(ck, ck));
            rb.addCell(BufferCell.tombstone(r1, 30 + ck, now));
            builder.add(rb.build());
        }

        Sample sample = new Sample(builder.build(), now);
        String message = sample.toString();
        List<Row> rows = sample.rows();
        assertEquals(message, 3, rows.size());
        for (Row row : rows)
        {
            assertTrue(message, storesDeletedCells(row));
            assertFalse(message, row.isEmpty());
            assertTrue(message, row.isEmptyAfterDeletion());
            assertEquals(message, 1, row.columnCount());
            assertEquals(message, 1, row.cellsCount());
            assertTrue(message, Iterables.getOnlyElement(row.cells()).isTombstone());
        }
        assertEquals(message, 5, sample.partition.staticRow().getCell(s1).timestamp());
        assertEquals(message, 32, sample.partition.getRow(g.clustering(2, 2)).getCell(r1).timestamp());
        assertEquals(message, 2, Iterators.size(sample.partition.rowIterator()));
        assertEquals(message, 2, Iterators.size(sample.partition.unfilteredIterator()));
    }
}
