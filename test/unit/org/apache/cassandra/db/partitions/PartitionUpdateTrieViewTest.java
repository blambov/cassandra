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
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.stream.Collectors;

import com.google.common.base.Predicates;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringBound;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIteratorSerializer;
import org.apache.cassandra.db.tries.BasicCursorWalks;
import org.apache.cassandra.db.tries.BasicCursorWalks.Step;
import org.apache.cassandra.db.tries.BasicDeletionAwareTrie;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrie;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrieWriter;
import org.apache.cassandra.db.tries.TrieUtil;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/// Tests that [PartitionUpdateTrieView] presents the same trie as the conversion of the update to trie form.
@RunWith(Parameterized.class)
public class PartitionUpdateTrieViewTest
{
    private static final long NOW = 1_000_000;
    private static final int TTL = 100;
    private static final int ITERATIONS = 3000;

    @Parameterized.Parameter(0)
    public PartitionUpdate.Factory factory;

    @Parameterized.Parameters(name = "{0}")
    public static List<Object[]> factories()
    {
        return Arrays.asList(new Object[] { BTreePartitionUpdate.FACTORY },
                             new Object[] { TriePartitionUpdateStage2.FACTORY });
    }

    static TableMetadata metadata;

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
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
        // Note: RandomPartitionUpdates expects this layout (see RandomPartitionUpdates.TABLE_COLUMNS).
    }

    /// Random updates where deletions may have the same deletion times. In such cases the kinds of the deletions
    /// can differ, which the comparison ignores.
    @Test
    public void testRandomUpdates()
    {
        testRandomUpdates(new Random(1), false);
    }

    /// Random updates where all deletion times are distinct. The deletion kinds must match.
    @Test
    public void testRandomUpdatesDistinctDeletions()
    {
        testRandomUpdates(new Random(2), true);
    }

    private void testRandomUpdates(Random rand, boolean distinctDeletions)
    {
        for (int i = 0; i < ITERATIONS; ++i)
        {
            RandomPartitionUpdates generator = new RandomPartitionUpdates(metadata, factory, rand, distinctDeletions);
            PartitionUpdate update = generator.update();
            compare(update, true);
            compareWritten(update);
        }
    }

    @Test
    public void testExamples()
    {
        RandomPartitionUpdates g = new RandomPartitionUpdates(metadata, factory, new Random(3), true);
        DecoratedKey key = g.key(1);
        ColumnMetadata r1 = metadata.getColumn(ByteBufferUtil.bytes("r1"));
        ColumnMetadata c1 = metadata.getColumn(ByteBufferUtil.bytes("c1"));

        // A row with a complex deletion inside a range tombstone inside a partition deletion.
        PartitionUpdate.Builder builder = factory.builder(metadata, key, metadata.regularAndStaticColumns(), 4);
        builder.addPartitionDeletion(DeletionTime.build(10, NOW));
        builder.add(new RangeTombstone(Slice.make(ClusteringBound.inclusiveStartOf(g.clustering(1)),
                                                  ClusteringBound.inclusiveEndOf(g.clustering(5))),
                                       DeletionTime.build(20, NOW)));
        Row.Builder rb = BTreeRow.sortedBuilder();
        rb.newRow(g.clustering(3, 3));
        rb.addRowDeletion(Row.Deletion.regular(DeletionTime.build(25, NOW)));
        rb.addCell(BufferCell.live(r1, 30, ByteBufferUtil.bytes(1)));
        rb.addComplexDeletion(c1, DeletionTime.build(28, NOW));
        rb.addCell(BufferCell.live(c1, 29, ByteBufferUtil.EMPTY_BYTE_BUFFER, CellPath.create(ByteBufferUtil.bytes(1))));
        rb.addCell(BufferCell.live(c1, 27, ByteBufferUtil.EMPTY_BYTE_BUFFER, CellPath.create(ByteBufferUtil.bytes(2))));
        builder.add(rb.build());
        PartitionUpdate update = builder.build();
        compare(update, true);
    }

    /// Updates that the factories make without collecting statistics (the b-tree factory gives a partition deletion
    /// and a single row `EncodingStats.NO_STATS`) can still have deletions, and the view must root a deletion branch
    /// for them.
    @Test
    public void testUpdatesWithoutCollectedStats()
    {
        for (PartitionUpdate update : updatesWithoutCollectedStats(metadata, factory))
            compare(update, true);
    }

    /// Once serialized and deserialized (by another node, commit log replay, hints or the batchlog), updates made without
    /// collecting statistics carry a copy of `EncodingStats.NO_STATS` rather than the constant itself.
    @Test
    public void testDeserializedUpdatesWithoutCollectedStats() throws IOException
    {
        for (PartitionUpdate update : updatesWithoutCollectedStats(metadata, factory))
        {
            PartitionUpdate deserialized = roundTrip(update, factory);
            compare(deserialized, true);
        }
    }

    /// A partition deletion, a row deletion and a complex deletion in updates that the factory makes without collecting
    /// statistics (the b-tree factory gives all of them `EncodingStats.NO_STATS`, the stage 2 factory the first).
    static List<PartitionUpdate> updatesWithoutCollectedStats(TableMetadata metadata, PartitionUpdate.Factory factory)
    {
        RandomPartitionUpdates g = new RandomPartitionUpdates(metadata, factory, new Random(4), true);
        DecoratedKey key = g.key(1);
        ColumnMetadata r1 = metadata.getColumn(ByteBufferUtil.bytes("r1"));
        ColumnMetadata c1 = metadata.getColumn(ByteBufferUtil.bytes("c1"));
        List<PartitionUpdate> updates = new ArrayList<>();

        updates.add(factory.fullPartitionDelete(metadata, key, 10, NOW));

        Row.Builder rb = BTreeRow.sortedBuilder();
        rb.newRow(g.clustering(1, 2));
        rb.addRowDeletion(Row.Deletion.regular(DeletionTime.build(20, NOW)));
        updates.add(factory.singleRowUpdate(metadata, key, rb.build()));

        rb = BTreeRow.sortedBuilder();
        rb.newRow(g.clustering(1, 3));
        rb.addCell(BufferCell.live(r1, 30, ByteBufferUtil.bytes(1)));
        rb.addComplexDeletion(c1, DeletionTime.build(28, NOW));
        updates.add(factory.singleRowUpdate(metadata, key, rb.build()));
        return updates;
    }

    /// Serializes the update in the b-tree encoding and deserializes it with the given factory, as
    /// `PartitionUpdate.serializer` does with the table's factory.
    static PartitionUpdate roundTrip(PartitionUpdate update, PartitionUpdate.Factory factory) throws IOException
    {
        int version = MessagingService.current_version;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            try (UnfilteredRowIterator iterator = update.unfilteredIterator())
            {
                UnfilteredRowIteratorSerializer.serializer.serialize(iterator, null, out, version, update.rowCount());
            }
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false);
                 UnfilteredRowIterator iterator = UnfilteredRowIteratorSerializer.serializer.deserialize(in, version, update.metadata(), null, DeserializationHelper.Flag.LOCAL))
            {
                return factory.fromIterator(iterator);
            }
        }
    }

    /// Random updates that also have cell tombstones and expiring cells and liveness. The view takes these as possible
    /// deletions, and can root deletion branches and place row markers for them that the conversion does not; leaving
    /// these out, the two must present the same.
    @Test
    public void testRandomUpdatesWithExpiringCellsAndTombstones()
    {
        Random rand = new Random(5);
        for (int i = 0; i < ITERATIONS; ++i)
        {
            RandomPartitionUpdates generator = new RandomPartitionUpdates(metadata, factory, rand, true, true);
            PartitionUpdate update = generator.update();
            List<Step> expected = filterOutUnproductive(BasicCursorWalks.walk(TriePartitionUpdate.asMergableTrie(update).basicCursor()), false);
            List<Step> actual = filterOutUnproductive(BasicCursorWalks.walk(PartitionUpdateTrieView.of(update).basicCursor()), false);
            assertEquals(String.format("Mismatch for %s:\nexpected\n%s\nactual\n%s", update, toString(expected), toString(actual)),
                         expected, actual);
        }
    }

    /// Random updates with cell tombstones and cells that expire around the time for which the view is asked to place
    /// the deleted cells in the deletion branch. Deletions can have the timestamps of cells, so that some of the
    /// deleted cells are shadowed, and others are enclosed by a deletion that does not shadow them.
    @Test
    public void testRandomUpdatesWithDeletedCellsAsDeletions()
    {
        testRandomUpdatesWithDeletedCellsAsDeletions(new Random(6), false);
    }

    /// As above with deletions that shadow every cell they enclose. The deletion kinds must match.
    @Test
    public void testRandomUpdatesWithDeletedCellsAsDeletionsDistinctDeletions()
    {
        testRandomUpdatesWithDeletedCellsAsDeletions(new Random(7), true);
    }

    private void testRandomUpdatesWithDeletedCellsAsDeletions(Random rand, boolean distinctDeletions)
    {
        int deletedCells = 0;
        int enclosedDeletedCells = 0;
        int liveExpiringCells = 0;
        for (int i = 0; i < ITERATIONS; ++i)
        {
            RandomPartitionUpdates generator = new RandomPartitionUpdates(metadata, factory, rand, distinctDeletions, true).withExpirationSpread(2);
            PartitionUpdate update = generator.update();
            // From before the first of the expirations to after the last.
            long nowInSeconds = RandomPartitionUpdates.EXPIRATION - 3 + rand.nextInt(7);
            List<Step> expected = compareWithDeletedCells(update, nowInSeconds, distinctDeletions);
            compareWrittenWithDeletedCells(update, nowInSeconds, expected);

            for (Step step : expected)
            {
                if (step.content instanceof CellData && ((CellData<?, ?>) step.content).isExpiring())
                    ++liveExpiringCells;
                if (!(step.deletion instanceof TrieTombstoneMarker))
                    continue;
                TrieTombstoneMarker marker = (TrieTombstoneMarker) step.deletion;
                if (marker.cellDeletion() == null)
                    continue;
                ++deletedCells;
                if (marker.leftDeletion() != null)
                    ++enclosedDeletedCells;
            }
        }
        // Make sure the test covers what it is meant to.
        assertTrue("Deleted cells: " + deletedCells, deletedCells > ITERATIONS / 4);
        assertTrue("Live expiring cells: " + liveExpiringCells, liveExpiringCells > ITERATIONS / 10);
        if (!distinctDeletions)
            assertTrue("Deleted cells under a deletion: " + enclosedDeletedCells, enclosedDeletedCells > ITERATIONS / 10);
    }

    @Test
    public void testDeletedCellsAsDeletionsExamples()
    {
        RandomPartitionUpdates g = new RandomPartitionUpdates(metadata, factory, new Random(8), true);
        DecoratedKey key = g.key(1);
        ColumnMetadata r1 = metadata.getColumn(ByteBufferUtil.bytes("r1"));
        ColumnMetadata r2 = metadata.getColumn(ByteBufferUtil.bytes("r2"));
        ColumnMetadata c1 = metadata.getColumn(ByteBufferUtil.bytes("c1"));
        ColumnMetadata c2 = metadata.getColumn(ByteBufferUtil.bytes("c2"));
        ColumnMetadata s1 = metadata.getColumn(ByteBufferUtil.bytes("s1"));

        PartitionUpdate.Builder builder = factory.builder(metadata, key, metadata.regularAndStaticColumns(), 4);
        builder.add(new RangeTombstone(Slice.make(ClusteringBound.inclusiveStartOf(g.clustering(1)),
                                                  ClusteringBound.inclusiveEndOf(g.clustering(5))),
                                       DeletionTime.build(20, NOW)));
        Row.Builder rb = BTreeRow.sortedBuilder();
        rb.newRow(Clustering.STATIC_CLUSTERING);
        rb.addCell(BufferCell.tombstone(s1, 5, NOW));
        builder.add(rb.build());

        // A row with nothing deleted or expired.
        rb.newRow(g.clustering(0, 1));
        rb.addCell(BufferCell.live(r1, 30, ByteBufferUtil.bytes(1)));
        rb.addCell(expiring(r2, 30, NOW + 50, ByteBufferUtil.bytes("live"), null));
        builder.add(rb.build());

        // A row inside the range tombstone, with tombstones and expired cells that it shadows and ones that it
        // does not, and a complex deletion.
        rb.newRow(g.clustering(3, 3));
        rb.addCell(BufferCell.tombstone(r1, 30, NOW));
        rb.addCell(expiring(r2, 15, NOW - 50, ByteBufferUtil.bytes("shadowed"), null));
        rb.addComplexDeletion(c1, DeletionTime.build(28, NOW));
        rb.addCell(BufferCell.tombstone(c1, 29, NOW, CellPath.create(ByteBufferUtil.bytes(1))));
        rb.addCell(BufferCell.tombstone(c1, 27, NOW, CellPath.create(ByteBufferUtil.bytes(2))));
        rb.addCell(BufferCell.live(c1, 31, ByteBufferUtil.EMPTY_BYTE_BUFFER, CellPath.create(ByteBufferUtil.bytes(3))));
        rb.addCell(expiring(c2, 32, NOW - 50, ByteBufferUtil.EMPTY_BYTE_BUFFER, CellPath.create(ByteBufferUtil.bytes(4))));
        builder.add(rb.build());

        // A row whose cells are all deleted.
        rb.newRow(g.clustering(7, 0));
        rb.addCell(BufferCell.tombstone(r1, 30, NOW));
        rb.addCell(expiring(r2, 31, NOW, ByteBufferUtil.bytes("expired"), null));
        builder.add(rb.build());
        PartitionUpdate update = builder.build();

        List<Step> steps = compareWithDeletedCells(update, NOW, true);
        compareWrittenWithDeletedCells(update, NOW, steps);

        // 6 deleted cells remain: 1 in the static row, 3 in the second of the others and 2 in the third. 3 cells are live.
        assertEquals(toString(steps), 6, steps.stream().filter(s -> s.deletion != null && ((TrieTombstoneMarker) s.deletion).cellDeletion() != null).count());
        assertEquals(toString(steps), 3, steps.stream().filter(s -> s.content instanceof CellData).count());
        // An expired cell is deleted at the time it was written.
        assertTrue(toString(steps),
                   steps.stream().anyMatch(s -> s.deletion != null && DeletionTime.build(31, NOW - TTL).equals(((TrieTombstoneMarker) s.deletion).cellDeletion())));
        // Only the rows with live cells still have something in the live branch.
        assertEquals(toString(steps), 2, steps.stream().filter(s -> s.content instanceof LivenessInfo).count());
    }

    /// A tombstone made by a node whose clock is ahead has a local deletion time that is later than the time given to
    /// the view. The view must still take it as a deletion.
    @Test
    public void testDeletedCellsAsDeletionsWithLaterLocalDeletionTime()
    {
        RandomPartitionUpdates g = new RandomPartitionUpdates(metadata, factory, new Random(9), true);
        ColumnMetadata r1 = metadata.getColumn(ByteBufferUtil.bytes("r1"));
        ColumnMetadata r2 = metadata.getColumn(ByteBufferUtil.bytes("r2"));
        ColumnMetadata c1 = metadata.getColumn(ByteBufferUtil.bytes("c1"));

        Row.Builder rb = BTreeRow.sortedBuilder();
        rb.newRow(g.clustering(1, 2));
        rb.addCell(BufferCell.tombstone(r1, 30, NOW + 10));
        // This one is live at NOW, and so it is with it that the statistics say nothing has been deleted by then.
        rb.addCell(expiring(r2, 30, NOW + 5, ByteBufferUtil.bytes("live"), null));
        PartitionUpdate.Builder builder = factory.builder(metadata, g.key(1), metadata.regularAndStaticColumns(), 1);
        builder.add(rb.build());
        PartitionUpdate update = builder.build();
        assertTrue(update.stats().minLocalDeletionTime > NOW);
        List<Step> steps = compareWithDeletedCells(update, NOW, true);
        assertEquals(toString(steps), 1, steps.stream().filter(s -> s.deletion != null && ((TrieTombstoneMarker) s.deletion).cellDeletion() != null).count());
        assertEquals(toString(steps), 1, steps.stream().filter(s -> s.content instanceof CellData).count());

        // Likewise for the other deletions.
        rb.newRow(g.clustering(1, 2));
        rb.addRowDeletion(Row.Deletion.regular(DeletionTime.build(20, NOW + 10)));
        rb.addCell(BufferCell.live(r1, 30, ByteBufferUtil.bytes(1)));
        rb.addComplexDeletion(c1, DeletionTime.build(28, NOW + 10));
        builder = factory.builder(metadata, g.key(1), metadata.regularAndStaticColumns(), 1);
        builder.addPartitionDeletion(DeletionTime.build(10, NOW + 10));
        builder.add(rb.build());
        update = builder.build();
        assertTrue(update.stats().minLocalDeletionTime > NOW);
        compareWithDeletedCells(update, NOW, true);
    }

    /// An update whose content is all still to expire has nothing for the deletion branch.
    @Test
    public void testDeletedCellsAsDeletionsWithNothingDeleted()
    {
        RandomPartitionUpdates g = new RandomPartitionUpdates(metadata, factory, new Random(10), true);
        ColumnMetadata r2 = metadata.getColumn(ByteBufferUtil.bytes("r2"));

        Row.Builder rb = BTreeRow.sortedBuilder();
        rb.newRow(g.clustering(1, 2));
        rb.addPrimaryKeyLivenessInfo(LivenessInfo.expiring(30, TTL, NOW));
        rb.addCell(expiring(r2, 30, NOW + 5, ByteBufferUtil.bytes("live"), null));
        PartitionUpdate.Builder builder = factory.builder(metadata, g.key(1), metadata.regularAndStaticColumns(), 1);
        builder.add(rb.build());
        PartitionUpdate update = builder.build();

        List<Step> steps = BasicCursorWalks.walk(PartitionUpdateTrieView.of(update, NOW).basicCursor());
        for (Step step : steps)
            assertNull(toString(steps), step.deletion);
        compareWithDeletedCells(update, NOW, true);

        // Once the cell has expired, it is a deletion.
        steps = compareWithDeletedCells(update, NOW + 5, true);
        assertEquals(toString(steps), 1, steps.stream().filter(s -> s.deletion != null && ((TrieTombstoneMarker) s.deletion).cellDeletion() != null).count());
        assertFalse(toString(steps), steps.stream().anyMatch(s -> s.content instanceof CellData));
    }

    /// A cell with the test's TTL that expires at the given time.
    private static Cell<?> expiring(ColumnMetadata column, long timestamp, long expirationTime, ByteBuffer value, CellPath path)
    {
        return BufferCell.expiring(column, timestamp, TTL, expirationTime - TTL, value, path);
    }

    /// Compares the view of the update that places the cells deleted at the given time in the deletion branch with what
    /// [#withDeletedCellsAsDeletions] makes of the update's trie form. Returns the latter.
    private List<Step> compareWithDeletedCells(PartitionUpdate update, long nowInSeconds, boolean checkKinds)
    {
        List<Step> expected = filterOutUnproductive(withDeletedCellsAsDeletions(BasicCursorWalks.walk(TriePartitionUpdate.asMergableTrie(update).basicCursor()),
                                                                                 nowInSeconds),
                                                    false);
        List<Step> actual = filterOutUnproductive(BasicCursorWalks.walk(PartitionUpdateTrieView.of(update, nowInSeconds).basicCursor()), false);
        String message = String.format("Mismatch at %d for %s:\nexpected\n%s\nactual\n%s",
                                       nowInSeconds, update, toString(expected), toString(actual));
        assertEquals(message, expected, actual);
        for (int i = 0; i < expected.size(); ++i)
        {
            TrieTombstoneMarker e = (TrieTombstoneMarker) expected.get(i).deletion;
            TrieTombstoneMarker a = (TrieTombstoneMarker) actual.get(i).deletion;
            if (e == null)
                continue;
            // Equality of markers does not look at the kinds.
            if (kind(e.pointDeletion()) != kind(a.pointDeletion()))
                fail("Kind mismatch at " + expected.get(i) + "\n" + message);
            if (checkKinds && (kind(e.leftDeletion()) != kind(a.leftDeletion()) ||
                               kind(e.rightDeletion()) != kind(a.rightDeletion())))
                fail("Kind mismatch at " + expected.get(i) + "\n" + message);
        }

        // Taking multiple steps must give the same positions.
        assertEquals(message, actual, filterOutUnproductive(BasicCursorWalks.walkMultiple(PartitionUpdateTrieView.of(update, nowInSeconds).basicCursor()), false));
        return expected;
    }

    /// Makes what the view must present when it is asked to place the cells deleted at the given time in the deletion
    /// branch out of the walk of the trie form of an update, where all cells are in the live branch.
    ///
    /// Each cell that is not live at the given time is replaced by a point deletion with the deletion that the
    /// preceding markers leave in effect as its sides, and the rows and complex columns where this is done are given
    /// row and column markers in the deletion branch if they do not already have them.
    private static List<Step> withDeletedCellsAsDeletions(List<Step> steps, long nowInSeconds)
    {
        List<Step> result = new ArrayList<>();
        TrieTombstoneMarker.Covering covering = null;
        int partitionRoot = -1;
        int rowRoot = -1;
        boolean rowGotDeletions = false;
        TrieTombstoneMarker.Covering coveringAtRowRoot = null;
        int columnRoot = -1;
        boolean columnGotDeletions = false;
        boolean anyDeletions = false;
        for (int i = 0; i <= steps.size(); ++i)
        {
            Step step = i < steps.size() ? steps.get(i) : null;
            if (columnRoot >= 0 && (step == null || !startsWith(step.path, result.get(columnRoot).path)))
            {
                // We have left the complex column.
                Step root = result.get(columnRoot);
                if (columnGotDeletions && root.deletion == null)
                {
                    // As for rows below, the marker shows the deletion that encloses the column on both sides.
                    TrieTombstoneMarker marker = TrieTombstoneMarker.make(covering, covering, TrieTombstoneMarker.LevelMarker.COLUMN);
                    result.set(columnRoot, new Step(root.path, false, false, root.content, marker));
                    result.add(new Step(root.path, true, false, null, marker));
                }
                columnRoot = -1;
            }
            if (rowRoot >= 0 && (step == null || !startsWith(step.path, result.get(rowRoot).path)))
            {
                // We have left the row.
                Step root = result.get(rowRoot);
                if (rowGotDeletions && root.deletion == null)
                {
                    // A row marker without a deletion of the row shows the deletion that encloses the row on both sides.
                    assert covering == coveringAtRowRoot;
                    TrieTombstoneMarker marker = TrieTombstoneMarker.make(covering, covering, TrieTombstoneMarker.LevelMarker.ROW);
                    result.set(rowRoot, new Step(root.path, false, false, root.content, marker));
                    result.add(new Step(root.path, true, false, null, marker));
                }
                rowRoot = -1;
            }
            if (step == null)
                break;

            TrieTombstoneMarker marker = (TrieTombstoneMarker) step.deletion;
            if (TrieBackedPartition.isPartitionBoundary(step.content))
                partitionRoot = result.size();
            else if (!step.onReturnPath && TrieBackedPartition.rowMarker(step.content, marker) != null)
            {
                rowRoot = result.size();
                rowGotDeletions = false;
                coveringAtRowRoot = covering;
            }
            else if (step.content == TrieBackedRow.COMPLEX_COLUMN_MARKER)
            {
                // A complex column that has cells. One that only has a complex deletion already has its markers.
                columnRoot = result.size();
                columnGotDeletions = false;
            }

            if (marker != null)
            {
                anyDeletions = true;
                covering = marker.rightDeletion();
            }

            if (step.content instanceof CellData && !((CellData<?, ?>) step.content).isLive(nowInSeconds))
            {
                CellData<?, ?> cell = (CellData<?, ?>) step.content;
                assertNull(marker);
                assertTrue(rowRoot >= 0);
                long localDeletionTime = cell.isTombstone() ? cell.localDeletionTime() : cell.localDeletionTime() - cell.ttl();
                step = new Step(step.path, false, false, null, TrieTombstoneMarker.cellDeletion(cell.timestamp(), localDeletionTime, covering));
                rowGotDeletions = true;
                columnGotDeletions = true;
                anyDeletions = true;
            }
            result.add(step);
        }

        if (anyDeletions)
        {
            // The deletion branch is rooted at the partition.
            Step root = result.get(partitionRoot);
            result.set(partitionRoot, new Step(root.path, false, true, root.content, root.deletion));
        }
        return result;
    }

    private static boolean startsWith(byte[] path, byte[] prefix)
    {
        return path.length >= prefix.length && Arrays.equals(path, 0, prefix.length, prefix, 0, prefix.length);
    }

    /// The view with the deleted cells in the deletion branch must read back the same after being written in the
    /// on-disk trie format.
    private void compareWrittenWithDeletedCells(PartitionUpdate update, long nowInSeconds, List<Step> expected)
    {
        for (TrieUtil.OnDiskWriterKind kind : Arrays.asList(TrieUtil.IMMEDIATE_FORWARD, TrieUtil.pageAwareForward(64)))
        {
            List<Step> read = filterOutUnproductive(writeAndWalk(PartitionUpdateTrieView.of(update, nowInSeconds), kind), false);
            assertEquals(String.format("%s at %d: %s\nexpected\n%s\nactual\n%s", kind, nowInSeconds, update, toString(expected), toString(read)),
                         expected, read);
        }
    }

    private void compare(PartitionUpdate update, boolean checkKinds)
    {
        List<Step> expected = BasicCursorWalks.walk(TriePartitionUpdate.asMergableTrie(update).basicCursor());
        List<Step> actual = filterOutUnproductive(BasicCursorWalks.walk(PartitionUpdateTrieView.of(update).basicCursor()));
        String message = String.format("Mismatch for %s:\nexpected\n%s\nactual\n%s",
                                       update, toString(expected), toString(actual));
        assertEquals(message, expected, actual);
        if (checkKinds)
        {
            for (int i = 0; i < expected.size(); ++i)
            {
                TrieTombstoneMarker e = (TrieTombstoneMarker) expected.get(i).deletion;
                TrieTombstoneMarker a = (TrieTombstoneMarker) actual.get(i).deletion;
                if (e != null && (kind(e.leftDeletion()) != kind(a.leftDeletion()) ||
                                  kind(e.rightDeletion()) != kind(a.rightDeletion())))
                    fail("Kind mismatch at " + expected.get(i) + "\n" + message);
            }
        }

        // Taking multiple steps must give the same positions.
        assertEquals(message, actual, filterOutUnproductive(BasicCursorWalks.walkMultiple(PartitionUpdateTrieView.of(update).basicCursor())));
    }

    /// The view written in the on-disk trie format must read back with the content of the conversion.
    private void compareWritten(PartitionUpdate update)
    {
        compareWritten(update, TrieUtil.IMMEDIATE_FORWARD);
        compareWritten(update, TrieUtil.pageAwareForward(64));
    }

    private void compareWritten(PartitionUpdate update, TrieUtil.OnDiskWriterKind kind)
    {
        // The markers that the view has and the conversion does not (see compare) are written with the rest.
        assertEquals(kind + ": " + update,
                     BasicCursorWalks.walk(TriePartitionUpdate.asMergableTrie(update).basicCursor()),
                     filterOutUnproductive(writeAndWalk(PartitionUpdateTrieView.of(update), kind)));
    }

    /// Writes the given view in the on-disk trie format, and returns the walk of the trie read back.
    private static List<Step> writeAndWalk(BasicDeletionAwareTrie<Object, TrieTombstoneMarker> view, TrieUtil.OnDiskWriterKind kind)
    {
        // Content is written as its index in this list.
        List<Object> written = new ArrayList<>();
        try (DataOutputBuffer out = kind.newOutput())
        {
            long root = OnDiskDeletionAwareTrieWriter.<Object, TrieTombstoneMarker>write(view,
                                                                                         (o, content) -> writeIndexed(o, content, written),
                                                                                         (o, marker) -> writeIndexed(o, marker, written),
                                                                                         out,
                                                                                         kind.nodeWriterType);
            OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> read =
                OnDiskDeletionAwareTrie.open(out.asNewBuffer(),
                                             (in, length) -> written.get(in.readInt()),
                                             (in, length) -> (TrieTombstoneMarker) written.get(in.readInt()),
                                             TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                             kind.childOrder(),
                                             root);
            return BasicCursorWalks.walk(read.basicCursor());
        }
        catch (IOException e)
        {
            throw new AssertionError(e);
        }
    }

    private static void writeIndexed(DataOutputPlus out, Object content, List<Object> written) throws IOException
    {
        out.writeInt(written.size());
        written.add(content);
    }

    List<Step> filterOutUnproductive(List<Step> data)
    {
        return filterOutUnproductive(data, true);
    }

    List<Step> filterOutUnproductive(List<Step> data, boolean keepBranches)
    {
        return data.stream().map(s -> BasicCursorWalks.filterUnproductive(s, data, keepBranches)).filter(Predicates.notNull()).collect(Collectors.toList());
    }

    private static TrieTombstoneMarker.Kind kind(TrieTombstoneMarker.Covering covering)
    {
        return covering != null ? covering.deletionKind() : null;
    }

    private static String toString(List<Step> steps)
    {
        return steps.stream().map(Step::toString).collect(Collectors.joining("\n"));
    }
}
