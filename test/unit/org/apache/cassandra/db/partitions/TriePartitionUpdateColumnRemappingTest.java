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
import java.util.Iterator;
import java.util.List;
import java.util.Random;
import java.util.function.UnaryOperator;

import com.google.common.collect.Iterators;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.agrona.collections.Object2IntHashMap;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.InMemoryDeletionAwareTrie;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrie;
import org.apache.cassandra.db.tries.TransitionMap;
import org.apache.cassandra.db.tries.TrieUtil;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/// Tests of presenting a trie partition update with the column numbering of other metadata without rebuilding it
/// ([TriePartitionUpdate#withColumnIndexes], [TrieBackedRow#withColumnIndexes]), which is done by remapping the
/// transitions that select the columns in its trie ([DeletionAwareTrie#remapTransitionsBelow]) when the change in the
/// numbering permits.
///
/// Each test makes random updates for a table, changes the table's columns, and compares the updates presented with
/// the new numbering with the same content built for the new metadata from scratch. The tests also say whether the
/// change is expected to be one that can be done by remapping.
@RunWith(Parameterized.class)
public class TriePartitionUpdateColumnRemappingTest
{
    static final int VERSION = MessagingService.VERSION_DS_21;
    static final int UPDATES = 60;

    /// What the result of renumbering is expected to be.
    enum Result
    {
        /// A view of the source's trie with the column indexes replaced.
        VIEW,
        /// The source's trie itself, when none of the indexes of the update's columns changes.
        SAME_TRIE,
        /// A new trie, built from the rows of the source. This is done when the indexes of one of the two kinds of
        /// rows cannot be replaced by remapping; the rows of the other kind are still views of the source's.
        REBUILT
    }

    /// A change of the columns of the table, with what is to replace the column indexes of the static row and of the
    /// other rows (null if they cannot be replaced by remapping). The table's regular columns are `r1, r2, c1, c2`,
    /// numbered in that order (simple ones first), and its static ones `s1, ss`.
    enum SchemaChange
    {
        /// `r1, r2, z, c1, c2`
        SIMPLE_COLUMN_BEFORE_COLLECTIONS(map(0, 1), map(0, 1, 3, 4),
                                         builder -> builder.addRegularColumn("z", Int32Type.instance)),
        /// `r1, r2, c0, c1, c2`
        COLLECTION_BEFORE_OTHERS(map(0, 1), map(0, 1, 3, 4),
                                 builder -> builder.addRegularColumn("c0", SetType.getInstance(Int32Type.instance, true))),
        /// `a, r1, r2, c1, c2` and `a_s, s1, ss`
        REGULAR_AND_STATIC_COLUMNS_FIRST(map(1, 2), map(1, 2, 3, 4),
                                         builder -> builder.addRegularColumn("a", Int32Type.instance)
                                                           .addStaticColumn("a_s", Int32Type.instance)),
        /// `a, b, r1, r15, r2, z, c1, c15, c2` and `a_s, b_s, s1, s2, ss`, which leaves spaces between the columns.
        SEVERAL_REGULAR_AND_STATIC_COLUMNS(map(2, 4), map(2, 4, 6, 8),
                                           builder -> builder.addRegularColumn("a", Int32Type.instance)
                                                             .addStaticColumn("a_s", Int32Type.instance)
                                                             .addRegularColumn("b", UTF8Type.instance)
                                                             .addStaticColumn("b_s", UTF8Type.instance)
                                                             .addStaticColumn("s2", Int32Type.instance)
                                                             .addRegularColumn("r15", Int32Type.instance)
                                                             .addRegularColumn("c15", SetType.getInstance(Int32Type.instance, true))
                                                             .addRegularColumn("z", Int32Type.instance)),
        /// `a, r1, r2, c1, c2`, where the regular column `r1` moves from 0 to 1 and the static `s1` stays at 0. The
        /// static row has what any other row has at its root, and can only be given its own map because of its key.
        REGULAR_COLUMN_FIRST(map(0, 1), map(1, 2, 3, 4),
                             builder -> builder.addRegularColumn("a", Int32Type.instance)),
        /// `a_s, s1, ss`, as above with the static columns the ones that move.
        STATIC_COLUMN_FIRST(map(1, 2), map(0, 1, 2, 3),
                            builder -> builder.addStaticColumn("a_s", Int32Type.instance)),
        /// `a, r1, r2, c1, c2` and `s0, s1, s2, ss`, where the two kinds of rows need different replacements for both
        /// of the indexes that they have in common.
        REGULAR_AND_STATIC_COLUMNS_MOVED_DIFFERENTLY(map(1, 3), map(1, 2, 3, 4),
                                                     builder -> builder.addRegularColumn("a", Int32Type.instance)
                                                                       .addStaticColumn("s0", Int32Type.instance)
                                                                       .addStaticColumn("s2", Int32Type.instance)),
        /// `r1, r2, c1, c2, c9` and `s1, ss, st`, where no column of the update moves.
        COLUMNS_LAST(map(0, 1), map(0, 1, 2, 3),
                     builder -> builder.addRegularColumn("c9", SetType.getInstance(Int32Type.instance, true))
                                       .addStaticColumn("st", SetType.getInstance(Int32Type.instance, true))),
        /// Enough columns for the indexes of the collections to need two bytes, which remapping does not support.
        COLLECTIONS_PAST_SINGLE_BYTE_INDEXES(map(0, 1), null,
                                             builder -> addRegularColumns(builder, "z", 130)),
        /// As above, for all the columns.
        ALL_PAST_SINGLE_BYTE_INDEXES(map(0, 1), null,
                                     builder -> addRegularColumns(builder, "a", 130)),
        /// The highest index that a single byte holds.
        COLLECTIONS_AT_LAST_SINGLE_BYTE_INDEXES(map(0, 1), map(0, 1, 126, 127),
                                                builder -> addRegularColumns(builder, "z", 124));

        final TransitionMap staticRemapping;
        final TransitionMap regularRemapping;
        final Result expectedResult;
        final UnaryOperator<TableMetadata.Builder> change;

        SchemaChange(TransitionMap staticRemapping, TransitionMap regularRemapping, UnaryOperator<TableMetadata.Builder> change)
        {
            this.staticRemapping = staticRemapping;
            this.regularRemapping = regularRemapping;
            this.expectedResult = staticRemapping == null || regularRemapping == null ? Result.REBUILT
                                  : staticRemapping.isIdentity() && regularRemapping.isIdentity() ? Result.SAME_TRIE
                                                                                                  : Result.VIEW;
            this.change = change;
        }

        static TransitionMap map(int... map)
        {
            return TransitionMap.of(map);
        }

        static TableMetadata.Builder addRegularColumns(TableMetadata.Builder builder, String prefix, int count)
        {
            for (int i = 0; i < count; ++i)
                builder.addRegularColumn(String.format("%s%03d", prefix, i), Int32Type.instance);
            return builder;
        }
    }

    @Parameterized.Parameters(name = "{0}")
    public static List<Object[]> parameters()
    {
        List<Object[]> parameters = new ArrayList<>();
        for (SchemaChange change : SchemaChange.values())
            parameters.add(new Object[]{ change });
        return parameters;
    }

    @Parameterized.Parameter(0)
    public SchemaChange schemaChange;

    static TableMetadata before;

    @BeforeClass
    public static void setUp()
    {
        CassandraRelevantProperties.TRIE_DEBUG.setBoolean(true);
        DatabaseDescriptor.daemonInitialization();
        // Note: RandomPartitionUpdates expects this layout (see RandomPartitionUpdates.TABLE_COLUMNS).
        before = TableMetadata.builder("ks", "tbl")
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

    TableMetadata after()
    {
        return schemaChange.change.apply(before.unbuild()).build();
    }

    static Object2IntHashMap<ColumnIdentifier> staticIds(TableMetadata metadata)
    {
        return TrieBackedRow.columnIdsMap(metadata.regularAndStaticColumns().statics);
    }

    static Object2IntHashMap<ColumnIdentifier> regularIds(TableMetadata metadata)
    {
        return TrieBackedRow.columnIdsMap(metadata.regularAndStaticColumns().regulars);
    }

    static TriePartitionUpdate withColumnIndexes(TriePartitionUpdate source, TableMetadata after)
    {
        return TriePartitionUpdate.withColumnIndexes(source, after, staticIds(before), regularIds(before));
    }

    static Result resultOf(TriePartitionUpdate source, TriePartitionUpdate renumbered)
    {
        if (renumbered.trie == source.trie)
            return Result.SAME_TRIE;
        return renumbered.trie instanceof InMemoryDeletionAwareTrie ? Result.REBUILT : Result.VIEW;
    }

    /// The content of the given update, which was made with the metadata from before the schema change, built from
    /// scratch as an update of the changed table.
    static TriePartitionUpdate rebuilt(PartitionUpdate update, TableMetadata after)
    {
        return rebuilt(update, update.columns(), after);
    }

    /// As above, listing the given columns as the ones of the update.
    static TriePartitionUpdate rebuilt(PartitionUpdate update, RegularAndStaticColumns listedColumns, TableMetadata after)
    {
        // The rows must be ones that are built again for the new metadata. A trie row is taken as it is.
        assertTrue(update instanceof BTreePartitionUpdate);
        RegularAndStaticColumns.Builder columns = RegularAndStaticColumns.builder();
        for (ColumnMetadata column : listedColumns)
            columns.add(after.getColumn(column.name));
        PartitionUpdate.Builder builder = TriePartitionUpdate.FACTORY.builder(after, update.partitionKey(), columns.build(), 4);
        builder.addPartitionDeletion(update.partitionLevelDeletion());
        for (Iterator<RangeTombstone> it = update.deletionInfo().rangeIterator(false); it.hasNext();)
            builder.add(it.next());
        if (!update.staticRow().isEmpty())
            builder.add(update.staticRow());
        for (Row row : update.rows())
            builder.add(row);
        return (TriePartitionUpdate) builder.build();
    }

    /// The update as a node reads it: its trie is the serialized form, read in place.
    static TriePartitionUpdate writtenAndRead(TriePartitionUpdate update, TableMetadata metadata) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            TriePartitionUpdateSerializer.serialize(update, out, VERSION);
            try (DataInputBuffer in = new DataInputBuffer(out.toByteArray()))
            {
                return TriePartitionUpdateSerializer.deserialize(in, VERSION, DeserializationHelper.Flag.FROM_REMOTE, metadata);
            }
        }
    }

    static PartitionUpdate randomUpdate(long seed)
    {
        Random rand = new Random(seed);
        return new RandomPartitionUpdates(before, BTreePartitionUpdate.FACTORY, rand, rand.nextBoolean(), rand.nextBoolean()).update();
    }

    interface UpdateTest
    {
        void run(PartitionUpdate update) throws Exception;
    }

    static void forRandomUpdates(UpdateTest test) throws Exception
    {
        for (long seed = 0; seed < UPDATES; ++seed)
        {
            try
            {
                test.run(randomUpdate(seed));
            }
            catch (Throwable t)
            {
                throw new AssertionError("Failed with seed " + seed, t);
            }
        }
    }

    static List<Unfiltered> unfiltereds(TriePartitionUpdate update, TableMetadata metadata, boolean reversed)
    {
        try (UnfilteredRowIterator iterator = update.unfilteredIterator(ColumnFilter.all(metadata), Slices.ALL, reversed))
        {
            List<Unfiltered> result = new ArrayList<>();
            Iterators.addAll(result, iterator);
            return result;
        }
    }

    /// Checks everything that reads of an update use: the equality of all its rows and deletions with the expected
    /// update's, in both directions, and the lookups of rows, columns and cells by the keys that the new numbering
    /// gives them.
    static void assertReadsAs(TriePartitionUpdate expected, TriePartitionUpdate actual, TableMetadata after)
    {
        assertEquals(expected, actual);
        assertSame(after, actual.metadata());
        assertEquals(expected.columns(), actual.columns());
        assertEquals(expected.partitionLevelDeletion(), actual.partitionLevelDeletion());
        assertEquals(expected.deletionInfo(), actual.deletionInfo());
        assertEquals(expected.staticRow(), actual.staticRow());
        assertEquals(expected.isEmpty(), actual.isEmpty());
        assertEquals(Iterators.size(expected.rowsIncludingStatic()), Iterators.size(actual.rowsIncludingStatic()));
        assertEquals(expected.lastRow(), actual.lastRow());
        for (boolean reversed : new boolean[]{ false, true })
            assertEquals(unfiltereds(expected, after, reversed), unfiltereds(actual, after, reversed));

        for (Iterator<Row> rows = expected.rowsIncludingStatic(); rows.hasNext();)
        {
            Row row = rows.next();
            Row actualRow = row.isStatic() ? actual.staticRow() : actual.getRow(row.clustering());
            assertNotNull(actualRow);
            assertEquals(row.columnCount(), actualRow.columnCount());
            for (ColumnData data : row)
            {
                ColumnMetadata column = after.getColumn(data.column().name);
                assertEquals(data, actualRow.getColumnData(column));
                if (column.isComplex())
                    for (Cell<?> cell : (ComplexColumnData) data)
                        assertEquals(cell, actualRow.getCell(column, cell.path()));
                else
                    assertEquals(data, actualRow.getCell(column));
            }
            // The columns of the new metadata that the row does not have, including the ones that now have the
            // indexes that the row's columns had.
            for (ColumnMetadata column : after.regularAndStaticColumns().columns(row.isStatic()))
                if (row.getColumnData(column) == null)
                    assertNull(column.toString(), actualRow.getColumnData(column));
        }
    }

    @Test
    public void testExpectedRemapping()
    {
        TableMetadata after = after();
        assertEquals(schemaChange.staticRemapping,
                     TrieBackedRow.columnIndexRemapping(before.staticColumns(), staticIds(before), staticIds(after)));
        assertEquals(schemaChange.regularRemapping,
                     TrieBackedRow.columnIndexRemapping(before.regularColumns(), regularIds(before), regularIds(after)));
    }

    /// The changes of indexes that can and cannot be made by remapping, for two columns given by their source and
    /// target indexes.
    @Test
    public void testRemappingOfGivenIndexes()
    {
        // The indexes below the first column's stay in place, and the ones between the two follow the first.
        assertEquals(TransitionMap.of(0, 2, 3, 5), remappingOf(1, 3, 2, 5));
        assertEquals(TransitionMap.of(0, 1, 2, 3), remappingOf(1, 3, 1, 3));
        assertEquals(TransitionMap.of(5, 6), remappingOf(0, 1, 5, 6));
        assertEquals(TransitionMap.of(0, 1, 2, 126, 127), remappingOf(3, 4, 126, 127));
        // No space for the index between the two.
        assertNull(remappingOf(1, 3, 2, 3));
        // Lower indexes, as when a column has been dropped, and indexes that pass each other.
        assertNull(remappingOf(1, 3, 0, 2));
        assertNull(remappingOf(1, 3, 1, 2));
        assertNull(remappingOf(1, 3, 5, 4));
        // Indexes that take more than a byte, in the source or in the target.
        assertNull(remappingOf(3, 4, 127, 128));
        assertNull(remappingOf(3, 128, 3, 128));
        // A column that the target does not have.
        Columns columns = Columns.from(Arrays.asList(before.getColumn(ByteBufferUtil.bytes("r1")), before.getColumn(ByteBufferUtil.bytes("c1"))));
        assertNull(TrieBackedRow.columnIndexRemapping(columns,
                                                      TrieBackedRow.columnIds(columns, new int[]{ 0, 1 }),
                                                      TrieBackedRow.columnIds(Columns.from(Arrays.asList(before.getColumn(ByteBufferUtil.bytes("c1")))), new int[]{ 1 })));
        // No columns at all.
        assertEquals(TransitionMap.of(), TrieBackedRow.columnIndexRemapping(Columns.NONE, staticIds(before), staticIds(before)));
    }

    static TransitionMap remappingOf(int firstSource, int secondSource, int firstTarget, int secondTarget)
    {
        Columns columns = Columns.from(Arrays.asList(before.getColumn(ByteBufferUtil.bytes("r1")), before.getColumn(ByteBufferUtil.bytes("c1"))));
        return TrieBackedRow.columnIndexRemapping(columns,
                                                  TrieBackedRow.columnIds(columns, new int[]{ firstSource, secondSource }),
                                                  TrieBackedRow.columnIds(columns, new int[]{ firstTarget, secondTarget }));
    }

    /// An update whose trie is in memory, as one made by this node before the schema change.
    @Test
    public void testUpdateInMemory() throws Exception
    {
        TableMetadata after = after();
        forRandomUpdates(update -> {
            TriePartitionUpdate source = TriePartitionUpdate.asTrieUpdate(update);
            TriePartitionUpdate expected = rebuilt(update, after);
            TriePartitionUpdate renumbered = withColumnIndexes(source, after);

            assertEquals(schemaChange.expectedResult, resultOf(source, renumbered));
            assertReadsAs(expected, renumbered, after);

            // The trie has what the one of the update built for the new metadata has, in the same places. This is
            // checked for what a memtable takes from it: an in-memory trie made by walking it.
            TrieUtil.assertTriesEqual(expected.trie, TriePartitionUpdate.copyToMemory(renumbered.trie));
            if (schemaChange.expectedResult != Result.REBUILT)
            {
                // Nothing was copied or counted again. (A rebuild counts the rows and tombstones as it adds them, which
                // does not always give what the source of the update counted.)
                assertEquals(source.unsharedHeapSize(), renumbered.unsharedHeapSize());
                assertEquals(source.dataSize(), renumbered.dataSize());
                assertEquals(source.operationCount(), renumbered.operationCount());
                assertEquals(source.affectedRowCount(), renumbered.affectedRowCount());
                assertSame(source.stats(), renumbered.stats());
            }
        });
    }

    /// An update read from its serialized form, whose trie is that form.
    @Test
    public void testUpdateReadInPlace() throws Exception
    {
        TableMetadata after = after();
        forRandomUpdates(update -> {
            TriePartitionUpdate source = writtenAndRead(TriePartitionUpdate.asTrieUpdate(update), before);
            assertTrue(source.trie instanceof OnDiskDeletionAwareTrie);
            TriePartitionUpdate expected = rebuilt(update, after);
            TriePartitionUpdate renumbered = withColumnIndexes(source, after);

            assertEquals(schemaChange.expectedResult, resultOf(source, renumbered));
            assertReadsAs(expected, renumbered, after);
            if (schemaChange.expectedResult != Result.REBUILT)
                assertEquals(source.unsharedHeapSize(), renumbered.unsharedHeapSize());
        });
    }

    /// The update with only the columns that it has data for listed as its columns, as in the updates made for a
    /// statement. ([PartitionUpdate#withOnlyPresentColumns] does not list the columns of the static row.)
    static TriePartitionUpdate listingOnlyPresentColumns(TriePartitionUpdate update)
    {
        RegularAndStaticColumns.Builder columns = RegularAndStaticColumns.builder();
        for (Iterator<Row> rows = update.rowsIncludingStatic(); rows.hasNext();)
            for (ColumnData data : rows.next())
                columns.add(data.column());
        return new TriePartitionUpdate(update.metadata(),
                                       update.partitionKey(),
                                       columns.build(),
                                       update.stats(),
                                       update.rowCountIncludingStatic,
                                       update.tombstoneCount,
                                       update.dataSize(),
                                       update.trie);
    }

    /// An update that lists only the columns it has data for. The columns that it does not list say nothing about how
    /// the indexes have to change, thus more changes can be done by remapping.
    @Test
    public void testUpdateWithOnlyPresentColumns() throws Exception
    {
        TableMetadata after = after();
        forRandomUpdates(update -> {
            TriePartitionUpdate source = listingOnlyPresentColumns(TriePartitionUpdate.asTrieUpdate(update));
            TriePartitionUpdate expected = rebuilt(update, source.columns(), after);
            TriePartitionUpdate renumbered = withColumnIndexes(source, after);

            Result result = resultOf(source, renumbered);
            if (schemaChange.expectedResult == Result.VIEW)
                assertTrue(result.toString(), result != Result.REBUILT);
            else if (schemaChange.expectedResult == Result.SAME_TRIE)
                assertEquals(Result.SAME_TRIE, result);
            assertReadsAs(expected, renumbered, after);
            TrieUtil.assertTriesEqual(expected.trie, TriePartitionUpdate.copyToMemory(renumbered.trie));

            // An update made from a renumbered one with the same trie still holds on to the original.
            TriePartitionUpdate present = (TriePartitionUpdate) renumbered.withOnlyPresentColumns();
            assertSame(renumbered.trie, present.trie);
            assertEquals(renumbered.unsharedHeapSize(), present.unsharedHeapSize());
        });
    }

    /// The renumbered update written for another node and read there.
    @Test
    public void testRenumberedUpdateIsSerialized() throws Exception
    {
        TableMetadata after = after();
        forRandomUpdates(update -> {
            TriePartitionUpdate expected = rebuilt(update, after);
            TriePartitionUpdate renumbered = withColumnIndexes(TriePartitionUpdate.asTrieUpdate(update), after);
            TriePartitionUpdate read = writtenAndRead(renumbered, after);
            // The reader must have no renumbering of its own to do.
            assertTrue(read.trie instanceof OnDiskDeletionAwareTrie);
            assertReadsAs(expected, read, after);
        });
    }

    /// The rows of an update on their own, where the static row and the others each have a numbering to change.
    @Test
    public void testRows() throws Exception
    {
        TableMetadata after = after();
        forRandomUpdates(update -> {
            TriePartitionUpdate source = TriePartitionUpdate.asTrieUpdate(update);
            TriePartitionUpdate expected = rebuilt(update, after);
            for (Iterator<Row> rows = source.rowsIncludingStatic(); rows.hasNext();)
            {
                TrieBackedRow row = (TrieBackedRow) rows.next();
                boolean isStatic = row.clustering() == Clustering.STATIC_CLUSTERING;
                TrieBackedRow renumbered = TrieBackedRow.withColumnIndexes(after,
                                                                           row.clustering(),
                                                                           row.trie(),
                                                                           before.regularAndStaticColumns().columns(isStatic),
                                                                           isStatic ? staticIds(before) : regularIds(before));
                // Rows do not get the deletions that cover them from the partition, see TrieBackedPartition.RowIterator.
                Row expectedRow = null;
                for (Iterator<Row> expectedRows = expected.rowsIncludingStatic(); expectedRows.hasNext();)
                {
                    Row candidate = expectedRows.next();
                    if (candidate.clustering().equals(row.clustering()))
                        expectedRow = candidate;
                }
                assertEquals(expectedRow, renumbered);
                assertEquals(expectedRow.columnCount(), renumbered.columnCount());

                DeletionAwareTrie<Object, TrieTombstoneMarker> trie = renumbered.trie();
                boolean movesPastSingleByteIndexes = schemaChange == SchemaChange.ALL_PAST_SINGLE_BYTE_INDEXES
                                                     || schemaChange == SchemaChange.COLLECTIONS_PAST_SINGLE_BYTE_INDEXES;
                // Each kind of row has one numbering, thus a row is only rebuilt when the indexes do not permit.
                assertEquals(!isStatic && movesPastSingleByteIndexes, trie instanceof InMemoryDeletionAwareTrie);
            }
        });
    }
}
