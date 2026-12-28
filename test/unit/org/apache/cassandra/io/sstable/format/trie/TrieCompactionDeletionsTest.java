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

import java.util.Random;

import org.junit.Test;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringBound;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.streamhist.TombstoneHistogram;

import static org.apache.cassandra.utils.ByteBufferUtil.bytes;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/// Compactions with tries of sstables that have tombstones and expiring data: where they copy or merge something in the
/// form that it is stored in, they must make of it what a walk of the tries and the compaction with iterators do.
public class TrieCompactionDeletionsTest extends TrieCompactionTester
{
    private static final int GC_GRACE = 10_000;
    /// Local deletion times, in seconds from now, of what is to stay and of what can be purged.
    private static final long[] YOUNG = { -5000, -4999, -100 };
    private static final long[] OLD = { -20_000, -19_999 };
    /// Times when data expires, in seconds from now.
    private static final long[] LATER = { 5000, 5001, 90_000 };

    private static final int[] TTLS = { 3000, 3001, 15_000, 100_000 };

    private final long now = FBUtilities.nowInSeconds();

    /// What the sstables of a test have, as shares of their rows, cells or partitions between 0 and 1.
    private class Content
    {
        double deletedCells;
        double expiring;
        double deletedRows;
        double deletedRanges;
        double deletedPartitions;
        double deletedCollections;
        long[] deletionTimes = YOUNG;
        long[] expirationTimes = LATER;
        int partitions = 1000;
        /// The share of its partitions and rows that an sstable has.
        double density = 0.7;

        final Random rand;

        Content(int seed)
        {
            rand = new Random(seed);
        }

        boolean chance(double share)
        {
            return share > 0 && rand.nextDouble() < share;
        }

        /// Few different ones, so that many versions of the same have the same. They are such that the local deletion
        /// time of some data follows from its timestamp and TTL.
        long timestamp()
        {
            return (now - 3000 + rand.nextInt(2)) * 1_000_000L + rand.nextInt(3);
        }

        DeletionTime deletion()
        {
            return DeletionTime.build(timestamp(), now + deletionTimes[rand.nextInt(deletionTimes.length)]);
        }

        LivenessInfo liveness()
        {
            return chance(expiring) ? LivenessInfo.withExpirationTime(timestamp(), TTLS[rand.nextInt(TTLS.length)], now + expirationTimes[rand.nextInt(expirationTimes.length)])
                                    : LivenessInfo.create(timestamp(), now);
        }

        /// A cell written with a row of the given liveness, or by itself.
        Cell<?> cell(ColumnMetadata column, CellPath path, LivenessInfo row)
        {
            LivenessInfo liveness = row != null && rand.nextInt(4) > 0 ? row : liveness();
            if (chance(deletedCells))
                return BufferCell.tombstone(column, liveness.timestamp(), now + deletionTimes[rand.nextInt(deletionTimes.length)], path);
            int value = rand.nextInt(3);
            return new BufferCell(column, liveness.timestamp(), liveness.ttl(), liveness.localExpirationTime(),
                                  column.name.toString().equals("v") || path != null ? bytes("some value " + value) : bytes(value),
                                  path);
        }

        Row row(TableMetadata metadata, Clustering<?> clustering)
        {
            boolean isStatic = clustering == Clustering.STATIC_CLUSTERING;
            Row.Builder row = PartitionUpdate.rowBuilder(metadata, isStatic, false);
            row.newRow(clustering);
            if (isStatic)
            {
                row.addCell(cell(column(metadata, "s"), null, null));
                return row.build();
            }

            LivenessInfo liveness = rand.nextInt(4) > 0 ? liveness() : null;
            if (liveness != null)
                row.addPrimaryKeyLivenessInfo(liveness);
            if (chance(deletedRows))
                row.addRowDeletion(Row.Deletion.regular(deletion()));
            if (rand.nextInt(5) > 0)
                row.addCell(cell(column(metadata, "v"), null, liveness));
            if (rand.nextInt(3) > 0)
                row.addCell(cell(column(metadata, "w"), null, liveness));
            ColumnMetadata map = column(metadata, "m");
            if (chance(deletedCollections))
                row.addComplexDeletion(map, deletion());
            if (rand.nextInt(4) == 0)
                for (int i = rand.nextInt(4); i >= 0; --i)
                    row.addCell(cell(map, CellPath.create(bytes(rand.nextInt(6))), liveness));
            return row.build();
        }

        /// Most partitions have a few rows, some a page of them, and some many pages.
        int rows(int pk)
        {
            return pk % 200 == 7 ? 1500 : pk % 20 == 3 ? 40 : 1 + pk % 3;
        }

        PartitionUpdate partition(TableMetadata metadata, int pk)
        {
            int rows = rows(pk);
            PartitionUpdate.Builder update = PartitionUpdate.builder(metadata, bytes(pk), metadata.regularAndStaticColumns(), rows);
            if (chance(deletedPartitions))
                update.addPartitionDeletion(deletion());
            if (rand.nextInt(10) == 0)
                update.add(row(metadata, Clustering.STATIC_CLUSTERING));
            int added = 0;
            for (int ck = 0; ck < rows; ++ck)
            {
                if (chance(density))
                {
                    update.add(row(metadata, Clustering.make(bytes(ck))));
                    ++added;
                }
                if (chance(deletedRanges))
                {
                    ClusteringBound<?> start = ClusteringBound.inclusiveStartOf(Clustering.make(bytes(ck)));
                    int length = rand.nextInt(rand.nextInt(10) == 0 ? rows : 5);
                    ClusteringBound<?> end = rand.nextBoolean() ? ClusteringBound.inclusiveEndOf(Clustering.make(bytes(ck + length)))
                                                                : ClusteringBound.exclusiveEndOf(Clustering.make(bytes(ck + length + 1)));
                    update.add(new RangeTombstone(Slice.make(start, end), deletion()));
                    ++added;
                }
            }
            if (added == 0)
                update.add(row(metadata, Clustering.make(bytes(0))));
            return update.build();
        }

        void sstable()
        {
            sstable(0, 1);
        }

        /// An sstable that only has partitions whose key gives the given remainder.
        void sstable(int remainder, int divisor)
        {
            TableMetadata metadata = cfs().metadata();
            for (int pk = remainder; pk < partitions; pk += divisor)
                if (chance(density))
                    new Mutation(partition(metadata, pk)).applyUnsafe();
            flush();
        }
    }

    private static ColumnMetadata column(TableMetadata metadata, String name)
    {
        return metadata.getColumn(bytes(name));
    }

    private void createTable()
    {
        createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie' AND gc_grace_seconds = " + GC_GRACE);
        disableCompaction();
    }

    /// A partition that is deleted, with a deletion of a range of its rows in which there is one of a row that has one of
    /// a collection, each with a greater timestamp than the ones that it is inside of, where any of them can be missing,
    /// or be old enough to be purged when the others are not: what is purged leaves the ones that it is inside of.
    @Test
    public void testPurgedDeletionsInsideOthers() throws Throwable
    {
        createTable();
        TableMetadata metadata = cfs().metadata();
        long timestamp = (now - 3000) * 1_000_000L;
        int partitions = 3 * 3 * 3 * 3;
        for (int pk = 0; pk < partitions; ++pk)
        {
            DeletionTime[] deletions = new DeletionTime[4];
            for (int kind = 0, choice = pk; kind < 4; ++kind, choice /= 3)
                if (choice % 3 > 0)
                    deletions[kind] = DeletionTime.build(timestamp + 10 * kind, now + (choice % 3 == 1 ? YOUNG : OLD)[0]);

            PartitionUpdate.Builder update = PartitionUpdate.builder(metadata, bytes(pk), metadata.regularAndStaticColumns(), 1);
            if (deletions[0] != null)
                update.addPartitionDeletion(deletions[0]);
            if (deletions[1] != null)
                update.add(new RangeTombstone(Slice.make(Clustering.make(bytes(2)), Clustering.make(bytes(6))), deletions[1]));
            Row.Builder row = PartitionUpdate.rowBuilder(metadata, false, false);
            row.newRow(Clustering.make(bytes(4)));
            if (deletions[2] != null)
                row.addRowDeletion(Row.Deletion.regular(deletions[2]));
            if (deletions[3] != null)
                row.addComplexDeletion(column(metadata, "m"), deletions[3]);
            if (pk % 2 == 0)
                row.addCell(BufferCell.live(column(metadata, "v"), timestamp + 100, bytes("new")));
            update.add(row.build());
            new Mutation(update.build()).applyUnsafe();
        }
        flush();
        // Data that some of the deletions apply to.
        for (int pk = 0; pk < partitions; ++pk)
            for (int ck = 0; ck < 8; ++ck)
                for (int kind = -1; kind < 4; ++kind)
                    execute("UPDATE %s USING TIMESTAMP ? SET m[?] = 'entry', w = ? WHERE pk = ? AND ck = ?", timestamp + 10 * kind + 5, kind, kind, pk, ck);
        flush();
        assertEquals(2, liveSSTables().size());

        Result result = compactBothWays(sstable -> true, true);
        assertThat(result.contents.get(0)).contains("PARTITION").contains("Marker").contains("del=").contains("del(m)=");
        for (long localDeletionTime : OLD)
            assertThat(result.contents.get(0)).doesNotContain("ocalDeletion=" + (now + localDeletionTime));

        // The deletions that are left apply to what an sstable has that was not in the compaction.
        restoreInputs();
        compact(true, sstable -> true, true);
        for (int pk = 0; pk < partitions; ++pk)
            for (int ck = 0; ck < 8; ++ck)
                execute("UPDATE %s USING TIMESTAMP ? SET m[9] = 'older' WHERE pk = ? AND ck = ?", timestamp - 1, pk, ck);
        flush();
        compact(true, sstable -> true, true).assertCompactedByTries(true);
        for (int pk = 0; pk < partitions; ++pk)
        {
            boolean partition = pk % 3 == 1;
            boolean range = pk / 3 % 3 == 1;
            boolean row = pk / 9 % 3 == 1;
            boolean collection = pk / 27 % 3 == 1;
            for (int ck = 0; ck < 8; ++ck)
                assertEquals("partition " + pk + " row " + ck,
                             !(partition || range && ck >= 2 && ck <= 6 || (row || collection) && ck == 4),
                             hasEntry(execute("SELECT m[9] AS entry FROM %s WHERE pk = ? AND ck = ?", pk, ck)));
        }
    }

    private static boolean hasEntry(UntypedResultSet row)
    {
        return !row.isEmpty() && row.one().has("entry");
    }

    /// Expiring data and tombstones of cells that cannot be purged yet are copied and merged as what does not expire is.
    @Test
    public void testNothingToPurge() throws Throwable
    {
        for (int seed = 0; seed < 4; ++seed)
        {
            createTable();
            Content content = new Content(seed);
            content.expiring = seed % 2 == 0 ? 0.5 : 0;
            content.deletedCells = seed == 0 ? 0 : 0.3;
            // An sstable that has tombstones as well as expiring data does not tell when the first of them expires.
            if (seed == 2)
                content.deletionTimes = new long[]{ 1000 };
            for (int i = 0; i < 4; ++i)
                content.sstable();
            for (SSTableReader sstable : liveSSTables())
                assertTrue(sstable.mayHaveTombstones());

            Object[] results = compactCopying();
            Result copying = (Result) results[0];
            long[] copied = (long[]) results[1];
            assertThat(copied[2]).as("rows merged, seed %d", seed).isGreaterThan(1000);
        }
    }

    /// Partitions that have deletions which cannot be purged yet are copied whole where only one sstable has them.
    @Test
    public void testPartitionsWithDeletionsAreCopied() throws Throwable
    {
        for (int kind = 0; kind < 4; ++kind)
        {
            createTable();
            Content content = contentWithDeletions(500 + kind, kind);
            for (int i = 0; i < 3; ++i)
                content.sstable(i, 3);

            long[] copied = (long[]) compactCopying()[1];
            assertThat(copied[0]).as("times whole partitions were copied, kind %d", kind).isGreaterThan(400);
        }
    }

    /// Partitions of several sstables that have deletions which cannot be purged yet are merged in the form that they are
    /// stored in.
    @Test
    public void testPartitionsWithDeletionsAreMerged() throws Throwable
    {
        for (int kind = 0; kind < 4; ++kind)
        {
            createTable();
            Content content = contentWithDeletions(600 + kind, kind);
            for (int i = 0; i < 3; ++i)
                content.sstable();

            long[] copied = (long[]) compactCopying()[1];
            assertThat(copied[2]).as("rows merged, kind %d", kind).isGreaterThan(100);
        }
    }

    /// Content with deletions of one kind, everywhere where there can be some.
    private Content contentWithDeletions(int seed, int kind)
    {
        Content content = new Content(seed);
        content.deletedPartitions = kind == 0 ? 1 : 0;
        content.deletedRanges = kind == 1 ? 1 : 0;
        content.deletedRows = kind == 2 ? 1 : 0;
        content.deletedCollections = kind == 3 ? 1 : 0;
        return content;
    }

    /// Tombstones that are old enough to be purged are copied and merged too where the table's settings are such that they
    /// are not purged.
    @Test
    public void testPurgeTurnedOff() throws Throwable
    {
        for (boolean onlyRepaired : new boolean[]{ false, true })
        {
            createTable();
            if (onlyRepaired)
                alterTable("ALTER TABLE %s WITH compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': false, 'only_purge_repaired_tombstones': true}");
            else
                cfs().setNeverPurgeTombstones(true);
            Content content = new Content(400);
            content.deletedCells = 0.1;
            content.deletionTimes = OLD;
            for (int i = 0; i < 2; ++i)
                content.sstable();

            Object[] results = compactCopying();
            assertThat(((long[]) results[1])[2]).as("rows merged").isGreaterThan(1000);
            assertThat(((Result) results[0]).contents.get(0)).contains(" ldt=" + (now + OLD[0]) + ']');
        }
    }

    /// All kinds of deletions, which can be purged or not, and expiring data that has expired or not.
    @Test
    public void testDeletions() throws Throwable
    {
        for (int seed = 0; seed < 6; ++seed)
        {
            createTable();
            Content content = new Content(100 + seed);
            content.expiring = seed % 2 == 0 ? 0.3 : 0;
            content.deletedCells = 0.1;
            content.deletedRows = seed == 0 ? 0 : 0.1;
            content.deletedRanges = seed % 3 == 0 ? 0 : 0.05;
            content.deletedPartitions = 0.05;
            content.deletedCollections = 0.1;
            content.deletionTimes = seed < 3 ? YOUNG : new long[]{ YOUNG[0], YOUNG[1], OLD[0], OLD[1] };
            content.expirationTimes = seed < 4 ? LATER : new long[]{ LATER[0], YOUNG[0], OLD[0] };
            for (int i = 0; i < 4; ++i)
                content.sstable();

            compactCopying();
        }
    }

    /// Nothing is copied from an sstable that has a tombstone that can be purged, or data that has expired.
    @Test
    public void testNothingCopiedWhereThereIsSomethingToPurge() throws Throwable
    {
        for (boolean expired : new boolean[]{ false, true })
        {
            createTable();
            Content content = new Content(200);
            content.expiring = expired ? 0.01 : 0;
            content.expirationTimes = new long[]{ YOUNG[0] };
            content.deletedCells = expired ? 0 : 0.01;
            content.deletionTimes = OLD;
            for (int i = 0; i < 2; ++i)
                content.sstable();

            Object[] results = compactCopying();
            assertArrayEquals(new long[3], (long[]) results[1]);
        }
    }

    /// The times when the tombstones and the expiring data of the copied parts can be dropped are counted.
    @Test
    public void testDropTimes() throws Throwable
    {
        createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie' AND bloom_filter_fp_chance = 1 AND gc_grace_seconds = " + GC_GRACE);
        disableCompaction();
        Content content = new Content(300);
        content.deletedCells = 0.3;
        content.density = 1;
        content.sstable();

        Object[] results = compactCopying();
        assertThat(((long[]) results[1])[0]).isPositive();
        double expected = count(((Result) results[2]).metadata.get(0).estimatedTombstoneDropTime);
        assertThat(expected).isGreaterThan(1000);
        assertThat(count(((Result) results[0]).metadata.get(0).estimatedTombstoneDropTime)).isBetween(expected * 0.9, expected * 1.1);
    }

    private static double count(TombstoneHistogram histogram)
    {
        long[] count = new long[1];
        histogram.forEach((time, value) -> count[0] += value);
        return count[0];
    }
}
