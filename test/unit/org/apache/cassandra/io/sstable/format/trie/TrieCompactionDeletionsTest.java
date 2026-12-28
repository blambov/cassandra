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

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.LongPredicate;

import com.google.common.collect.Iterables;
import com.google.common.util.concurrent.RateLimiter;
import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringBound;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.compaction.CompactionController;
import org.apache.cassandra.db.compaction.CompactionRealm;
import org.apache.cassandra.db.compaction.CompactionTrie;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.partitions.PartitionTrieSections;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.StoredPurger;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.streamhist.TombstoneHistogram;

import static org.apache.cassandra.utils.ByteBufferUtil.bytes;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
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
        /// The share of its partitions that it has if this is not to be the one of its rows.
        double partitionDensity = -1;
        /// The number of rows of every partition, if it is not to be different for each.
        int rows = 0;
        /// Whether the rows have one small value, so that many of them fit a page.
        boolean smallRows = false;
        /// The share of the values that are larger than a page.
        double largeValues = 0;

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
                                  column.name.toString().equals("v") || path != null ? bytes("some value ".repeat(chance(largeValues) ? 500 : 1) + value) : bytes(value),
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
            if (!smallRows && rand.nextInt(5) > 0)
                row.addCell(cell(column(metadata, "v"), null, liveness));
            if (rand.nextInt(3) > 0)
                row.addCell(cell(column(metadata, "w"), null, liveness));
            ColumnMetadata map = column(metadata, "m");
            if (chance(deletedCollections))
                row.addComplexDeletion(map, deletion());
            if (!smallRows && rand.nextInt(4) == 0)
                for (int i = rand.nextInt(4); i >= 0; --i)
                    row.addCell(cell(map, CellPath.create(bytes(rand.nextInt(6))), liveness));
            return row.build();
        }

        /// Most partitions have a few rows, some a page of them, and some many pages.
        int rows(int pk)
        {
            return rows > 0 ? rows : pk % 200 == 7 ? 1500 : pk % 20 == 3 ? 40 : 1 + pk % 3;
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
                if (chance(partitionDensity >= 0 ? partitionDensity : density))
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

    /// Content with deletions of one kind, everywhere where there can be some, or with ones of rows in deleted partitions.
    private Content contentWithDeletions(int seed, int kind)
    {
        Content content = new Content(seed);
        content.deletedPartitions = kind == 0 || kind == 4 ? 1 : 0;
        content.deletedRanges = kind == 1 ? 1 : 0;
        content.deletedRows = kind == 2 || kind == 4 ? 1 : 0;
        content.deletedCollections = kind == 3 ? 1 : 0;
        return content;
    }

    /// Partitions of many pages are walked down to what can be merged in the form that it is stored in, also where there are
    /// deletions, be there several sstables or one of which some deletions are purged.
    @Test
    public void testPartsOfPartitionsWithDeletionsAreMerged() throws Throwable
    {
        for (int kind = 0; kind < 5; ++kind)
            for (int sstables = 1; sstables <= 3; ++sstables)
            {
                createTable();
                Content content = contentWithDeletions(1100 + 10 * kind + sstables, kind);
                content.partitions = 3;
                content.density = 1;
                content.rows = 1500;
                // Some of the ranges are long, and too many would leave nothing.
                content.deletedRanges = Math.min(content.deletedRanges, 0.01);
                if (sstables != 2)
                    content.deletionTimes = new long[]{ YOUNG[0], OLD[0] };
                for (int i = 0; i < sstables; ++i)
                    content.sstable();

                assertFewRowsAreWalked(compactCopying(), "kind " + kind + ", " + sstables + " sstables");
            }
    }

    /// Checks that a compaction that could copy and merge what is stored has walked less than a tenth of the rows.
    private static void assertFewRowsAreWalked(Object[] results, String what)
    {
        long walked = Arrays.stream(((Result) results[0]).rowsMerged).sum() - ((long[]) results[1])[2];
        long rows = Arrays.stream(((Result) results[3]).rowsMerged).sum();
        assertThat(rows).as(what).isGreaterThan(1000);
        assertThat(walked).as("rows walked of %d, %s", rows, what).isLessThan(rows / 10);
    }

    /// Sstables that have deletions and little or nothing else in the partitions of many pages that another one has.
    @Test
    public void testDeletionsForLargePartitionsOfOthers() throws Throwable
    {
        for (int kind = 0; kind < 4; ++kind)
            for (boolean purged : new boolean[]{ false, true })
            {
                createTable();
                Content content = new Content(1200 + kind);
                content.partitions = 4;
                content.partitionDensity = content.density = 1;
                content.rows = 1500;
                content.smallRows = kind % 2 == 1;
                content.sstable();

                content.density = kind < 2 ? 0 : 0.03;
                content.deletedPartitions = kind == 0 ? 1 : 0;
                content.deletedRanges = kind == 1 ? 0.02 : 0;
                content.deletedRows = kind == 2 ? 1 : 0;
                content.deletedCollections = kind == 3 ? 1 : 0;
                content.deletionTimes = purged ? OLD : YOUNG;
                content.sstable(0, 2);
                content.sstable(0, 3);

                assertFewRowsAreWalked(compactCopying(), "kind " + kind + ", purged " + purged);
            }
    }

    /// Any mixture of what sstables can have, some of them of another format or without a column that others have, with or
    /// without older data in an sstable that is not compacted.
    @Test
    public void testRandomContents() throws Throwable
    {
        double[] shares = { 0, 0, 0.01, 0.1, 0.6 };
        for (int seed = 0; seed < 16; ++seed)
        {
            createTable();
            Content content = new Content(1300 + 7919 * seed);
            Random rand = content.rand;
            content.partitions = rand.nextInt(3) == 0 ? 200 : 6;
            content.partitionDensity = content.partitions > 100 ? 0.8 : 1;
            content.rows = content.partitions > 100 ? 0 : 500 + rand.nextInt(1500);
            content.expirationTimes = rand.nextBoolean() ? LATER : new long[]{ LATER[0], YOUNG[0], OLD[0] };
            content.deletionTimes = rand.nextBoolean() ? YOUNG : new long[]{ YOUNG[0], OLD[0] };
            boolean haveOlder = rand.nextInt(3) == 0;
            if (haveOlder)
            {
                for (int pk = 0; pk < content.partitions; pk += 2)
                    execute("INSERT INTO %s (pk, ck, w) VALUES (?, 5, 5) USING TIMESTAMP ?", pk, (now - 3000) * 1_000_000L - pk % 3);
                flush();
            }

            int sstables = 1 + rand.nextInt(4);
            for (int i = 0; i < sstables; ++i)
            {
                content.expiring = shares[rand.nextInt(shares.length)];
                content.deletedCells = shares[rand.nextInt(shares.length)];
                content.deletedRows = shares[rand.nextInt(shares.length)];
                content.deletedRanges = shares[rand.nextInt(shares.length)];
                content.deletedPartitions = shares[rand.nextInt(shares.length)];
                content.deletedCollections = shares[rand.nextInt(shares.length)];
                content.largeValues = rand.nextInt(4) == 0 ? 0.01 : 0;
                content.smallRows = rand.nextInt(3) == 0;
                content.density = rand.nextInt(3) == 0 ? 0.02 : 0.8;
                if (i > 0 && rand.nextInt(5) == 0)
                    alterTable("ALTER TABLE %s ADD added" + i + " int");
                if (i > 0 && rand.nextInt(4) == 0)
                    DatabaseDescriptor.setSelectedSSTableFormat(BtiFormat.getInstance());
                content.sstable();
                DatabaseDescriptor.setSelectedSSTableFormat(TrieFormat.getInstance());
            }

            try
            {
                compactCopying(sstable -> sstable.getMaxTimestamp() > (now - 3000) * 1_000_000L, !haveOlder);
            }
            catch (Throwable t)
            {
                throw new AssertionError("Seed " + seed, t);
            }
        }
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

    /// Tombstones that can be purged are, and expired data becomes tombstones or is purged, in the form that they are stored
    /// in. As all sstables have some of this, all that they have is looked at, and the statistics are the ones that a walk
    /// collects.
    @Test
    public void testPurge() throws Throwable
    {
        for (int seed = 0; seed < 12; ++seed)
        {
            createTable();
            Content content = new Content(200 + seed);
            boolean expired = seed % 2 == 0;
            content.expiring = expired ? 0.3 : 0;
            content.expirationTimes = new long[]{ YOUNG[0], OLD[0], LATER[0] };
            content.deletedCells = 0.1;
            content.deletedPartitions = seed / 2 % 6 == 1 ? 0.3 : 0;
            content.deletedRanges = seed / 2 % 6 == 2 ? 0.1 : 0;
            content.deletedRows = seed / 2 % 6 == 3 ? 0.1 : 0;
            content.deletedCollections = seed / 2 % 6 == 4 ? 0.1 : 0;
            if (seed / 2 % 6 == 5)
                content.deletedPartitions = content.deletedRanges = content.deletedRows = content.deletedCollections = 0.1;
            content.deletionTimes = new long[]{ OLD[0], YOUNG[0], OLD[1] };
            for (int i = 0; i < 1 + seed % 3; ++i)
                content.sstable();

            Object[] results = compactCopying();
            assertThat(((long[]) results[1])[2]).as("rows, seed %d", seed).isGreaterThan(1000);
            assertStatisticsAreEqual((Result) results[3], (Result) results[0]);
        }
    }

    private static void assertStatisticsAreEqual(Result expected, Result actual)
    {
        assertEquals(expected.statistics, actual.statistics);
        for (int i = 0; i < expected.metadata.size(); ++i)
        {
            StatsMetadata expectedStatistics = expected.metadata.get(i);
            StatsMetadata actualStatistics = actual.metadata.get(i);
            assertEquals(expectedStatistics.totalRows, actualStatistics.totalRows);
            assertEquals(expectedStatistics.totalColumnsSet, actualStatistics.totalColumnsSet);
            assertEquals(expectedStatistics.estimatedTombstoneDropTime, actualStatistics.estimatedTombstoneDropTime);
        }
        assertEquals(expected.partitionsMerged, actual.partitionsMerged);
    }

    /// Sstables that are not in the compaction keep what they can have older data for from being purged. They cover some of
    /// the partitions, in ranges that begin and end between ones that are looked at together, and have some of these.
    @Test
    public void testPurgeWithOlderDataElsewhere() throws Throwable
    {
        for (int seed = 0; seed < 5; ++seed)
        {
            createTable();
            Content content = new Content(700 + seed);
            content.expiring = 0.2;
            content.expirationTimes = new long[]{ OLD[0], YOUNG[0], LATER[0] };
            content.deletedCells = 0.2;
            content.deletedPartitions = content.deletedRanges = content.deletedRows = content.deletedCollections = seed == 0 ? 0 : 0.1;
            content.deletionTimes = new long[]{ OLD[0], YOUNG[0] };
            for (int i = 0; i < 1 + seed % 3; ++i)
                content.sstable();

            List<Integer> byToken = new ArrayList<>();
            for (int pk = 0; pk < content.partitions; ++pk)
                byToken.add(pk);
            byToken.sort(Comparator.comparing(pk -> cfs().decorateKey(bytes(pk))));
            long oldest = (now - 3000) * 1_000_000L;
            int[][] others = { { 0, 10, 0 }, { 200, 400, -1 }, { 350, 600, 1 }, { 500, 501, 0 }, { 700, 700, -1 } };
            for (int[] other : others)
            {
                for (int i = other[0]; i <= other[1]; ++i)
                    if (i == other[0] || i == other[1] || content.chance(0.5))
                        execute("INSERT INTO %s (pk, ck, w) VALUES (?, ?, ?) USING TIMESTAMP ?", byToken.get(i), i, i, oldest + other[2]);
                flush();
            }

            Object[] results = compactCopying(sstable -> sstable.getMaxTimestamp() > oldest + 1, false);
            assertThat(((long[]) results[1])[2]).as("rows, seed %d", seed).isGreaterThan(1000);
            String result = ((Result) results[0]).contents.get(0);
            assertThat(result).contains(" ldt=" + (now + OLD[0]) + ']');
            // The last partitions are not in the range of any other sstable.
            String last = result.substring(result.indexOf("\npk=" + byToken.stream().skip(701).filter(pk -> result.contains("\npk=" + pk + ' ')).findFirst().get() + ' '));
            assertThat(last).contains("ldt=" + (now + YOUNG[0]) + ']').doesNotContain("" + (now + OLD[0]));
        }
    }

    /// Partitions of which the purge leaves nothing, among others or without any, some with more than a page of rows or
    /// with rows or cells that are larger than a page.
    @Test
    public void testNothingLeftOfPartitions() throws Throwable
    {
        long timestamp = (now - 3000) * 1_000_000L;
        for (double share : new double[]{ 0.1, 0.5, 0.97, 1 })
        {
            createTable();
            TableMetadata metadata = cfs().metadata();
            Content content = new Content(800);
            content.sstable();
            int partitions = content.partitions + 40;
            for (int pk = content.partitions; pk < partitions; ++pk)
                for (int ck = pk % 5; ck >= 0; --ck)
                    execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, ?, ?, ?) USING TIMESTAMP ?", pk, ck, "x".repeat(pk % 3 * 2500), pk, timestamp);
            flush();
            int deleted = 0;
            for (int pk = 0; pk < partitions; ++pk)
            {
                if (!content.chance(share))
                    continue;
                ++deleted;
                DeletionTime deletion = DeletionTime.build(timestamp + 10_000_000L, now + OLD[0]);
                PartitionUpdate.Builder update = PartitionUpdate.builder(metadata, bytes(pk), metadata.regularAndStaticColumns(), 0);
                if (pk % 4 == 0)
                {
                    // All rows in two ranges, and the static row.
                    update.add(new RangeTombstone(Slice.make(ClusteringBound.BOTTOM, ClusteringBound.exclusiveEndOf(Clustering.make(bytes(2)))), deletion));
                    update.add(new RangeTombstone(Slice.make(ClusteringBound.inclusiveStartOf(Clustering.make(bytes(2))), ClusteringBound.TOP), deletion));
                    Row.Builder row = PartitionUpdate.rowBuilder(metadata, true, false);
                    row.newRow(Clustering.STATIC_CLUSTERING);
                    row.addCell(BufferCell.tombstone(column(metadata, "s"), deletion.markedForDeleteAt(), deletion.localDeletionTime()));
                    update.add(row.build());
                }
                else
                    update.addPartitionDeletion(deletion);
                new Mutation(update.build()).applyUnsafe();
            }
            flush();

            Object[] results = compactCopying();
            Result copying = (Result) results[0];
            assertThat(copying.partitionsDropped()).isEqualTo(deleted);
            assertThat(((long[]) results[1])[2]).as("rows, share %s", share).isGreaterThan(10);
            assertEquals(share == 1, copying.contents.isEmpty());
        }
    }

    /// A compaction of some partitions for which the time that tombstones are kept is ignored.
    @Test
    public void testPurgeIgnoringGcGrace() throws Throwable
    {
        createTable();
        Content content = new Content(900);
        content.expiring = 0.1;
        content.expirationTimes = YOUNG;
        content.deletedCells = 0.3;
        content.deletedRows = content.deletedPartitions = 0.1;
        content.density = 1;
        for (int i = 0; i < 2; ++i)
            content.sstable();
        String[] keys = new String[100];
        for (int i = 0; i < keys.length; ++i)
            keys[i] = Integer.toString(i);

        snapshotInputs();
        List<String> contents = new ArrayList<>();
        for (boolean[] byTriesAndCopying : new boolean[][]{ { false, false }, { true, false }, { true, true } })
        {
            CassandraRelevantProperties.ALLOW_TRIE_COMPACTION.setBoolean(byTriesAndCopying[0]);
            CassandraRelevantProperties.TRIE_COMPACTION_COPIES_STORED_BRANCHES.setBoolean(byTriesAndCopying[1]);
            long before = copied()[2];
            cfs().forceCompactionKeysIgnoringGcGrace(keys);
            assertEquals(byTriesAndCopying[1], copied()[2] - before > 1000);
            contents.add(content(Iterables.getOnlyElement(liveSSTables())));
            restoreInputs();
        }
        assertEquals(contents.get(0), contents.get(1));
        assertEquals(contents.get(0), contents.get(2));
        for (String partition : contents.get(0).split("\n(?=pk)"))
        {
            boolean ignored = Integer.parseInt(partition.substring(3, partition.indexOf(' '))) < keys.length;
            assertTrue(partition, !ignored || !partition.contains("ldt=" + (now + YOUNG[0])));
        }
        assertThat(contents.get(0)).contains("ldt=" + (now + YOUNG[0]));
    }

    /// The partitions of what a compaction of all sstables by the given controller gives, which is not put in the table. At
    /// the start, i.e. before it takes anything, it calls `started`.
    private Map<String, String> compactWith(Function<Set<SSTableReader>, CompactionController> controllers, Runnable started) throws Throwable
    {
        Map<String, String> partitions = new HashMap<>();
        Set<SSTableReader> sources = cfs().getLiveSSTables();
        try (LifecycleTransaction txn = cfs().getTracker().tryModify(sources, OperationType.COMPACTION);
             CompactionController controller = controllers.apply(sources);
             CompactionTrie trie = new CompactionTrie(OperationType.COMPACTION, sources, null, controller,
                                                      RateLimiter.create(Double.MAX_VALUE), now, (key, written) -> {});
             SSTableWriter writer = newWriter(txn, sources))
        {
            started.run();
            writer.append(trie.partitions(), new PartitionTrieSections.SectionEnd()
            {
                @Override
                public boolean endsBefore(DecoratedKey key)
                {
                    return false;
                }

                @Override
                public boolean needsPartitionsUnder(byte[] path, int length)
                {
                    return false;
                }
            });
            trie.complete();
            SSTableReader result = writer.finish(true, null);
            for (String partition : content(result).split("\n(?=pk)"))
                partitions.put(partition.substring(0, partition.indexOf(' ')), partition);
            result.selfRef().release();
            txn.abort();
        }
        return partitions;
    }

    /// Older data can be written while a compaction looks at a partition, which is then no longer to be purged. This makes no
    /// difference to what is purged of it: its deletions are treated alike, and none is left with one end.
    @Test
    public void testOlderDataWrittenDuringPurge() throws Throwable
    {
        createTable();
        Content content = new Content(1500);
        content.deletedRanges = content.deletedRows = 0.5;
        content.deletedPartitions = 0.2;
        content.deletionTimes = new long[]{ YOUNG[0], OLD[0] };
        for (int i = 0; i < 2; ++i)
            content.sstable();

        Random random = new Random(1);
        List<Map<String, String>> results = new ArrayList<>();
        for (BooleanSupplier canPurge : List.<BooleanSupplier>of(() -> false, () -> true, random::nextBoolean))
        {
            long before = copied()[2];
            results.add(compactWith(sources -> new CompactionController(cfs(), sources, now - GC_GRACE)
            {
                private LongPredicate next()
                {
                    boolean isPurged = canPurge.getAsBoolean();
                    return time -> isPurged;
                }

                @Override
                public LongPredicate getPurgeEvaluator(DecoratedKey key)
                {
                    return next();
                }

                @Override
                public LongPredicate getPurgeEvaluatorInAnyOrder(DecoratedKey key)
                {
                    return next();
                }

                @Override
                public LongPredicate getPurgeEvaluatorForAllPartitions()
                {
                    return next();
                }
            }, () -> {}));
            assertThat(copied()[2] - before).isGreaterThan(1000);
        }

        int[] outcomes = new int[2];
        for (String key : results.get(0).keySet())
        {
            String kept = results.get(0).get(key);
            String purged = results.get(1).get(key);
            String partition = results.get(2).get(key);
            if (!Objects.equals(partition, kept))
                assertEquals(purged, partition);
            if (!Objects.equals(purged, kept))
                ++outcomes[Objects.equals(partition, purged) ? 1 : 0];
        }
        assertThat(outcomes[0]).isGreaterThan(100);
        assertThat(outcomes[1]).isGreaterThan(100);
    }

    /// If the time that tombstones are kept is to be ignored for some partitions, a compaction that has already started keeps
    /// their tombstones: it does not look for them in what it copies.
    @Test
    public void testGcGraceIgnoredAfterStart() throws Throwable
    {
        createTable();
        Content content = new Content(1600);
        content.partitions = 4;
        content.partitionDensity = content.density = 1;
        content.rows = 1500;
        content.deletedRanges = 0.01;
        content.deletedRows = 0.3;
        for (int i = 0; i < 2; ++i)
            content.sstable();

        AtomicBoolean isIgnored = new AtomicBoolean();
        CompactionRealm realm = (CompactionRealm) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{ CompactionRealm.class }, (proxy, method, arguments) ->
            method.getName().contains("IgnoreGcGrace") ? isIgnored.get() : method.invoke(cfs(), arguments));
        Map<String, String> expected = compactWith(sources -> new CompactionController(cfs(), sources, now - GC_GRACE), () -> {});
        long before = copied()[2];
        assertEquals(expected, compactWith(sources -> new CompactionController(realm, sources, now - GC_GRACE), () -> isIgnored.set(true)));
        assertThat(copied()[2] - before).isGreaterThan(1000);
        // if it is set before
        assertNotEquals(expected, compactWith(sources -> new CompactionController(realm, sources, now - GC_GRACE), () -> {}));
    }

    /// Where something may have to be purged, the sstables of a table with counters are walked, as their deletions cannot be
    /// merged in stored form, and so are the ones of a table whose rows are cached, as the cache must not keep partitions
    /// that nothing is left of.
    @Test
    public void testWalkedForPurge() throws Throwable
    {
        for (boolean cached : new boolean[]{ false, true })
            for (int gcGrace : new int[]{ GC_GRACE, 0 })
            {
                if (cached)
                    createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie' AND caching = {'keys': 'ALL', 'rows_per_partition': '10'} AND gc_grace_seconds = " + gcGrace);
                else
                    createTable("CREATE TABLE %s (pk int, ck int, c counter, d counter, PRIMARY KEY (pk, ck)) WITH memtable = 'trie' AND gc_grace_seconds = " + gcGrace);
                disableCompaction();
                for (int i = 0; i < 2; ++i)
                {
                    for (int pk = i; pk < 1000; pk += 2)
                        for (int ck = 0; ck < 3; ++ck)
                            execute(cached ? "UPDATE %s SET w = 1 WHERE pk = ? AND ck = ?" : "UPDATE %s SET c = c + 1 WHERE pk = ? AND ck = ?", pk, ck);
                    for (int pk = i; pk < 1000; pk += 20)
                        execute(cached ? "DELETE w FROM %s WHERE pk = ? AND ck = 1" : "DELETE c FROM %s WHERE pk = ? AND ck = 1", pk);
                    flush();
                }
                Uninterruptibles.sleepUninterruptibly(2100, TimeUnit.MILLISECONDS);

                long[] copied = (long[]) compactCopying()[1];
                if (gcGrace == 0)
                    assertThat(copied).containsOnly(0);
                else
                    assertThat(copied[0]).isGreaterThan(10);
            }
    }

    /// The numbers of rows, cells and tombstones of a compaction of sstables of which one may have something to purge, and
    /// the others not, are close to the ones that a walk counts.
    @Test
    public void testCountsWithSomeToPurge() throws Throwable
    {
        for (boolean shared : new boolean[]{ false, true })
        {
            createTable();
            Content content = new Content(1000);
            content.density = 1;
            content.sstable(0, shared ? 1 : 3);
            content.deletedCells = 0.2;
            content.sstable(shared ? 0 : 1, shared ? 1 : 3);
            content.deletedCells = 0.5;
            content.deletionTimes = new long[]{ YOUNG[0], OLD[0] };
            content.sstable(shared ? 0 : 2, shared ? 1 : 3);

            Object[] results = compactCopying();
            StatsMetadata copying = ((Result) results[0]).metadata.get(0);
            StatsMetadata walking = ((Result) results[3]).metadata.get(0);
            assertThat((double) copying.totalRows).isBetween(walking.totalRows * 0.88, walking.totalRows * 1.12);
            // Cells that are copied without their row are taken to have a share of the size of rows.
            assertThat((double) copying.totalColumnsSet).isBetween(walking.totalColumnsSet * 0.8, walking.totalColumnsSet * 1.1);
            double tombstones = count(walking.estimatedTombstoneDropTime);
            assertThat(tombstones).isGreaterThan(1000);
            assertThat(count(copying.estimatedTombstoneDropTime)).isBetween(tombstones * 0.88, tombstones * 1.12);
        }
    }

    /// The numbers of rows and the sizes of partitions that are merged in parts, where much of what is stored are deletions,
    /// and where one of the sstables may have some to purge.
    @Test
    public void testCountsOfMergedDeletions() throws Throwable
    {
        for (boolean purged : new boolean[]{ false, true })
        {
            createTable();
            Content content = new Content(1400);
            content.partitions = 4;
            content.density = 1;
            content.rows = 3000;
            content.smallRows = true;
            content.deletedRows = 1;
            content.sstable();
            if (purged)
                content.deletionTimes = new long[]{ YOUNG[0], YOUNG[1], YOUNG[2], OLD[0] };
            content.sstable();

            Object[] results = compactCopying();
            assertFewRowsAreWalked(results, "purged " + purged);
            StatsMetadata copying = ((Result) results[0]).metadata.get(0);
            StatsMetadata walking = ((Result) results[3]).metadata.get(0);
            assertThat((double) copying.totalRows).isBetween(walking.totalRows * 0.8, walking.totalRows * 1.2);
            // The one is the size of what is stored, and the other of the data in it.
            double size = walking.estimatedPartitionSize.mean();
            assertThat((double) copying.estimatedPartitionSize.mean()).isBetween(size / 3, size * 3);
        }
    }

    /// What is copied inside a row that is walked, because it is too large to be copied, is not counted as rows.
    @Test
    public void testCountsOfLargeRows() throws Throwable
    {
        createTable();
        for (int sstable = 0; sstable < 2; ++sstable)
        {
            for (int pk = 0; pk < 20; ++pk)
                for (int key = sstable * 1000; key < (sstable + 1) * 1000; ++key)
                    execute("UPDATE %s SET m[?] = ? WHERE pk = ? AND ck = 0", key, "value " + key, pk);
            flush();
        }

        Object[] results = compactCopying();
        assertThat(((long[]) results[1])[1]).isGreaterThan(20);
        assertEquals(20, ((Result) results[0]).metadata.get(0).totalRows);
    }

    /// What expires has done so in the second that is its local deletion time.
    @Test
    public void testPurgeInSecondOfExpiration() throws Throwable
    {
        createTable("CREATE TABLE %s " + COLUMNS + " WITH memtable = 'trie' AND gc_grace_seconds = " + GC_GRACE);
        disableCompaction();
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, '1') USING TTL 100");
        flush();

        Set<SSTableReader> sources = cfs().getLiveSSTables();
        long expiration = Iterables.getOnlyElement(sources).getSSTableMetadata().minLocalDeletionTime;
        for (long time : new long[]{ expiration - 1, expiration })
            try (CompactionController controller = new CompactionController(cfs(), sources, time - GC_GRACE);
                 CompactionTrie trie = new CompactionTrie(OperationType.COMPACTION, sources, null, controller,
                                                          RateLimiter.create(Double.MAX_VALUE), time, (key, written) -> {}))
            {
                StoredPurger purger = trie.partitions().storedPurger();
                assertEquals(time == expiration, purger.mayChange(expiration, 100));
                // a tombstone of that time
                assertFalse(purger.mayChange(expiration, Cell.NO_TTL));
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
