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
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.context.CounterContext;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.rows.BufferCellData;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.BasicDeletionAwareTrie;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.InMemoryDeletionAwareTrie;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrie;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrieWriter;
import org.apache.cassandra.db.tries.OnDiskNodeWriter;
import org.apache.cassandra.db.tries.Trie;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.db.tries.TrieUtil;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.CounterId;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

import static org.apache.cassandra.db.partitions.PartitionTriePayloads.TIMESTAMP_EPOCH;
import static org.apache.cassandra.db.partitions.TrieBackedPartition.BYTE_COMPARABLE_VERSION;
import static org.apache.cassandra.db.partitions.TrieBackedPartition.PARTITION_MARKER;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/// Tests that merging the stored branches of tries of partitions gives what a merge of their content does, for all
/// kinds of content that the live branches have, and that it counts the same.
public class PartitionTriePayloadMergerTest
{
    /// A second that is some way after the epoch of the format.
    private static final long NOW = TIMESTAMP_EPOCH / 1_000_000 + 400L * 86400;
    private static final int[] PAGE_SIZES = { 256, 4096 };
    private static final int MAX_TRIES = 20;

    private static DeserializationHelper helper;

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
        CounterId.getLocalId();
        TableMetadata metadata = TableMetadata.builder("ks", "tbl")
                                              .addPartitionKeyColumn("pk", Int32Type.instance)
                                              .addRegularColumn("v", Int32Type.instance)
                                              .build();
        helper = new DeserializationHelper(metadata, MessagingService.VERSION_DS_21, DeserializationHelper.Flag.LOCAL);
    }

    /// What merges the content that is walked. It counts the partitions and the rows with several versions.
    private static class Resolver implements Trie.CollectionMergeResolver<Object>
    {
        final long[] partitions = new long[MAX_TRIES + 1];
        final long[] rows = new long[MAX_TRIES + 1];
        int resolved;

        @Override
        public Object resolve(Object first, Object second)
        {
            return resolve(Arrays.asList(first, second));
        }

        @Override
        public Object resolve(Collection<Object> contents)
        {
            ++resolved;
            Object merged = null;
            for (Object content : contents)
            {
                if (TrieBackedPartition.isPartitionBoundary(content))
                {
                    ++partitions[contents.size()];
                    return PARTITION_MARKER;
                }
                merged = merged == null ? content : TrieBackedRow.mergeData(merged, content);
            }
            if (merged instanceof LivenessInfo)
                ++rows[contents.size()];
            return merged;
        }
    }

    private static ByteBuffer path(int... bytes)
    {
        ByteBuffer path = ByteBuffer.allocate(bytes.length);
        for (int b : bytes)
            path.put((byte) b);
        path.flip();
        return path;
    }

    private static ByteBuffer path(ByteBuffer start, int... bytes)
    {
        ByteBuffer path = ByteBuffer.allocate(start.remaining() + bytes.length);
        path.put(start.duplicate());
        path.put(path(bytes));
        path.flip();
        return path;
    }

    private static InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> trieOf(Map<ByteBuffer, Object> contents)
    {
        InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> trie = TrieBackedRow.newTrie();
        // There are no deletions.
        var mutator = trie.<Object, TrieTombstoneMarker>mutator((existing, update) -> update,
                                                               TrieTombstoneMarker::mergeUpdate,
                                                               (existing, deletion) -> existing,
                                                               (deletion, update) -> update,
                                                               false,
                                                               v -> false);
        try
        {
            // The markers have nothing below them until the rest is there.
            for (Map.Entry<ByteBuffer, Object> entry : new TreeMap<>(contents).descendingMap().entrySet())
                mutator.apply(DeletionAwareTrie.singleton(ByteComparable.preencoded(BYTE_COMPARABLE_VERSION, entry.getKey()),
                                                          BYTE_COMPARABLE_VERSION,
                                                          entry.getValue()));
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new AssertionError(e);
        }
        return trie;
    }

    private static ByteBuffer store(BasicDeletionAwareTrie<Object, TrieTombstoneMarker> trie, PartitionTriePayloads.Serializers serializers, int pageSize)
    {
        try (DataOutputBuffer out = new TrieUtil.PagedDataOutputBuffer(pageSize))
        {
            long root = OnDiskDeletionAwareTrieWriter.write(trie, serializers.live(), serializers.deletions(), out, OnDiskNodeWriter.Type.PAGE_AWARE_WITH_SPANS);
            ByteBuffer stored = out.asNewBuffer();
            assertEquals(stored.remaining(), root);
            return stored;
        }
        catch (IOException e)
        {
            throw new AssertionError(e);
        }
    }

    private static OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> open(ByteBuffer stored, boolean isCounterTable)
    {
        return OnDiskDeletionAwareTrie.open(stored,
                                            PartitionTriePayloads.liveDeserializer(helper, isCounterTable, "form"),
                                            PartitionTriePayloads.deletionDeserializer(),
                                            BYTE_COMPARABLE_VERSION,
                                            OnDiskCursor.ChildOrder.FIRST_CLOSEST,
                                            stored.remaining());
    }

    private static OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> write(BasicDeletionAwareTrie<Object, TrieTombstoneMarker> trie,
                                                                              PartitionTriePayloads.Serializers serializers,
                                                                              boolean isCounterTable,
                                                                              int pageSize)
    {
        return open(store(trie, serializers, pageSize), isCounterTable);
    }

    private static Map<ByteBuffer, String> read(DeletionAwareTrie<Object, TrieTombstoneMarker> trie)
    {
        Map<ByteBuffer, String> contents = new TreeMap<>();
        for (Map.Entry<ByteComparable.Preencoded, Object> entry : trie.contentOnlyTrie().entrySet())
            contents.put(ByteBuffer.wrap(entry.getKey().asComparableBytes(BYTE_COMPARABLE_VERSION).remainingBytesToArray()), toString(entry.getValue()));
        return contents;
    }

    private static String toString(Object content)
    {
        if (content instanceof CellData)
        {
            CellData<?, ?> cell = (CellData<?, ?>) content;
            return "cell " + cell.timestamp() + ' ' + cell.ttl() + ' ' + cell.localDeletionTime() + (cell.isCounterCell() ? " counter " : " ") + ByteBufferUtil.bytesToHex(cell.buffer());
        }
        if (content instanceof LivenessInfo)
        {
            LivenessInfo info = (LivenessInfo) content;
            return info.isEmpty() ? "row" : "row " + info.timestamp() + ' ' + info.ttl() + ' ' + info.localExpirationTime();
        }
        if (TrieBackedPartition.isPartitionBoundary(content))
            return "partition";
        assertTrue(content == TrieBackedRow.COMPLEX_COLUMN_MARKER);
        return "complex column";
    }

    /// Merges the tries with everything walked, and with what they have stored, checks that the results are the same,
    /// and returns the second. `merged` is given the contents that this had to merge, and `counts` what was counted.
    private static OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> mergeBothWays(String message,
                                                                                      List<BasicDeletionAwareTrie<Object, TrieTombstoneMarker>> tries,
                                                                                      boolean isCounterTable,
                                                                                      int pageSize,
                                                                                      Resolver walked,
                                                                                      Resolver notStored)
    {
        PartitionTriePayloads.Serializers walkingSerializers = PartitionTriePayloads.serializers();
        PartitionTriePayloads.Serializers mergingSerializers = PartitionTriePayloads.serializers("form", isCounterTable);
        OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> expected = write(merge(tries, walked), walkingSerializers, isCounterTable, pageSize);
        OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> actual = write(merge(tries, notStored), mergingSerializers, isCounterTable, pageSize);
        assertEquals(message, read(expected), read(actual));

        // What was merged in one way or the other is what a walk merges.
        for (int versions = 2; versions < notStored.rows.length; ++versions)
        {
            if (versions < mergingSerializers.mergedRows().length)
            {
                notStored.rows[versions] += mergingSerializers.mergedRows()[versions];
                notStored.partitions[versions] += mergingSerializers.mergedPartitions()[versions];
            }
        }
        assertArrayEquals(message, walked.rows, notStored.rows);
        assertArrayEquals(message, walked.partitions, notStored.partitions);
        return actual;
    }

    private static BasicDeletionAwareTrie<Object, TrieTombstoneMarker> merge(List<BasicDeletionAwareTrie<Object, TrieTombstoneMarker>> tries, Resolver resolver)
    {
        return BasicDeletionAwareTrie.merge(tries, resolver, TrieTombstoneMarker::merge, TrieBackedRow::deleteData);
    }

    private static long randomTimestamp(Random rand, long base)
    {
        switch (rand.nextInt(4))
        {
            case 0:
                return base;
            case 1:
                return base + rand.nextInt(3) - 1;
            case 2:
                return base + rand.nextInt(5_000_000);
            default:
                return NOW * 1_000_000 + rand.nextInt(3);
        }
    }

    /// With the ones that are close to each other, things with different TTLs expire in the same second.
    private static int randomTTL(Random rand)
    {
        return rand.nextInt(4) == 0 ? 1 + rand.nextInt(100_000) : 59 + rand.nextInt(3);
    }

    /// A local time that is what the timestamp and the TTL imply, or not. What expires does not do so before its TTL.
    private static long randomLocalTime(Random rand, long timestamp, int ttl)
    {
        return Math.max(Math.floorDiv(timestamp, 1_000_000L) + (rand.nextBoolean() ? 0 : rand.nextInt(3) - 1), 0) + ttl;
    }

    private static LivenessInfo randomLiveness(Random rand, long base, boolean expiring)
    {
        long timestamp = randomTimestamp(rand, base);
        switch (rand.nextInt(expiring ? 6 : 3))
        {
            case 0:
                return LivenessInfo.EMPTY;
            case 1:
            case 2:
                return LivenessInfo.create(timestamp, NOW);
            case 3:
                return LivenessInfo.withExpirationTime(timestamp, LivenessInfo.EXPIRED_LIVENESS_TTL, randomLocalTime(rand, timestamp, 0));
            default:
                int ttl = randomTTL(rand);
                return LivenessInfo.withExpirationTime(timestamp, ttl, randomLocalTime(rand, timestamp, ttl));
        }
    }

    private static CellData<?, ?> randomCell(Random rand, long base, boolean expiring)
    {
        long timestamp = randomTimestamp(rand, base);
        ByteBuffer value = ByteBuffer.wrap(new byte[rand.nextInt(4) == 0 ? rand.nextInt(100) : rand.nextInt(3)]);
        if (value.hasRemaining())
            value.put(value.limit() - 1, (byte) rand.nextInt(4));
        if (rand.nextBoolean())
            for (int i = 0; i < value.limit(); ++i)
                value.put(i, (byte) rand.nextInt());
        switch (rand.nextInt(expiring ? 4 : 1))
        {
            case 1:
            case 2:
                int ttl = randomTTL(rand);
                return new BufferCellData(value, timestamp, randomLocalTime(rand, timestamp, ttl), ttl, false);
            case 3:
                return new BufferCellData(ByteBufferUtil.EMPTY_BYTE_BUFFER, timestamp, randomLocalTime(rand, timestamp, 0), CellData.NO_TTL, false);
            default:
                return new BufferCellData(value, timestamp, CellData.NO_DELETION_TIME, CellData.NO_TTL, false);
        }
    }

    /// The content of several tries that have some of the same partitions, rows and cells. The bytes of the keys are
    /// chosen so that none of them is a prefix of another of the same kind.
    private static List<Map<ByteBuffer, Object>> randomContents(Random rand, int count)
    {
        int partitions = 1 + rand.nextInt(rand.nextBoolean() ? 3 : 40);
        int rows = 1 + rand.nextInt(rand.nextBoolean() ? 3 : 40);
        int columns = 1 + rand.nextInt(4);
        double share = rand.nextInt(3) == 0 ? 1 : 0.2 + 0.8 * rand.nextDouble();
        boolean expiring = rand.nextInt(3) > 0;
        long base = rand.nextInt(4) == 0 ? rand.nextInt(1000) : NOW * 1_000_000 + rand.nextInt(1_000_000);
        // Tries like the ones of real sstables, the content of which was written at one time.
        boolean oneTimeEach = rand.nextInt(3) == 0;
        List<Map<ByteBuffer, Object>> tries = new ArrayList<>();
        for (int t = 0; t < count; ++t)
        {
            Map<ByteBuffer, Object> contents = new TreeMap<>();
            long triesBase = oneTimeEach ? base + t * 1000L : base;
            for (int p = 0; p < partitions; ++p)
            {
                ByteBuffer partition = path(1 + p / 7, 100 + p % 7, 55, 1 + p * 31 % 200, 0);
                for (int r = 0; r < rows; ++r)
                {
                    if (rand.nextDouble() >= share)
                        continue;
                    ByteBuffer row = path(partition, 64, 1 + r / 5, 1 + r % 5 * 50);
                    LivenessInfo liveness = oneTimeEach ? LivenessInfo.create(triesBase, NOW) : randomLiveness(rand, base, expiring);
                    int cells = 0;
                    for (int c = 0; c < columns; ++c)
                    {
                        if (rand.nextDouble() >= share)
                            continue;
                        ++cells;
                        ByteBuffer column = path(row, 1 + c);
                        boolean complex = c == 2;
                        if (complex)
                            contents.put(column, TrieBackedRow.COMPLEX_COLUMN_MARKER);
                        for (int cell = complex ? rand.nextInt(4) : 0; cell >= 0; --cell)
                            contents.put(complex ? path(column, 1 + cell, 9) : column,
                                         oneTimeEach ? new BufferCellData(ByteBufferUtil.bytes(rand.nextInt()), triesBase, CellData.NO_DELETION_TIME, CellData.NO_TTL, false)
                                                     : randomCell(rand, base, expiring));
                    }
                    if (cells == 0 && liveness.isEmpty())
                        continue;
                    contents.put(row, liveness);
                    contents.put(partition, PARTITION_MARKER);
                }
            }
            if (contents.isEmpty())
            {
                contents.put(path(1, 0), PARTITION_MARKER);
                contents.put(path(1, 0, 64), LivenessInfo.create(base, NOW));
            }
            tries.add(contents);
        }
        return tries;
    }

    @Test
    public void testMerge()
    {
        int walkedContents = 0;
        int notStoredContents = 0;
        for (int i = 0; i < 1500; ++i)
        {
            Random rand = new Random(i);
            int count = 2 + rand.nextInt(rand.nextInt(20) == 0 ? MAX_TRIES - 1 : 4);
            int page = PAGE_SIZES[rand.nextInt(PAGE_SIZES.length)];
            List<BasicDeletionAwareTrie<Object, TrieTombstoneMarker>> tries = new ArrayList<>();
            for (Map<ByteBuffer, Object> contents : randomContents(rand, count))
            {
                InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> trie = trieOf(contents);
                OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> stored = write(trie, PartitionTriePayloads.serializers(), false, PAGE_SIZES[rand.nextInt(PAGE_SIZES.length)]);
                assertEquals("Seed " + i, read(trie), read(stored));
                tries.add(stored);
            }

            Resolver walked = new Resolver();
            Resolver notStored = new Resolver();
            OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> result = mergeBothWays("Seed " + i, tries, false, page, walked, notStored);
            walkedContents += walked.resolved;
            notStoredContents += notStored.resolved;

            // The results of merges are merged like anything else.
            tries.set(0, result);
            mergeBothWays("Seed " + i + ", with the result", tries, false, page, new Resolver(), new Resolver());
        }
        assertTrue("Walked " + notStoredContents + " of " + walkedContents, notStoredContents < walkedContents / 4);
    }

    /// Partitions whose rows and cells were all written at the given second, with the TTL that they are given.
    private static ByteBuffer partitionsWrittenAt(long second, int ttl, boolean byUpdates)
    {
        long timestamp = second * 1_000_000;
        LivenessInfo row = byUpdates ? LivenessInfo.EMPTY
                                     : ttl > 0 ? LivenessInfo.withExpirationTime(timestamp, ttl, second + ttl)
                                               : LivenessInfo.create(timestamp, second);
        CellData<?, ?> cell = new BufferCellData(ByteBufferUtil.bytes(second), timestamp, ttl > 0 ? second + ttl : CellData.NO_DELETION_TIME, ttl, false);
        Map<ByteBuffer, Object> contents = new TreeMap<>();
        for (int p = 0; p < 10; ++p)
        {
            ByteBuffer partition = path(1, p, 0);
            contents.put(partition, PARTITION_MARKER);
            contents.put(path(partition, 64), row);
            for (int column = 1; column <= 4; ++column)
                contents.put(path(partition, 64, column), cell);
        }
        return store(trieOf(contents), PartitionTriePayloads.serializers(), 4096);
    }

    /// If one of the tries has a new version of everything, the result is stored in the same bytes as it: the rows and
    /// partitions carry the times that their cells need.
    @Test
    public void testOneNewVersion()
    {
        for (boolean byUpdates : new boolean[]{ false, true })
            for (int newTTL : new int[]{ 0, 60 })
                for (int oldTTL : new int[]{ 0, 60, 100 })
                {
                    ByteBuffer newest = partitionsWrittenAt(NOW + 1, newTTL, byUpdates);
                    ByteBuffer old = partitionsWrittenAt(NOW, oldTTL, byUpdates);
                    for (List<ByteBuffer> tries : List.of(List.of(newest, old), List.of(old, newest), List.of(old, newest, old)))
                    {
                        List<BasicDeletionAwareTrie<Object, TrieTombstoneMarker>> sources = new ArrayList<>();
                        for (ByteBuffer trie : tries)
                            sources.add(open(trie, false));
                        Resolver notStored = new Resolver();
                        ByteBuffer merged = store(merge(sources, notStored), PartitionTriePayloads.serializers("form", false), 4096);
                        assertEquals(0, notStored.resolved);
                        assertEquals(ByteBufferUtil.bytesToHex(newest), ByteBufferUtil.bytesToHex(merged));
                    }
                }
    }

    private static CellData<?, ?> counter(long timestamp, int id, long clock, long value)
    {
        ByteBuffer context = CounterContext.instance().createGlobal(CounterId.fromInt(id), clock, value);
        return new BufferCellData(context, timestamp, CellData.NO_DELETION_TIME, CellData.NO_TTL, true);
    }

    /// Different versions of a counter are added up by a walk. The rest of a trie that has such ones is still merged.
    @Test
    public void testCounters()
    {
        long timestamp = NOW * 1_000_000;
        Map<ByteBuffer, Object> one = new TreeMap<>();
        Map<ByteBuffer, Object> other = new TreeMap<>();
        for (int p = 1; p < 100; ++p)
        {
            for (Map<ByteBuffer, Object> contents : List.of(one, other))
            {
                contents.put(path(1, p, 0), PARTITION_MARKER);
                contents.put(path(1, p, 0, 64), LivenessInfo.EMPTY);
            }
            one.put(path(1, p, 0, 64, 1), counter(timestamp + 1, 1, 10, 3));
            other.put(path(1, p, 0, 64, p % 10 == 0 ? 1 : 2), counter(timestamp, 2, 11, 4));
        }

        List<BasicDeletionAwareTrie<Object, TrieTombstoneMarker>> tries = List.of(write(trieOf(one), PartitionTriePayloads.serializers(), true, 256),
                                                                                write(trieOf(other), PartitionTriePayloads.serializers(), true, 256));
        for (int page : PAGE_SIZES)
        {
            Resolver walked = new Resolver();
            Resolver notStored = new Resolver();
            Map<ByteBuffer, String> result = read(mergeBothWays("Counters", tries, true, page, walked, notStored));
            assertEquals(99 * 4 - 9, result.size());
            String sum = result.get(path(1, 10, 0, 64, 1));
            assertTrue(sum, sum.startsWith("cell " + (timestamp + 1) + " 0 ") && sum.contains("counter"));
            // Partition and row of 99, and 9 counters.
            assertEquals(2 * 99 + 9, walked.resolved);
            assertTrue("Walked " + notStored.resolved, notStored.resolved >= 9 && notStored.resolved < 2 * 99);
        }
    }
}
