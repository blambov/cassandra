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
import java.io.UncheckedIOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import com.google.common.collect.Iterables;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.context.CounterContext;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.rows.BufferCellData;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.TrieTombstonePurger;
import org.apache.cassandra.db.tries.BasicDeletionAwareTrie;
import org.apache.cassandra.db.tries.BasicTrieSections;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.InMemoryDeletionAwareTrie;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrie;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrieWriter;
import org.apache.cassandra.db.tries.OnDiskNodeWriter;
import org.apache.cassandra.db.tries.OnDiskTrieWriter;
import org.apache.cassandra.db.tries.RangeTrie;
import org.apache.cassandra.db.tries.StoredBranchMerger;
import org.apache.cassandra.db.tries.StoredBranchMergerTest;
import org.apache.cassandra.db.tries.Trie;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.db.tries.TrieUtil;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.CounterId;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

import static org.apache.cassandra.db.partitions.PartitionTriePayloads.TIMESTAMP_EPOCH;
import static org.apache.cassandra.db.partitions.TrieBackedPartition.BYTE_COMPARABLE_VERSION;
import static org.apache.cassandra.db.partitions.TrieBackedPartition.PARTITION_MARKER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/// Tests that merging the stored branches of tries of partitions gives what a merge of their content does, for all
/// kinds of content that they have, and that it counts the same.
public class PartitionTriePayloadMergerTest
{
    private static final Logger logger = LoggerFactory.getLogger(PartitionTriePayloadMergerTest.class);

    /// A second that is some way after the epoch of the format.
    private static final long NOW = TIMESTAMP_EPOCH / 1_000_000 + 400L * 86400;
    private static final int[] PAGE_SIZES = { 256, 4096 };
    private static final int MAX_TRIES = 20;
    private static final int MAX_PIECE = 1 << 22;
    private static final long TOO_NEW_TO_DELETE = Long.MAX_VALUE - 10_000_000_000L;

    private static TableMetadata metadata;
    private static DeserializationHelper helper;

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
        CounterId.getLocalId();
        metadata = TableMetadata.builder("ks", "tbl")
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
        int resolvedMarkers;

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

        Trie.CollectionMergeResolver<TrieTombstoneMarker> markers()
        {
            return contents ->
            {
                ++resolvedMarkers;
                return TrieTombstoneMarker.merge(contents);
            };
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
        return path(start, path(bytes));
    }

    private static ByteBuffer path(ByteBuffer start, ByteBuffer rest)
    {
        ByteBuffer path = ByteBuffer.allocate(start.remaining() + rest.remaining());
        path.put(start.duplicate());
        path.put(rest.duplicate());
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

    /// A trie in the form that it is stored in, in pages of some size and as one piece, with bounds of the times that it
    /// has.
    private static class Stored
    {
        final ByteBuffer pages;
        final byte[] piece;
        final long minTimestamp;
        final long maxTimestamp;
        final long minLocalDeletionTime;
        final int maxTTL;

        Stored(DeletionAwareTrie<Object, TrieTombstoneMarker> trie, int pageSize, long minTimestamp, long maxTimestamp)
        {
            this(trie, new Times(trie), pageSize, minTimestamp, maxTimestamp);
        }

        private Stored(DeletionAwareTrie<Object, TrieTombstoneMarker> trie, Times times, int pageSize, long minTimestamp, long maxTimestamp)
        {
            this(store(trie, PartitionTriePayloads.serializers(), pageSize),
                 ByteBufferUtil.getArray(store(trie, PartitionTriePayloads.serializers(), MAX_PIECE)),
                 minTimestamp,
                 maxTimestamp,
                 times.minLocalDeletionTime,
                 times.maxTTL);
        }

        private Stored(ByteBuffer pages, byte[] piece, long minTimestamp, long maxTimestamp, long minLocalDeletionTime, int maxTTL)
        {
            this.pages = pages;
            this.piece = piece;
            this.minTimestamp = minTimestamp;
            this.maxTimestamp = maxTimestamp;
            this.minLocalDeletionTime = minLocalDeletionTime;
            this.maxTTL = maxTTL;
        }

        /// The same piece without knowledge of the times in it.
        Stored withoutBounds()
        {
            return new Stored(pages, piece, Long.MIN_VALUE, Long.MAX_VALUE, Long.MIN_VALUE, Integer.MAX_VALUE);
        }

        OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> open()
        {
            return open("form");
        }

        /// The trie with an object that says that it is stored in the given form. What is stored in another one than "form" is
        /// only walked.
        OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> open(String form)
        {
            return PartitionTriePayloadMergerTest.open(pages, liveDeserializer(form));
        }

        private OnDiskCursor.DataDeserializer<Object> liveDeserializer(String form)
        {
            return PartitionTriePayloads.liveDeserializer(helper, false, form, minTimestamp, maxTimestamp, minLocalDeletionTime, maxTTL);
        }

        /// Another piece with the same bounds.
        Stored withPiece(byte[] piece)
        {
            return new Stored(ByteBuffer.wrap(piece), piece, minTimestamp, maxTimestamp, minLocalDeletionTime, maxTTL);
        }

        /// What a compaction makes of this and another one. It has contexts that are not the ones of any payload.
        Stored mergedWith(Stored other, int pageSize) throws IOException
        {
            List<Stored> tries = List.of(this, other);
            return new Stored(store(PartitionTriePayloadMergerTest.merge(List.of(open(), other.open()), new Resolver()), PartitionTriePayloads.serializers("form", false), pageSize),
                              ByteBufferUtil.getArray(merge(newMerger(), tries)),
                              Math.min(minTimestamp, other.minTimestamp),
                              Math.max(maxTimestamp, other.maxTimestamp),
                              Math.min(minLocalDeletionTime, other.minLocalDeletionTime),
                              Math.max(maxTTL, other.maxTTL));
        }

        /// Merges the tries as one unit each. Returns null if that is not done.
        static ByteBuffer merge(StoredBranchMerger merger, List<Stored> tries) throws IOException
        {
            return merge(merger, MAX_PIECE, tries);
        }

        static ByteBuffer merge(StoredBranchMerger merger, int maxLength, List<Stored> tries) throws IOException
        {
            return merge(merger, maxLength, path(), tries);
        }

        /// As above, for what the tries have at and below the given path.
        static ByteBuffer merge(StoredBranchMerger merger, int maxLength, ByteBuffer path, List<Stored> tries) throws IOException
        {
            Object[] formats = new Object[tries.size()];
            byte[][] pieces = new byte[tries.size()][];
            long[] rootContext = new long[PartitionTriePayloads.CONTEXT_SIZE];
            for (int i = 0; i < pieces.length; ++i)
            {
                Stored trie = tries.get(i);
                OnDiskCursor.DataDeserializer<Object> deserializer = trie.liveDeserializer("form");
                deserializer.rootContext(rootContext, 0);
                formats[i] = deserializer.storedFormat();
                pieces[i] = trie.piece;
            }
            byte[] merged = StoredBranchMergerTest.mergeWhole(merger, maxLength, ByteBufferUtil.getArray(path), rootContext, formats, pieces);
            return merged != null ? ByteBuffer.wrap(merged) : null;
        }
    }

    private static StoredBranchMerger newMerger()
    {
        return PartitionTriePayloads.serializers("form", false).live().storedBranchMerger();
    }

    private static ByteBuffer store(BasicDeletionAwareTrie<Object, TrieTombstoneMarker> trie, PartitionTriePayloads.Serializers serializers, int pageSize)
    {
        return store(trie, serializers.live(), serializers, pageSize, TrieBackedRow::shouldPreserveContentWithoutChildren);
    }

    private static ByteBuffer store(BasicDeletionAwareTrie<Object, TrieTombstoneMarker> trie,
                                    OnDiskTrieWriter.DataSerializer<Object> liveSerializer,
                                    PartitionTriePayloads.Serializers serializers,
                                    int pageSize,
                                    Predicate<Object> shouldPreserveLiveWithoutChildren)
    {
        try (DataOutputBuffer out = new TrieUtil.PagedDataOutputBuffer(pageSize))
        {
            long root = OnDiskDeletionAwareTrieWriter.write(trie, liveSerializer, serializers.deletions(), out, OnDiskNodeWriter.Type.PAGE_AWARE_WITH_SPANS,
                                                            shouldPreserveLiveWithoutChildren,
                                                            TrieBackedRow::shouldPreserveContentWithoutChildren);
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
        return open(stored, isCounterTable, Long.MIN_VALUE, Long.MAX_VALUE);
    }

    private static OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> open(ByteBuffer stored, boolean isCounterTable, long minTimestamp, long maxTimestamp)
    {
        return open(stored, PartitionTriePayloads.liveDeserializer(helper, isCounterTable, "form", minTimestamp, maxTimestamp, Long.MIN_VALUE, Integer.MAX_VALUE));
    }

    private static OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> open(ByteBuffer stored, OnDiskCursor.DataDeserializer<Object> liveDeserializer)
    {
        return OnDiskDeletionAwareTrie.open(stored,
                                            liveDeserializer,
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
        assertEquals(message, readAll(expected), readAll(actual));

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
        return BasicDeletionAwareTrie.merge(tries, resolver, resolver.markers(), PartitionTriePayloadMergerTest::delete);
    }

    private static Object delete(TrieTombstoneMarker deletion, Object content)
    {
        return TrieBackedPartition.isPartitionBoundary(content) ? content : TrieBackedRow.deleteData(deletion, content);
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
                return (base < TOO_NEW_TO_DELETE ? NOW * 1_000_000 : base) + rand.nextInt(3);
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

    // Deletions

    /// The rows of the tries with deletions end with a byte that is between the ones of the bounds before and after them.
    private static final int BEFORE_ROW = 32;
    private static final int AT_ROW = 56;
    private static final int AFTER_ROW = 96;
    private static final int COLLECTION = 3;

    /// What the live branch and the deletion branches have, the latter in the order of a forward and of a reverse walk,
    /// which have the two markers that there can be at one position in different orders.
    private static List<String> readAll(DeletionAwareTrie<Object, TrieTombstoneMarker> trie)
    {
        List<String> contents = new ArrayList<>();
        for (Map.Entry<ByteBuffer, String> entry : read(trie).entrySet())
            contents.add(ByteBufferUtil.bytesToHex(entry.getKey()) + ' ' + entry.getValue());
        for (Direction direction : Direction.values())
            for (Map.Entry<ByteComparable.Preencoded, TrieTombstoneMarker> entry : trie.deletionOnlyTrie().entrySet(direction))
                contents.add(ByteBufferUtil.bytesToHex(ByteBuffer.wrap(entry.getKey().asComparableBytes(BYTE_COMPARABLE_VERSION).remainingBytesToArray()))
                             + ' ' + toString(entry.getValue()));
        return contents;
    }

    private static String toString(TrieTombstoneMarker marker)
    {
        return "marker " + toString(marker.leftDeletion()) + " to " + toString(marker.rightDeletion())
               + (marker.pointDeletion() != null ? " at " + toString(marker.pointDeletion()) : "")
               + (marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.ROW) ? " row" : "");
    }

    private static String toString(TrieTombstoneMarker.Covering deletion)
    {
        return deletion == null ? "none" : deletion.deletionKind() + "(" + deletion.markedForDeleteAt() + ' ' + deletion.localDeletionTime() + ')';
    }

    private static TrieTombstoneMarker.Covering randomDeletion(Random rand, long base, TrieTombstoneMarker.Kind kind)
    {
        long timestamp = randomTimestamp(rand, base);
        return TrieTombstoneMarker.covering(timestamp, randomLocalTime(rand, timestamp, 0), kind);
    }

    /// The deletion of what is below a path in a row, with the markers that a row with deletions has.
    private static RangeTrie<TrieTombstoneMarker> deletionInRow(ByteBuffer row, ByteBuffer path, TrieTombstoneMarker.Covering deletion)
    {
        RangeTrie<TrieTombstoneMarker> trie = RangeTrie.branch(preencoded(path), BYTE_COMPARABLE_VERSION, deletion);
        for (boolean beforeBranch : new boolean[]{ true, false })
            trie = trie.mergeWith(RangeTrie.point(preencoded(row), BYTE_COMPARABLE_VERSION, beforeBranch, TrieTombstoneMarker.LevelMarker.ROW),
                                  TrieTombstoneMarker::mergeUpdate);
        return trie;
    }

    private static ByteComparable preencoded(ByteBuffer path)
    {
        return ByteComparable.preencoded(BYTE_COMPARABLE_VERSION, path);
    }

    /// A trie that has what a sequence of writes leaves, i.e. nothing that is deleted by the deletions in it.
    private static class Partitions
    {
        final InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> trie = TrieBackedRow.newTrie();
        final InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker>.Mutator<Object, TrieTombstoneMarker> mutator =
            trie.mutator((existing, update) -> update,
                         TrieTombstoneMarker::mergeUpdate,
                         (existing, deletion) -> delete(deletion, existing),
                         PartitionTriePayloadMergerTest::delete,
                         true,
                         v -> false);
        long minTimestamp = Long.MAX_VALUE;
        long maxTimestamp = Long.MIN_VALUE;

        /// Adds a partition with the given content, and deletes what the given deletions do of it.
        Partitions add(ByteBuffer partition, TreeMap<ByteBuffer, Object> live, List<RangeTrie<TrieTombstoneMarker>> deletions) throws TrieSpaceExhaustedException
        {
            // The markers have nothing below them until the rest is there.
            for (Map.Entry<ByteBuffer, Object> entry : live.descendingMap().entrySet())
                addLive(path(partition, entry.getKey()), entry.getValue());
            addLive(partition, PARTITION_MARKER);
            for (RangeTrie<TrieTombstoneMarker> deletion : deletions)
                mutator.apply(DeletionAwareTrie.deletionBranch(preencoded(partition), BYTE_COMPARABLE_VERSION, deletion));
            return this;
        }

        private void addLive(ByteBuffer path, Object content) throws TrieSpaceExhaustedException
        {
            mutator.apply(DeletionAwareTrie.singleton(preencoded(path), BYTE_COMPARABLE_VERSION, content));
            boolean hasTimestamp = content instanceof CellData || content instanceof LivenessInfo && !((LivenessInfo) content).isEmpty();
            if (!hasTimestamp)
                return;
            long timestamp = content instanceof CellData ? ((CellData<?, ?>) content).timestamp() : ((LivenessInfo) content).timestamp();
            minTimestamp = Math.min(minTimestamp, timestamp);
            maxTimestamp = Math.max(maxTimestamp, timestamp);
        }

        Stored store(int pageSize)
        {
            Stored stored = new Stored(trie, pageSize, minTimestamp, maxTimestamp);
            assertEquals(readAll(trie), readAll(stored.open()));
            return stored;
        }
    }

    /// The first numbers of generators with seeds that are close to each other are not random.
    private static Random random(int seed)
    {
        return new Random(seed * 6364136223846793005L);
    }

    /// What the partitions of the tries of one test can have.
    private static class Shape
    {
        final int partitions;
        final int rows;
        final double partitionShare;
        final double rowShare;
        final double cellShare;
        final double deletedPartitions;
        final double deletedRanges;
        final double deletedRows;
        final double deletedCollections;
        final boolean expiring;
        /// Whether everything in a trie has one of a few timestamps, and different ones than what the other tries have.
        final boolean oneTimeEach;
        /// Whether the bounds that the tries come with are the ones of what they have.
        final boolean exactBounds;
        final long base;

        /// The same without deletions, for data with other timestamps.
        Shape withoutDeletions(long base)
        {
            return new Shape(this, base);
        }

        private Shape(Shape other, long base)
        {
            this.partitions = other.partitions;
            this.rows = other.rows;
            this.partitionShare = other.partitionShare;
            this.rowShare = other.rowShare;
            this.cellShare = other.cellShare;
            this.deletedPartitions = 0;
            this.deletedRanges = 0;
            this.deletedRows = 0;
            this.deletedCollections = 0;
            this.expiring = false;
            this.oneTimeEach = true;
            this.exactBounds = other.exactBounds;
            this.base = base;
        }

        Shape(Random rand)
        {
            partitions = 1 + rand.nextInt(rand.nextBoolean() ? 3 : 30);
            rows = 1 + rand.nextInt(rand.nextBoolean() ? 3 : 40);
            partitionShare = randomShare(rand);
            rowShare = randomShare(rand);
            cellShare = randomShare(rand);
            deletedPartitions = rand.nextInt(3) == 0 ? rand.nextDouble() : 0;
            deletedRanges = rand.nextInt(3) == 0 ? rand.nextDouble() * 0.3 : 0;
            deletedRows = rand.nextInt(3) == 0 ? rand.nextDouble() : 0;
            deletedCollections = rand.nextInt(3) == 0 ? rand.nextDouble() : 0;
            expiring = rand.nextInt(3) > 0;
            oneTimeEach = rand.nextInt(3) == 0;
            exactBounds = rand.nextInt(4) > 0;
            base = rand.nextInt(4) == 0 ? rand.nextInt(1000) - 500 : NOW * 1_000_000 + rand.nextInt(1_000_000);
        }

        private static double randomShare(Random rand)
        {
            return rand.nextInt(3) == 0 ? 1 : 0.2 + 0.8 * rand.nextDouble();
        }

        private static ByteBuffer clustering(ByteBuffer partition, int row, int end)
        {
            return path(partition, 64, 1 + row / 5, 1 + row % 5 * 50, end);
        }

        Stored trie(Random rand, int number, int pageSize) throws TrieSpaceExhaustedException, IOException
        {
            Stored stored = writtenTrie(rand, number, pageSize);
            if (rand.nextInt(4) == 0)
                stored = stored.mergedWith(writtenTrie(rand, number, pageSize), pageSize);
            return exactBounds ? stored : stored.withoutBounds();
        }

        private Stored writtenTrie(Random rand, int number, int pageSize) throws TrieSpaceExhaustedException
        {
            long base = oneTimeEach ? this.base + number * 10_000_000L : this.base;
            Partitions trie = new Partitions();
            boolean any = false;
            for (int p = 0; p < partitions || !any; ++p)
            {
                if (rand.nextDouble() >= partitionShare)
                    continue;
                ByteBuffer partition = path(1 + p / 7, 100 + p % 7, 55, 1 + p * 31 % 200, 0);
                TreeMap<ByteBuffer, Object> live = new TreeMap<>();
                List<RangeTrie<TrieTombstoneMarker>> deletions = new ArrayList<>();
                if (rand.nextDouble() < deletedPartitions)
                    deletions.add(RangeTrie.branch(ByteComparable.EMPTY, BYTE_COMPARABLE_VERSION, randomDeletion(rand, base, TrieTombstoneMarker.Kind.PARTITION)));
                ByteBuffer none = path();
                for (int r = 0; r < rows; ++r)
                {
                    if (rand.nextDouble() < deletedRanges)
                    {
                        int end = r + rand.nextInt(rand.nextBoolean() ? 3 : rows);
                        deletions.add(RangeTrie.range(preencoded(clustering(none, r, rand.nextBoolean() ? BEFORE_ROW : AFTER_ROW)), true,
                                                      preencoded(clustering(none, end + 1, rand.nextBoolean() ? BEFORE_ROW : AFTER_ROW)), false,
                                                      BYTE_COMPARABLE_VERSION,
                                                      randomDeletion(rand, base, TrieTombstoneMarker.Kind.RANGE)));
                    }
                    if (rand.nextDouble() >= rowShare)
                        continue;
                    ByteBuffer rowPath = clustering(none, r, AT_ROW);
                    if (rand.nextDouble() < deletedRows)
                        deletions.add(deletionInRow(rowPath, rowPath, randomDeletion(rand, base, TrieTombstoneMarker.Kind.ROW)));
                    if (rand.nextDouble() < deletedCollections)
                        deletions.add(deletionInRow(rowPath, path(rowPath, COLLECTION), randomDeletion(rand, base, TrieTombstoneMarker.Kind.COLUMN)));
                    addRow(rand, base, rowPath, live);
                }
                if (live.isEmpty() && deletions.isEmpty())
                    continue;

                any = true;
                trie.add(partition, live, deletions);
            }
            return trie.store(pageSize);
        }

        private void addRow(Random rand, long base, ByteBuffer row, Map<ByteBuffer, Object> live)
        {
            LivenessInfo liveness = randomLiveness(rand, base, expiring);
            int cells = 0;
            for (int column = 1; column <= COLLECTION; ++column)
            {
                if (rand.nextDouble() >= cellShare)
                    continue;
                ++cells;
                ByteBuffer path = path(row, column);
                if (column == COLLECTION)
                    live.put(path, TrieBackedRow.COMPLEX_COLUMN_MARKER);
                for (int cell = column == COLLECTION ? rand.nextInt(4) : 0; cell >= 0; --cell)
                    live.put(column == COLLECTION ? path(path, 1 + cell, 9) : path, randomCell(rand, base, expiring));
            }
            if (cells > 0 || !liveness.isEmpty())
                live.put(row, liveness);
        }
    }

    /// The form that a trie of a random test is given: in some of the tests one of them has another than the rest.
    private static String formOf(int seed, int trie)
    {
        return seed % 4 == 3 && trie == 0 ? "other" : "form";
    }

    /// Tries that have deletions of all kinds, which apply to what the others have or do not.
    @Test
    public void testMergeWithDeletions() throws TrieSpaceExhaustedException, IOException
    {
        long walkedContents = 0;
        long notStoredContents = 0;
        long walkedMarkers = 0;
        long notStoredMarkers = 0;
        StoredBranchMerger merger = newMerger();
        for (int i = 0; i < 1000; ++i)
        {
            Random rand = random(i);
            Shape shape = new Shape(rand);
            int count = 2 + rand.nextInt(rand.nextInt(20) == 0 ? MAX_TRIES - 1 : 4);
            int page = PAGE_SIZES[rand.nextInt(PAGE_SIZES.length)];
            List<Stored> sources = new ArrayList<>();
            List<BasicDeletionAwareTrie<Object, TrieTombstoneMarker>> tries = new ArrayList<>();
            long minTimestamp = Long.MAX_VALUE;
            long maxTimestamp = Long.MIN_VALUE;
            for (int t = 0; t < count; ++t)
            {
                Stored stored = shape.trie(rand, t, PAGE_SIZES[rand.nextInt(PAGE_SIZES.length)]);
                minTimestamp = Math.min(minTimestamp, stored.minTimestamp);
                maxTimestamp = Math.max(maxTimestamp, stored.maxTimestamp);
                sources.add(stored);
                tries.add(stored.open(formOf(i, t)));
            }

            String message = "Seed " + i;
            Resolver walked = new Resolver();
            Resolver notStored = new Resolver();
            List<String> expected = readAll(open(store(merge(tries, walked), PartitionTriePayloads.serializers(), page), false));
            ByteBuffer merged = store(merge(tries, notStored), PartitionTriePayloads.serializers("form", false), page);
            assertEquals(message, expected, readAll(open(merged, false)));
            assertEquals(message + ", as one unit", expected, readAll(open(Stored.merge(merger, sources), false)));
            walkedContents += walked.resolved;
            notStoredContents += notStored.resolved;
            walkedMarkers += walked.resolvedMarkers;
            notStoredMarkers += notStored.resolvedMarkers;

            // The results of merges are merged like anything else.
            tries.set(0, open(merged, false, minTimestamp, maxTimestamp));
            assertEquals(message + ", with the result",
                         readAll(open(store(merge(tries, new Resolver()), PartitionTriePayloads.serializers(), page), false)),
                         readAll(open(store(merge(tries, new Resolver()), PartitionTriePayloads.serializers("form", false), page), false)));
        }
        String message = "Walked " + notStoredContents + " of " + walkedContents + " contents and " + notStoredMarkers + " of " + walkedMarkers + " markers";
        logger.info(message);
        assertNotEquals(0, walkedMarkers);
        assertTrue(message, notStoredContents < walkedContents && notStoredMarkers < walkedMarkers);
    }

    /// What is longer than it can be is not merged.
    @Test
    public void testLengthLimitWithDeletions() throws TrieSpaceExhaustedException, IOException
    {
        for (int i = 0; i < 200; ++i)
        {
            Random rand = random(i);
            Shape shape = new Shape(rand);
            List<Stored> tries = List.of(shape.trie(rand, 0, 4096), shape.trie(rand, 1, 4096), shape.trie(rand, 2, 4096));
            ByteBuffer merged = Stored.merge(newMerger(), tries);
            assertEquals(merged, Stored.merge(newMerger(), merged.remaining(), tries));
            for (int j = 0; j < 10; ++j)
                assertNull(Stored.merge(newMerger(), j == 0 ? merged.remaining() - 1 : rand.nextInt(merged.remaining()), tries));
        }

        // The live content and the deletions are each shorter than the limit.
        long timestamp = NOW * 1_000_000;
        List<Stored> tries = new ArrayList<>();
        for (int t = 0; t < 10; ++t)
        {
            TreeMap<ByteBuffer, Object> live = new TreeMap<>();
            List<RangeTrie<TrieTombstoneMarker>> deletions = new ArrayList<>();
            for (int row = t; row < 1000; row += 10)
            {
                live.putAll(rows(timestamp, ByteBufferUtil.EMPTY_BYTE_BUFFER, row));
                ByteBuffer path = Shape.clustering(path(), row, AT_ROW);
                deletions.add(deletionInRow(path, path, TrieTombstoneMarker.covering(timestamp - 1 - row, NOW, TrieTombstoneMarker.Kind.ROW)));
            }
            tries.add(new Partitions().add(PARTITION, live, deletions).store(4096));
        }
        int length = Stored.merge(newMerger(), tries).remaining();
        for (int limit = length - 1; limit > length / 4; limit -= length / 50)
            assertNull(Stored.merge(newMerger(), limit, tries));
    }

    /// What one trie has is not lost with what is damaged in another one: if a bit of that is wrong, there is an error, or
    /// a result that has it, or no result. The merger can then be used for something else.
    @Test
    public void testDamagedDeletions() throws TrieSpaceExhaustedException, IOException
    {
        int[] outcomes = new int[3];
        // Every bit of a few small tries
        long timestamp = NOW * 1_000_000;
        ByteBuffer row = Shape.clustering(path(), 3, AT_ROW);
        Stored good = new Partitions().add(PARTITION, rows(TOO_NEW_TO_DELETE, ByteBufferUtil.EMPTY_BYTE_BUFFER, 1, 3), List.of()).store(4096);
        for (RangeTrie<TrieTombstoneMarker> deletion : List.of(rangeDeletion(timestamp, NOW, 2, 6),
                                                               deletionInRow(row, row, TrieTombstoneMarker.covering(timestamp, NOW, TrieTombstoneMarker.Kind.ROW)),
                                                               deletionInRow(row, path(row, COLLECTION), TrieTombstoneMarker.covering(timestamp, NOW, TrieTombstoneMarker.Kind.COLUMN)),
                                                               RangeTrie.branch(ByteComparable.EMPTY, BYTE_COMPARABLE_VERSION, TrieTombstoneMarker.covering(timestamp, NOW, TrieTombstoneMarker.Kind.PARTITION))))
            for (int[] rows : new int[][]{ {}, { 1 }, { 3, 4 } })
                for (long timeOfRows : new long[]{ timestamp - 1, timestamp + 1 })
                {
                    Stored rowsOnly = new Partitions().add(PARTITION, rows(timeOfRows, ByteBufferUtil.EMPTY_BYTE_BUFFER, 2, 3), List.of()).store(4096);
                    Stored withDeletions = new Partitions().add(PARTITION, rows(timeOfRows, ByteBufferUtil.EMPTY_BYTE_BUFFER, rows), List.of(deletion)).store(4096);
                    List<Stored> tries = List.of(good, rowsOnly.withoutBounds(), withDeletions.withoutBounds());
                    for (int bit = 0; bit < 8 * withDeletions.piece.length; ++bit)
                        for (Supplier<StoredBranchMerger> mergers : MERGERS)
                            mergeDamaged(tries, 2, bit, mergers, outcomes);
                }

        for (int i = 0; i < 400; ++i)
        {
            Random rand = random(i);
            Shape shape = new Shape(rand);
            List<Stored> tries = List.of(shape.withoutDeletions(TOO_NEW_TO_DELETE).trie(rand, 0, 4096),
                                         shape.trie(rand, 1, 4096).withoutBounds(),
                                         shape.trie(rand, 2, 4096).withoutBounds());
            for (int j = 0; j < 50; ++j)
            {
                int damaged = 1 + rand.nextInt(2);
                int bits = 8 * tries.get(damaged).piece.length;
                mergeDamaged(tries, damaged, bits - 1 - rand.nextInt(rand.nextBoolean() ? bits : Math.min(bits, 1000)), MERGERS.get(rand.nextInt(3)), outcomes);
            }
        }
        String message = "Errors: " + outcomes[0] + ", results: " + outcomes[1] + ", not merged: " + outcomes[2];
        logger.info(message);
        assertTrue(message, outcomes[0] > 1000 && outcomes[1] > 1000 && outcomes[2] > 100);
    }

    /// Payloads with a time that is not valid or with less bytes than their numbers take are not copied if they are looked at.
    /// They are left to the walk, whose readers tell what is wrong with them.
    @Test
    public void testInvalidPayloadsAreNotCopied() throws TrieSpaceExhaustedException, IOException
    {
        long timestamp = NOW * 1_000_000;
        ByteBuffer row = Shape.clustering(path(), 3, AT_ROW);
        TreeMap<ByteBuffer, Object> live = new TreeMap<>();
        // The partition gets the timestamp of the row, whose last cell has another one.
        live.put(row, LivenessInfo.create(timestamp, NOW));
        live.put(path(row, 1), new BufferCellData(ByteBufferUtil.EMPTY_BYTE_BUFFER, timestamp, CellData.MAX_DELETION_TIME, 100, false));
        live.put(path(row, 2), new BufferCellData(ByteBufferUtil.EMPTY_BYTE_BUFFER, timestamp + 21, CellData.NO_DELETION_TIME, CellData.NO_TTL, false));
        // Nothing has to be purged, but only looking at it tells.
        Stored stored = new Partitions().add(PARTITION, live, List.of()).store(4096).withoutBounds();
        assertEquals(ByteBuffer.wrap(stored.piece), Stored.merge(newPurgingMerger(0, 0), List.of(stored)));

        long localTime = CellData.MAX_DELETION_TIME - (NOW + 100);
        assertNull(Stored.merge(newPurgingMerger(0, 0), List.of(stored.withPiece(replace(stored.piece, vint(localTime), vint(localTime + (1L << 32)))))));
        // One more byte than there is
        byte[] longer = vint(21);
        longer[0] |= 0x80;
        assertNull(Stored.merge(newPurgingMerger(0, 0), List.of(stored.withPiece(replace(stored.piece, vint(21), longer)))));
    }

    private static byte[] vint(long value) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeVInt(value);
            return out.toByteArray();
        }
    }

    /// The given bytes with the only occurrence of a sequence replaced by another one of the same length.
    private static byte[] replace(byte[] bytes, byte[] sequence, byte[] by)
    {
        assertEquals(sequence.length, by.length);
        String hex = ByteBufferUtil.bytesToHex(ByteBuffer.wrap(bytes));
        String sequenceHex = ByteBufferUtil.bytesToHex(ByteBuffer.wrap(sequence));
        int index = hex.indexOf(sequenceHex);
        assertTrue(index >= 0 && index % 2 == 0);
        assertEquals(index, hex.lastIndexOf(sequenceHex));
        byte[] replaced = bytes.clone();
        System.arraycopy(by, 0, replaced, index / 2, by.length);
        return replaced;
    }

    /// Mergers that purge nothing, everything that expires or is deleted, and nothing although they have to look for it.
    private static final List<Supplier<StoredBranchMerger>> MERGERS = List.of(PartitionTriePayloadMergerTest::newMerger,
                                                                              PartitionTriePayloadMergerTest::newPurgingMerger,
                                                                              () -> newPurgingMerger(0, 0));

    /// Merges the tries with a bit of one of them changed, and checks that there is an error, or no result, or one with
    /// everything that the first trie has.
    private static void mergeDamaged(List<Stored> tries, int damaged, int bit, Supplier<StoredBranchMerger> mergers, int[] outcomes) throws IOException
    {
        StoredBranchMerger merger = mergers.get();
        byte[] bytes = tries.get(damaged).piece;
        bytes[bit / 8] ^= 1 << bit % 8;
        try
        {
            ByteBuffer result = Stored.merge(merger, tries);
            ++outcomes[result != null ? 1 : 2];
            if (result != null)
                assertHas(read(tries.get(0).open()), result);
        }
        catch (UncheckedIOException e)
        {
            ++outcomes[0];
        }
        bytes[bit / 8] ^= 1 << bit % 8;
        if (bit % 16 == 0)
            assertEquals(Stored.merge(mergers.get(), tries), Stored.merge(merger, tries));
    }

    /// A merger that purges everything that expires or is deleted.
    private static StoredBranchMerger newPurgingMerger()
    {
        return newPurgingMerger(Long.MAX_VALUE, Long.MAX_VALUE);
    }

    private static StoredBranchMerger newPurgingMerger(long now, long gcBefore)
    {
        Purge purge = new Purge(now, gcBefore, Long.MAX_VALUE);
        return PartitionTriePayloads.serializers("form", false, purge, purge).live().storedBranchMerger();
    }

    /// Checks that everything that the first is given with is in the second. Rows and partitions can be there for other
    /// reasons, and are not looked at if they have nothing of their own.
    private static void assertHas(Map<ByteBuffer, String> contents, ByteBuffer trie)
    {
        DeletionAwareTrie<Object, TrieTombstoneMarker> opened = open(trie, false);
        for (Map.Entry<ByteBuffer, String> entry : contents.entrySet())
            if (!entry.getValue().equals(toString(LivenessInfo.EMPTY)) && !entry.getValue().equals(toString(PARTITION_MARKER)))
                assertEquals(entry.getValue(), toString(opened.get(preencoded(entry.getKey()))));
    }

    private static final ByteBuffer PARTITION = path(1, 100, 55, 1, 0);

    /// Rows with one cell each, and the given value in it.
    private static TreeMap<ByteBuffer, Object> rows(long timestamp, ByteBuffer value, int... rows)
    {
        TreeMap<ByteBuffer, Object> live = new TreeMap<>();
        for (int row : rows)
        {
            live.put(Shape.clustering(path(), row, AT_ROW), LivenessInfo.create(timestamp, NOW));
            live.put(path(Shape.clustering(path(), row, AT_ROW), 1), new BufferCellData(value, timestamp, CellData.NO_DELETION_TIME, CellData.NO_TTL, false));
        }
        return live;
    }

    private static RangeTrie<TrieTombstoneMarker> rangeDeletion(long timestamp, long localDeletionTime, int from, int to)
    {
        return RangeTrie.range(preencoded(Shape.clustering(path(), from, BEFORE_ROW)), true,
                               preencoded(Shape.clustering(path(), to, AFTER_ROW)), false,
                               BYTE_COMPARABLE_VERSION,
                               TrieTombstoneMarker.covering(timestamp, localDeletionTime, TrieTombstoneMarker.Kind.RANGE));
    }

    /// The indexes at which the given bytes are found.
    private static List<Integer> find(byte[] in, byte... bytes)
    {
        List<Integer> found = new ArrayList<>();
        for (int i = 0; i + bytes.length <= in.length; ++i)
            if (Arrays.equals(in, i, i + bytes.length, bytes, 0, bytes.length))
                found.add(i);
        return found;
    }

    /// Markers that do not agree on the deletion between them, or have one that does not end, are left to a walk.
    @Test
    public void testMarkersThatDoNotAgree() throws TrieSpaceExhaustedException, IOException
    {
        long timestamp = NOW * 1_000_000;
        // The markers are the only place with this local time.
        int localTime = 0x35;
        Stored deletions = new Partitions().add(PARTITION, rows(timestamp, ByteBufferUtil.EMPTY_BYTE_BUFFER, 0, 9), List.of(rangeDeletion(timestamp, NOW + localTime, 2, 6))).store(4096);
        // An older deletion of the same rows, with which the markers are looked at.
        Stored others = new Partitions().add(PARTITION, rows(timestamp - 1, ByteBufferUtil.EMPTY_BYTE_BUFFER, 0, 2, 3, 6, 9), List.of(rangeDeletion(timestamp - 2, NOW, 2, 6))).store(4096);
        List<Stored> tries = List.of(deletions, others);
        ByteBuffer merged = Stored.merge(newMerger(), tries);
        assertEquals(readAll(open(ByteBuffer.wrap(deletions.piece), false)), readAll(open(merged, false)));

        byte[] stored = deletions.piece;
        byte deletion = (byte) (TrieTombstoneMarker.Kind.RANGE.ordinal() | PartitionTriePayloads.DELETION_HAS_LOCAL_TIME);
        byte time = (byte) (2 * localTime);
        int start = Iterables.getOnlyElement(find(stored, (byte) PartitionTriePayloads.MARKER_HAS_RIGHT, deletion, time));
        int end = Iterables.getOnlyElement(find(stored, (byte) PartitionTriePayloads.MARKER_HAS_LEFT, deletion, time));

        for (int marker : new int[]{ start, end })
        {
            stored[marker + 2] += 2;
            assertNull(Stored.merge(newMerger(), tries));
            stored[marker + 2] = time;
        }
        stored[start] |= PartitionTriePayloads.MARKER_LEFT_IS_RIGHT;
        assertNull(Stored.merge(newMerger(), tries));
        stored[start] ^= PartitionTriePayloads.MARKER_LEFT_IS_RIGHT;
        assertEquals(merged, Stored.merge(newMerger(), tries));
    }

    /// Something between the parts of a trie that is one piece is found.
    @Test
    public void testMarkersThatDoNotFit() throws TrieSpaceExhaustedException, IOException
    {
        RangeTrie<TrieTombstoneMarker> deletion = RangeTrie.branch(ByteComparable.EMPTY, BYTE_COMPARABLE_VERSION, TrieTombstoneMarker.covering(NOW * 1_000_000, NOW, TrieTombstoneMarker.Kind.PARTITION));
        Stored stored = new Partitions().add(path(), new TreeMap<>(), List.of(deletion)).store(4096);
        assertEquals(ByteBuffer.wrap(stored.piece), Stored.merge(newMerger(), List.of(stored, stored)));

        // [marker][its length]... with nothing in front of it, and nothing that has its distance to something else
        int length = stored.piece[0] == PartitionTriePayloads.MARKER_HAS_LEFT ? find(stored.piece, (byte) PartitionTriePayloads.MARKER_HAS_RIGHT).get(0) - 1 : -1;
        assertEquals(length, stored.piece[length]);

        byte[] longer = new byte[stored.piece.length + 1];
        System.arraycopy(stored.piece, 0, longer, 1, stored.piece.length);
        Stored withByteBefore = stored.withPiece(longer);
        assertThatThrownBy(() -> Stored.merge(newMerger(), List.of(stored, withByteBefore))).hasMessageContaining("marker that does not fit");

        longer = new byte[stored.piece.length + 1];
        System.arraycopy(stored.piece, 0, longer, 0, length);
        System.arraycopy(stored.piece, length, longer, length + 1, stored.piece.length - length);
        ++longer[length + 1];
        assertNull(Stored.merge(newMerger(), List.of(stored, stored.withPiece(longer))));
    }

    /// What a deletion of another trie deletes as a whole, or applies to nothing of, is not looked at.
    @Test
    public void testBoundsOfTimestamps() throws TrieSpaceExhaustedException, IOException
    {
        long timestamp = NOW * 1_000_000;
        ByteBuffer value = ByteBuffer.allocate(9);
        Arrays.fill(value.array(), (byte) 0xFF);
        for (int i = 0; i < 6; ++i)
        {
            int difference = i % 3 - 1;
            List<RangeTrie<TrieTombstoneMarker>> deletionsOfRows = new ArrayList<>();
            if (i < 3)
                deletionsOfRows.add(rangeDeletion(timestamp + difference, NOW, 2, 6));
            else
            {
                for (int row = 3; row <= 4; ++row)
                {
                    ByteBuffer path = Shape.clustering(path(), row, AT_ROW);
                    deletionsOfRows.add(deletionInRow(path, path, TrieTombstoneMarker.covering(timestamp + difference, NOW, TrieTombstoneMarker.Kind.ROW)));
                }
            }
            Stored deletions = new Partitions().add(PARTITION, new TreeMap<>(), deletionsOfRows).store(4096);
            Stored rows = new Partitions().add(PARTITION, rows(timestamp, value, 3, 4), List.of()).store(4096);
            List<String> expected = new ArrayList<>(readAll(deletions.open()));
            if (difference < 0)
                expected.addAll(1, readAll(rows.open()).subList(1, 5));
            assertEquals(expected, readAll(open(Stored.merge(newMerger(), List.of(deletions, rows)), false)));

            // Makes the cells ones that the merger cannot read.
            int[] cells = find(rows.piece, ByteBufferUtil.getArray(value)).stream().mapToInt(start -> start - 1).filter(start -> rows.piece[start] == PartitionTriePayloads.STATE_LIVE).toArray();
            assertEquals(2, cells.length);
            for (int cell : cells)
                rows.piece[cell] |= PartitionTriePayloads.HAS_TTL;
            assertNull(Stored.merge(newMerger(), List.of(deletions, rows.withoutBounds())));
            ByteBuffer merged = Stored.merge(newMerger(), List.of(deletions, rows));
            assertEquals(difference < 0 ? 2 : 0, find(ByteBufferUtil.getArray(merged), ByteBufferUtil.getArray(value)).size());
        }
    }

    /// A deletion branch inside a partition with one is an error.
    @Test
    public void testNestedDeletionBranches() throws TrieSpaceExhaustedException, IOException
    {
        long timestamp = NOW * 1_000_000;
        Stored inner = new Partitions().add(PARTITION, rows(timestamp, ByteBufferUtil.EMPTY_BYTE_BUFFER, 0), List.of(rangeDeletion(timestamp, NOW, 2, 6))).store(4096);
        // The deletion of a partition, taken from the start of a trie that has only that.
        Stored deletion = new Partitions().add(path(), new TreeMap<>(), List.of(RangeTrie.branch(ByteComparable.EMPTY, BYTE_COMPARABLE_VERSION,
                                                                                                TrieTombstoneMarker.covering(timestamp - 1, NOW, TrieTombstoneMarker.Kind.PARTITION)))).store(4096);
        // [pointer of no bytes][marker][its length][code]
        byte[] deletionBranch = Arrays.copyOf(deletion.piece, deletion.piece.length - 1 - markerLength(deletion.piece) - 2);
        ByteBuffer nested = ByteBuffer.allocate(1000);
        nested.put(deletionBranch).put(inner.piece);
        nested.put((byte) inner.piece.length).put((byte) 1);
        nested.put(deletion.piece, deletionBranch.length + 1, deletion.piece.length - deletionBranch.length - 2);
        nested.put((byte) (deletion.piece[deletion.piece.length - 1] | 1));
        nested.flip();
        byte[] piece = ByteBufferUtil.getArray(nested);

        for (Stored bounds : List.of(inner, inner.withoutBounds()))
        {
            Stored one = bounds.withPiece(piece);
            assertThatThrownBy(() -> Stored.merge(newMerger(), List.of(one, one))).hasMessageContaining("deletion branch inside another");
        }
    }

    /// The length of the content of the last node of a trie, which has less than 64 bytes of it and an alternate branch.
    private static int markerLength(byte[] piece)
    {
        return piece[piece.length - 2];
    }

    /// Deletions in counter tables are left to a walk.
    @Test
    public void testDeletionsOfCounters() throws TrieSpaceExhaustedException, IOException
    {
        long timestamp = NOW * 1_000_000;
        Stored rows = new Partitions().add(PARTITION, rows(timestamp, ByteBufferUtil.EMPTY_BYTE_BUFFER, 0), List.of()).store(4096);
        Stored others = new Partitions().add(PARTITION, rows(timestamp, ByteBufferUtil.EMPTY_BYTE_BUFFER, 1), List.of()).store(4096);
        Stored deletions = new Partitions().add(PARTITION, rows(timestamp, ByteBufferUtil.EMPTY_BYTE_BUFFER, 1), List.of(rangeDeletion(timestamp, NOW, 2, 6))).store(4096);
        StoredBranchMerger merger = PartitionTriePayloads.serializers("form", true).live().storedBranchMerger();
        assertNotNull(Stored.merge(merger, List.of(rows, others)));
        assertNull(Stored.merge(merger, List.of(rows, deletions)));
        assertNotNull(Stored.merge(newMerger(), List.of(rows, deletions)));
    }

    // Purging

    /// The times that the statistics of an sstable are made of.
    private static class Times extends MetadataCollector
    {
        long minTimestamp = Long.MAX_VALUE;
        long maxTimestamp = Long.MIN_VALUE;
        long minLocalDeletionTime = Long.MAX_VALUE;
        long maxLocalDeletionTime = Long.MIN_VALUE;
        int minTTL = Integer.MAX_VALUE;
        int maxTTL = 0;
        boolean havePartitionDeletion;
        final Map<Long, Integer> dropTimes = new TreeMap<>();
        long rows;
        long cells;

        Times()
        {
            super(metadata.comparator);
        }

        /// The ones of everything that the given trie has.
        Times(DeletionAwareTrie<Object, TrieTombstoneMarker> trie)
        {
            this();
            for (Object content : trie.contentOnlyTrie().values())
            {
                if (content instanceof CellData)
                {
                    ++cells;
                    CellData<?, ?> cell = (CellData<?, ?>) content;
                    updateTTLs(cell.ttl(), cell.ttl());
                    add(cell.timestamp(), cell.localDeletionTime(), false);
                }
                else if (content instanceof LivenessInfo)
                {
                    ++rows;
                    LivenessInfo liveness = (LivenessInfo) content;
                    if (liveness.isEmpty())
                        continue;
                    updateTTLs(liveness.ttl(), liveness.ttl());
                    add(liveness.timestamp(), liveness.localExpirationTime(), false);
                }
            }
            for (TrieTombstoneMarker marker : trie.deletionOnlyTrie().values())
                for (TrieTombstoneMarker.Covering deletion : Arrays.asList(marker.leftDeletion(), marker.rightDeletion()))
                    if (deletion != null)
                        add(deletion.markedForDeleteAt(), deletion.localDeletionTime(), deletion.deletionKind() == TrieTombstoneMarker.Kind.PARTITION);
        }

        private void add(long timestamp, long localDeletionTime, boolean isPartitionDeletion)
        {
            updateTimes(timestamp, timestamp, localDeletionTime, localDeletionTime, isPartitionDeletion);
            if (localDeletionTime != CellData.NO_DELETION_TIME)
                addDropTime(localDeletionTime);
        }

        @Override
        public void updateTimes(long minTimestamp, long maxTimestamp, long minLocalDeletionTime, long maxLocalDeletionTime, boolean havePartitionDeletion)
        {
            this.minTimestamp = Math.min(this.minTimestamp, minTimestamp);
            this.maxTimestamp = Math.max(this.maxTimestamp, maxTimestamp);
            this.minLocalDeletionTime = Math.min(this.minLocalDeletionTime, minLocalDeletionTime);
            this.maxLocalDeletionTime = Math.max(this.maxLocalDeletionTime, maxLocalDeletionTime);
            this.havePartitionDeletion |= havePartitionDeletion;
        }

        @Override
        public void updateTTLs(int minTTL, int maxTTL)
        {
            this.minTTL = Math.min(this.minTTL, minTTL);
            this.maxTTL = Math.max(this.maxTTL, maxTTL);
        }

        @Override
        public void addDropTime(long localDeletionTime)
        {
            dropTimes.merge(localDeletionTime, 1, Integer::sum);
        }

        @Override
        public String toString()
        {
            return "timestamps " + minTimestamp + " to " + maxTimestamp
                   + ", local deletion times " + minLocalDeletionTime + " to " + maxLocalDeletionTime + ' ' + dropTimes
                   + ", TTLs " + minTTL + " to " + maxTTL
                   + (havePartitionDeletion ? ", partition deletions, " : ", ") + rows + " rows, " + cells + " cells";
        }
    }

    /// A purge by the rules of compactions (see [org.apache.cassandra.db.compaction.CompactionTrie]), with a timestamp for
    /// each partition from which on nothing is purged of it, which also collects what it is told of the branches that are
    /// not walked.
    private static class Purge implements StoredPurger, PartitionTriePayloads.PurgeListener
    {
        final long now;
        final long gcBefore;
        /// What the timestamps of the partitions are chosen from.
        final long[] limits;
        final int prefixLength;

        /// The path of the partition that is being walked, and of the one that this was last asked about.
        ByteBuffer walked = ByteBufferUtil.EMPTY_BYTE_BUFFER;
        /// What purges the deletions that are walked.
        TrieTombstonePurger tombstonePurger;
        private Supplier<byte[]> path;
        private ByteBuffer partition;

        /// The times of what was left of the branches that had to be looked at, their number of rows and cells, and the size.
        Times times = new Times();
        long size;
        long insideRows;
        /// The beginnings of the paths of partitions that were left out, and of what was taken in stored form.
        final Set<ByteBuffer> leftOut = new HashSet<>();
        final Set<ByteBuffer> taken = new HashSet<>();
        private int timesLeftOut;

        Purge(long now, long gcBefore, long... limits)
        {
            this.now = now;
            this.gcBefore = gcBefore;
            this.limits = limits;
            this.prefixLength = 4;
        }

        Purge(Random rand, long base, int tries)
        {
            long second = Math.floorDiv(base, 1_000_000L) + 10L * rand.nextInt(tries + 1);
            int[] differences = { -1, 0, 1, 2, 59, 60, 61, 62, 10_000 };
            now = second + differences[rand.nextInt(differences.length)];
            gcBefore = rand.nextInt(4) == 0 ? second + differences[rand.nextInt(4)] : now - rand.nextInt(3);
            limits = new long[1 + rand.nextInt(3)];
            for (int i = 0; i < limits.length; ++i)
                limits[i] = rand.nextInt(3) > 0 ? Long.MAX_VALUE
                                                : rand.nextInt(4) == 0 ? Long.MIN_VALUE
                                                                       : randomTimestamp(rand, base + 10_000_000L * rand.nextInt(tries));
            prefixLength = 1 + rand.nextInt(5);
        }

        /// The same purge, which has not been told anything.
        Purge(Purge other)
        {
            now = other.now;
            gcBefore = other.gcBefore;
            limits = other.limits;
            prefixLength = other.prefixLength;
        }

        /// What this has been told.
        String told()
        {
            return size + " bytes, " + insideRows + " inside rows, " + times + ", left out " + timesLeftOut + ": " + leftOut;
        }

        private boolean shouldPurge(long timestamp, long localDeletionTime, ByteBuffer partition)
        {
            return localDeletionTime < gcBefore && timestamp < limits[(partition.hashCode() & Integer.MAX_VALUE) % limits.length];
        }

        boolean shouldPurgeWalked(long timestamp, long localDeletionTime)
        {
            return shouldPurge(timestamp, localDeletionTime, walked);
        }

        @Override
        public boolean shouldPurge(long timestamp, long localDeletionTime)
        {
            if (partition == null)
                partition = path == null ? walked : ByteBuffer.wrap(path.get());
            return shouldPurge(timestamp, localDeletionTime, partition);
        }

        @Override
        public void startBranch()
        {
            path = null;
            partition = null;
        }

        @Override
        public void startPartition(Supplier<byte[]> path)
        {
            assertNotNull(path);
            this.path = path;
            partition = null;
        }

        @Override
        public TrieTombstoneMarker.Covering remaining(TrieTombstoneMarker.Kind kind)
        {
            return tombstonePurger.remaining(kind);
        }

        @Override
        public long nowInSec()
        {
            return now;
        }

        @Override
        public boolean mayChange(long minLocalDeletionTime, int maxTTL)
        {
            return minLocalDeletionTime < gcBefore || minLocalDeletionTime <= now && maxTTL != CellData.NO_TTL;
        }

        @Override
        public void purged(PartitionTriePayloads.Statistics written, long size, long insideRows)
        {
            written.collectTimes(times);
            times.rows += written.rows();
            times.cells += written.cells();
            this.size += size;
            this.insideRows += insideRows;
        }

        @Override
        public int prefixLength()
        {
            return prefixLength;
        }

        @Override
        public void leftOut(byte[] path, int start)
        {
            leftOut.add(ByteBuffer.wrap(Arrays.copyOfRange(path, start, start + prefixLength)));
            ++timesLeftOut;
        }

        /// The beginnings of the paths of the partitions that a trie has, whose paths all have the same length.
        Set<ByteBuffer> prefixes(DeletionAwareTrie<Object, TrieTombstoneMarker> trie)
        {
            Set<ByteBuffer> prefixes = new HashSet<>();
            for (ByteBuffer path : read(trie).keySet())
                prefixes.add(ByteBuffer.wrap(Arrays.copyOf(path.array(), prefixLength)));
            return prefixes;
        }

        /// The given serializer, with which this collects what is taken in stored form.
        @SuppressWarnings("unchecked")
        OnDiskTrieWriter.DataSerializer<Object> listenTo(OnDiskTrieWriter.DataSerializer<Object> serializer)
        {
            return (OnDiskTrieWriter.DataSerializer<Object>) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{ OnDiskTrieWriter.DataSerializer.class }, (proxy, method, args) ->
            {
                int path = method.getName().equals("storedTaken") ? 2 : method.getName().equals("storedMerged") ? 0 : -1;
                if (path >= 0 && (int) args[path + 1] >= prefixLength)
                    taken.add(ByteBuffer.wrap(Arrays.copyOf((byte[]) args[path], prefixLength)));
                try
                {
                    return method.invoke(serializer, args);
                }
                catch (InvocationTargetException e)
                {
                    throw e.getCause();
                }
            });
        }
    }

    /// The walk of partitions that purges what it passes.
    private static class PurgedPartitions extends BasicTrieSections<Object, TrieTombstoneMarker>
    {
        /// What is at the root of a partition, which has data if something other than markers is left of it.
        static class Marker implements TrieBackedPartition.PartitionMarker
        {
            final ByteBuffer path;
            boolean hasData;

            Marker(ByteBuffer path)
            {
                this.path = path;
            }
        }

        final Purge purge;
        /// Whether the consumer can take what is stored.
        final boolean presentsStored;
        final TrieTombstonePurger tombstonePurger;
        final List<Marker> partitions = new ArrayList<>();
        /// The number of rows and cells that the walk comes to.
        int contents;

        PurgedPartitions(BasicDeletionAwareTrie<Object, TrieTombstoneMarker> trie, Purge purge, boolean presentsStored)
        {
            super(trie);
            this.purge = purge;
            this.presentsStored = presentsStored;
            this.tombstonePurger = new TrieTombstonePurger(purge::shouldPurgeWalked);
            purge.tombstonePurger = tombstonePurger;
        }

        /// Writes the partitions, and returns nothing if nothing is left of them.
        ByteBuffer store(PartitionTriePayloads.Serializers serializers, int pageSize)
        {
            BasicDeletionAwareTrie<Object, TrieTombstoneMarker> all = next(new SectionEnd<>()
            {
                @Override
                public boolean endsBefore(Object boundary)
                {
                    return false;
                }

                @Override
                public boolean canEndUnder(byte[] path, int length)
                {
                    return false;
                }
            });
            return PartitionTriePayloadMergerTest.store(all, purge.listenTo(serializers.live()), serializers, pageSize,
                                                        content -> content instanceof Marker ? ((Marker) content).hasData : TrieBackedRow.shouldPreserveContentWithoutChildren(content));
        }

        long partitionsDropped()
        {
            return partitions.stream().filter(partition -> !partition.hasData).count();
        }

        private <C> C map(C mapped)
        {
            ++contents;
            if (mapped != null && TrieBackedRow.shouldPreserveContentWithoutChildren(mapped))
                partitions.get(partitions.size() - 1).hasData = true;
            return mapped;
        }

        @Override
        protected boolean isBoundary(Object content)
        {
            return TrieBackedPartition.isPartitionBoundary(content);
        }

        @Override
        protected Object mapBoundary(Object content, byte[] path, int length)
        {
            Marker marker = new Marker(ByteBuffer.wrap(Arrays.copyOf(path, length)));
            partitions.add(marker);
            purge.walked = marker.path;
            tombstonePurger.startPartition();
            return marker;
        }

        @Override
        protected Object mapContent(Object content)
        {
            if (content instanceof CellData)
                return map(((CellData<?, ?>) content).purge(purge::shouldPurgeWalked, purge.now));
            if (content instanceof LivenessInfo)
            {
                LivenessInfo liveness = (LivenessInfo) content;
                boolean isPurged = !liveness.isLive(purge.now) && purge.shouldPurgeWalked(liveness.timestamp(), liveness.localExpirationTime());
                return map(isPurged ? LivenessInfo.EMPTY : liveness);
            }
            return content;
        }

        @Override
        protected TrieTombstoneMarker mapDeletion(TrieTombstoneMarker deletion)
        {
            return map(tombstonePurger.purge(deletion));
        }

        @Override
        protected boolean canPresentStored(boolean insideBranch)
        {
            return presentsStored;
        }

        @Override
        protected void onStoredTaken(boolean insideBranch, byte[] path, int length, boolean anyWritten)
        {
            if (insideBranch)
                partitions.get(partitions.size() - 1).hasData |= anyWritten;
        }
    }

    /// What the tries that need not be looked at have by themselves is not in what the listener is told, which is the size
    /// of the rest, and of what was copied to the rows in it.
    @Test
    public void testSizeOfWhatIsPurged() throws TrieSpaceExhaustedException, IOException
    {
        long timestamp = NOW * 1_000_000;
        // A partition that only tries have that need not be looked at, with deletions that apply to what the others have.
        ByteBuffer unaffected = path(1, 100, 55, 2, 0);
        ByteBuffer deletedRow = Shape.clustering(path(), 7, AT_ROW);
        TrieTombstoneMarker.Covering deletion = TrieTombstoneMarker.covering(timestamp, NOW, TrieTombstoneMarker.Kind.ROW);
        TreeMap<ByteBuffer, Object> notDeleted = rows(timestamp + 1, ByteBufferUtil.EMPTY_BYTE_BUFFER, 6, 7);
        Stored one = new Partitions().add(PARTITION, rows(timestamp, ByteBuffer.allocate(500), 1, 2), List.of())
                                     .add(unaffected, notDeleted, List.of(deletionInRow(deletedRow, deletedRow, deletion)))
                                     .store(4096);
        TreeMap<ByteBuffer, Object> live = rows(timestamp, ByteBuffer.allocate(500), 1, 9);
        live.put(path(Shape.clustering(path(), 5, AT_ROW)), LivenessInfo.create(timestamp, NOW));
        live.put(path(Shape.clustering(path(), 5, AT_ROW), 3), new BufferCellData(ByteBuffer.allocate(250), timestamp, CellData.NO_DELETION_TIME, CellData.NO_TTL, false));
        Stored other = new Partitions().add(PARTITION, live, List.of())
                                       .add(unaffected, rows(timestamp, ByteBufferUtil.EMPTY_BYTE_BUFFER, 7, 8), List.of(rangeDeletion(timestamp - 1, NOW, 5, 6)))
                                       .store(4096);
        live = rows(timestamp, ByteBuffer.allocate(100), 5);
        live.put(path(Shape.clustering(path(), 5, AT_ROW), 2), new BufferCellData(ByteBuffer.allocate(50), timestamp, NOW + 60, 60, false));
        Stored expiring = new Partitions().add(PARTITION, live, List.of()).store(4096);

        Purge purge = new Purge(NOW + 60, NOW, Long.MAX_VALUE);
        PartitionTriePayloads.Serializers serializers = PartitionTriePayloads.serializers("form", false, purge, purge);
        ByteBuffer merged = Stored.merge(serializers.live().storedBranchMerger(), List.of(one, expiring, other));
        assertThat(merged.remaining()).isBetween(1950, 2100);
        // Of the partitions and rows that only one has, none had to be looked at.
        assertArrayEquals(new long[]{ 0, 0, 1, 1, 0, 0, 0, 0 }, serializers.mergedPartitions());
        assertArrayEquals(new long[]{ 0, 0, 3, 0, 0, 0, 0, 0 }, serializers.mergedRows());
        assertThat(purge.size).isBetween(100L, 200L);
        assertThat(purge.insideRows).isBetween(250L, 260L);
        assertEquals("timestamps " + timestamp + " to " + timestamp + ", local deletion times " + NOW + " to " + CellData.NO_DELETION_TIME + " {" + NOW + "=1}, TTLs 0 to 0, 1 rows, 2 cells",
                     purge.times.toString());
    }

    /// Where nothing is left of a part of a partition, this does not say that nothing is left of the partition.
    @Test
    public void testNothingLeftInsidePartition() throws TrieSpaceExhaustedException, IOException
    {
        TreeMap<ByteBuffer, Object> live = new TreeMap<>();
        live.put(Shape.clustering(path(), 5, AT_ROW), LivenessInfo.withExpirationTime(NOW * 1_000_000, 60, NOW + 60));
        Stored partition = new Partitions().add(PARTITION, live, List.of()).store(4096);
        Stored rows = partition.withPiece(ByteBufferUtil.getArray(store(trieOf(live), PartitionTriePayloads.serializers(), MAX_PIECE)));

        Purge purge = new Purge(NOW + 1000, NOW + 1000, Long.MAX_VALUE);
        StoredBranchMerger merger = PartitionTriePayloads.serializers("form", false, purge, purge).live().storedBranchMerger();
        assertEquals(0, Stored.merge(merger, List.of(partition)).remaining());
        assertEquals(Set.of(path(1, 100, 55, 1)), purge.leftOut);
        purge.leftOut.clear();
        assertEquals(0, Stored.merge(merger, MAX_PIECE, PARTITION, List.of(rows)).remaining());
        assertEquals(Set.of(), purge.leftOut);
    }

    /// The path of a partition is also known below content that only gives a context, which can be anywhere above it.
    @Test
    public void testNothingLeftBelowContext() throws TrieSpaceExhaustedException, IOException
    {
        long timestamp = NOW * 1_000_000;
        TreeMap<ByteBuffer, Object> live = new TreeMap<>();
        live.put(Shape.clustering(path(), 5, AT_ROW), LivenessInfo.withExpirationTime(timestamp, 60, NOW + 60));
        Partitions partitions = new Partitions().add(PARTITION, live, List.of());
        partitions.addLive(path(1), PartitionTriePayloads.serializers().live().contextContent(new long[]{ timestamp, 60, 0 }, 0));
        Stored stored = new Stored(partitions.trie, 4096, timestamp, timestamp);

        Purge purge = new Purge(NOW + 1000, NOW + 1000, Long.MAX_VALUE);
        StoredBranchMerger merger = PartitionTriePayloads.serializers("form", false, purge, purge).live().storedBranchMerger();
        assertEquals(0, Stored.merge(merger, List.of(stored)).remaining());
        assertEquals(Set.of(path(1, 100, 55, 1)), purge.leftOut);
    }

    /// Nothing is left in the merger of a merge that has failed, and nobody is told of it.
    @Test
    public void testPurgeAfterMergeThatFails() throws TrieSpaceExhaustedException, IOException
    {
        for (int i = 0; i < 1500; ++i)
        {
            Random rand = random(i);
            Shape shape = new Shape(rand);
            int count = 1 + rand.nextInt(3);
            List<Stored> sources = new ArrayList<>();
            for (int t = 0; t < count; ++t)
                sources.add(shape.trie(rand, t, 4096));

            Purge purge = new Purge(rand, shape.base, count);
            PartitionTriePayloads.Serializers serializers = PartitionTriePayloads.serializers("form", false, purge, purge);
            ByteBuffer merged = Stored.merge(serializers.live().storedBranchMerger(), sources);
            if (!merged.hasRemaining())
                continue;

            Purge again = new Purge(purge);
            PartitionTriePayloads.Serializers others = PartitionTriePayloads.serializers("form", false, again, again);
            String message = "Seed " + i;
            assertNull(message, Stored.merge(others.live().storedBranchMerger(), rand.nextInt(merged.remaining()), sources));
            assertEquals(message, new Purge(purge).told(), again.told());
            assertEquals(message, merged, Stored.merge(others.live().storedBranchMerger(), sources));
            assertEquals(message, purge.told(), again.told());
            assertArrayEquals(message, serializers.mergedPartitions(), others.mergedPartitions());
            assertArrayEquals(message, serializers.mergedRows(), others.mergedRows());
            assertEquals(message, serializers.partitionsLeftOut(), others.partitionsLeftOut());
        }
    }

    /// Expiring content and tombstones that the readers do not take are not merged if something can have to be purged: they
    /// tell what is wrong with it when it is walked.
    @Test
    public void testContentThatIsNotValid() throws TrieSpaceExhaustedException, IOException
    {
        long timestamp = NOW * 1_000_000;
        ByteBuffer cell = path(Shape.clustering(path(), 5, AT_ROW), 2);
        StoredBranchMerger merger = newPurgingMerger();

        // the TTL, which the marker of the partition has
        TreeMap<ByteBuffer, Object> live = rows(timestamp, ByteBufferUtil.EMPTY_BYTE_BUFFER, 5);
        live.put(cell, new BufferCellData(ByteBufferUtil.EMPTY_BYTE_BUFFER, timestamp, NOW + 111, 111, false));
        Stored stored = new Partitions().add(PARTITION, live, List.of()).store(4096);
        int start = Iterables.getOnlyElement(find(stored.piece, (byte) 111));
        assertNotNull(Stored.merge(merger, List.of(stored)));
        stored.piece[start] = 0;
        assertNull(Stored.merge(merger, List.of(stored)));
        assertNotNull(Stored.merge(newMerger(), List.of(stored, stored)));

        // [flags][local time]
        long distant = 4_000_000_000L;
        live.put(cell, new BufferCellData(ByteBufferUtil.EMPTY_BYTE_BUFFER, timestamp, distant, CellData.NO_TTL, false));
        stored = new Partitions().add(PARTITION, live, List.of()).store(4096);
        long localTime = 2 * (distant - NOW);
        byte[] bytes = { (byte) (0xF0 | localTime >> 32), (byte) (localTime >> 24), (byte) (localTime >> 16), (byte) (localTime >> 8), (byte) localTime };
        start = Iterables.getOnlyElement(find(stored.piece, bytes));
        assertNotNull(Stored.merge(merger, List.of(stored)));
        // before 1970
        ++stored.piece[start + 4];
        assertNull(Stored.merge(merger, List.of(stored)));
        --stored.piece[start + 4];
        // later than there can be
        stored.piece[start] += 1;
        assertNull(Stored.merge(merger, List.of(stored)));
        stored.piece[start] -= 1;
        assertNotNull(Stored.merge(merger, List.of(stored)));

        // [flags]
        live.put(cell, new BufferCellData(ByteBufferUtil.EMPTY_BYTE_BUFFER, timestamp, NOW, CellData.NO_TTL, false));
        stored = new Partitions().add(PARTITION, live, List.of()).store(4096);
        start = 0;
        assertEquals(PartitionTriePayloads.KIND_CELL | PartitionTriePayloads.STATE_DELETED, stored.piece[start]);
        assertNotNull(Stored.merge(merger, List.of(stored)));
        stored.piece[start] |= PartitionTriePayloads.HAS_LOCAL_TIME;
        assertNull(Stored.merge(merger, List.of(stored)));
        stored.piece[start] ^= PartitionTriePayloads.HAS_LOCAL_TIME;

        // a row that is a tombstone
        start = Iterables.getOnlyElement(find(stored.piece, (byte) (PartitionTriePayloads.KIND_ROW | PartitionTriePayloads.STATE_LIVE)));
        assertNotNull(Stored.merge(merger, List.of(stored)));
        stored.piece[start] |= PartitionTriePayloads.STATE_DELETED;
        assertNull(Stored.merge(merger, List.of(stored)));
    }

    private static List<String> readPurged(ByteBuffer stored)
    {
        return stored.hasRemaining() ? readAll(open(stored, false)) : List.of();
    }

    /// Tries with content and deletions that can be purged in some partitions and not in others: what is taken in stored
    /// form has the same purged of it as what is walked, also where only one trie has something, and the rest of what
    /// there is to know of it is told.
    @Test
    public void testPurge() throws TrieSpaceExhaustedException, IOException
    {
        long partitionsWalked = 0;
        long partitionsWalkedWithStored = 0;
        long partitionsPurged = 0;
        int empty = 0;
        for (int i = 0; i < 1500; ++i)
        {
            Random rand = random(i);
            Shape shape = new Shape(rand);
            int count = 1 + rand.nextInt(rand.nextInt(20) == 0 ? MAX_TRIES : 4);
            int page = PAGE_SIZES[rand.nextInt(PAGE_SIZES.length)];
            List<Stored> sources = new ArrayList<>();
            List<BasicDeletionAwareTrie<Object, TrieTombstoneMarker>> tries = new ArrayList<>();
            for (int t = 0; t < count; ++t)
            {
                sources.add(shape.trie(rand, t, PAGE_SIZES[rand.nextInt(PAGE_SIZES.length)]));
                tries.add(sources.get(t).open(formOf(i, t)));
            }

            String message = "Seed " + i;
            Purge purge = new Purge(rand, shape.base, count);
            Resolver walkedVersions = new Resolver();
            PurgedPartitions walked = new PurgedPartitions(merge(tries, walkedVersions), purge, false);
            ByteBuffer result = walked.store(PartitionTriePayloads.serializers(), page);
            List<String> expected = readPurged(result);
            empty += expected.isEmpty() ? 1 : 0;

            Resolver notStoredVersions = new Resolver();
            PartitionTriePayloads.Serializers serializers = PartitionTriePayloads.serializers("form", false, purge, purge);
            PurgedPartitions notStored = new PurgedPartitions(merge(tries, notStoredVersions), purge, true);
            assertEquals(message, expected, readPurged(notStored.store(serializers, page)));
            assertEquals(message, walked.partitionsDropped(), notStored.partitionsDropped() + serializers.partitionsLeftOut());
            partitionsWalked += walked.partitions.size();
            partitionsWalkedWithStored += notStored.partitions.size();
            partitionsPurged += serializers.partitionsLeftOut();
            boolean areAllExamined = sources.stream().allMatch(source -> purge.mayChange(source.minLocalDeletionTime, source.maxTTL));
            for (int versions = areAllExamined ? 1 : 2; versions < serializers.mergedPartitions().length; ++versions)
            {
                if (versions == 1)
                    assertEquals(message, walked.partitions.size(), notStored.partitions.size() + Arrays.stream(serializers.mergedPartitions()).sum());
                else if (versions <= MAX_TRIES)
                    assertEquals(message, walkedVersions.partitions[versions], notStoredVersions.partitions[versions] + serializers.mergedPartitions()[versions]);
            }

            // A filter has what the sources have, except for the partitions that the walk or the merge found nothing of,
            // unless the walk also found some with the same beginning of which something is left.
            Set<ByteBuffer> filter = new HashSet<>();
            for (Stored source : sources)
                filter.addAll(purge.prefixes(source.open()));
            Set<ByteBuffer> ofAll = new HashSet<>(filter);
            filter.removeAll(purge.leftOut);
            for (boolean haveData : new boolean[]{ false, true })
                for (PurgedPartitions.Marker partition : notStored.partitions)
                    if (partition.hasData == haveData)
                    {
                        ByteBuffer prefix = ByteBuffer.wrap(Arrays.copyOf(partition.path.array(), purge.prefixLength));
                        assertTrue(message, haveData ? filter.add(prefix) || true : filter.remove(prefix) || true);
                    }
            filter.addAll(purge.taken);
            Set<ByteBuffer> ofResult = expected.isEmpty() ? Set.of() : purge.prefixes(open(result, false));
            assertEquals(message, ofResult, filter);

            // As one unit
            purge.leftOut.clear();
            purge.times = new Times();
            purge.size = 0;
            serializers = PartitionTriePayloads.serializers("form", false, purge, purge);
            ByteBuffer asOneUnit = Stored.merge(serializers.live().storedBranchMerger(), sources);
            assertEquals(message + ", as one unit", expected, readPurged(asOneUnit));
            assertTrue(message, purge.size <= asOneUnit.remaining());
            if (areAllExamined)
            {
                assertEquals(message, asOneUnit.remaining(), purge.size);
                assertEquals(message, expected.isEmpty() ? new Times().toString() : new Times(open(result, false)).toString(), purge.times.toString());
                assertEquals(message, walked.partitionsDropped(), serializers.partitionsLeftOut());
                ofAll.removeAll(purge.leftOut);
                assertEquals(message, ofResult, ofAll);
            }
        }
        String message = "Walked " + partitionsWalkedWithStored + " of " + partitionsWalked + " partitions, " + partitionsPurged + " purged without, " + empty + " tries with nothing left";
        logger.info(message);
        // The first partition is always walked, and so are the ones next to it, which in small tries are most of them.
        assertTrue(message, partitionsWalkedWithStored < partitionsWalked * 3 / 4 && partitionsPurged > 100 && empty > 10);
    }

    /// A deletion that the walk purges is not in what is merged below it either, also if it is one of a trie in another form
    /// and nothing has to be looked at in the others.
    @Test
    public void testPurgedDeletionAroundParts() throws TrieSpaceExhaustedException
    {
        long timestamp = NOW * 1_000_000;
        List<RangeTrie<TrieTombstoneMarker>> deletedRows = new ArrayList<>();
        for (int row = 0; row < 1000; row += 10)
        {
            ByteBuffer path = Shape.clustering(path(), row, AT_ROW);
            deletedRows.add(deletionInRow(path, path, TrieTombstoneMarker.covering(timestamp - 1, NOW, TrieTombstoneMarker.Kind.ROW)));
        }
        Stored rows = new Partitions().add(PARTITION, rows(timestamp, ByteBufferUtil.EMPTY_BYTE_BUFFER, IntStream.range(0, 1000).toArray()), deletedRows)
                                      .store(4096);
        Stored sameRows = new Partitions().add(PARTITION, rows(timestamp - 1, ByteBufferUtil.EMPTY_BYTE_BUFFER, IntStream.range(0, 1000).toArray()), List.of())
                                          .store(4096);
        Stored old = new Partitions().add(PARTITION, rows(timestamp, ByteBufferUtil.EMPTY_BYTE_BUFFER, 1000), List.of(rangeDeletion(timestamp - 2, NOW - 100, 200, 900)))
                                     .store(4096);

        Purge purge = new Purge(NOW, NOW - 50, Long.MAX_VALUE);
        assertFalse(purge.mayChange(rows.minLocalDeletionTime, rows.maxTTL));
        for (String form : new String[]{ "form", "other" })
            for (boolean isMerge : new boolean[]{ false, true })
            {
                List<BasicDeletionAwareTrie<Object, TrieTombstoneMarker>> tries = isMerge ? List.of(rows.open(), sameRows.open(), old.open(form))
                                                                                          : List.of(rows.open(), old.open(form));
                PurgedPartitions walk = new PurgedPartitions(merge(tries, new Resolver()), purge, false);
                List<String> expected = readPurged(walk.store(PartitionTriePayloads.serializers(), 4096));
                assertEquals(readAll(rows.open()).size() + 2, expected.size());
                PartitionTriePayloads.Serializers serializers = PartitionTriePayloads.serializers("form", false, purge, purge);
                PurgedPartitions walkWithStored = new PurgedPartitions(merge(tries, new Resolver()), purge, true);
                assertEquals(form, expected, readPurged(walkWithStored.store(serializers, 4096)));
                assertThat(walk.contents).isGreaterThan(2000);
                assertThat(walkWithStored.contents).as(form).isLessThan(200);
                if (isMerge)
                    assertThat(serializers.mergedRows()[2]).as(form).isGreaterThan(800);
            }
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

    /// Tries with one partition that takes several pages, and has a deletion of a part of it that is older than everything.
    /// Each trie has a version of all rows that was written at one time, which is another one than the ones of the others.
    private static List<BasicDeletionAwareTrie<Object, TrieTombstoneMarker>> largePartitions(int tries, boolean isCounterTable, int deleting, long deletion) throws TrieSpaceExhaustedException
    {
        List<BasicDeletionAwareTrie<Object, TrieTombstoneMarker>> partitions = new ArrayList<>();
        for (int t = 0; t < tries; ++t)
        {
            long timestamp = (NOW + t) * 1_000_000;
            TreeMap<ByteBuffer, Object> live = new TreeMap<>();
            for (int row = 0; row < 1000; ++row)
            {
                ByteBuffer path = Shape.clustering(path(), row, AT_ROW);
                live.put(path, isCounterTable ? LivenessInfo.EMPTY : LivenessInfo.create(timestamp, NOW + t));
                live.put(path(path, 1), isCounterTable ? counter(timestamp, t + 1, 10, row)
                                                       : new BufferCellData(ByteBufferUtil.bytes(row), timestamp, CellData.NO_DELETION_TIME, CellData.NO_TTL, false));
            }
            List<RangeTrie<TrieTombstoneMarker>> deletions = t == deleting ? List.of(rangeDeletion(deletion, NOW, 300, 900)) : List.of();
            Partitions partition = new Partitions().add(PARTITION, live, deletions);
            partitions.add(open(store(partition.trie, PartitionTriePayloads.serializers(), 4096), isCounterTable, timestamp, timestamp));
        }
        return partitions;
    }

    /// If the deletions that several tries have in parts of a partition do not fit a page together, these are walked, most of
    /// them without an attempt to merge them. The parts that have live content for the most part are still merged after that.
    @Test
    public void testDeletionsThatDoNotFit() throws TrieSpaceExhaustedException
    {
        for (boolean withLive : new boolean[]{ true, false })
        {
            List<BasicDeletionAwareTrie<Object, TrieTombstoneMarker>> tries = new ArrayList<>();
            for (int t = 0; t < 2; ++t)
            {
                long timestamp = (NOW + t) * 1_000_000;
                TreeMap<ByteBuffer, Object> live = new TreeMap<>();
                List<RangeTrie<TrieTombstoneMarker>> deletions = new ArrayList<>();
                // Deletions of rows that only this trie has, which take more than half of a page, and little live content,
                // of which nothing is merged when this is walked
                for (int part = 1; part <= 18; ++part)
                {
                    for (int i = 0; i < 250; ++i)
                    {
                        ByteBuffer row = path(64, part, 1 + i / 10, 1 + 2 * (i % 10) + t, AT_ROW);
                        deletions.add(deletionInRow(row, row, TrieTombstoneMarker.covering(timestamp, NOW + t, TrieTombstoneMarker.Kind.ROW)));
                    }
                    if (withLive)
                        live.put(path(64, part, 100 + t, 1, AT_ROW), LivenessInfo.create(timestamp, NOW + t));
                }

                // Rows that both have
                CellData<?, ?> cell = new BufferCellData(ByteBuffer.allocate(100), timestamp, CellData.NO_DELETION_TIME, CellData.NO_TTL, false);
                for (int i = 0; i < 300; ++i)
                {
                    ByteBuffer row = path(64, 20 + i / 5, 1 + i % 5, AT_ROW);
                    live.put(row, LivenessInfo.create(timestamp, NOW + t));
                    live.put(path(row, 1), cell);
                }

                Partitions partition = new Partitions().add(PARTITION, live, deletions);
                tries.add(open(store(partition.trie, PartitionTriePayloads.serializers(), 4096), false, timestamp, timestamp));
            }

            Resolver walked = new Resolver();
            Resolver notStored = new Resolver();
            mergeBothWays("Deletions", tries, false, 4096, walked, notStored);
            assertThat(walked.resolved).isGreaterThan(600);
            assertThat(notStored.resolved).isLessThan(30);
        }
    }

    /// The rows of a partition that is merged in parts are given the newest of the times above them, whatever the order of
    /// the tries is.
    @Test
    public void testContextInsidePartition() throws TrieSpaceExhaustedException
    {
        List<BasicDeletionAwareTrie<Object, TrieTombstoneMarker>> tries = largePartitions(3, false, 1, NOW);
        Resolver notStored = new Resolver();
        ByteBuffer merged = store(merge(tries, notStored), PartitionTriePayloads.serializers("form", false), 4096);
        assertThat(notStored.resolved).isLessThan(100);
        List<String> expected = readAll(open(merged, false));
        Collections.reverse(tries);
        ByteBuffer reversed = store(merge(tries, new Resolver()), PartitionTriePayloads.serializers("form", false), 4096);
        assertEquals(expected, readAll(open(reversed, false)));
        assertEquals(ByteBufferUtil.bytesToHex(merged), ByteBufferUtil.bytesToHex(reversed));
    }

    /// The parts of a partition with deletions are not merged in counter tables: what a deletion covers in one of the tries
    /// is still added to what is newer in the others.
    @Test
    public void testDeletionsOfCountersInsidePartition() throws TrieSpaceExhaustedException
    {
        // The deletion covers what the first one has. If there are two, nothing else has to be added up.
        for (int tries = 2; tries <= 3; ++tries)
            for (int deleting = 1; deleting < tries; ++deleting)
                mergeBothWays("Deletion in " + deleting + " of " + tries, largePartitions(tries, true, deleting, NOW * 1_000_000 + 1), true, 4096, new Resolver(), new Resolver());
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
