/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.db.tries;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;

import com.google.common.primitives.Bytes;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.io.util.ByteBufferRebufferer;
import org.apache.cassandra.io.util.ChannelProxy;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.SimpleChunkReader;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.vint.VIntCoding;

import static java.nio.charset.StandardCharsets.ISO_8859_1;

import static org.apache.cassandra.db.tries.TrieUtil.VERSION;
import static org.apache.cassandra.db.tries.TrieUtil.assertTriesEqual;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/// A writer of on-disk tries takes what a cursor has in stored form as it is stored, in place of walking it (see
/// [BasicCursor#storedBranch]): a branch that is stored in one piece is copied as that piece, and the children of a
/// node that were laid out away from it are copied as the span that they are in, if the trie was written with spans
/// (by one of the types of node writers that the tests are run with). What is written this way must read as what the
/// walk would have written, wherever the cursor is in the source (inside chains, at nodes with content, under relays),
/// whatever is taken (which the tests count), and however often what was copied is copied again.
@RunWith(Parameterized.class)
public class OnDiskStoredBranchTest
{
    /// The types of node writers that record spans, with which the sources and the results are written.
    @Parameterized.Parameters(name = "{0}, merging stored {1}")
    public static List<Object[]> parameters()
    {
        return List.of(new Object[]{ OnDiskNodeWriter.Type.PAGE_AWARE_WITH_SPANS, false },
                       new Object[]{ OnDiskNodeWriter.Type.PAGE_AWARE_WITH_SPANS, true },
                       new Object[]{ OnDiskNodeWriter.Type.PAGE_STRADDLING_WITH_SPANS, false },
                       new Object[]{ OnDiskNodeWriter.Type.PAGE_STRADDLING_WITH_SPANS, true });
    }

    @Parameterized.Parameter
    public OnDiskNodeWriter.Type withSpans;

    /// Whether the serializers have something that merges what several tries have stored.
    @Parameterized.Parameter(1)
    public boolean mergesStored;

    /// To be called by the tests that this makes no difference to.
    private void assumeNothingIsMerged()
    {
        Assume.assumeFalse(mergesStored);
    }

    private static final int ITERATIONS = 60;

    /// The pages of the sources and of the results. The small ones have most nodes laid out, and thus most of the
    /// trie in spans; the large one keeps whole tries in one piece.
    private static final int[] PAGE_SIZES = { 64, 256, 4096 };

    @BeforeClass
    public static void setUp()
    {
        // The on-disk readers pull in BufferPools, whose static initializer needs configuration.
        DatabaseDescriptor.toolInitialization();
        OnDiskCursor.verifyPieces = true;
    }

    /// Merges live points in the form that [OnDiskDeletionAwareTrieTest.LiveSerDe] writes: an `int` with the timestamp,
    /// and the rest.
    static class LiveMerger extends StoredBranchMerger
    {
        /// The number of merges that did and did not work.
        int successful;
        int failed;

        LiveMerger()
        {
            this(0);
        }

        LiveMerger(int contextSize)
        {
            super(contextSize);
        }

        @Override
        protected int mergeContents(Content[] contents, int count, boolean isAll, long[] contexts, int resultContext, int contextsBelow, byte[] target, int targetStart)
        {
            assertTrue(count > 0);
            Content newest = null;
            int newestTimestamp = 0;
            for (int i = 0; i < count; ++i)
            {
                int timestamp = ByteBuffer.wrap(contents[i].bytes).getInt(contents[i].start);
                if (newest == null || timestamp > newestTimestamp)
                {
                    newest = contents[i];
                    newestTimestamp = timestamp;
                }
            }
            int length = newest.end - newest.start;
            copyFew(newest.bytes, newest.start, target, targetStart, length);
            return length;
        }

        @Override
        protected void ended(boolean success, int lengthNotCopied)
        {
            if (success)
                ++successful;
            else
                ++failed;
        }
    }

    /// Merges live points as [LiveMerger] does, and the deletions of several tries as [DeletionMarker] does.
    private static class WithDeletions extends StoredDeletionAwareBranchMerger
    {
        /// The time of the deletion that applies in each of the tries, -1 for none.
        private int[] deletions = new int[0];
        /// Whether something of the trie can be merged. Otherwise it can only have a deletion.
        private boolean[] isStored = new boolean[0];
        /// The length of everything that was made, and the number of times that this was done inside a deletion branch.
        long length;
        int inside;
        private boolean isInside;
        /// The number of merges that were tried in vain.
        int failed;
        /// The number of positions where points, or markers before or after a position, were merged.
        int mergedPoints;
        int mergedMarkers;
        int scans;
        /// What a scan has found so far.
        private long scanDeletedUpTo;
        private boolean foundLive;
        private boolean foundDeleted;

        WithDeletions()
        {
            super(0);
        }

        @Override
        protected void setSource(int source, Object storedFormat)
        {
            assertTrue(storedFormat == null || storedFormat.equals(FORMAT));
            if (isStored.length <= source)
                isStored = Arrays.copyOf(isStored, source + 1);
            isStored[source] = storedFormat != null;
            setExamined(source, false);
            setTimestamps(source, Long.MIN_VALUE, Long.MAX_VALUE);
        }

        @Override
        protected int mergeContents(Content[] contents, int count, boolean isAll, long[] contexts, int resultContext, int contextsBelow, byte[] target, int targetStart)
        {
            ++mergedPoints;
            for (int i = 0; i < count; ++i)
                assertTrue(isStored[contents[i].source]);
            return new LiveMerger().mergeContents(contents, count, isAll, contexts, resultContext, contextsBelow, target, targetStart);
        }

        @Override
        protected int applyDeletions(byte[] content, int start, int length, long[] contexts, int context)
        {
            return ByteBuffer.wrap(content).getInt(start) < strongest(-1) ? NO_CONTENT : length;
        }

        @Override
        protected boolean isKeptWithoutChildren(byte[] content, int start)
        {
            return true;
        }

        @Override
        protected void startScan(boolean isExamined, long deletedUpTo)
        {
            assertFalse(isExamined);
            ++scans;
            scanDeletedUpTo = deletedUpTo;
            foundLive = false;
            foundDeleted = false;
        }

        @Override
        protected int scanContent(byte[] bytes, int start, int end, long[] contexts, int context, int contextBelow)
        {
            if (ByteBuffer.wrap(bytes).getInt(start) <= scanDeletedUpTo)
                foundDeleted = true;
            else
                foundLive = true;
            return foundLive && foundDeleted ? CHANGES : SAME_CONTEXT;
        }

        @Override
        protected boolean scanMarker(byte[] bytes, int start, int end, long[] contexts, int context)
        {
            throw new AssertionError();
        }

        @Override
        protected boolean endScan()
        {
            return !foundDeleted;
        }

        @Override
        protected boolean mergesDeletions()
        {
            return true;
        }

        @Override
        protected void startDeletions(int sources)
        {
            deletions = new int[sources];
            Arrays.fill(deletions, -1);
            isInside = false;
        }

        @Override
        protected void setDeletion(int source, Object deletion)
        {
            deletions[source] = timestamp((DeletionMarker) deletion);
        }

        @Override
        protected void deletionsSet()
        {
            isInside = true;
        }

        private static int left(Content marker)
        {
            return ByteBuffer.wrap(marker.bytes).getInt(marker.start);
        }

        private static int right(Content marker)
        {
            return ByteBuffer.wrap(marker.bytes).getInt(marker.start + Integer.BYTES);
        }

        @Override
        protected boolean isSameDeletionAfter(Content marker, long[] contexts)
        {
            return right(marker) == deletions[marker.source];
        }

        @Override
        protected int mergeMarkers(Content[] markers, int count, long[] contexts, int resultContext, byte[] target)
        {
            ++mergedMarkers;
            int right = strongest(-1);
            for (int i = 0; i < count; ++i)
            {
                assertTrue(isStored[markers[i].source]);
                assertEquals(deletions[markers[i].source], right(markers[i]));
                passMarker(markers[i], contexts);
            }
            int left = strongest(-1);
            if (left == right)
                return NO_CONTENT;
            Content last = markers[count - 1];
            System.arraycopy(last.bytes, last.start, target, 0, last.end - last.start);
            ByteBuffer.wrap(target).putInt(left).putInt(right);
            return last.end - last.start;
        }

        @Override
        protected boolean passMarker(Content marker, long[] contexts)
        {
            deletions[marker.source] = left(marker);
            return true;
        }

        private int strongest(int except)
        {
            int strongest = -1;
            for (int i = 0; i < deletions.length; ++i)
                if (i != except)
                    strongest = Math.max(strongest, deletions[i]);
            return strongest;
        }

        @Override
        protected long deletedUpTo()
        {
            return deletedUpToByOthers(-1);
        }

        @Override
        protected long deletedUpToByOthers(int source)
        {
            int strongest = strongest(source);
            return strongest < 0 ? NOT_DELETED : strongest - 1;
        }

        @Override
        protected boolean isSameDeletionContext(long[] contexts, int start1, int start2)
        {
            return true;
        }

        @Override
        protected boolean isMarkerKeptWithoutChildren(byte[] marker, int start)
        {
            return true;
        }

        @Override
        protected void ended(boolean successful, int lengthNotCopied)
        {
            if (successful)
            {
                length += lengthNotCopied + copiedLength();
                inside += isInside ? 1 : 0;
            }
            else
                ++failed;
            isInside = false;
        }
    }

    /// Looks at all that it is given and says that what has a certain time changes, although it writes that as it is.
    private static class Scanning extends WithDeletions
    {
        static final int CHANGING = 5000;
        /// The number of scans that ended at something that changes.
        int inVain;

        private boolean changes(int timestamp)
        {
            inVain += timestamp == CHANGING ? 1 : 0;
            return timestamp == CHANGING;
        }

        @Override
        protected void setSource(int source, Object storedFormat)
        {
            super.setSource(source, storedFormat);
            setExamined(source, true);
        }

        @Override
        protected void startScan(boolean isExamined, long deletedUpTo)
        {
            assertTrue(isExamined);
            assertEquals(NOT_DELETED, deletedUpTo);
        }

        @Override
        protected int scanContent(byte[] bytes, int start, int end, long[] contexts, int context, int contextBelow)
        {
            return changes(ByteBuffer.wrap(bytes).getInt(start)) ? CHANGES : SAME_CONTEXT;
        }

        @Override
        protected boolean scanMarker(byte[] bytes, int start, int end, long[] contexts, int context)
        {
            ByteBuffer marker = ByteBuffer.wrap(bytes, start, end - start);
            return !changes(Math.max(marker.getInt(), marker.getInt()));
        }

        @Override
        protected boolean endScan()
        {
            return true;
        }
    }

    /// The serialized form of deletions, which counts what is merged of them inside deletion branches.
    private static class Markers extends OnDiskDeletionAwareTrieTest.MarkerSerDe
    {
        int merged;
        long mergedBytes;

        @Override
        public void storedMerged(byte[] path, int pathLength, long length)
        {
            assertTrue(length > 0);
            ++merged;
            mergedBytes += length;
        }
    }

    /// Merges live points as [LiveMerger] does, and leaves out the ones before a given time, which only some of the tries
    /// have. It does not merge deletions.
    private static class LeavingOut extends StoredDeletionAwareBranchMerger
    {
        private final int before;
        /// The forms that the tries that have such points are stored in.
        private final Set<Object> formats;
        /// The number of merges of which nothing was left.
        int empty;
        /// The number of branches with several points that were scanned and found to have none that is left out.
        int unchanged;
        /// The number of scans that came to one that is, and of the points that were merged.
        int scannedInVain;
        int merged;
        private int scanned;

        LeavingOut(int before, Set<Object> formats)
        {
            super(0);
            this.before = before;
            this.formats = formats;
        }

        @Override
        protected void setSource(int source, Object storedFormat)
        {
            setExamined(source, formats.contains(storedFormat));
            setTimestamps(source, Long.MIN_VALUE, Long.MAX_VALUE);
        }

        @Override
        protected int mergeContents(Content[] contents, int count, boolean isAll, long[] contexts, int resultContext, int contextsBelow, byte[] target, int targetStart)
        {
            return new LiveMerger().mergeContents(contents, count, isAll, contexts, resultContext, contextsBelow, target, targetStart);
        }

        @Override
        protected int applyDeletions(byte[] content, int start, int length, long[] contexts, int context)
        {
            ++merged;
            return ByteBuffer.wrap(content).getInt(start) < before ? NO_CONTENT : length;
        }

        @Override
        protected void startScan(boolean isExamined, long deletedUpTo)
        {
            assertTrue(isExamined);
            assertEquals(NOT_DELETED, deletedUpTo);
            scanned = 0;
        }

        @Override
        protected int scanContent(byte[] bytes, int start, int end, long[] contexts, int context, int contextBelow)
        {
            ++scanned;
            if (ByteBuffer.wrap(bytes).getInt(start) >= before)
                return SAME_CONTEXT;
            ++scannedInVain;
            return CHANGES;
        }

        @Override
        protected boolean scanMarker(byte[] bytes, int start, int end, long[] contexts, int context)
        {
            throw new AssertionError();
        }

        @Override
        protected boolean endScan()
        {
            unchanged += scanned > 1 ? 1 : 0;
            return true;
        }

        @Override
        protected boolean isKeptWithoutChildren(byte[] content, int start)
        {
            return true;
        }

        @Override
        protected void nothingLeft(int position, int lengthAbove, int pathLength)
        {
            if (position == 0)
                ++empty;
        }

        @Override
        protected boolean mergesDeletions()
        {
            return false;
        }

        @Override
        protected void startDeletions(int sources)
        {
        }

        @Override
        protected void setDeletion(int source, Object deletion)
        {
            throw new AssertionError();
        }

        @Override
        protected void deletionsSet()
        {
            throw new AssertionError();
        }

        @Override
        protected boolean isSameDeletionAfter(Content marker, long[] contexts)
        {
            throw new AssertionError();
        }

        @Override
        protected int mergeMarkers(Content[] markers, int count, long[] contexts, int resultContext, byte[] target)
        {
            throw new AssertionError();
        }

        @Override
        protected boolean passMarker(Content marker, long[] contexts)
        {
            throw new AssertionError();
        }

        @Override
        protected long deletedUpTo()
        {
            return NOT_DELETED;
        }

        @Override
        protected long deletedUpToByOthers(int source)
        {
            return NOT_DELETED;
        }

        @Override
        protected boolean isSameDeletionContext(long[] contexts, int start1, int start2)
        {
            throw new AssertionError();
        }

        @Override
        protected boolean isMarkerKeptWithoutChildren(byte[] marker, int start)
        {
            throw new AssertionError();
        }
    }

    /// The serialized form of live points, which can be told what form to say that it is, and counts what its
    /// writer takes as stored.
    private static class Live extends OnDiskDeletionAwareTrieTest.LiveSerDe
    {
        private final Object format;
        int serialized;
        int pieces;
        int spans;
        int units;
        /// The number of children that were merged from what several tries have stored, and how long they are.
        int merged;
        long mergedBytes;
        long storedBytes;
        /// What merges them, null if nothing does.
        private final StoredBranchMerger merger;
        /// The forms of which the branches can only be given to the merger.
        private Set<Object> onlyMerged = Set.of();
        private boolean alternateBranchesAtFixedPoints;
        /// The longest of what is taken as one piece.
        private final int maxPiece;
        /// The paths of the points that were serialized, and the paths that the writer said it took something as
        /// stored for: children with what they have and everything below them, and everything below a position.
        private final Set<ByteBuffer> walked = new HashSet<>();
        private final Set<ByteBuffer> takenChildren = new HashSet<>();
        private final Set<ByteBuffer> takenBelow = new HashSet<>();

        Live(Object format, int maxPiece)
        {
            this(format, maxPiece, null);
        }

        Live(Object format, int maxPiece, StoredBranchMerger merger)
        {
            this.format = format;
            this.maxPiece = maxPiece;
            this.merger = merger;
        }

        @Override
        public StoredBranchMerger storedBranchMerger()
        {
            return merger;
        }

        @Override
        public boolean needsMerger(Object storedFormat)
        {
            return onlyMerged.contains(storedFormat);
        }

        @Override
        public boolean alternateBranchesAtFixedPoints()
        {
            return alternateBranchesAtFixedPoints;
        }

        /// The number of times that something was taken.
        int taken()
        {
            return units + pieces + spans + merged;
        }

        @Override
        public void serialize(DataOutputPlus out, LivePoint value) throws IOException
        {
            ++serialized;
            walked(value);
            super.serialize(out, value);
        }

        void walked(LivePoint point)
        {
            assertTrue("Serialized twice: " + point, walked.add(ByteBuffer.wrap(OnDiskDeletionAwareTrieTest.positionBytes(point.position))));
        }

        /// What the writer was given to serialize and what it said it took account for every point of what it
        /// wrote, each in one of the two ways.
        /// Returns the number of points.
        int assertAccountsFor(OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> written)
        {
            byte[] path = new byte[256];
            int points = 0;
            try (DeletionAwareCursor<LivePoint, DeletionMarker> cursor = written.cursor(Direction.FORWARD))
            {
                for (long position = cursor.encodedPosition(); !Cursor.isExhausted(position); position = cursor.advance())
                {
                    int depth = Cursor.depth(position);
                    if (depth > 0)
                        path[depth - 1] = (byte) Cursor.incomingTransition(position);
                    if (cursor.content() == null)
                        continue;
                    ++points;
                    int taken = 0;
                    for (int length = 0; length <= depth; ++length)
                    {
                        ByteBuffer prefix = ByteBuffer.wrap(Arrays.copyOf(path, length));
                        if (takenChildren.contains(prefix))
                            ++taken;
                        if (length < depth && takenBelow.contains(prefix))
                            ++taken;
                    }
                    boolean serialized = walked.contains(ByteBuffer.wrap(Arrays.copyOf(path, depth)));
                    assertEquals("Point at " + Arrays.toString(Arrays.copyOf(path, depth)) + " serialized " + serialized, serialized ? 0 : 1, taken);
                }
            }
            assertTrue("Serialized " + walked.size() + " of " + points, walked.size() <= points);
            return points;
        }

        /// The number of deletion branches of what was written that the writer said it took as stored.
        int takenDeletionBranches(OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> written)
        {
            byte[] path = new byte[256];
            int count = 0;
            try (DeletionAwareCursor<LivePoint, DeletionMarker> cursor = written.cursor(Direction.FORWARD))
            {
                for (long position = cursor.encodedPosition(); !Cursor.isExhausted(position); position = cursor.advance())
                {
                    int depth = Cursor.depth(position);
                    if (depth > 0)
                        path[depth - 1] = (byte) Cursor.incomingTransition(position);
                    if ((position & Cursor.MAY_HAVE_DELETION_BRANCH_BIT) == 0)
                        continue;
                    boolean taken = false;
                    for (int length = 0; length <= depth && !taken; ++length)
                    {
                        ByteBuffer prefix = ByteBuffer.wrap(Arrays.copyOf(path, length));
                        taken = takenChildren.contains(prefix) || takenBelow.contains(prefix);
                    }
                    if (taken)
                        ++count;
                }
            }
            return count;
        }

        @Override
        public Object storedFormat()
        {
            return format;
        }

        @Override
        public void storedTaken(OnDiskCursor<?> source, long node, byte[] path, int pathLength, long length)
        {
            assertTrue(length > 0);
            storedBytes += length;
            (node >= 0 ? takenChildren : takenBelow).add(ByteBuffer.wrap(Arrays.copyOf(path, pathLength)));
            if (node >= 0)
                ++units;
            else if (length > maxPiece)
                ++spans;
            else
                ++pieces;
        }

        @Override
        public void storedMerged(byte[] path, int pathLength, long length)
        {
            assertTrue(length > 0 && length <= maxPiece);
            storedBytes += length;
            mergedBytes += length;
            takenChildren.add(ByteBuffer.wrap(Arrays.copyOf(path, pathLength)));
            ++merged;
        }
    }

    private static final String FORMAT = "test";

    /// The serializer of a merge that is written with pages of the given size.
    private Live merging(int page)
    {
        return new Live(FORMAT, page, mergesStored ? new LiveMerger() : null);
    }

    /// A trie with the given number of keys of the given length over an alphabet of the given size, some of which
    /// are prefixes of others if `prefixes` is set.
    private static InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> randomTrie(Random rand, int count, int length, int alphabet, boolean prefixes)
    {
        InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie = InMemoryDeletionAwareTrie.shortLived(VERSION);
        var mutator = trie.mutator(DataPoint::combineLive, DataPoint::combineDeletion, DataPoint::deleteLive, DataPoint::deleteLive, false, v -> false);
        try
        {
            for (int i = 0; i < count; ++i)
            {
                byte[] bytes = new byte[prefixes ? 1 + rand.nextInt(length) : length];
                for (int b = 0; b < bytes.length; ++b)
                    bytes[b] = (byte) rand.nextInt(alphabet);
                ByteComparable key = ByteComparable.preencoded(VERSION, bytes);
                mutator.apply(DeletionAwareTrie.singleton(key, VERSION, new LivePoint(key, 1 + rand.nextInt(1000))));
            }
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new AssertionError(e);
        }
        return trie;
    }

    /// A trie of one of several shapes: long keys with few branches (chains), many children per node (dense and
    /// bitmap nodes), short keys with content at inner nodes.
    private static InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> randomTrie(Random rand)
    {
        switch (rand.nextInt(5))
        {
            case 0:
                return randomTrie(rand, 1 + rand.nextInt(300), 12, 2 + rand.nextInt(3), false);
            case 1:
                return randomTrie(rand, 1 + rand.nextInt(2000), 3, 256, false);
            case 2:
                return randomTrie(rand, 1 + rand.nextInt(1500), 2, 256, false);
            case 3:
                return randomTrie(rand, 1 + rand.nextInt(600), 5, 2 + rand.nextInt(30), true);
            default:
                return randomTrie(rand, 1 + rand.nextInt(60), 70, 2, false);
        }
    }

    private static DataOutputBuffer output(int pageSize)
    {
        return pageSize > 0 ? new TrieUtil.PagedDataOutputBuffer(pageSize, (byte) 0) : new DataOutputBuffer();
    }

    private static OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> open(ByteBuffer buffer, long root, Object format, OnDiskCursor.ChildOrder childOrder)
    {
        return OnDiskDeletionAwareTrie.open(buffer, new Live(format, 0), OnDiskDeletionAwareTrieTest.MARKER, VERSION, childOrder, root);
    }

    /// Writes the trie from its full cursor with a writer of the given type, as a flush does, and opens the result
    /// as a trie whose content is stored in the given form.
    private static OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> write(DeletionAwareTrie<LivePoint, DeletionMarker> trie,
                                                                         OnDiskNodeWriter.Type type,
                                                                         int pageSize,
                                                                         Object format)
    {
        return write(trie, type, pageSize, new Live(format, pageSize));
    }

    private static OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> write(DeletionAwareTrie<LivePoint, DeletionMarker> trie,
                                                                         OnDiskNodeWriter.Type type,
                                                                         int pageSize,
                                                                         Live live)
    {
        try (DataOutputBuffer out = output(pageSize))
        {
            long root = OnDiskDeletionAwareTrieWriter.write(trie, live, OnDiskDeletionAwareTrieTest.MARKER, out, type);
            return open(out.asNewBuffer(), root, live.storedFormat(), type.childOrder(Direction.REVERSE));
        }
        catch (IOException e)
        {
            throw new AssertionError(e);
        }
    }

    /// Writes the trie from its basic cursor, which is the walk that takes stored branches, and opens the result.
    private static OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> copy(BasicDeletionAwareTrie<LivePoint, DeletionMarker> trie,
                                                                        OnDiskNodeWriter.Type type,
                                                                        int pageSize,
                                                                        Live live)
    {
        return copy(trie, type, pageSize, live, OnDiskDeletionAwareTrieTest.MARKER);
    }

    private static OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> copy(BasicDeletionAwareTrie<LivePoint, DeletionMarker> trie,
                                                                        OnDiskNodeWriter.Type type,
                                                                        int pageSize,
                                                                        Live live,
                                                                        OnDiskDeletionAwareTrieTest.MarkerSerDe markers)
    {
        try (DataOutputBuffer out = output(pageSize))
        {
            long root = OnDiskDeletionAwareTrieWriter.write(trie, live, markers, out, type);
            return open(out.asNewBuffer(), root, live.storedFormat(), type.childOrder(Direction.FORWARD));
        }
        catch (IOException e)
        {
            throw new AssertionError(e);
        }
    }

    /// An output that counts what looks like padding: a request for it, or a write of nothing but zeros, which no
    /// node of these tests is.
    private static final class CountingPads extends TrieUtil.PagedDataOutputBuffer
    {
        int pads;

        CountingPads(int pageSize)
        {
            super(pageSize, (byte) 0);
        }

        @Override
        public void padToPageBoundary() throws IOException
        {
            ++pads;
            super.padToPageBoundary();
        }

        @Override
        public void write(byte[] bytes, int offset, int length) throws IOException
        {
            boolean zeros = length > 0;
            for (int i = 0; i < length && zeros; ++i)
                zeros = bytes[offset + i] == 0;
            if (zeros)
                ++pads;
            super.write(bytes, offset, length);
        }
    }

    /// The writer that places nothing to fit a page pads nothing, whether it writes what it walks or takes what is
    /// stored, and what it writes reads as the same trie as what the writer that keeps branches in pages does, and
    /// is smaller.
    @Test
    public void testNothingPlacedToFitPages() throws IOException, TrieSpaceExhaustedException
    {
        assumeNothingIsMerged();
        Assume.assumeTrue(withSpans == OnDiskNodeWriter.Type.PAGE_STRADDLING_WITH_SPANS);
        long bytes = 0;
        long bytesInPages = 0;
        long spans = 0;
        for (int i = 0; i < ITERATIONS; ++i)
        {
            Random rand = new Random(8000 + i);
            InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie = randomTrie(rand);
            if (rand.nextBoolean())
                addDeletionBranches(trie, rand, 1 + rand.nextInt(4));
            for (int page : PAGE_SIZES)
            {
                OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> written;
                try (CountingPads out = new CountingPads(page))
                {
                    Live live = new Live(FORMAT, page);
                    long root = OnDiskDeletionAwareTrieWriter.write(trie, live, OnDiskDeletionAwareTrieTest.MARKER, out, withSpans);
                    assertEquals(0, out.pads);
                    bytes += out.position();
                    written = open(out.asNewBuffer(), root, live.storedFormat(), withSpans.childOrder(Direction.REVERSE));
                }
                assertTriesEqual(trie, written);

                try (DataOutputBuffer inPages = output(page))
                {
                    OnDiskDeletionAwareTrieWriter.write(trie, new Live(FORMAT, page), OnDiskDeletionAwareTrieTest.MARKER, inPages,
                                                        OnDiskNodeWriter.Type.PAGE_AWARE_WITH_SPANS);
                    bytesInPages += inPages.position();
                }

                // what the stored trie has taken as it is stored
                int otherPage = PAGE_SIZES[rand.nextInt(PAGE_SIZES.length)];
                try (CountingPads out = new CountingPads(otherPage))
                {
                    Live live = new Live(FORMAT, otherPage);
                    long root = OnDiskDeletionAwareTrieWriter.write((BasicDeletionAwareTrie<LivePoint, DeletionMarker>) written, live,
                                                                    OnDiskDeletionAwareTrieTest.MARKER, out, withSpans);
                    assertEquals(0, out.pads);
                    spans += live.spans;
                    assertTriesEqual(trie, open(out.asNewBuffer(), root, live.storedFormat(), withSpans.childOrder(Direction.FORWARD)));
                }
            }
        }
        assertTrue(bytes + " bytes, " + bytesInPages + " in pages", bytes < bytesInPages * 19 / 20);
        assertTrue("Spans copied: " + spans, spans > 100);
    }

    /// The first node of a file can have nothing but its code, if its content takes no bytes.
    @Test
    public void testUnitOfOneByteAtStart()
    {
        // a leaf at 'a', and a chain node with that
        ByteBuffer file = ByteBuffer.wrap(new byte[]{ 0, 'a', 0x40 });
        try (OnDiskCursor<String> cursor = new OnDiskCursor<>((in, length) -> "content of " + length + " bytes", new ByteBufferRebufferer(file), VERSION,
                                                              Direction.FORWARD, OnDiskCursor.ContentStyle.ORDERED, OnDiskCursor.ChildOrder.FIRST_CLOSEST, 3))
        {
            assertEquals(0, cursor.storedUnitStart(3));
            assertEquals(0, cursor.storedUnitStart(1, 1));
            cursor.advance();
            assertEquals("content of 0 bytes", cursor.content());
            assertEquals(0, cursor.storedUnitStart(1));
            assertEquals(1, cursor.storedUnitEnd());
        }
    }

    /// What is taken of a stored trie does not depend on the buffers that it is read through: a piece that is in
    /// two of them, which is what the writer that places nothing to fit pages leaves when the file is read a page
    /// at a time, is found and taken like one that is in one buffer.
    @Test
    public void testPiecesAcrossBuffers() throws IOException
    {
        assumeNothingIsMerged();
        long across = 0;
        for (int i = 0; i < ITERATIONS / 2; ++i)
        {
            Random rand = new Random(9000 + i);
            int count = 1 + rand.nextInt(3);
            List<DeletionAwareTrie<LivePoint, DeletionMarker>> inMemory = new ArrayList<>();
            for (int s = 0; s < count; ++s)
                inMemory.add(randomTrie(rand));
            DeletionAwareTrie<LivePoint, DeletionMarker> expected = count == 1 ? inMemory.get(0)
                                                                               : DeletionAwareTrie.merge(inMemory,
                                                                                                         LivePoint::combineCollection,
                                                                                                         DeletionMarker::combineCollection,
                                                                                                         DeletionMarker::applyTo,
                                                                                                         false);
            for (int page : new int[]{ 64, 256 })
            {
                List<BasicDeletionAwareTrie<LivePoint, DeletionMarker>> whole = new ArrayList<>();
                List<BasicDeletionAwareTrie<LivePoint, DeletionMarker>> inPages = new ArrayList<>();
                List<ChannelProxy> channels = new ArrayList<>();
                List<File> files = new ArrayList<>();
                try
                {
                    for (int s = 0; s < count; ++s)
                    {
                        try (DataOutputBuffer out = output(page))
                        {
                            Live live = new Live(FORMAT, page);
                            long root = OnDiskDeletionAwareTrieWriter.write(inMemory.get(s), live, OnDiskDeletionAwareTrieTest.MARKER, out, withSpans);
                            OnDiskCursor.ChildOrder order = withSpans.childOrder(Direction.REVERSE);
                            whole.add(open(out.asNewBuffer(), root, live.storedFormat(), order));

                            File file = TrieUtil.toFile(out);
                            files.add(file);
                            ChannelProxy channel = new ChannelProxy(file);
                            channels.add(channel);
                            inPages.add(OnDiskDeletionAwareTrie.open(new SimpleChunkReader(channel, -1, BufferType.OFF_HEAP, page),
                                                                     new Live(live.storedFormat(), 0), OnDiskDeletionAwareTrieTest.MARKER,
                                                                     VERSION, order, root));
                        }
                    }

                    int otherPage = PAGE_SIZES[rand.nextInt(PAGE_SIZES.length)];
                    Live fromWhole = new Live(FORMAT, otherPage);
                    Live fromPages = new Live(FORMAT, otherPage);
                    OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> ofWhole = copy(merged(whole), withSpans, otherPage, fromWhole);
                    OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> ofPages = copy(merged(inPages), withSpans, otherPage, fromPages);
                    assertTriesEqual(expected, ofWhole);
                    assertTriesEqual(expected, ofPages);
                    fromPages.assertAccountsFor(ofPages);
                    assertEquals(fromWhole.serialized, fromPages.serialized);
                    assertEquals(fromWhole.pieces, fromPages.pieces);
                    assertEquals(fromWhole.units, fromPages.units);
                    assertEquals(fromWhole.spans, fromPages.spans);
                    assertEquals(fromWhole.storedBytes, fromPages.storedBytes);
                    across += fromPages.pieces + fromPages.units;
                }
                finally
                {
                    channels.forEach(ChannelProxy::close);
                    files.forEach(File::delete);
                }
            }
        }
        assertTrue("Pieces and units taken: " + across, across > 1000);
    }

    private static BasicDeletionAwareTrie<LivePoint, DeletionMarker> merged(List<BasicDeletionAwareTrie<LivePoint, DeletionMarker>> sources)
    {
        return sources.size() == 1 ? sources.get(0)
                                   : BasicDeletionAwareTrie.merge(sources,
                                                                  LivePoint::combineCollection,
                                                                  DeletionMarker::combineCollection,
                                                                  DeletionMarker::applyTo);
    }

    /// A trie is copied whole, and the copy is copied again.
    @Test
    public void testCopy()
    {
        assumeNothingIsMerged();
        long pieces = 0;
        long spans = 0;
        long serialized = 0;
        long serializedAgain = 0;
        long points = 0;
        for (int i = 0; i < ITERATIONS; ++i)
        {
            Random rand = new Random(i);
            InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> expected = randomTrie(rand);
            for (int sourcePage : PAGE_SIZES)
            {
                Live written = new Live(FORMAT, sourcePage);
                OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> source = write(expected, withSpans, sourcePage, written);
                assertTriesEqual(expected, source);
                for (int page : PAGE_SIZES)
                {
                    Live live = new Live(FORMAT, page);
                    OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> copy = copy(source, withSpans, page, live);
                    assertTriesEqual(expected, copy);
                    pieces += live.pieces;
                    spans += live.spans;
                    serialized += live.serialized;
                    points += written.serialized;

                    Live again = new Live(FORMAT, page);
                    assertTriesEqual(expected, copy(copy, withSpans, page, again));
                    serializedAgain += again.serialized;
                }
            }
        }
        assertTrue("Pieces taken: " + pieces, pieces > 100);
        assertTrue("Spans taken: " + spans, spans > 100);
        // What is walked is the content of the nodes that have their children elsewhere, and the branches of the
        // ones whose children could not be recorded as a span.
        assertTrue("Serialized " + serialized + " of " + points, serialized < points / 5);
        assertTrue("Serialized " + serializedAgain + " of " + points + " when copied again", serializedAgain < points / 5);
    }

    /// A merge takes what only one of its sources has, merges what several have where it can and all of them are
    /// stored in the form that it writes, and walks the rest.
    @Test
    public void testMerge()
    {
        long stored = 0;
        long units = 0;
        long mergedChildren = 0;
        long serialized = 0;
        long serializedAgain = 0;
        long points = 0;
        long unitsOfResults = 0;
        // of the merges all sources of which are stored in the form that is written
        long pointsOfStored = 0;
        long serializedOfStored = 0;
        for (int i = 0; i < ITERATIONS; ++i)
        {
            Random rand = new Random(1000 + i);
            int count = 2 + rand.nextInt(3);
            List<DeletionAwareTrie<LivePoint, DeletionMarker>> inMemory = new ArrayList<>();
            for (int s = 0; s < count; ++s)
                inMemory.add(randomTrie(rand));
            DeletionAwareTrie<LivePoint, DeletionMarker> expected = DeletionAwareTrie.merge(inMemory,
                                                                                            LivePoint::combineCollection,
                                                                                            DeletionMarker::combineCollection,
                                                                                            DeletionMarker::applyTo,
                                                                                            false);
            for (int page : PAGE_SIZES)
            {
                // One of the sources can be one that is not stored, and another can be stored in another form.
                int notStored = rand.nextInt(3) == 0 ? rand.nextInt(count) : -1;
                int inOtherForm = rand.nextInt(3) == 0 ? rand.nextInt(count) : -1;
                List<BasicDeletionAwareTrie<LivePoint, DeletionMarker>> sources = new ArrayList<>();
                for (int s = 0; s < count; ++s)
                    sources.add(s == notStored ? inMemory.get(s)
                                               : write(inMemory.get(s), withSpans, PAGE_SIZES[rand.nextInt(PAGE_SIZES.length)],
                                                       s == inOtherForm ? "other" : FORMAT));
                Live live = merging(page);
                BasicDeletionAwareTrie<LivePoint, DeletionMarker> merged = BasicDeletionAwareTrie.merge(sources,
                                                                                                         LivePoint::combineCollection,
                                                                                                         DeletionMarker::combineCollection,
                                                                                                         DeletionMarker::applyTo);
                OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> result = copy(merged, withSpans, page, live);
                assertTriesEqual(expected, result);
                long pointsOfResult = live.assertAccountsFor(result);
                points += pointsOfResult;
                if (notStored < 0 && inOtherForm < 0)
                {
                    pointsOfStored += pointsOfResult;
                    serializedOfStored += live.serialized;
                }
                checkMarkers(result, false, new long[5]);
                stored += live.pieces + live.spans;
                units += live.units;
                mergedChildren += live.merged;
                serialized += live.serialized;

                // What a merge has made of the nodes of its sources is taken from its result like anything else.
                Live again = new Live(FORMAT, page);
                assertTriesEqual(expected, copy(result, withSpans, page, again));
                serializedAgain += again.serialized;

                // And so is what the merges of some of the sources have made of them, when these are merged in turn.
                List<BasicDeletionAwareTrie<LivePoint, DeletionMarker>> results = new ArrayList<>();
                for (int from = 0; from < count; from += 2)
                {
                    List<BasicDeletionAwareTrie<LivePoint, DeletionMarker>> some = sources.subList(from, Math.min(from + 2, count));
                    BasicDeletionAwareTrie<LivePoint, DeletionMarker> ofSome = some.size() == 1
                                                                               ? some.get(0)
                                                                               : BasicDeletionAwareTrie.merge(some,
                                                                                                              LivePoint::combineCollection,
                                                                                                              DeletionMarker::combineCollection,
                                                                                                              DeletionMarker::applyTo);
                    results.add(copy(ofSome, withSpans, page, merging(page)));
                }
                Live second = merging(page);
                OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> ofResults = copy(BasicDeletionAwareTrie.merge(results,
                                                                                                                  LivePoint::combineCollection,
                                                                                                                  DeletionMarker::combineCollection,
                                                                                                                  DeletionMarker::applyTo),
                                                                                     withSpans, page, second);
                assertTriesEqual(expected, ofResults);
                second.assertAccountsFor(ofResults);
                unitsOfResults += second.units;
            }
        }
        String numbers = String.format("Of %d points, %d serialized, %d again when the result is copied; " +
                                       "of %d in stored tries only, %d serialized. " +
                                       "Taken %d branches, %d children, %d children of results. Merged %d children.",
                                       points, serialized, serializedAgain, pointsOfStored, serializedOfStored,
                                       stored, units, unitsOfResults, mergedChildren);
        assertTrue(numbers, stored > 1000);
        assertTrue(numbers, units > 10000);
        assertTrue(numbers, unitsOfResults > 10000);
        assertTrue(numbers, serializedAgain < points / 100);
        assertTrue(numbers, mergesStored ? mergedChildren > 1000 : mergedChildren == 0);
        // What is not stored in the form that is written has to be walked in any case.
        assertTrue(numbers, serialized < points / 2);
        assertTrue(numbers, serializedOfStored < pointsOfStored / (mergesStored ? 100 : 4));
    }

    private static InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trieOf(String... keys)
    {
        InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie = InMemoryDeletionAwareTrie.shortLived(VERSION);
        var mutator = trie.mutator(DataPoint::combineLive, DataPoint::combineDeletion, DataPoint::deleteLive, DataPoint::deleteLive, false, v -> false);
        try
        {
            for (String key : keys)
            {
                ByteComparable path = ByteComparable.preencoded(VERSION, key.getBytes(ISO_8859_1));
                mutator.apply(DeletionAwareTrie.singleton(path, VERSION, new LivePoint(path, 1 + key.length())));
            }
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new AssertionError(e);
        }
        return trie;
    }

    private static String[] keys(String prefix, int from, int to, String suffix)
    {
        String[] keys = new String[to - from];
        for (int i = from; i < to; ++i)
            keys[i - from] = prefix + (char) i + suffix;
        return keys;
    }

    private static String[] join(String[]... parts)
    {
        List<String> all = new ArrayList<>();
        for (String[] part : parts)
            all.addAll(Arrays.asList(part));
        return all.toArray(new String[0]);
    }

    /// Writes the merge of the given tries, each stored with pages of the given size, checks the result and what a
    /// copy of the result is, and returns the serializer that the merge was written with.
    @SafeVarargs
    private Live mergeStored(int sourcePage, int page, InMemoryDeletionAwareTrie<LivePoint, DeletionMarker>... tries)
    {
        List<BasicDeletionAwareTrie<LivePoint, DeletionMarker>> sources = new ArrayList<>();
        for (InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie : tries)
            sources.add(write(trie, withSpans, sourcePage, FORMAT));
        DeletionAwareTrie<LivePoint, DeletionMarker> expected = DeletionAwareTrie.merge(Arrays.asList(tries),
                                                                                        LivePoint::combineCollection,
                                                                                        DeletionMarker::combineCollection,
                                                                                        DeletionMarker::applyTo,
                                                                                        false);
        Live live = merging(page);
        OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> result = copy(BasicDeletionAwareTrie.merge(sources,
                                                                                                      LivePoint::combineCollection,
                                                                                                      DeletionMarker::combineCollection,
                                                                                                      DeletionMarker::applyTo),
                                                                         withSpans, page, live);
        assertTriesEqual(expected, result);
        live.assertAccountsFor(result);
        checkMarkers(result, false, new long[5]);
        Live again = new Live(FORMAT, page);
        OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> copied = copy(result, withSpans, page, again);
        assertTriesEqual(expected, copied);
        again.assertAccountsFor(copied);
        checkMarkers(copied, false, new long[5]);
        // A copy walks no more than the merge did: at most the content above what it takes.
        assertTrue("Serialized " + again.serialized + " when the result of a merge that serialized " + live.serialized + " is copied",
                   again.serialized <= live.serialized);
        return live;
    }

    /// Whether everything below some node was merged at once, in which case the given number of children were merged:
    /// if that fits a page, and the sources have it as one piece, which ones with smaller pages may.
    private boolean inOnePiece(int sourcePage, int page, Live live, int mergedInOnePiece)
    {
        return mergesStored && page == 4096 && (sourcePage == 4096 || live.merged == mergedInOnePiece);
    }

    /// The node of a position that several sources have is made from the nodes that they have for it: the children
    /// that one of them has are taken as that source stores them, whether the nodes of the sources are stored in
    /// one piece with their children or away from them, and only what more than one source has is walked, unless it
    /// is merged from what they have stored.
    @Test
    public void testNodesOfSeveralSources()
    {
        for (int sourcePage : PAGE_SIZES)
            for (int page : PAGE_SIZES)
            {
                String at = "Pages of " + sourcePage + " and " + page;
                // Each source has a run of the children of one node, as the sstables of a time series have runs of
                // the rows of a partition. Nothing is walked but the path to that node.
                Live live = mergeStored(sourcePage, page,
                                        trieOf(keys("node", 0, 80, "-tail")),
                                        trieOf(keys("node", 80, 200, "-tail")),
                                        trieOf(keys("node", 200, 256, "-tail")));
                assertEquals(at, 256, live.units);
                assertEquals(at, 0, live.serialized);
                assertEquals(at, 0, live.pieces + live.spans + live.merged);

                // The children of the sources alternate.
                live = mergeStored(sourcePage, page,
                                   trieOf(join(keys("node", 0, 40, "x"), keys("node", 80, 120, "x"), keys("node", 160, 200, "x"))),
                                   trieOf(join(keys("node", 40, 80, "y"), keys("node", 120, 160, "y"), keys("node", 200, 240, "y"))));
                assertEquals(at, 240, live.units);
                assertEquals(at, 0, live.serialized);
                assertEquals(at, 0, live.pieces + live.spans + live.merged);


                // Some children are in both sources, with different things below them, and some with the same; the
                // node has content in one of them, and one source has nothing but content at the place of a node
                // of the other.
                live = mergeStored(sourcePage, page,
                                   trieOf(join(new String[]{ "node", "other" }, keys("node", 0, 100, "-a"), keys("other", 0, 50, "-a"))),
                                   trieOf(join(keys("node", 60, 160, "-b"), keys("other", 0, 50, "-a"))),
                                   trieOf(join(new String[]{ "node" + (char) 10 }, keys("node", 150, 250, "-c"))));
                boolean inOnePiece = inOnePiece(sourcePage, page, live, 40 + 10 + 1 + 1);
                // 59 children of the first, 50 of the second and 90 of the third are theirs alone.
                int own = 59 + 50 + 90;
                if (mergesStored)
                {
                    assertEquals(at, own, live.units);
                    assertEquals(at, 0, live.pieces + live.spans);
                    // Everything below "other" can be one, while there is too much below "node".
                    assertEquals(at, 40 + 10 + 1 + (inOnePiece ? 1 : 50), live.merged);
                    // "node" and "other"
                    assertEquals(at, inOnePiece ? 1 : 2, live.serialized);
                }
                else
                {
                    // Below each of the 50 that two have, each has one; the first also has a branch below the point
                    // of the third.
                    assertEquals(at, own + 2 * 50 + 1, live.units + live.pieces + live.spans);
                    // "node", "other", the 50 under "other" that both have, and "node\n".
                    assertEquals(at, 2 + 50 + 1, live.serialized);
                }

                // All sources have the same children, below which they part at once, two of them inside a chain. What
                // comes out for a child is longer than 64 bytes.
                live = mergeStored(sourcePage, page,
                                   trieOf(keys("node", 0, 50, "a-tail")),
                                   trieOf(keys("node", 0, 50, "b-tail")),
                                   trieOf(join(keys("node", 0, 50, "c"), keys("node", 50, 60, "c"))));
                boolean areMerged = mergesStored && page > 64;
                inOnePiece = inOnePiece(sourcePage, page, live, 1);
                assertEquals(at, inOnePiece ? 1 : areMerged ? 50 : 0, live.merged);
                assertEquals(at, inOnePiece ? 0 : areMerged ? 10 : 50 + 10, live.units);
                assertEquals(at, areMerged ? 0 : 2 * 50, live.pieces);
                assertEquals(at, 0, live.serialized);
                assertEquals(at, 0, live.spans);

                // The same where some of them part later.
                live = mergeStored(sourcePage, page,
                                   trieOf(join(keys("node", 0, 50, "a-tail"), keys("node", 50, 70, "same-a"))),
                                   trieOf(join(keys("node", 0, 50, "b-tail"), keys("node", 50, 70, "same-b"))));
                inOnePiece = inOnePiece(sourcePage, page, live, 1);
                assertEquals(at, inOnePiece ? 1 : mergesStored ? 50 + 20 : 0, live.merged);
                assertEquals(at, mergesStored ? 0 : 2 * 20, live.units);
                assertEquals(at, mergesStored ? 0 : 2 * 50, live.pieces);
                assertEquals(at, 0, live.serialized);
                assertEquals(at, 0, live.spans);

                // A source that is one long chain where the others part.
                live = mergeStored(sourcePage, page,
                                   trieOf("node-with-a-long-tail"),
                                   trieOf(keys("node", 0, 30, "-tail")),
                                   trieOf("node-with-another-tail", "nodes"));
                assertEquals(at, 0, live.serialized);
            }
    }

    /// The nodes that the sources have children of can be at any depth, with others inside chains at the same one:
    /// nothing is walked that can be merged or taken.
    @Test
    public void testNodesAtDifferentDepths()
    {
        Random rand = new Random(1);
        List<String> keys = new ArrayList<>();
        List<String> ownKeys = new ArrayList<>();
        for (int i = 0; i < 50; ++i)
        {
            String key = String.format("%02d", i) + "k".repeat(rand.nextInt(40));
            keys.addAll(Arrays.asList(keys(key, 0, 24, "-tail")));
            ownKeys.addAll(Arrays.asList(keys(key, 24, 48, "-tail")));
        }
        // Nodes that are where a chain has been before them, with children that take more than the smaller pages.
        for (String key : new String[]{ "a" + "k".repeat(20), "b0", "b1", "b2" })
        {
            keys.addAll(Arrays.asList(keys(key, 0, 40, "-tail")));
            ownKeys.addAll(Arrays.asList(keys(key, 40, 80, "-tail")));
        }
        String[] same = keys.toArray(new String[0]);
        String[] own = ownKeys.toArray(new String[0]);
        for (int sourcePage : PAGE_SIZES)
            for (int page : PAGE_SIZES)
            {
                String at = "Pages of " + sourcePage + " and " + page;
                Live live = mergeStored(sourcePage, page, trieOf(same), trieOf(own));
                assertEquals(at, 0, live.serialized);
                if (!mergesStored)
                    continue;
                live = mergeStored(sourcePage, page, trieOf(same), trieOf(same), trieOf(same));
                assertEquals(at, 0, live.serialized);
            }
    }

    /// A node of one source that is damaged such that its children are not in order, or not where they are expected, gives
    /// an error. What is made of the nodes of several sources by such a one would not have everything that is in them.
    @Test
    public void testDamagedNode() throws IOException
    {
        int children = 10;
        for (int length : new int[]{ 10, 100 })
        {
            // The children take more than a page together with the longer keys.
            InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie = trieOf(keys("", 'A', 'A' + children, "x".repeat(length)));
            OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> good = write(trie, withSpans, 512, FORMAT);
            ByteBuffer stored;
            long root;
            try (DataOutputBuffer out = output(512))
            {
                root = OnDiskDeletionAwareTrieWriter.write(trie, new Live(FORMAT, 512), OnDiskDeletionAwareTrieTest.MARKER, out, withSpans);
                stored = out.asNewBuffer();
            }

            // The transitions start with the last, and the pointers to the children after the first are before them.
            byte[] bytes = ByteBufferUtil.getArray(stored);
            int last = new String(bytes, ISO_8859_1).lastIndexOf("JIHGFEDCBA");
            assertTrue(last > 0);
            assertTriesEqual(trie, open(ByteBuffer.wrap(bytes), root, FORMAT, withSpans.childOrder(Direction.REVERSE)));
            for (int i = 0; i < children; ++i)
            {
                byte[] damaged = bytes.clone();
                damaged[last + i] = (byte) (i > 0 ? bytes[last + i - 1] : bytes[last + i + 1] - 1);
                assertMergeFails(good, damaged, root, "children are not in order");
            }

            if (length > 10)
                continue;
            // All of it is one piece. It is only looked at where the children are if they can be taken: the ones that
            // the sources have in common cannot unless they can be merged.
            OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> other = write(trieOf(keys("", 'a', 'a' + children, "x".repeat(length))), withSpans, 512, FORMAT);
            for (int i = 1; i < children; ++i)
                for (int difference : new int[]{ -20, -1, 1, 20 })
                {
                    byte[] damaged = bytes.clone();
                    damaged[last - i] += difference;
                    assertMergeFails(other, damaged, root, "children are not next to each other");
                    if (mergesStored)
                        assertMergeFails(good, damaged, root, "children are not next to each other");
                }
        }
    }

    private void assertMergeFails(OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> good, byte[] damaged, long root, String message) throws IOException
    {
        BasicDeletionAwareTrie<LivePoint, DeletionMarker> merged = BasicDeletionAwareTrie.merge(List.of(good, open(ByteBuffer.wrap(damaged), root, FORMAT, withSpans.childOrder(Direction.REVERSE))),
                                                                                                LivePoint::combineCollection,
                                                                                                DeletionMarker::combineCollection,
                                                                                                DeletionMarker::applyTo);
        assertThatThrownBy(() -> copy(merged, withSpans, 512, merging(512))).hasMessageContaining(message);
    }

    /// The children of a node that are merged from what several sources have are written one after the other, each as
    /// one piece. Where the next one does not fit what is left of a page, that is filled with a part of it, unless it
    /// is no more than an eighth of the page, which is then left empty.
    @Test
    public void testMergedChildrenAcrossPages() throws TrieSpaceExhaustedException
    {
        Assume.assumeTrue(mergesStored);
        int page = 4096;
        long[] ends = new long[256];
        byte[] transitions = new byte[256];
        int crossing = 0;
        int padded = 0;
        for (int i = 0; i < 100; ++i)
        {
            Random rand = new Random(5000 + i);
            int children = 20 + rand.nextInt(100);
            int most = 1 + rand.nextInt(120);
            List<String> keys = new ArrayList<>();
            for (int child = 0; child < children; ++child)
                for (int point = rand.nextInt(1 + rand.nextInt(most)); point >= 0; --point)
                    keys.add("n" + (char) child + (char) point);
            InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie = trieOf(keys.toArray(new String[0]));

            Live live = merging(page);
            BasicDeletionAwareTrie<LivePoint, DeletionMarker> merged = BasicDeletionAwareTrie.merge(List.of(write(trie, withSpans, page, FORMAT),
                                                                                                             write(trie, withSpans, page, FORMAT)),
                                                                                                    LivePoint::combineCollection,
                                                                                                    DeletionMarker::combineCollection,
                                                                                                    DeletionMarker::applyTo);
            OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> result = copy(merged, withSpans, page, live);
            assertTriesEqual(trie, result);
            if (live.merged < children)
                continue;   // all of it is one piece

            try (DeletionAwareCursor<LivePoint, DeletionMarker> cursor = result.cursor(Direction.FORWARD))
            {
                OnDiskCursor<?> stored = (OnDiskCursor<?>) cursor;
                assertEquals(1, Cursor.depth(cursor.advance()));
                assertEquals(children, stored.storedChildren(ends, transitions));
                // The last child is the first in the file.
                long previousEnd = -1;
                for (int child = children - 1; child >= 0; --child)
                {
                    String at = "Child " + child + " of " + children + " with seed " + (5000 + i);
                    long start = stored.storedUnitStart(ends[child], page);
                    assertTrue(at, start >= 0);
                    long pageEnd = (start / page + 1) * page;
                    if (ends[child] > pageEnd)
                    {
                        ++crossing;
                        assertTrue(at, withSpans == OnDiskNodeWriter.Type.PAGE_STRADDLING_WITH_SPANS || pageEnd - start > page / 8);
                    }
                    if (previousEnd >= 0 && start != previousEnd)
                    {
                        ++padded;
                        assertEquals(at, OnDiskNodeWriter.Type.PAGE_AWARE_WITH_SPANS, withSpans);
                        assertEquals(at, 0, start % page);
                        assertTrue(at, start - previousEnd <= page / 8);
                        assertTrue(at, ends[child] - start > start - previousEnd);
                    }
                    previousEnd = ends[child];
                }
            }
        }
        assertTrue("Children across pages: " + crossing, crossing > 30);
        assertTrue("Pages with padding: " + padded, withSpans == OnDiskNodeWriter.Type.PAGE_STRADDLING_WITH_SPANS ? padded == 0 : padded > 100);
    }

    /// The points of the given trie from a time on, which are made later by the given difference.
    private static InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> pointsFrom(int time, int later, DeletionAwareTrie<LivePoint, DeletionMarker> trie)
    {
        InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> points = InMemoryDeletionAwareTrie.shortLived(VERSION);
        var mutator = points.mutator(DataPoint::combineLive, DataPoint::combineDeletion, DataPoint::deleteLive, DataPoint::deleteLive, false, v -> false);
        try
        {
            for (LivePoint point : trie.contentOnlyTrie().values())
                if (point.timestamp >= time)
                    mutator.apply(DeletionAwareTrie.singleton(point.position, VERSION, new LivePoint(point.position, point.timestamp + later)));
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new AssertionError(e);
        }
        return points;
    }

    /// The merge of the given tries without the points before a time. Checks what the cursor is told of the children that
    /// are taken.
    private static BasicDeletionAwareTrie<LivePoint, DeletionMarker> mergeFrom(int time, List<BasicDeletionAwareTrie<LivePoint, DeletionMarker>> sources, Live live, int[] takenAndEmpty)
    {
        BasicDeletionAwareTrie<LivePoint, DeletionMarker> merged = BasicDeletionAwareTrie.merge(sources,
                                                                                                 LivePoint::combineCollection,
                                                                                                 DeletionMarker::combineCollection,
                                                                                                 DeletionMarker::applyTo);
        return () ->
        {
            BasicDeletionAwareCursor<LivePoint, DeletionMarker> cursor = merged.basicCursor();
            int[] taken = new int[1];
            @SuppressWarnings("unchecked")
            BasicDeletionAwareCursor<LivePoint, DeletionMarker> later = (BasicDeletionAwareCursor<LivePoint, DeletionMarker>)
                Proxy.newProxyInstance(OnDiskStoredBranchTest.class.getClassLoader(), new Class<?>[]{ BasicDeletionAwareCursor.class }, (proxy, method, args) ->
                {
                    if (method.getName().equals("storedChildrenTaken"))
                    {
                        assertEquals(live.taken() > taken[0], args[4]);
                        if (live.taken() == taken[0])
                            ++takenAndEmpty[0];
                    }
                    taken[0] = live.taken();
                    try
                    {
                        Object result = method.invoke(cursor, args);
                        return result instanceof LivePoint && ((LivePoint) result).timestamp < time ? null : result;
                    }
                    catch (InvocationTargetException e)
                    {
                        throw e.getCause();
                    }
                });
            return later;
        };
    }

    /// What the merger leaves out of the tries whose branches can only be taken through it is not in the result, and what
    /// it leaves nothing of is not walked either.
    @Test
    public void testMergerThatLeavesOut()
    {
        int merged = 0;
        int empty = 0;
        int serialized = 0;
        int points = 0;
        int nothingLeft = 0;
        int unchanged = 0;
        int[] takenAndEmpty = new int[1];
        for (int i = 0; i < 3 * ITERATIONS; ++i)
        {
            Random rand = new Random(7000 + i);
            int page = PAGE_SIZES[rand.nextInt(PAGE_SIZES.length)];
            int time = new int[]{ 100, 500, 950, 1001 }[rand.nextInt(4)];
            Set<Object> formats = Collections.newSetFromMap(new IdentityHashMap<>());
            List<BasicDeletionAwareTrie<LivePoint, DeletionMarker>> sources = new ArrayList<>();
            List<DeletionAwareTrie<LivePoint, DeletionMarker>> inMemory = new ArrayList<>();
            for (int s = rand.nextInt(4); s >= 0; --s)
            {
                InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie = randomTrie(rand);
                Object format = new String(FORMAT);
                // The points of the others are all to be in the result.
                if (rand.nextInt(3) > 0)
                    formats.add(format);
                else
                    trie = pointsFrom(0, 1000, trie);
                inMemory.add(trie);
                sources.add(write(trie, withSpans, PAGE_SIZES[rand.nextInt(PAGE_SIZES.length)], format));
            }
            InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> expected = pointsFrom(time, 0, DeletionAwareTrie.merge(inMemory,
                                                                                                                        LivePoint::combineCollection,
                                                                                                                        DeletionMarker::combineCollection,
                                                                                                                        DeletionMarker::applyTo,
                                                                                                                        false));

            LeavingOut merger = new LeavingOut(time, formats);
            Live live = new Live(FORMAT, page, mergesStored ? merger : null);
            live.onlyMerged = formats;
            try (DataOutputBuffer out = output(page))
            {
                long root = OnDiskDeletionAwareTrieWriter.write(mergeFrom(time, sources, live, takenAndEmpty), live, OnDiskDeletionAwareTrieTest.MARKER, out, withSpans);
                if (root == 0)
                {
                    ++nothingLeft;
                    assertEquals(0, out.getLength());
                    assertFalse(expected.contentOnlyTrie().values().iterator().hasNext());
                    continue;
                }
                OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> result = open(out.asNewBuffer(), root, FORMAT, withSpans.childOrder(Direction.FORWARD));
                assertTriesEqual(expected, result);
                points += live.assertAccountsFor(result);
                checkMarkers(result, false, new long[5]);
            }
            catch (IOException e)
            {
                throw new AssertionError(e);
            }
            merged += live.merged;
            empty += merger.empty;
            unchanged += merger.unchanged;
            serialized += live.serialized;
        }
        String numbers = String.format("Merged %d children, and %d of which nothing was left, with %d nodes that had no others; found %d branches unchanged; of %d points, %d serialized; %d results had nothing",
                                       merged, empty, takenAndEmpty[0], unchanged, points, serialized, nothingLeft);
        if (mergesStored)
            assertTrue(numbers, merged > 1000 && empty > 1000 && takenAndEmpty[0] > 100 && unchanged > 1000 && serialized < points / 50);
        else
            assertTrue(numbers, merged == 0 && takenAndEmpty[0] == 0);
        assertTrue(numbers, nothingLeft > 0);
    }

    /// Once the deletions that several tries have in a part of a deletion branch were found not to fit a page together, no
    /// more merges of such parts are tried, whether they have live content too or not.
    @Test
    public void testDeletionsThatDoNotFit() throws TrieSpaceExhaustedException
    {
        Assume.assumeTrue(mergesStored);
        for (boolean withLive : new boolean[]{ true, false })
        {
            List<BasicDeletionAwareTrie<LivePoint, DeletionMarker>> sources = new ArrayList<>();
            for (int s = 0; s < 2; ++s)
            {
                InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie = InMemoryDeletionAwareTrie.shortLived(VERSION);
                var mutator = trie.mutator(DataPoint::combineLive, DataPoint::combineDeletion, DataPoint::deleteLive, DataPoint::deleteLive, false, v -> false);
                for (int part = 0; part < 20; ++part)
                {
                    for (int i = 0; i < 70; ++i)
                    {
                        ByteComparable position = ByteComparable.preencoded(VERSION, new byte[]{ (byte) part, (byte) (2 * i + s) });
                        mutator.apply(DeletionAwareTrie.deletionBranch(ByteComparable.preencoded(VERSION, new byte[]{ 1 }),
                                                                       VERSION,
                                                                       RangeTrie.branch(position, VERSION, new DeletionMarker(position, 1, 1))));
                    }
                    if (withLive)
                    {
                        ByteComparable key = ByteComparable.preencoded(VERSION, new byte[]{ 1, (byte) part, (byte) (200 + s) });
                        mutator.apply(DeletionAwareTrie.singleton(key, VERSION, new LivePoint(key, 1)));
                    }
                }
                sources.add(write(trie, withSpans, 4096, FORMAT));
            }
            BasicDeletionAwareTrie<LivePoint, DeletionMarker> merged = BasicDeletionAwareTrie.merge(sources,
                                                                                                     LivePoint::combineCollection,
                                                                                                     DeletionMarker::combineCollection,
                                                                                                     DeletionMarker::applyTo);
            WithDeletions merger = new WithDeletions();
            Live live = new Live(FORMAT, 4096, merger);
            live.alternateBranchesAtFixedPoints = true;
            assertTriesEqual(copy(merged, withSpans, 4096, new Live(null, 4096)), copy(merged, withSpans, 4096, live, new Markers()));
            assertEquals(1, merger.failed);
        }
    }

    /// Of what has to be looked at, only the points and markers that change and the points above them are merged.
    @Test
    public void testOnlyChangesAreMerged() throws TrieSpaceExhaustedException
    {
        Assume.assumeTrue(mergesStored);
        for (int i = 0; i < ITERATIONS / 3; ++i)
        {
            Random rand = new Random(9000 + i);
            InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie = InMemoryDeletionAwareTrie.shortLived(VERSION);
            var mutator = trie.mutator(DataPoint::combineLive, DataPoint::combineDeletion, DataPoint::deleteLive, DataPoint::deleteLive, false, v -> false);
            int changedPoints = 0;
            int changedDeletions = 0;
            int changedPartitions = 0;
            int unchanged = 0;
            for (int partition = 0; partition < 50; ++partition)
            {
                boolean changes = false;
                // Points and deletions under nodes with few children, or many of the same kind under one node, whose children
                // are listed in other ways
                int shape = rand.nextInt(6);
                int positions = shape == 0 ? 243 + rand.nextInt(10)
                                           : shape <= 2 ? 34 + rand.nextInt(25)
                                                        : 1 + rand.nextInt(1 + rand.nextInt(80));
                int step = shape == 0 ? 1 : 1 + rand.nextInt(256 / positions);
                for (int position = 0; position < positions; ++position)
                {
                    // The points are not where the deletions are.
                    int type = shape == 0 ? 0 : shape <= 2 ? shape - 1 : rand.nextInt(2);
                    byte[] bytes = { (byte) partition, (byte) (shape <= 2 ? type : 2 * (position / 7) + type), (byte) (position * step) };
                    boolean isChange = rand.nextInt(60) == 0;
                    int timestamp = isChange ? Scanning.CHANGING : 1 + rand.nextInt(1000);
                    if (type == 0)
                    {
                        ByteComparable key = ByteComparable.preencoded(VERSION, bytes);
                        mutator.apply(DeletionAwareTrie.singleton(key, VERSION, new LivePoint(key, timestamp)));
                        changedPoints += isChange ? 1 : 0;
                    }
                    else
                    {
                        ByteComparable deleted = ByteComparable.preencoded(VERSION, Arrays.copyOfRange(bytes, 1, 3));
                        mutator.apply(DeletionAwareTrie.deletionBranch(ByteComparable.preencoded(VERSION, Arrays.copyOf(bytes, 1)),
                                                                       VERSION,
                                                                       RangeTrie.branch(deleted, VERSION, new DeletionMarker(deleted, timestamp, timestamp))));
                        changedDeletions += isChange ? 1 : 0;
                    }
                    changes |= isChange;
                    unchanged += isChange ? 0 : 1;
                }
                ByteComparable key = ByteComparable.preencoded(VERSION, new byte[]{ (byte) partition });
                mutator.apply(DeletionAwareTrie.singleton(key, VERSION, new LivePoint(key, 1)));
                changedPartitions += changes ? 1 : 0;
            }

            Scanning merger = new Scanning();
            Live live = new Live(FORMAT, 4096, merger);
            live.onlyMerged = Set.of(FORMAT);
            live.alternateBranchesAtFixedPoints = true;
            BasicDeletionAwareTrie<LivePoint, DeletionMarker> source = write(trie, withSpans, 4096, FORMAT);
            assertTriesEqual(trie, copy(source, withSpans, 4096, live, new Markers()));
            assertEquals(0, live.serialized);
            assertTrue(unchanged > 500);
            assertEquals("Seed " + i, changedPoints + changedPartitions, merger.mergedPoints);
            assertEquals("Seed " + i, 2 * changedDeletions, merger.mergedMarkers);
            // A change can be found once for the whole branch, and once more when the ones after it have been merged.
            int changes = changedPoints + changedDeletions;
            assertTrue(merger.inVain + " scans in vain for " + changes + " changes", merger.inVain >= changes && merger.inVain <= 2 * changes);
        }
    }

    /// What a deletion of another trie deletes all of is skipped and what it deletes nothing of is copied, also where this can
    /// only be told by looking at it, which is done once. Just the positions where both tries have points are merged, and one
    /// point of every branch that is deleted in part: the first that shows that it is. The others of these are looked at again.
    @Test
    public void testDeletedBranchesAreSkipped() throws TrieSpaceExhaustedException
    {
        Assume.assumeTrue(mergesStored);
        for (int i = 0; i < ITERATIONS / 3; ++i)
        {
            Random rand = new Random(9500 + i);
            InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> points = InMemoryDeletionAwareTrie.shortLived(VERSION);
            InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> deletions = InMemoryDeletionAwareTrie.shortLived(VERSION);
            var pointsMutator = points.mutator(DataPoint::combineLive, DataPoint::combineDeletion, DataPoint::deleteLive, DataPoint::deleteLive, false, v -> false);
            var deletionsMutator = deletions.mutator(DataPoint::combineLive, DataPoint::combineDeletion, DataPoint::deleteLive, DataPoint::deleteLive, false, v -> false);
            int deletedInPart = 0;
            int scans = 0;
            for (int partition = 0; partition < 50; ++partition)
            {
                ByteComparable partitionKey = ByteComparable.preencoded(VERSION, new byte[]{ (byte) partition });
                pointsMutator.apply(DeletionAwareTrie.singleton(partitionKey, VERSION, new LivePoint(partitionKey, 1)));
                deletionsMutator.apply(DeletionAwareTrie.singleton(partitionKey, VERSION, new LivePoint(partitionKey, 1)));
                for (int group = 0; group < 6; ++group)
                {
                    ByteComparable deleted = ByteComparable.preencoded(VERSION, new byte[]{ (byte) group });
                    // All of the group, a part of it, or nothing
                    int timestamp = new int[]{ 3000, 2000, 1000 }[rand.nextInt(3)];
                    Set<Boolean> areDeleted = new HashSet<>();
                    int positions = rand.nextInt(10);
                    deletionsMutator.apply(DeletionAwareTrie.deletionBranch(partitionKey,
                                                                            VERSION,
                                                                            RangeTrie.branch(deleted, VERSION, new DeletionMarker(deleted, timestamp, timestamp))));
                    for (int position = 0; position < positions; ++position)
                    {
                        ByteComparable key = ByteComparable.preencoded(VERSION, new byte[]{ (byte) partition, (byte) group, (byte) position });
                        int pointTimestamp = 1500 + rand.nextInt(1000);
                        pointsMutator.apply(DeletionAwareTrie.singleton(key, VERSION, new LivePoint(key, pointTimestamp)));
                        areDeleted.add(pointTimestamp < timestamp);
                    }
                    // The trie with the points can have deletions there as well.
                    if (rand.nextBoolean())
                    {
                        ByteComparable other = ByteComparable.preencoded(VERSION, new byte[]{ (byte) group, 100 });
                        int otherTimestamp = 500 + rand.nextInt(3000);
                        pointsMutator.apply(DeletionAwareTrie.deletionBranch(partitionKey,
                                                                             VERSION,
                                                                             RangeTrie.branch(other, VERSION, new DeletionMarker(other, otherTimestamp, otherTimestamp))));
                    }
                    deletedInPart += areDeleted.size() / 2;
                    scans += areDeleted.size() == 2 ? positions : areDeleted.size();
                }
            }

            List<BasicDeletionAwareTrie<LivePoint, DeletionMarker>> sources = List.of(write(points, withSpans, 4096, FORMAT), write(deletions, withSpans, 4096, FORMAT));
            BasicDeletionAwareTrie<LivePoint, DeletionMarker> merged = BasicDeletionAwareTrie.merge(sources,
                                                                                                     LivePoint::combineCollection,
                                                                                                     DeletionMarker::combineCollection,
                                                                                                     DeletionMarker::applyTo);
            WithDeletions merger = new WithDeletions();
            Live live = new Live(FORMAT, 4096, merger);
            live.alternateBranchesAtFixedPoints = true;
            assertTriesEqual(copy(merged, withSpans, 4096, new Live(null, 4096)), copy(merged, withSpans, 4096, live, new Markers()));
            assertEquals(0, live.serialized);
            assertTrue(deletedInPart > 20);
            assertEquals("Seed " + i, 50 + deletedInPart, merger.mergedPoints);
            assertEquals("Seed " + i, scans, merger.scans);
        }
    }

    /// Where everything changes, few branches are scanned before they are merged. When this ends, they soon are again.
    @Test
    public void testScansInVain() throws TrieSpaceExhaustedException, IOException
    {
        Assume.assumeTrue(mergesStored);
        InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie = InMemoryDeletionAwareTrie.shortLived(VERSION);
        var mutator = trie.mutator(DataPoint::combineLive, DataPoint::combineDeletion, DataPoint::deleteLive, DataPoint::deleteLive, false, v -> false);
        // The ones in the middle are left out.
        int points = 4096;
        for (int i = 0; i < 3 * points; ++i)
        {
            ByteComparable key = ByteComparable.preencoded(VERSION, new byte[]{ (byte) (i >> 8), (byte) (i >> 4 & 15), (byte) (i & 15) });
            mutator.apply(DeletionAwareTrie.singleton(key, VERSION, new LivePoint(key, i / points == 1 ? 1 : 1000)));
        }

        LeavingOut merger = new LeavingOut(500, Set.of(FORMAT));
        Live live = new Live(FORMAT, 4096, merger);
        live.onlyMerged = Set.of(FORMAT);
        List<BasicDeletionAwareTrie<LivePoint, DeletionMarker>> sources = List.of(write(trie, withSpans, 4096, FORMAT));
        try (DataOutputBuffer out = output(4096))
        {
            long root = OnDiskDeletionAwareTrieWriter.write(mergeFrom(500, sources, live, new int[1]), live, OnDiskDeletionAwareTrieTest.MARKER, out, withSpans);
            assertTriesEqual(pointsFrom(500, 0, trie), open(out.asNewBuffer(), root, FORMAT, withSpans.childOrder(Direction.FORWARD)));
        }
        String numbers = String.format("%d scans in vain, %d points merged", merger.scannedInVain, merger.merged);
        assertTrue(numbers, merger.scannedInVain >= 16 && merger.scannedInVain < points / 4);
        assertTrue(numbers, merger.merged >= points && merger.merged < points + points / 10);
    }

    /// The same for deletions: once not all of them change any more, the ones of a partition that do not are copied.
    @Test
    public void testScansOfDeletionsInVain() throws TrieSpaceExhaustedException
    {
        Assume.assumeTrue(mergesStored);
        InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie = InMemoryDeletionAwareTrie.shortLived(VERSION);
        var mutator = trie.mutator(DataPoint::combineLive, DataPoint::combineDeletion, DataPoint::deleteLive, DataPoint::deleteLive, false, v -> false);
        int changes = 0;
        for (int partition = 0; partition < 60; ++partition)
        {
            ByteComparable partitionKey = ByteComparable.preencoded(VERSION, new byte[]{ (byte) partition });
            mutator.apply(DeletionAwareTrie.singleton(partitionKey, VERSION, new LivePoint(partitionKey, 1)));
            for (int i = 0; i < 100; ++i)
            {
                // All of a third of the partitions, and the first of the others.
                boolean isChange = partition / 20 == 1 || i == 0;
                int timestamp = isChange ? Scanning.CHANGING : 1 + i;
                ByteComparable deleted = ByteComparable.preencoded(VERSION, new byte[]{ (byte) i });
                mutator.apply(DeletionAwareTrie.deletionBranch(partitionKey, VERSION, RangeTrie.branch(deleted, VERSION, new DeletionMarker(deleted, timestamp, timestamp))));
                changes += isChange ? 1 : 0;
            }
        }

        Scanning merger = new Scanning();
        Live live = new Live(FORMAT, 4096, merger);
        live.onlyMerged = Set.of(FORMAT);
        live.alternateBranchesAtFixedPoints = true;
        assertTriesEqual(trie, copy(write(trie, withSpans, 4096, FORMAT), withSpans, 4096, live, new Markers()));
        assertEquals(0, live.serialized);
        String numbers = String.format("%d scans in vain, %d markers merged for %d changes", merger.inVain, merger.mergedMarkers, changes);
        assertTrue(numbers, merger.inVain >= 16 && merger.inVain < changes / 4);
        assertTrue(numbers, merger.mergedMarkers >= 2 * changes && merger.mergedMarkers < 2 * changes + changes / 10);
    }

    /// A part of a trie takes the branches that are inside it.
    @Test
    public void testSubtrie()
    {
        assumeNothingIsMerged();
        long stored = 0;
        for (int i = 0; i < ITERATIONS; ++i)
        {
            Random rand = new Random(2000 + i);
            InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie = randomTrie(rand);
            for (int page : PAGE_SIZES)
            {
                OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> source = write(trie, withSpans, page, FORMAT);
                for (int r = 0; r < 4; ++r)
                {
                    ByteComparable left = rand.nextInt(4) == 0 ? null : bound(rand);
                    ByteComparable right = rand.nextInt(4) == 0 ? null : bound(rand);
                    if (left != null && right != null && ByteComparable.compare(left, right, VERSION) > 0)
                    {
                        ByteComparable t = left;
                        left = right;
                        right = t;
                    }
                    // A view walks the paths of its bounds, also where they lead to nothing, which a writer leaves
                    // out: what is copied is compared with what is written of the same view by walking it.
                    DeletionAwareTrie<LivePoint, DeletionMarker> expected = copy(trie.subtrie(left, right), withSpans, page, new Live(null, page));
                    Live live = new Live(FORMAT, page);
                    assertTriesEqual(expected, copy(source.subtrie(left, right), withSpans, page, live));
                    stored += live.pieces + live.spans;
                }
            }
        }
        assertTrue("Taken as stored: " + stored, stored > 1000);
    }

    private static ByteComparable bound(Random rand)
    {
        byte[] bytes = new byte[1 + rand.nextInt(3)];
        for (int b = 0; b < bytes.length; ++b)
            bytes[b] = (byte) (rand.nextBoolean() ? rand.nextInt(4) : rand.nextInt(256));
        return ByteComparable.preencoded(VERSION, bytes);
    }

    // Content that is written against the content above it

    /// A live point that is only the context for what is below it, see [ContextLive#contextContent].
    private static class ContextPoint extends LivePoint
    {
        final int count;

        ContextPoint(int timestamp, int count)
        {
            super(ByteComparable.EMPTY, timestamp);
            this.count = count;
        }
    }

    /// Live points written as the difference of their timestamp from the one of the closest point above them, with
    /// the number of points above them, which the reader checks against what its context has.
    private static class ContextLive extends Live
    {
        private static final int ROOT_TIMESTAMP = 500;

        /// The points that the walk has reached and not left, i.e. the ones above its position.
        private final List<LivePoint> above = new ArrayList<>();
        /// The number of points that each of them gives to what is below it as its number of points above.
        private final List<Integer> counts = new ArrayList<>();
        int contexts;
        /// Whether this gives the content that makes a context what a stored branch was written with.
        boolean givesContexts = true;

        ContextLive(Object format, int maxPiece)
        {
            super(format, maxPiece);
        }

        ContextLive(Object format, int maxPiece, boolean givesContexts, boolean mergesStored)
        {
            super(format, maxPiece, mergesStored ? new ContextMerger(givesContexts) : null);
            this.givesContexts = givesContexts;
        }

        @Override
        public void contextBelow(long[] contexts, int preferred, int offset)
        {
            contexts[offset] = timestampAbove();
            contexts[offset + 1] = countAbove();
        }

        private int timestampAbove()
        {
            return above.isEmpty() ? ROOT_TIMESTAMP : above.get(above.size() - 1).timestamp;
        }

        private int countAbove()
        {
            return counts.isEmpty() ? 0 : counts.get(counts.size() - 1);
        }

        @Override
        public void reached(LivePoint point)
        {
            int count = point instanceof ContextPoint ? ((ContextPoint) point).count : countAbove() + 1;
            above.add(point);
            counts.add(count);
        }

        @Override
        public void dropped(LivePoint point)
        {
            throw new AssertionError("Dropped " + point);
        }

        @Override
        public void serialize(DataOutputPlus out, LivePoint point) throws IOException
        {
            assertTrue(point == above.remove(above.size() - 1));
            counts.remove(counts.size() - 1);
            out.writeByte(point instanceof ContextPoint ? 1 : 0);
            out.writeVInt32(point.timestamp - timestampAbove());
            if (point instanceof ContextPoint)
            {
                ++contexts;
                out.writeInt(((ContextPoint) point).count);
                return;
            }
            out.writeInt(countAbove());
            ++serialized;
            walked(point);
            byte[] position = OnDiskDeletionAwareTrieTest.positionBytes(point.position);
            out.writeInt(position.length);
            out.write(position);
        }

        @Override
        public boolean hasContext(long[] context, int offset)
        {
            return context[offset] == timestampAbove() && context[offset + 1] == countAbove();
        }

        @Override
        public boolean hasAlternateBranchContext(long[] context, int offset)
        {
            // The deletions are written without a context.
            return true;
        }

        @Override
        public LivePoint contextContent(long[] context, int offset)
        {
            return givesContexts ? new ContextPoint((int) context[offset], (int) context[offset + 1]) : null;
        }

        // reading

        @Override
        public int contextSize()
        {
            return 2;
        }

        @Override
        public void rootContext(long[] context, int offset)
        {
            context[offset] = ROOT_TIMESTAMP;
            context[offset + 1] = 0;
        }

        @Override
        public LivePoint deserialize(DataInputPlus in, int length)
        {
            throw new AssertionError("Content read without its context");
        }

        @Override
        public LivePoint deserialize(DataInputPlus in, int length, long[] context, int offset) throws IOException
        {
            boolean isContext = in.readByte() == 1;
            int timestamp = (int) context[offset] + in.readVInt32();
            int count = in.readInt();
            context[offset] = timestamp;
            if (isContext)
            {
                context[offset + 1] = count;
                return null;
            }
            assertEquals("Points above", context[offset + 1], count);
            ++context[offset + 1];
            byte[] position = new byte[in.readInt()];
            in.readFully(position);
            return new LivePoint(ByteComparable.preencoded(VERSION, position), timestamp);
        }
    }

    /// Merges live points in the form that [ContextLive] writes. Every point gives another context to what is below it,
    /// so that nothing can be copied where the result has a point that the source does not, unless a context is added.
    private static class ContextMerger extends LiveMerger
    {
        private final boolean givesContexts;
        int contextsWritten;

        ContextMerger(boolean givesContexts)
        {
            super(2);
            this.givesContexts = givesContexts;
        }

        @Override
        protected int writeContext(long[] contexts, int context, int resultContext, byte[] target, int targetStart)
        {
            if (!givesContexts)
                return CANNOT_MERGE;
            ++contextsWritten;
            target[targetStart] = 1;
            int length = 1 + writeUnsignedVInt(target, targetStart + 1, VIntCoding.encodeZigZag64(contexts[context] - contexts[resultContext]));
            ByteBuffer.wrap(target).putInt(targetStart + length, (int) contexts[context + 1]);
            return length + Integer.BYTES;
        }

        @Override
        protected int bestContext(long[] contexts, int count)
        {
            assertTrue(count > 0);
            return count - 1;
        }

        @Override
        protected int mergeContents(Content[] contents, int count, boolean isAll, long[] contexts, int resultContext, int contextsBelow, byte[] target, int targetStart)
        {
            assertTrue(count > 0);
            Content newest = null;
            long newestTimestamp = 0;
            int rest = 0;
            long contextTimestamp = 0;
            long contextCount = -1;
            for (int i = 0; i < count; ++i)
            {
                Content content = contents[i];
                long timestamp = contexts[content.context] + VIntCoding.decodeZigZag64(unsignedVInt(content.bytes, content.start + 1));
                int index = content.start + 1 + vintLength(content.bytes, content.start + 1);
                int points = ByteBuffer.wrap(content.bytes).getInt(index);
                boolean isContext = content.bytes[content.start] == 1;
                if (!isContext)
                {
                    assertEquals("Points above", contexts[content.context + 1], points);
                    ++points;
                }
                if (contextsBelow >= 0)
                {
                    contexts[contextsBelow + 2 * i] = timestamp;
                    contexts[contextsBelow + 2 * i + 1] = points;
                }
                if (isContext)
                {
                    contextTimestamp = timestamp;
                    contextCount = points;
                }
                else if (newest == null || timestamp > newestTimestamp)
                {
                    newest = content;
                    newestTimestamp = timestamp;
                    rest = index + Integer.BYTES;
                }
            }

            boolean isContext = newest == null;
            if (isContext && contextTimestamp == contexts[resultContext] && contextCount == contexts[resultContext + 1])
            {
                putContext(contexts, contextsBelow, count, contextTimestamp, contextCount);
                return NO_CONTENT;
            }
            long timestamp = isContext ? contextTimestamp : newestTimestamp;
            long points = isContext ? contextCount : contexts[resultContext + 1];
            target[targetStart] = (byte) (isContext ? 1 : 0);
            int length = 1 + writeUnsignedVInt(target, targetStart + 1, VIntCoding.encodeZigZag64(timestamp - contexts[resultContext]));
            ByteBuffer.wrap(target).putInt(targetStart + length, (int) points);
            length += Integer.BYTES;
            if (!isContext)
            {
                copyFew(newest.bytes, rest, target, targetStart + length, newest.end - rest);
                length += newest.end - rest;
                ++points;
            }
            putContext(contexts, contextsBelow, count, timestamp, points);
            return length;
        }

        private static void putContext(long[] contexts, int contextsBelow, int index, long timestamp, long points)
        {
            if (contextsBelow < 0)
                return;
            contexts[contextsBelow + 2 * index] = timestamp;
            contexts[contextsBelow + 2 * index + 1] = points;
        }
    }

    private OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> writeWithContext(BasicDeletionAwareTrie<LivePoint, DeletionMarker> trie, int pageSize, ContextLive live)
    {
        try (DataOutputBuffer out = output(pageSize))
        {
            long root = OnDiskDeletionAwareTrieWriter.write(trie, live, OnDiskDeletionAwareTrieTest.MARKER, out, withSpans);
            assertTrue(live.above.isEmpty());
            return OnDiskDeletionAwareTrie.open(out.asNewBuffer(), new ContextLive(live.storedFormat(), 0), OnDiskDeletionAwareTrieTest.MARKER, VERSION,
                                                OnDiskCursor.ChildOrder.FIRST_CLOSEST, root);
        }
        catch (IOException e)
        {
            throw new AssertionError(e);
        }
    }

    /// What is taken was written against the context that its source had above it. Where the trie that is written
    /// has another one there, which is the case below a point that another source has, or has another version of,
    /// the writer places content that gives the context of the source, or walks the branch if it cannot.
    @Test
    public void testContext()
    {
        long stored = 0;
        long units = 0;
        long unitsWithoutContexts = 0;
        long contexts = 0;
        for (int i = 0; i < ITERATIONS; ++i)
        {
            Random rand = new Random(3000 + i);
            int count = 2 + rand.nextInt(3);
            List<DeletionAwareTrie<LivePoint, DeletionMarker>> inMemory = new ArrayList<>();
            for (int s = 0; s < count; ++s)
                inMemory.add(randomTrie(rand, 1 + rand.nextInt(800), 4, 2 + rand.nextInt(12), true));
            DeletionAwareTrie<LivePoint, DeletionMarker> expected = DeletionAwareTrie.merge(inMemory,
                                                                                            LivePoint::combineCollection,
                                                                                            DeletionMarker::combineCollection,
                                                                                            DeletionMarker::applyTo,
                                                                                            false);
            for (int page : PAGE_SIZES)
            {
                List<BasicDeletionAwareTrie<LivePoint, DeletionMarker>> sources = new ArrayList<>();
                for (DeletionAwareTrie<LivePoint, DeletionMarker> source : inMemory)
                    sources.add(writeWithContext(source, PAGE_SIZES[rand.nextInt(PAGE_SIZES.length)], new ContextLive(FORMAT, page)));
                for (int s = 0; s < count; ++s)
                    assertTriesEqual(inMemory.get(s), (DeletionAwareTrie<LivePoint, DeletionMarker>) sources.get(s));

                ContextLive live = new ContextLive(FORMAT, page, true, mergesStored);
                BasicDeletionAwareTrie<LivePoint, DeletionMarker> merged = BasicDeletionAwareTrie.merge(sources,
                                                                                                         LivePoint::combineCollection,
                                                                                                         DeletionMarker::combineCollection,
                                                                                                         DeletionMarker::applyTo);
                OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> result = writeWithContext(merged, page, live);
                assertTriesEqual(expected, result);
                live.assertAccountsFor(result);
                stored += live.pieces + live.spans;
                units += live.units;
                contexts += live.contexts;

                // and what has such content is copied like anything else
                ContextLive again = new ContextLive(FORMAT, page);
                assertTriesEqual(expected, writeWithContext(result, page, again));

                // A serializer that cannot give such content has what needs it walked.
                ContextLive withoutContexts = new ContextLive(FORMAT, page, false, mergesStored);
                assertTriesEqual(expected, writeWithContext(merged, page, withoutContexts));
                assertEquals(0, withoutContexts.contexts);
                unitsWithoutContexts += withoutContexts.units;
            }
        }
        assertTrue("Taken as stored: " + stored, stored > 1000);
        assertTrue("Children of nodes that several sources have, taken as stored: " + units, units > 10000);
        assertTrue("Contexts placed: " + contexts, contexts > 100);
        assertTrue("Children taken as stored by a serializer that gives no contexts: " + unitsWithoutContexts,
                   unitsWithoutContexts > 100 && unitsWithoutContexts < units);
    }

    /// The children that only one source has and that begin with content, which leaves no place for one that would give
    /// them the context of their source, are given to the merger to have that content written for the one of the result.
    @Test
    public void testContextOfChildrenWithContent()
    {
        Assume.assumeTrue(mergesStored);
        // The first source has a point at the node that both have children of, and the other source has none there.
        DeletionAwareTrie<LivePoint, DeletionMarker> one = trieOf(join(new String[]{ "node" }, keys("node", 0, 128, ""), keys("node", 0, 128, "-tail")));
        DeletionAwareTrie<LivePoint, DeletionMarker> other = trieOf(join(keys("node", 128, 256, ""), keys("node", 128, 256, "-tail")));
        DeletionAwareTrie<LivePoint, DeletionMarker> expected = DeletionAwareTrie.merge(List.of(one, other),
                                                                                        LivePoint::combineCollection,
                                                                                        DeletionMarker::combineCollection,
                                                                                        DeletionMarker::applyTo,
                                                                                        false);
        for (int sourcePage : PAGE_SIZES)
            for (int page : PAGE_SIZES)
            {
                String at = "Pages of " + sourcePage + " and " + page;
                ContextLive live = new ContextLive(FORMAT, page, true, true);
                BasicDeletionAwareTrie<LivePoint, DeletionMarker> merged = BasicDeletionAwareTrie.merge(List.of(writeWithContext(one, sourcePage, new ContextLive(FORMAT, page)),
                                                                                                                 writeWithContext(other, sourcePage, new ContextLive(FORMAT, page))),
                                                                                                        LivePoint::combineCollection,
                                                                                                        DeletionMarker::combineCollection,
                                                                                                        DeletionMarker::applyTo);
                OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> result = writeWithContext(merged, page, live);
                assertTriesEqual(expected, result);
                live.assertAccountsFor(result);
                assertEquals(at, 128, live.units);
                assertEquals(at, 128, live.merged);
                assertEquals(at, 0, live.contexts);
                assertEquals(at, 1, live.serialized);
            }
    }

    /// A source that has its content in another form, without a context, has nothing that is taken or merged. It does
    /// not keep what only the others have from being so.
    @Test
    public void testContextWithSourceInOtherForm()
    {
        long units = 0;
        long merged = 0;
        for (int i = 0; i < ITERATIONS; ++i)
        {
            Random rand = new Random(6000 + i);
            int count = 3 + rand.nextInt(2);
            int inOtherForm = rand.nextInt(count);
            int alphabet = 2 + rand.nextInt(12);
            List<DeletionAwareTrie<LivePoint, DeletionMarker>> inMemory = new ArrayList<>();
            for (int s = 0; s < count; ++s)
                inMemory.add(randomTrie(rand, 1 + rand.nextInt(s == inOtherForm ? 20 : 800), 4, alphabet, true));
            DeletionAwareTrie<LivePoint, DeletionMarker> expected = DeletionAwareTrie.merge(inMemory,
                                                                                            LivePoint::combineCollection,
                                                                                            DeletionMarker::combineCollection,
                                                                                            DeletionMarker::applyTo,
                                                                                            false);
            for (int page : PAGE_SIZES)
            {
                List<BasicDeletionAwareTrie<LivePoint, DeletionMarker>> sources = new ArrayList<>();
                for (int s = 0; s < count; ++s)
                    sources.add(s == inOtherForm ? write(inMemory.get(s), withSpans, page, "other")
                                                 : writeWithContext(inMemory.get(s), page, new ContextLive(FORMAT, page)));

                ContextLive live = new ContextLive(FORMAT, page, true, mergesStored);
                OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> result = writeWithContext(BasicDeletionAwareTrie.merge(sources,
                                                                                                                          LivePoint::combineCollection,
                                                                                                                          DeletionMarker::combineCollection,
                                                                                                                          DeletionMarker::applyTo),
                                                                                             page, live);
                assertTriesEqual(expected, result);
                live.assertAccountsFor(result);
                units += live.units;
                merged += live.merged;
            }
        }
        assertTrue("Children taken as stored: " + units, units > 1000);
        assertTrue("Children merged: " + merged, mergesStored ? merged > 1000 : merged == 0);
    }

    /// Tries with deletions: the deletion branches are taken with the branches that they are in, and with what is below
    /// the position that they belong to.
    @Test
    public void testDeletions() throws TrieSpaceExhaustedException
    {
        assumeNothingIsMerged();
        long stored = 0;
        long branches = 0;
        for (int i = 0; i < ITERATIONS; ++i)
        {
            Random rand = new Random(4000 + i);
            InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie = randomTrie(rand, 1 + rand.nextInt(1500), 4, 2 + rand.nextInt(40), true);
            addDeletionBranches(trie, rand, rand.nextInt(8));

            for (int page : PAGE_SIZES)
            {
                OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> source = write(trie, withSpans, page, FORMAT);
                assertTriesEqual(trie, source);
                Live live = new Live(FORMAT, page);
                OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> copy = copy(source, withSpans, page, live);
                // The walk that takes branches presents the deletions together with the live content, and does not
                // write what leads to nothing, thus the two are compared as what a walk of each writes.
                assertTriesEqual(copy(source, withSpans, page, new Live(null, page)), copy);
                assertTriesEqual(copy, copy(copy, withSpans, page, new Live(FORMAT, page)));
                stored += live.pieces + live.spans;
                branches += live.takenDeletionBranches(copy);
            }
        }
        assertTrue("Taken as stored: " + stored, stored > 500);
        assertTrue("Deletion branches taken: " + branches, branches > 200);
    }

    /// What a walk presents: everything that it has at a position, after the path of that and whether it is the return path.
    private static List<String> walk(BasicDeletionAwareCursor<LivePoint, DeletionMarker> cursor, List<Integer> depths)
    {
        List<String> contents = new ArrayList<>();
        StringBuilder path = new StringBuilder();
        for (long position = cursor.encodedPosition(); !Cursor.isExhausted(position); position = cursor.advance())
        {
            moveTo(path, position);
            LivePoint content = BasicCursor.content(cursor, position);
            DeletionMarker deletion = BasicDeletionAwareCursor.deletion(cursor, position);
            contents.add(path + (Cursor.isOnReturnPath(position) ? " after: " : ": ") + content + ", " + deletion);
            depths.add(Cursor.depth(position));
        }
        return contents;
    }

    /// What the walk that `contents` and `depths` have the positions of presents below the one with the given index, with the
    /// paths from that, leaving out positions that have nothing. What is on the return path of the position belongs to the
    /// deletion branch that begins there, if one does.
    private static List<String> below(List<String> contents, List<Integer> depths, int index, boolean withDeletionAtRoot)
    {
        int depth = depths.get(index);
        List<String> below = new ArrayList<>();
        if (withDeletionAtRoot)
            below.add(contents.get(index).substring(contents.get(index).indexOf(", ")));
        for (int i = index + 1; i < contents.size(); ++i)
        {
            boolean isAfter = withDeletionAtRoot && depths.get(i) == depth && contents.get(i).startsWith(contents.get(index).substring(0, 2 * depth) + " after");
            if (depths.get(i) <= depth && !isAfter)
                break;
            if (!contents.get(i).endsWith(": null, null"))
                below.add(contents.get(i).substring(2 * depth));
        }
        return below;
    }

    /// A merge of tries with deletions: nothing is offered at a position that has a deletion, or that a deletion of
    /// another source covers, where what the other sources have is not what the merge has; what is offered is all that the
    /// merge has; and what the writer makes of the merge by taking what it can is what it makes by walking it. If the
    /// deletion branches of all tries begin at the same positions, it also takes branches inside them.
    @Test
    public void testMergeWithDeletions() throws TrieSpaceExhaustedException
    {
        long stored = 0;
        long covered = 0;
        long offered = 0;
        long offeredInside = 0;
        long walkedInside = 0;
        long takenInside = 0;
        long mergedInside = 0;
        long mergedDeletions = 0;
        for (int i = 0; i < 2 * ITERATIONS; ++i)
        {
            Random rand = new Random(6000 + i);
            int count = 2 + rand.nextInt(3);
            int page = PAGE_SIZES[rand.nextInt(PAGE_SIZES.length)];
            boolean atFixedPoints = i % 2 == 1;
            List<BasicDeletionAwareTrie<LivePoint, DeletionMarker>> sources = new ArrayList<>();
            for (int s = 0; s < count; ++s)
            {
                InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie = randomTrie(rand, 1 + rand.nextInt(1500), 4, 2 + rand.nextInt(40), true);
                if (atFixedPoints)
                {
                    addDeletedRanges(trie, rand, rand.nextInt(6));
                    addDeletedPositions(trie, rand, rand.nextInt(100));
                }
                else
                    addDeletionBranches(trie, rand, rand.nextInt(4));
                // One of the tries can be in memory, or stored in another form.
                if (s == 0 && i % 6 == 3)
                    sources.add(trie);
                else
                    sources.add(write(trie, withSpans, PAGE_SIZES[rand.nextInt(PAGE_SIZES.length)], s == 0 && i % 6 == 5 ? "other" : FORMAT));
            }
            BasicDeletionAwareTrie<LivePoint, DeletionMarker> merged = BasicDeletionAwareTrie.merge(sources,
                                                                                                     LivePoint::combineCollection,
                                                                                                     DeletionMarker::combineCollection,
                                                                                                     DeletionMarker::applyTo);
            Live live = merging(page);
            OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> taking = copy(merged, withSpans, page, live);
            live.assertAccountsFor(taking);
            OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> expected = copy(merged, withSpans, page, new Live(null, page));
            assertTriesEqual(expected, taking);
            stored += live.pieces + live.spans + live.units + live.merged;
            if (atFixedPoints)
            {
                WithDeletions merger = new WithDeletions();
                Live inside = new Live(FORMAT, page, mergesStored ? merger : null);
                inside.alternateBranchesAtFixedPoints = true;
                Markers markers = new Markers();
                taking = copy(merged, withSpans, page, inside, markers);
                inside.assertAccountsFor(taking);
                assertTriesEqual(expected, taking);
                assertEquals(merger.length, inside.mergedBytes + markers.mergedBytes);
                mergedInside += merger.inside;
                mergedDeletions += markers.merged;
                walkedInside += live.serialized;
                takenInside += live.serialized - inside.serialized;
            }

            List<String> contents;
            List<Integer> depths = new ArrayList<>();
            try (BasicDeletionAwareCursor<LivePoint, DeletionMarker> cursor = merged.basicCursor())
            {
                contents = walk(cursor, depths);
            }

            OnDiskCursor<?>[] found = new OnDiskCursor<?>[count];
            try (BasicDeletionAwareCursor<LivePoint, DeletionMarker> cursor = merged.basicCursor())
            {
                // the deletion that covers what follows the position of the walk
                DeletionMarker open = null;
                int index = 0;
                for (long position = cursor.encodedPosition(); !Cursor.isExhausted(position); position = cursor.advance(), ++index)
                {
                    DeletionMarker deletion = BasicDeletionAwareCursor.deletion(cursor, position);
                    if (deletion != null || open != null)
                    {
                        assertEquals("At " + Cursor.toString(position), -1, cursor.storedSources(found, 0));
                        ++covered;
                    }
                    else if (cursor.storedSources(found, 0) > 0)
                        ++offered;

                    OnDiskCursor<?> branch = cursor.storedBranch();
                    if (branch != null)
                    {
                        // The deletion at the root of a deletion branch is a part of what is stored for the position.
                        boolean isRoot = BasicDeletionAwareCursor.isDeletionBranchRoot(position);
                        assertTrue("At " + Cursor.toString(position), deletion == null || isRoot);
                        List<Integer> storedDepths = new ArrayList<>();
                        @SuppressWarnings("unchecked")
                        DeletionAwareCursor<LivePoint, DeletionMarker> tail = ((DeletionAwareCursor<LivePoint, DeletionMarker>) branch).tailCursor(Direction.FORWARD);
                        try (BasicDeletionAwareCursor<LivePoint, DeletionMarker> basic = new DeletionAwareCursor.AsBasic<>(tail))
                        {
                            assertEquals("At " + Cursor.toString(position), below(contents, depths, index, isRoot), below(walk(basic, storedDepths), storedDepths, 0, isRoot));
                        }
                        offeredInside += open != null ? 1 : 0;
                    }
                    if (deletion != null)
                        open = deletion.succedingState(Direction.FORWARD);
                }
            }
        }
        assertTrue("Taken as stored: " + stored, stored > 1000);
        assertTrue("Positions with deletions and under them: " + covered, covered > 1000);
        assertTrue("Positions at which stored tries were given: " + offered, offered > 1000);
        assertTrue("Positions under a deletion with a stored branch: " + offeredInside, offeredInside > 100);
        assertTrue("Taken inside deletion branches: " + takenInside + " of " + walkedInside, takenInside > walkedInside / 10);
        assertTrue("Merged inside deletion branches: " + mergedInside + ", with deletions: " + mergedDeletions,
                   mergesStored ? mergedInside > 1000 && mergedDeletions > 100 : mergedInside == 0 && mergedDeletions == 0);
    }

    /// What one of the tries of [#testStoredUnits] has in the given set (everything, if this is null), as a walk presents
    /// it: the paths of its live points and of its deletions, as hexadecimal digits, the latter with whether the deletion is
    /// on the return path of its position.
    private class Reference
    {
        final Object format = new String("form");
        final DeletionAwareTrie<LivePoint, DeletionMarker> trie;
        final boolean isPart;
        final TreeMap<String, String> live = new TreeMap<>();
        final List<String> deletionPaths = new ArrayList<>();
        final List<Boolean> deletionsAfter = new ArrayList<>();
        final List<DeletionMarker> deletions = new ArrayList<>();

        Reference(DeletionAwareTrie<LivePoint, DeletionMarker> trie, int page, TrieSet set)
        {
            DeletionAwareTrie<LivePoint, DeletionMarker> written = write(trie, withSpans, page, format);
            this.trie = set != null ? written.intersect(set) : written;
            this.isPart = set != null;
            StringBuilder path = new StringBuilder();
            try (BasicDeletionAwareCursor<LivePoint, DeletionMarker> cursor = this.trie.basicCursor())
            {
                for (long position = cursor.encodedPosition(); !Cursor.isExhausted(position); position = cursor.advance())
                {
                    moveTo(path, position);
                    LivePoint content = BasicCursor.content(cursor, position);
                    if (content != null)
                        live.put(path.toString(), content.toString());
                    DeletionMarker deletion = BasicDeletionAwareCursor.deletion(cursor, position);
                    if (deletion != null)
                    {
                        deletionPaths.add(path.toString());
                        deletionsAfter.add(Cursor.isOnReturnPath(position));
                        deletions.add(deletion);
                    }
                }
            }
        }

        /// The deletion that applies before the position with the given path, or after its return path.
        DeletionMarker covering(String path, boolean after)
        {
            DeletionMarker covering = null;
            for (int i = 0; i < deletions.size(); ++i)
            {
                String other = deletionPaths.get(i);
                boolean isBefore = path.startsWith(other) && !path.equals(other) ? !deletionsAfter.get(i)
                                                                                : other.startsWith(path) ? after : other.compareTo(path) < 0;
                if (isBefore)
                    covering = deletions.get(i).succedingState(Direction.FORWARD);
            }
            return covering;
        }

        /// What the trie has at and below the position with the given path, in the order of a walk.
        List<String> liveAt(String path)
        {
            List<String> found = new ArrayList<>();
            for (Map.Entry<String, String> entry : live.tailMap(path).entrySet())
                if (entry.getKey().startsWith(path))
                    found.add(entry.getKey().substring(path.length()) + ": " + entry.getValue());
            return found;
        }

        /// Whether a deletion on the return path of the position is all that the deletion branch has at and below it.
        boolean hasDeletionOnlyAfter(String path)
        {
            List<String> found = deletionsAt(path);
            return found.size() == 1 && found.get(0).startsWith(" after");
        }

        List<String> deletionsAt(String path)
        {
            List<String> found = new ArrayList<>();
            for (int i = 0; i < deletions.size(); ++i)
                if (deletionPaths.get(i).startsWith(path))
                    found.add(deletionPaths.get(i).substring(path.length()) + (deletionsAfter.get(i) ? " after: " : ": ") + deletions.get(i));
            return found;
        }
    }

    /// Makes the path of the previous position of a walk, as hexadecimal digits, the one of the given position.
    private static void moveTo(StringBuilder path, long position)
    {
        int depth = Cursor.depth(position);
        path.setLength(Math.max(2 * depth - 2, 0));
        if (depth > 0)
            path.append(String.format("%02x", Cursor.incomingTransition(position)));
    }

    /// What a unit has that is copied from the position of the given cursor, null if it is not stored as one.
    private static <T> List<String> unitAt(OnDiskCursor<?> cursor, OnDiskCursor.DataDeserializer<T> deserializer, OnDiskCursor.ContentStyle style)
    {
        long start = cursor.storedUnitStart(1 << 20);
        if (start < 0)
            return null;
        int length = (int) (cursor.storedUnitEnd() - start);
        byte[] bytes = new byte[length + 7];
        cursor.copyStoredUnit(start, bytes, 7);
        List<String> found = new ArrayList<>();
        StringBuilder path = new StringBuilder();
        ByteBuffer unit = ByteBuffer.wrap(Arrays.copyOfRange(bytes, 7, bytes.length));
        try (OnDiskCursor<T> read = new OnDiskCursor<>(deserializer, new ByteBufferRebufferer(unit), VERSION, Direction.FORWARD, style,
                                                       OnDiskCursor.ChildOrder.FIRST_CLOSEST, length))
        {
            for (long position = read.encodedPosition(); !Cursor.isExhausted(position); position = read.advance())
            {
                moveTo(path, position);
                T content = BasicCursor.content(read, position);
                if (content != null)
                    found.add(path + (Cursor.isOnReturnPath(position) ? " after: " : ": ") + content);
            }
        }
        return found;
    }

    /// Inside deletion branches, a merge gives what each of the tries has at a position: the stored form of its part of the
    /// live trie and of the deletion branch, and the deletion that applies there. If the same deletions apply after the
    /// position, it can be skipped with this. Nothing is given if one of the tries has a deletion that is only on the return
    /// path of the position, or if only a part of what is stored for the position belongs to the source.
    @Test
    public void testStoredUnits() throws TrieSpaceExhaustedException
    {
        assumeNothingIsMerged();
        long[] counts = new long[8];
        for (int i = 0; i < ITERATIONS; ++i)
        {
            // The first numbers of generators with seeds that are close to each other are not random.
            Random rand = new Random(i * 6364136223846793005L);
            int count = 1 + rand.nextInt(4);
            List<Reference> references = new ArrayList<>();
            List<BasicDeletionAwareTrie<LivePoint, DeletionMarker>> sources = new ArrayList<>();
            for (int s = 0; s < count; ++s)
            {
                InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie = randomTrie(rand, 1 + rand.nextInt(300), 4, 2 + rand.nextInt(10), true);
                addDeletedRanges(trie, rand, rand.nextInt(6));
                addDeletedPositions(trie, rand, rand.nextInt(rand.nextInt(3) == 0 ? 30 : 1));
                TrieSet set = null;
                if (rand.nextInt(5) < 2)
                {
                    byte[][] bounds = randomBounds(rand);
                    int first = rand.nextInt(4);
                    set = TrieSet.range(VERSION,
                                        ByteComparable.preencoded(VERSION, Bytes.concat(new byte[]{ (byte) rand.nextInt(first + 1) }, bounds[0])), true,
                                        ByteComparable.preencoded(VERSION, Bytes.concat(new byte[]{ (byte) first }, bounds[1])), true);
                }
                Reference reference = new Reference(trie, PAGE_SIZES[rand.nextInt(PAGE_SIZES.length)], set);
                references.add(reference);
                sources.add(reference.trie);
            }
            BasicDeletionAwareTrie<LivePoint, DeletionMarker> merged = BasicDeletionAwareTrie.merge(sources,
                                                                                                     LivePoint::combineCollection,
                                                                                                     DeletionMarker::combineCollection,
                                                                                                     DeletionMarker::applyTo);
            List<Integer> depths = new ArrayList<>();
            List<String> contents;
            try (BasicDeletionAwareCursor<LivePoint, DeletionMarker> cursor = merged.basicCursor())
            {
                contents = walk(cursor, depths);
            }

            StoredUnits units = new StoredUnits();
            StringBuilder currentPath = new StringBuilder();
            boolean skips = rand.nextInt(4) > 0;
            boolean insideDeletionBranch = false;
            try (BasicDeletionAwareCursor<LivePoint, DeletionMarker> cursor = merged.basicCursor())
            {
                int index = 0;
                long position = cursor.encodedPosition();
                while (!Cursor.isExhausted(position))
                {
                    moveTo(currentPath, position);
                    String path = currentPath.toString();
                    String at = "Seed " + i + " at " + path;
                    if (path.length() <= 2)
                    {
                        insideDeletionBranch = BasicDeletionAwareCursor.isDeletionBranchRoot(position);
                        if (insideDeletionBranch)
                            assertFalse(at, cursor.storedUnits(units));
                    }
                    else if (insideDeletionBranch && !Cursor.isOnReturnPath(position))
                    {
                        units.clear();
                        boolean areGiven = cursor.storedUnits(units);
                        boolean isTold = references.stream().noneMatch(reference -> reference.hasDeletionOnlyAfter(path));
                        if (references.stream().noneMatch(reference -> reference.isPart))
                            assertEquals(at, isTold, areGiven);
                        else
                            assertTrue(at, isTold || !areGiven);
                        counts[6] += areGiven ? 0 : 1;
                        boolean isNeutral = areGiven && checkUnits(at, path, position, units, references, counts);
                        if (isNeutral && skips && rand.nextInt(4) == 0)
                        {
                            // What was asked for at the position is not what the next one has.
                            if (rand.nextBoolean())
                            {
                                BasicCursor.content(cursor, position);
                                BasicDeletionAwareCursor.deletion(cursor, position);
                            }
                            int next = index + 1;
                            while (next < depths.size()
                                   && (depths.get(next) > depths.get(index)
                                       || depths.get(next).equals(depths.get(index)) && contents.get(next).startsWith(path + " after")))
                                ++next;
                            position = cursor.skipPosition(rand.nextBoolean());
                            assertEquals(at, next < depths.size(), !Cursor.isExhausted(position));
                            index = next;
                            ++counts[4];
                            continue;
                        }
                    }

                    assertEquals(at, (int) depths.get(index), Cursor.depth(position));
                    String presented = BasicCursor.content(cursor, position) + ", " + BasicDeletionAwareCursor.deletion(cursor, position);
                    // Where a deletion was made depends on which markers the walk has seen, and is of no interest.
                    String madeAt = "\"[0-9a-f]*\"";
                    assertEquals(at,
                                 contents.get(index).replaceAll(madeAt, ""),
                                 path + (Cursor.isOnReturnPath(position) ? " after: " : ": ") + presented.replaceAll(madeAt, ""));
                    position = cursor.advance();
                    ++index;
                }
                assertEquals(contents.size(), index);
            }
        }
        assertTrue("Live units, units of deletion branches, tries with only a deletion, positions with several, skipped, not in one piece, not given, unknown deletions: " + Arrays.toString(counts),
                   Arrays.stream(counts).allMatch(count -> count > 50));
    }

    private static int timestamp(DeletionMarker covering)
    {
        return covering != null ? covering.rightSide : -1;
    }

    /// Checks what a merge has given for a position. Returns whether the same deletions apply after the position as before.
    private static boolean checkUnits(String at, String path, long position, StoredUnits units, List<Reference> references, long[] counts)
    {
        boolean isNeutral = true;
        int expected = 0;
        for (Reference reference : references)
        {
            List<String> live = reference.liveAt(path);
            List<String> deletions = reference.deletionsAt(path);
            DeletionMarker covering = reference.covering(path, false);
            isNeutral &= timestamp(covering) == timestamp(reference.covering(path, true));
            StoredUnits.Source source = null;
            for (int s = 0; s < units.count(); ++s)
            {
                assertEquals(at, s < units.liveCount(), units.get(s).live != null);
                if (units.get(s).storedFormat == reference.format)
                {
                    assertNull(at, source);
                    source = units.get(s);
                }
            }
            if (live.isEmpty() && deletions.isEmpty() && covering == null)
            {
                assertNull(at, source);
                continue;
            }

            ++expected;
            if (reference.isPart && source == null)
            {
                // Nothing is known of a deletion branch of which only a part belongs to the source.
                assertTrue(at, live.isEmpty() && deletions.isEmpty());
                boolean found = false;
                for (int s = units.liveCount(); s < units.count(); ++s)
                    found |= units.get(s).storedFormat == null && timestamp((DeletionMarker) units.get(s).covering) == timestamp(covering);
                assertTrue(at, found);
                ++counts[7];
                continue;
            }
            assertEquals(at, timestamp(covering), timestamp((DeletionMarker) source.covering));
            assertEquals(at, live.isEmpty(), source.live == null);
            assertEquals(at, deletions.isEmpty(), source.deletions == null);
            if (source.live != null)
            {
                assertEquals(at, 0, Cursor.compare(position, source.live.encodedPosition()));
                List<String> unit = unitAt(source.live, new Live(null, 0), OnDiskCursor.ContentStyle.ALTERNATE_BRANCH);
                if (unit != null)
                    assertEquals(at, live, unit);
                ++counts[unit != null ? 0 : 5];
            }
            if (source.deletions != null)
            {
                assertEquals(at, path.length() / 2 - 1, Cursor.depth(source.deletions.encodedPosition()));
                assertEquals(at, Cursor.incomingTransition(position), Cursor.incomingTransition(source.deletions.encodedPosition()));
                List<String> unit = unitAt(source.deletions, OnDiskDeletionAwareTrieTest.MARKER, OnDiskCursor.ContentStyle.RANGE);
                if (unit != null)
                    assertEquals(at, deletions, unit);
                ++counts[unit != null ? 1 : 5];
            }
            if (live.isEmpty() && deletions.isEmpty())
                ++counts[2];
        }
        assertEquals(at, expected, units.count());
        counts[3] += expected > 1 ? 1 : 0;
        return isNeutral;
    }

    /// Adds deletions of ranges inside the branches of some of the first bytes that paths can have.
    private static void addDeletedRanges(InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie, Random rand, int count) throws TrieSpaceExhaustedException
    {
        var mutator = trie.mutator(DataPoint::combineLive, DataPoint::combineDeletion, DataPoint::deleteLive, DataPoint::deleteLive, false, v -> false);
        for (int d = count; d > 0; --d)
        {
            byte[][] bounds = randomBounds(rand);
            ByteComparable left = ByteComparable.preencoded(VERSION, bounds[0]);
            ByteComparable right = ByteComparable.preencoded(VERSION, bounds[1]);
            // Without a bound that is not a part of the range there is always something on the descent path of its position.
            boolean isOnePosition = Arrays.equals(bounds[0], bounds[1]);
            boolean leftInclusive = isOnePosition || rand.nextInt(4) > 0;
            boolean rightInclusive = isOnePosition || rand.nextInt(4) > 0;
            int timestamp = 1 + rand.nextInt(1000);
            mutator.apply(DeletionAwareTrie.deletionBranch(ByteComparable.preencoded(VERSION, new byte[]{ (byte) rand.nextInt(4) }),
                                                           VERSION,
                                                           RangeTrie.range(left, leftInclusive, right, rightInclusive, VERSION, new DeletionMarker(left, timestamp, timestamp))));
        }
    }

    /// Adds deletions of what is at and below single positions to the same deletion branches.
    private static void addDeletedPositions(InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie, Random rand, int count) throws TrieSpaceExhaustedException
    {
        var mutator = trie.mutator(DataPoint::combineLive, DataPoint::combineDeletion, DataPoint::deleteLive, DataPoint::deleteLive, false, v -> false);
        for (int d = count; d > 0; --d)
        {
            byte[] bytes = new byte[2 + rand.nextInt(2)];
            for (int b = 0; b < bytes.length; ++b)
                bytes[b] = (byte) rand.nextInt(10);
            ByteComparable position = ByteComparable.preencoded(VERSION, bytes);
            int timestamp = 1 + rand.nextInt(1000);
            mutator.apply(DeletionAwareTrie.deletionBranch(ByteComparable.preencoded(VERSION, new byte[]{ (byte) rand.nextInt(4) }),
                                                           VERSION,
                                                           RangeTrie.branch(position, VERSION, new DeletionMarker(position, timestamp, timestamp))));
        }
    }

    /// Two paths of the same length in their order.
    private static byte[][] randomBounds(Random rand)
    {
        byte[][] bounds = new byte[2][1 + rand.nextInt(3)];
        for (byte[] bound : bounds)
            for (int b = 0; b < bound.length; ++b)
                bound[b] = (byte) rand.nextInt(10);
        Arrays.sort(bounds, Arrays::compareUnsigned);
        return bounds;
    }

    private static void addDeletionBranches(InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie, Random rand, int count) throws TrieSpaceExhaustedException
    {
        var mutator = trie.mutator(DataPoint::combineLive, DataPoint::combineDeletion, DataPoint::deleteLive, DataPoint::deleteLive, false, v -> false);
        for (int d = count; d > 0; --d)
        {
            byte[] bytes = new byte[2 + rand.nextInt(2)];
            for (int b = 0; b < bytes.length; ++b)
                bytes[b] = (byte) rand.nextInt(4);
            ByteComparable branch = ByteComparable.preencoded(VERSION, bytes);
            int rootLength = rand.nextInt(bytes.length + 1);
            int timestamp = 1 + rand.nextInt(1000);
            mutator.apply(DeletionAwareTrie.deletionBranch(ByteComparable.cut(branch, rootLength),
                                                           VERSION,
                                                           RangeTrie.branch(ByteComparable.skipFirst(branch, rootLength), VERSION, new DeletionMarker(branch, timestamp, timestamp))));
        }
    }

    /// What the node writers record about the nodes is what reading the trie finds: at every position of tries
    /// written in every way, with and without deletion branches, walked or copied from others, a cursor that goes
    /// by the scattered markers, the span nodes, the relays and the distances to the alternate branches finds a piece
    /// exactly where the whole of the branch is one, and a node has a marker only if its branch is not.
    @Test
    public void testMarkers() throws TrieSpaceExhaustedException
    {
        assumeNothingIsMerged();
        long[] counts = new long[5];
        for (int i = 0; i < ITERATIONS; ++i)
        {
            Random rand = new Random(6000 + i);
            InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie = rand.nextBoolean()
                                                                        ? randomTrie(rand)
                                                                        : randomTrie(rand, 1 + rand.nextInt(1500), 4, 2 + rand.nextInt(40), true);
            if (rand.nextBoolean())
                addDeletionBranches(trie, rand, 1 + rand.nextInt(4));

            for (OnDiskNodeWriter.Type type : OnDiskNodeWriter.Type.values())
            {
                for (int page : PAGE_SIZES)
                {
                    int pageOrNone = type == OnDiskNodeWriter.Type.IMMEDIATE ? 0 : page;
                    // From the full cursor, in reverse, with each deletion branch walked before its node's children.
                    OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> written = write(trie, type, pageOrNone, FORMAT);
                    assertTriesEqual(trie, written);
                    checkMarkers(written, type == OnDiskNodeWriter.Type.IMMEDIATE, counts);

                    // From the basic cursor, forward, with the deletions among the live content.
                    OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> walked = copy(trie, type, pageOrNone, new Live(FORMAT, 0));
                    checkMarkers(walked, type == OnDiskNodeWriter.Type.IMMEDIATE, counts);

                    // With what the source has as stored taken as it is, once and again.
                    if (type != OnDiskNodeWriter.Type.IMMEDIATE)
                    {
                        int otherPage = PAGE_SIZES[rand.nextInt(PAGE_SIZES.length)];
                        OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> copied = copy(written, type, otherPage, new Live(FORMAT, otherPage));
                        checkMarkers(copied, false, counts);
                        checkMarkers(copy(copied, type, page, new Live(FORMAT, page)), false, counts);
                    }
                }
            }
        }
        assertTrue("Pieces found: " + counts[0], counts[0] > 10000);
        assertTrue("Nodes with a scattered marker: " + counts[1], counts[1] > 1000);
        assertTrue("Spans: " + counts[2], counts[2] > 1000);
        assertTrue("Pieces and spans with an alternate branch: " + counts[3], counts[3] > 1000);
        assertTrue("Nodes whose children are next to each other: " + counts[4], counts[4] > 10000);
    }

    /// Checks every position of the trie, see [#testMarkers], and adds to the counts of the pieces, the scattered
    /// markers, the spans and the pieces and spans with an alternate branch that it has.
    private static void checkMarkers(OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> trie, boolean noneScattered, long[] counts)
    {
        long[] listed = new long[256];
        byte[] listedTransitions = new byte[256];
        try (DeletionAwareCursor<LivePoint, DeletionMarker> cursor = trie.cursor(Direction.FORWARD))
        {
            OnDiskCursor<?> stored = (OnDiskCursor<?>) cursor;
            for (long position = cursor.encodedPosition(); !Cursor.isExhausted(position); position = cursor.advance())
            {
                if (stored.storedBranch() == null)
                    continue;

                String at = "At " + Cursor.toString(position);
                long start = stored.storedBranchStart(Integer.MAX_VALUE);
                long found = stored.storedBranchStartByScan(Integer.MAX_VALUE);
                if (stored.spanStart >= 0)
                {
                    assertEquals(at, -1, start);
                    ++counts[2];
                    if (hasAlternate(cursor))
                        ++counts[3];
                }
                else if (stored.scattered)
                {
                    assertTrue(at, !noneScattered);
                    assertEquals(at, -1, start);
                    assertEquals(at, -1, found);
                    ++counts[1];
                }
                else
                {
                    assertEquals(at, found, start);
                    if (start >= 0)
                    {
                        ++counts[0];
                        if (hasAlternate(cursor))
                            ++counts[3];
                    }
                    // A node that lists several children and has neither of the two, and no relay in the place of
                    // its closest child, ends one piece: that its children are next to each other is relied on
                    // without looking. (What says so of a chain is found where the chain leads.)
                    int children = stored.storedChildren(listed, listedTransitions);
                    if (children > 1 && stored.storedChildrenAreOnePiece(listed[0]))
                    {
                        ++counts[4];
                        assertTrue(at, found >= 0);
                        for (int child = 0; child < children - 1; ++child)
                            assertEquals(at, listed[child + 1], stored.storedUnitStart(listed[child], Integer.MAX_VALUE));
                    }
                }
                assertEquals(position, cursor.encodedPosition());

                // A tail starts at the node of the position, and knows of it what the cursor does.
                try (DeletionAwareCursor<LivePoint, DeletionMarker> tail = cursor.tailCursor(Direction.FORWARD))
                {
                    OnDiskCursor<?> storedTail = (OnDiskCursor<?>) tail;
                    assertEquals(at, start, storedTail.storedBranchStart(Integer.MAX_VALUE));
                    assertEquals(at, stored.storedSpanStart(), storedTail.storedSpanStart());
                }
            }
        }
    }

    /// Whether anything below the position of the cursor has a deletion branch, or the position itself.
    private static boolean hasAlternate(DeletionAwareCursor<LivePoint, DeletionMarker> cursor)
    {
        try (DeletionAwareCursor<LivePoint, DeletionMarker> tail = cursor.tailCursor(Direction.FORWARD))
        {
            for (long position = tail.encodedPosition(); !Cursor.isExhausted(position); position = tail.advance())
                if ((position & Cursor.MAY_HAVE_DELETION_BRANCH_BIT) != 0)
                    return true;
        }
        return false;
    }

    /// Nothing is taken from a trie that is stored in another form, or by a writer that says none; a writer that
    /// does not record spans takes pieces only, and one whose nodes list their children in another order nothing.
    @Test
    public void testWhatIsNotTaken()
    {
        assumeNothingIsMerged();
        Random rand = new Random(1);
        InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie = randomTrie(rand, 3000, 3, 256, false);
        OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> source = write(trie, withSpans, 256, FORMAT);

        Live other = new Live("other", 256);
        assertTriesEqual(trie, copy(source, withSpans, 256, other));
        assertEquals(0, other.pieces + other.spans);
        assertEquals(3000, other.serialized, 100);

        Live none = new Live(null, 256);
        assertTriesEqual(trie, copy(source, withSpans, 256, none));
        assertEquals(0, none.pieces + none.spans);

        Live noSpans = new Live(FORMAT, 256);
        assertTriesEqual(trie, copy(source, OnDiskNodeWriter.Type.PAGE_AWARE, 256, noSpans));
        assertEquals(0, noSpans.spans);
        assertTrue("Pieces " + noSpans.pieces, noSpans.pieces > 100);
        assertEquals(0, noSpans.serialized);

        // The immediate writer lists the children of a node in the other order when it is fed from a forward walk.
        Live immediate = new Live(FORMAT, 1 << 16);
        assertTriesEqual(trie, copy(source, OnDiskNodeWriter.Type.IMMEDIATE, 0, immediate));
        assertEquals(0, immediate.pieces + immediate.spans);

        // A source that it wrote is in one piece.
        OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> written = copy(source, OnDiskNodeWriter.Type.IMMEDIATE, 0, new Live(FORMAT, 1 << 16));
        Live fromImmediate = new Live(FORMAT, 1 << 16);
        assertTriesEqual(trie, copy(written, OnDiskNodeWriter.Type.IMMEDIATE, 0, fromImmediate));
        assertEquals(Arrays.asList(1, 0, 0), Arrays.asList(fromImmediate.pieces, fromImmediate.spans, fromImmediate.serialized));

        // The other writers take nothing from such a one, nor from several of them.
        InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> secondTrie = randomTrie(rand, 3000, 3, 256, false);
        OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> second = copy(secondTrie, OnDiskNodeWriter.Type.IMMEDIATE, 0, new Live(FORMAT, 1 << 16));
        Live fromSeveral = new Live(FORMAT, 256);
        assertTriesEqual(DeletionAwareTrie.merge(List.of(trie, secondTrie),
                                                 LivePoint::combineCollection,
                                                 DeletionMarker::combineCollection,
                                                 DeletionMarker::applyTo,
                                                 false),
                         copy(BasicDeletionAwareTrie.merge(List.of(written, second),
                                                           LivePoint::combineCollection,
                                                           DeletionMarker::combineCollection,
                                                           DeletionMarker::applyTo),
                              withSpans, 256, fromSeveral));
        assertEquals(0, fromSeveral.pieces + fromSeveral.spans + fromSeveral.units);

        // Children are left out of a forward walk only, so the cursor of a reverse one does not give itself as
        // something that the children of a node can be taken from.
        OnDiskCursor<?>[] found = new OnDiskCursor<?>[1];
        try (DeletionAwareCursor<LivePoint, DeletionMarker> forward = source.cursor(Direction.FORWARD);
             DeletionAwareCursor<LivePoint, DeletionMarker> reverse = source.cursor(Direction.REVERSE))
        {
            assertEquals(1, ((OnDiskCursor<?>) forward).storedSources(found, 0));
            assertTrue(found[0] == forward);
            assertEquals(-1, ((OnDiskCursor<?>) reverse).storedSources(found, 0));
        }
    }
}
