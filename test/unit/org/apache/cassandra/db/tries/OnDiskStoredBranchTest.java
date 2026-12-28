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
import java.util.Random;
import java.util.Set;

import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.compress.BufferType;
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

    /// Merges live points as [LiveMerger] does, and leaves out the ones before a given time, which only some of the tries
    /// have. It does not merge deletions.
    private static class LeavingOut extends StoredDeletionAwareBranchMerger
    {
        private final int before;
        /// The forms that the tries that have such points are stored in.
        private final Set<Object> formats;
        /// The number of merges of which nothing was left.
        int empty;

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
            return ByteBuffer.wrap(content).getInt(start) < before ? NO_CONTENT : length;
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
        /// The number of children that were merged from what several tries have stored.
        int merged;
        long storedBytes;
        /// What merges them, null if nothing does.
        private final StoredBranchMerger merger;
        /// The forms of which the branches can only be given to the merger.
        private Set<Object> onlyMerged = Set.of();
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
        try (DataOutputBuffer out = output(pageSize))
        {
            long root = OnDiskDeletionAwareTrieWriter.write(trie, live, OnDiskDeletionAwareTrieTest.MARKER, out, type);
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
            serialized += live.serialized;
        }
        String numbers = String.format("Merged %d children, and %d of which nothing was left, with %d nodes that had no others; of %d points, %d serialized; %d results had nothing",
                                       merged, empty, takenAndEmpty[0], points, serialized, nothingLeft);
        if (mergesStored)
            assertTrue(numbers, merged > 1000 && empty > 1000 && takenAndEmpty[0] > 100 && serialized < points / 50);
        else
            assertTrue(numbers, merged == 0 && takenAndEmpty[0] == 0);
        assertTrue(numbers, nothingLeft > 0);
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

    /// A merge of tries with deletions: nothing is offered at a position that has a deletion, or that a deletion of
    /// any source covers, where what the other sources have is not what the merge has; and what the writer makes
    /// of the merge by taking what it can is what it makes by walking it.
    @Test
    public void testMergeWithDeletions() throws TrieSpaceExhaustedException
    {
        long stored = 0;
        long covered = 0;
        long offered = 0;
        for (int i = 0; i < ITERATIONS; ++i)
        {
            Random rand = new Random(6000 + i);
            int count = 2 + rand.nextInt(3);
            int page = PAGE_SIZES[rand.nextInt(PAGE_SIZES.length)];
            List<BasicDeletionAwareTrie<LivePoint, DeletionMarker>> sources = new ArrayList<>();
            for (int s = 0; s < count; ++s)
            {
                InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie = randomTrie(rand, 1 + rand.nextInt(1500), 4, 2 + rand.nextInt(40), true);
                addDeletionBranches(trie, rand, rand.nextInt(4));
                sources.add(write(trie, withSpans, PAGE_SIZES[rand.nextInt(PAGE_SIZES.length)], FORMAT));
            }
            BasicDeletionAwareTrie<LivePoint, DeletionMarker> merged = BasicDeletionAwareTrie.merge(sources,
                                                                                                     LivePoint::combineCollection,
                                                                                                     DeletionMarker::combineCollection,
                                                                                                     DeletionMarker::applyTo);
            Live live = merging(page);
            OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> taking = copy(merged, withSpans, page, live);
            live.assertAccountsFor(taking);
            assertTriesEqual(copy(merged, withSpans, page, new Live(null, page)), taking);
            stored += live.pieces + live.spans + live.units + live.merged;

            OnDiskCursor<?>[] found = new OnDiskCursor<?>[count];
            try (BasicDeletionAwareCursor<LivePoint, DeletionMarker> cursor = merged.basicCursor())
            {
                // the deletion that covers what follows the position of the walk
                DeletionMarker open = null;
                for (long position = cursor.encodedPosition(); !Cursor.isExhausted(position); position = cursor.advance())
                {
                    DeletionMarker deletion = BasicDeletionAwareCursor.deletion(cursor, position);
                    if (deletion != null || open != null)
                    {
                        assertEquals("At " + Cursor.toString(position), -1, cursor.storedSources(found, 0));
                        // The deletion at the root of a deletion branch is a part of what is stored for the position.
                        if (open != null || !BasicDeletionAwareCursor.isDeletionBranchRoot(position))
                            assertNull("At " + Cursor.toString(position), cursor.storedBranch());
                        ++covered;
                    }
                    else if (cursor.storedSources(found, 0) > 0)
                        ++offered;
                    if (deletion != null)
                        open = deletion.succedingState(Direction.FORWARD);
                }
            }
        }
        assertTrue("Taken as stored: " + stored, stored > 1000);
        assertTrue("Positions with deletions and under them: " + covered, covered > 1000);
        assertTrue("Positions at which stored tries were given: " + offered, offered > 1000);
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
