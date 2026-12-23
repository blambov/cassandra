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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.function.Predicate;

import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

import static org.apache.cassandra.db.tries.DataPoint.fromList;
import static org.apache.cassandra.db.tries.OnDiskDeletionAwareTrieTest.LIVE;
import static org.apache.cassandra.db.tries.OnDiskDeletionAwareTrieTest.MARKER;
import static org.apache.cassandra.db.tries.OnDiskDeletionAwareTrieTest.positionBytes;
import static org.apache.cassandra.db.tries.TrieUtil.VERSION;
import static org.apache.cassandra.db.tries.TrieUtil.assertTriesEqual;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.quicktheories.QuickTheory.qt;
import static org.quicktheories.generators.SourceDSL.booleans;
import static org.quicktheories.generators.SourceDSL.integers;

/// Content that is written in a form which depends on the content above it in the trie: the serializers are told of
/// the content as the walk reaches it ([OnDiskTrieWriter.DataSerializer#reached]), and the cursors give the
/// deserializers the context of the content that they read ([OnDiskCursor.DataDeserializer#contextSize]), whichever
/// way the cursor got to it.
///
/// The live points here are written as the difference of their timestamp from the one of the closest live point
/// above them, and the deletions as the differences from the one that applies at the node which their branch belongs
/// to. Both also record the number of live points above them, which the readers check against the one that their
/// context has. Some of the live points give no context, as markers whose meaning is only in what is below them do,
/// and these can also be left out by the writers.
@RunWith(Parameterized.class)
public class OnDiskContentContextTest extends DeletionAwareTestBase
{
    private static final int EXAMPLES = 150;

    private static final int ROOT_TIMESTAMP = 1000;

    private static final List<TrieUtil.OnDiskWriterKind> KINDS = List.of(TrieUtil.IMMEDIATE,
                                                                         TrieUtil.IMMEDIATE_FORWARD,
                                                                         TrieUtil.pageAware(64),
                                                                         TrieUtil.pageAwareForward(32));
    private static final List<TrieUtil.OnDiskWriterKind> FORWARD_KINDS = List.of(TrieUtil.IMMEDIATE_FORWARD,
                                                                                 TrieUtil.pageAwareForward(64));

    @BeforeClass
    public static void setUpOnDisk()
    {
        // The on-disk readers pull in BufferPools, whose static initializer needs configuration.
        DatabaseDescriptor.toolInitialization();
    }

    /// A live point that gives no context to what is below it.
    private static boolean isTransparent(LivePoint point)
    {
        return point.timestamp % 4 == 0;
    }

    private static class LiveWriter implements OnDiskTrieWriter.DataSerializer<LivePoint>
    {
        /// The live points that the walk has reached and not left, which are the ones above its position.
        private LivePoint[] above = new LivePoint[4];
        private int size;
        /// The number of them that give context.
        private int count;

        @Override
        public void started()
        {
            assertEquals("Content left over from the trie before", 0, size);
        }

        @Override
        public void reached(LivePoint point)
        {
            if (size == above.length)
                above = Arrays.copyOf(above, size * 2);
            above[size++] = point;
            if (!isTransparent(point))
                ++count;
        }

        @Override
        public void serialize(DataOutputPlus out, LivePoint point) throws IOException
        {
            left(point);
            out.writeVInt32(point.timestamp - timestampAbove());
            out.writeByte(count);
            writePosition(out, point.position);
        }

        @Override
        public void dropped(LivePoint point)
        {
            assertTrue("Dropped " + point, isTransparent(point));
            left(point);
        }

        private void left(LivePoint point)
        {
            assertSame("Content that is not the last one reached of what is left", point, above[--size]);
            above[size] = null;
            if (!isTransparent(point))
                --count;
        }

        int timestampAbove()
        {
            for (int i = size - 1; i >= 0; --i)
                if (!isTransparent(above[i]))
                    return above[i].timestamp;
            return ROOT_TIMESTAMP;
        }
    }

    private static class MarkerWriter implements OnDiskTrieWriter.DataSerializer<DeletionMarker>
    {
        private final LiveWriter live;
        /// What the content of the node that the branch belongs to gives.
        private int timestamp;
        private int count;

        MarkerWriter(LiveWriter live)
        {
            this.live = live;
        }

        @Override
        public void started()
        {
            timestamp = live.timestampAbove();
            count = live.count;
        }

        @Override
        public void serialize(DataOutputPlus out, DeletionMarker marker) throws IOException
        {
            out.writeVInt32(marker.leftSide - timestamp);
            out.writeVInt32(marker.rightSide - timestamp);
            out.writeByte(count);
            writePosition(out, marker.position);
        }
    }

    private static void writePosition(DataOutputPlus out, ByteComparable position) throws IOException
    {
        byte[] bytes = positionBytes(position);
        out.writeByte(bytes.length);
        out.write(bytes);
    }

    private static ByteComparable readPosition(DataInputPlus in) throws IOException
    {
        byte[] bytes = new byte[in.readUnsignedByte()];
        in.readFully(bytes);
        return ByteComparable.preencoded(VERSION, bytes);
    }

    private static void checkCount(DataInputPlus in, long[] context, int offset) throws IOException
    {
        int count = in.readUnsignedByte();
        if (count != context[offset + 1])
            throw new AssertionError("Content with " + count + " above it read with a context of " + context[offset + 1]);
    }

    private static class Reader
    {
        public int contextSize()
        {
            return 2;
        }

        public void rootContext(long[] context, int offset)
        {
            context[offset] = ROOT_TIMESTAMP;
            context[offset + 1] = 0;
        }
    }

    private static class LiveReader extends Reader implements OnDiskCursor.DataDeserializer<LivePoint>
    {
        @Override
        public LivePoint deserialize(DataInputPlus in, int length)
        {
            throw new AssertionError("Content read without its context");
        }

        @Override
        public LivePoint deserialize(DataInputPlus in, int length, long[] context, int offset) throws IOException
        {
            int timestamp = (int) (context[offset] + in.readVInt32());
            checkCount(in, context, offset);
            LivePoint point = new LivePoint(readPosition(in), timestamp);
            if (!isTransparent(point))
            {
                context[offset] = timestamp;
                ++context[offset + 1];
            }
            return point;
        }
    }

    private static class MarkerReader extends Reader implements OnDiskCursor.DataDeserializer<DeletionMarker>
    {
        @Override
        public DeletionMarker deserialize(DataInputPlus in, int length)
        {
            throw new AssertionError("Content read without its context");
        }

        @Override
        public DeletionMarker deserialize(DataInputPlus in, int length, long[] context, int offset) throws IOException
        {
            int left = (int) (context[offset] + in.readVInt32());
            int right = (int) (context[offset] + in.readVInt32());
            checkCount(in, context, offset);
            // What a deletion leaves as the context is not to be used.
            context[offset] = Long.MIN_VALUE;
            context[offset + 1] = -1;
            return new DeletionMarker(readPosition(in), left, right);
        }
    }

    private static final LiveReader LIVE_READER = new LiveReader();
    private static final MarkerReader MARKER_READER = new MarkerReader();

    private interface Write
    {
        long to(DataOutputPlus out,
                OnDiskTrieWriter.DataSerializer<LivePoint> live,
                OnDiskTrieWriter.DataSerializer<DeletionMarker> marker,
                TrieUtil.OnDiskWriterKind kind) throws IOException;
    }

    private static DeletionAwareTrie<LivePoint, DeletionMarker> withContext(Write write, TrieUtil.OnDiskWriterKind kind)
    {
        try (DataOutputBuffer out = kind.newOutput())
        {
            LiveWriter live = new LiveWriter();
            long root = write.to(out, live, new MarkerWriter(live), kind);
            assertEquals("Content left over", 0, live.size);
            return OnDiskDeletionAwareTrie.open(out.asNewBuffer(), LIVE_READER, MARKER_READER, VERSION, kind.childOrder(), root);
        }
        catch (IOException e)
        {
            throw new AssertionError(e);
        }
    }

    private static DeletionAwareTrie<LivePoint, DeletionMarker> withoutContext(Write write, TrieUtil.OnDiskWriterKind kind)
    {
        try (DataOutputBuffer out = kind.newOutput())
        {
            long root = write.to(out, LIVE, MARKER, kind);
            return OnDiskDeletionAwareTrie.open(out.asNewBuffer(), LIVE, MARKER, VERSION, kind.childOrder(), root);
        }
        catch (IOException e)
        {
            throw new AssertionError(e);
        }
    }

    /// Tries with ranges of deletions between their live points, some of which are above others, with the deletion
    /// branches at the root or where the ranges put them.
    @Test
    public void testRanges()
    {
        qt().withExamples(EXAMPLES)
            .forAll(dataPointListGen(), booleans().all(), integers().all())
            .checkAssert((points, deletionsAtRoot, seed) -> {
                InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> source = fromList(points, false, deletionsAtRoot);
                Random rand = new Random(seed);
                addLivePoints(source, rand, deletionsAtRoot);
                checkAllWriters(source, rand);
            });
    }

    /// Tries with deleted branches, which have boundaries on the return path, and whose deletion branches are rooted
    /// at any point at or above the deleted one, among them nodes that have live content and ones below such nodes.
    @Test
    public void testDeletedBranches()
    {
        qt().withExamples(EXAMPLES)
            .forAll(integers().all())
            .checkAssert(seed -> {
                Random rand = new Random(seed);
                InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> source = InMemoryDeletionAwareTrie.shortLived(VERSION);
                addLivePoints(source, rand, false);
                var mutator = mutator(source, false);
                try
                {
                    for (int i = rand.nextInt(5); i > 0; --i)
                    {
                        ByteComparable key = at(rand.nextInt(MAX_VALUE + 1));
                        int branchLength = 1 + rand.nextInt(length(key));
                        int rootLength = rand.nextInt(branchLength + 1);
                        int timestamp = 1 + rand.nextInt(MAX_TIMESTAMP);
                        ByteComparable branch = ByteComparable.cut(key, branchLength);
                        DeletionMarker deletion = new DeletionMarker(branch, timestamp, timestamp);
                        mutator.apply(DeletionAwareTrie.deletionBranch(ByteComparable.cut(branch, rootLength),
                                                                       VERSION,
                                                                       RangeTrie.branch(ByteComparable.skipFirst(branch, rootLength), VERSION, deletion)));
                    }
                }
                catch (TrieSpaceExhaustedException e)
                {
                    throw new AssertionError(e);
                }
                checkAllWriters(source, rand);
            });
    }

    /// Content that a writer leaves out because nothing is below it gives nothing to what is written.
    @Test
    public void testDroppedContent()
    {
        Predicate<LivePoint> shouldPreserveLive = point -> !isTransparent(point);
        Predicate<DeletionMarker> shouldPreserveDeletion = marker -> marker.leftSide != marker.rightSide;
        qt().withExamples(EXAMPLES)
            .forAll(dataPointListGen(), booleans().all(), integers().all())
            .checkAssert((points, deletionsAtRoot, seed) -> {
                InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> source = fromList(points, false, deletionsAtRoot);
                Random rand = new Random(seed);
                addLivePoints(source, rand, deletionsAtRoot);
                BasicDeletionAwareTrie<LivePoint, DeletionMarker> basic = source;
                for (TrieUtil.OnDiskWriterKind kind : FORWARD_KINDS)
                {
                    Write write = (out, live, marker, k) -> OnDiskDeletionAwareTrieWriter.write(basic, live, marker, out, k.nodeWriterType,
                                                                                                shouldPreserveLive, shouldPreserveDeletion);
                    checkReads(kind + " with dropped content", withoutContext(write, kind), withContext(write, kind), rand);
                }
            });
    }

    /// A plain trie, which has no deletions to give context to.
    @Test
    public void testPlainTrie()
    {
        qt().withExamples(EXAMPLES)
            .forAll(integers().all())
            .checkAssert(seed -> {
                Random rand = new Random(seed);
                InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> withBranches = InMemoryDeletionAwareTrie.shortLived(VERSION);
                addLivePoints(withBranches, rand, false);
                Trie<LivePoint> source = withBranches.contentOnlyTrie();
                for (TrieUtil.OnDiskWriterKind kind : KINDS)
                {
                    LiveWriter live = new LiveWriter();
                    try (DataOutputBuffer out = kind.newOutput())
                    {
                        long root = OnDiskTrieWriter.write(source, false, live, out, kind.nodeWriterType, kind.walkDirection);
                        Trie<LivePoint> read = OnDiskTrie.open(out.asNewBuffer(), LIVE_READER, VERSION, false, kind.childOrder(), root);
                        assertTriesEqual(source, read);
                        for (int i = 0; i < 8; ++i)
                        {
                            ByteComparable prefix = randomPrefix(rand);
                            assertTriesEqual(source.tailTrie(prefix), read.tailTrie(prefix));
                            TrieSet set = randomSet(rand);
                            assertTriesEqual(source.intersect(set), read.intersect(set));
                        }
                    }
                    catch (IOException e)
                    {
                        throw new AssertionError(e);
                    }
                }
            });
    }

    /// A range trie on its own is read with the context of its root.
    @Test
    public void testRangeTrie()
    {
        qt().withExamples(EXAMPLES)
            .forAll(dataPointListGen(), integers().all())
            .checkAssert((points, seed) -> {
                Random rand = new Random(seed);
                RangeTrie<DeletionMarker> source = fromList(points, false, true).deletionOnlyTrie();
                for (TrieUtil.OnDiskWriterKind kind : KINDS)
                {
                    // What the source walks through without presenting anything is not written.
                    RangeTrie<DeletionMarker> expected = TrieUtil.onDiskRoundtrip(source, MARKER, MARKER, kind);
                    MarkerWriter marker = new MarkerWriter(new LiveWriter());
                    try (DataOutputBuffer out = kind.newOutput())
                    {
                        long root = OnDiskTrieWriter.write(source, marker, out, kind.nodeWriterType, kind.walkDirection);
                        RangeTrie<DeletionMarker> read = OnDiskRangeTrie.open(out.asNewBuffer(), MARKER_READER, VERSION, kind.childOrder(), root);
                        assertTriesEqual(expected, read);
                        for (int i = 0; i < 8; ++i)
                        {
                            ByteComparable prefix = randomPrefix(rand);
                            assertTriesEqual(expected.tailTrie(prefix), read.tailTrie(prefix));
                            assertEquals(expected.applicableRange(prefix), read.applicableRange(prefix));
                            TrieSet set = randomSet(rand);
                            assertTriesEqual(expected.intersect(set), read.intersect(set));
                        }
                    }
                    catch (IOException e)
                    {
                        throw new AssertionError(e);
                    }
                }
            });
    }

    /// An ordered trie presents the content of a node after the node's branch when it is walked in reverse, when it
    /// is too late for the content of the branch.
    @Test
    public void testOrderedTrieIsRejected() throws IOException, TrieSpaceExhaustedException
    {
        InMemoryTrie<LivePoint> source = InMemoryTrie.shortLivedOrdered(VERSION);
        for (int value : new int[]{ 3, 17 })
        {
            LivePoint point = new LivePoint(at(value), value);
            source.putRecursive(point.position, point, (x, y) -> y);
        }
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            long root = OnDiskTrieWriter.write(source, true, new LiveWriter(), out);
            Trie<LivePoint> read = OnDiskTrie.open(out.asNewBuffer(), LIVE_READER, VERSION, true, root);
            for (Direction direction : Direction.values())
                assertThrows(IllegalArgumentException.class, () -> read.cursor(direction));
        }
    }

    /// The deletions are read with the context that the live content gives, so the two must agree on what it is.
    @Test
    public void testContextSizesMustAgree() throws IOException
    {
        OnDiskCursor.DataDeserializer<DeletionMarker> other = new MarkerReader()
        {
            @Override
            public int contextSize()
            {
                return 3;
            }
        };
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeByte(0);
            assertThrows(IllegalArgumentException.class,
                         () -> OnDiskDeletionAwareTrie.open(out.asNewBuffer(), LIVE_READER, other, VERSION, 0));
            // Either can do without a context.
            OnDiskDeletionAwareTrie.open(out.asNewBuffer(), LIVE_READER, MARKER, VERSION, 0);
            OnDiskDeletionAwareTrie.open(out.asNewBuffer(), LIVE, MARKER_READER, VERSION, 0);
        }
    }

    /// Writes the trie from its full cursor in both directions and from its basic one, with both kinds of node
    /// writers, and checks that what is read back is the trie, however it is read.
    private void checkAllWriters(DeletionAwareTrie<LivePoint, DeletionMarker> source, Random rand)
    {
        for (TrieUtil.OnDiskWriterKind kind : KINDS)
        {
            Write write = (out, live, marker, k) -> OnDiskDeletionAwareTrieWriter.write(source, live, marker, out, k.nodeWriterType, k.walkDirection);
            checkReads(kind.toString(), source, withContext(write, kind), rand);
        }

        BasicDeletionAwareTrie<LivePoint, DeletionMarker> basic = source;
        for (TrieUtil.OnDiskWriterKind kind : FORWARD_KINDS)
        {
            Write write = (out, live, marker, k) -> OnDiskDeletionAwareTrieWriter.write(basic, live, marker, out, k.nodeWriterType);
            // The roots of the deletion branches are where the source has them, and so is their context.
            checkReads(kind + " from the basic cursor", source, withContext(write, kind), rand);
        }
    }

    private void checkReads(String message,
                            DeletionAwareTrie<LivePoint, DeletionMarker> expected,
                            DeletionAwareTrie<LivePoint, DeletionMarker> actual,
                            Random rand)
    {
        try
        {
            // Walks in both directions, with the deletion branch of every node that has one.
            assertTriesEqual(expected, actual);
            assertTailCursorsEqual(expected, actual);
            for (int i = 0; i < 8; ++i)
            {
                // Descents by skips, and tails of the live trie and of the deletion branches at where they end.
                ByteComparable prefix = randomPrefix(rand);
                for (boolean includeCoveringDeletions : new boolean[]{ false, true })
                    assertTriesEqual(expected.tailTrie(prefix, includeCoveringDeletions),
                                     actual.tailTrie(prefix, includeCoveringDeletions));
                assertEquals(expected.applicableDeletion(prefix), actual.applicableDeletion(prefix));

                // Skips over branches, which come back to nodes that the cursor has left.
                TrieSet set = randomSet(rand);
                assertTriesEqual(expected.intersect(set), actual.intersect(set));
            }
            // The deletions walked in step with the live data.
            assertTriesEqual(expected.mergedTrie(DataPoint::resolve), actual.mergedTrie(DataPoint::resolve));
            assertStatesAfterSkipsEqual(expected, actual, rand);
        }
        catch (Throwable t)
        {
            System.err.println(message + ", expected:\n" + expected.dump());
            throw t;
        }
    }

    /// A tail that is taken at any position of a walk must read what the walk reads from there, also after the
    /// cursor that it is taken from has moved on and when the two go in different directions.
    private static void assertTailCursorsEqual(DeletionAwareTrie<LivePoint, DeletionMarker> expected,
                                               DeletionAwareTrie<LivePoint, DeletionMarker> actual)
    {
        for (Direction direction : Direction.values())
        {
            List<DeletionAwareCursor<LivePoint, DeletionMarker>> expectedTails = new ArrayList<>();
            List<DeletionAwareCursor<LivePoint, DeletionMarker>> actualTails = new ArrayList<>();
            try (DeletionAwareCursor<LivePoint, DeletionMarker> expectedCursor = expected.cursor(direction);
                 DeletionAwareCursor<LivePoint, DeletionMarker> actualCursor = actual.cursor(direction))
            {
                for (long position = expectedCursor.encodedPosition(); !Cursor.isExhausted(position); position = expectedCursor.advance())
                {
                    for (Direction tailDirection : Direction.values())
                    {
                        expectedTails.add(expectedCursor.tailCursor(tailDirection));
                        actualTails.add(actualCursor.tailCursor(tailDirection));
                    }
                    actualCursor.advance();
                }
            }
            // The cursors that the tails were taken from are closed by now.
            for (int i = 0; i < expectedTails.size(); ++i)
            {
                try (DeletionAwareCursor<LivePoint, DeletionMarker> expectedTail = expectedTails.get(i);
                     DeletionAwareCursor<LivePoint, DeletionMarker> actualTail = actualTails.get(i))
                {
                    TrieUtil.assertCursorWalksEqual(expectedTail, actualTail);
                }
            }
        }
    }

    /// The cursor of a deletion branch that has skipped to a position without content works out the deletion that
    /// applies there from the nearest content below it, which it reads away from its walk, and with a reader of its
    /// own if it has been closed.
    private void assertStatesAfterSkipsEqual(DeletionAwareTrie<LivePoint, DeletionMarker> expected,
                                             DeletionAwareTrie<LivePoint, DeletionMarker> actual,
                                             Random rand)
    {
        // The cursors of the trie that is read are taken as they are: one that verifies what it presents asks for the
        // state at every position, which leaves nothing to work out later.
        try (DeletionAwareCursor<LivePoint, DeletionMarker> expectedCursor = expected.cursor(Direction.FORWARD);
             DeletionAwareCursor<LivePoint, DeletionMarker> actualCursor = actual.makeCursor(Direction.FORWARD))
        {
            for (long position = expectedCursor.encodedPosition(); !Cursor.isExhausted(position); position = expectedCursor.advance())
            {
                for (int i = 0; i < 4; ++i)
                {
                    Direction direction = rand.nextBoolean() ? Direction.FORWARD : Direction.REVERSE;
                    RangeCursor<DeletionMarker> expectedBranch = expectedCursor.deletionBranchCursor(direction);
                    if (expectedBranch == null)
                        break;
                    RangeCursor<DeletionMarker> actualBranch = actualCursor.deletionBranchCursor(direction);
                    boolean close = rand.nextBoolean();
                    try (expectedBranch; actualBranch)
                    {
                        ByteComparable key = at(rand.nextInt(MAX_VALUE + 1));
                        int skipped = Math.min(Cursor.depth(position), length(key));
                        key = ByteComparable.cut(ByteComparable.skipFirst(key, skipped), rand.nextInt(length(key) - skipped + 1));
                        assertEquals(expectedBranch.descendAlong(key.asComparableBytes(VERSION)),
                                     actualBranch.descendAlong(key.asComparableBytes(VERSION)));
                        assertEquals(Cursor.toString(expectedBranch.encodedPosition()), Cursor.toString(actualBranch.encodedPosition()));
                        if (close)
                            actualBranch.close();
                        if (!Cursor.isExhausted(expectedBranch.encodedPosition()))
                        {
                            assertEquals(expectedBranch.state(), actualBranch.state());
                            assertEquals(expectedBranch.precedingState(), actualBranch.precedingState());
                        }
                    }
                }
                actualCursor.advance();
            }
        }
    }

    /// Adds live points at keys of any length, so that some are above others, and some are where deletion branches
    /// are rooted or above that.
    private void addLivePoints(InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie, Random rand, boolean deletionsAtRoot)
    {
        var mutator = mutator(trie, deletionsAtRoot);
        try
        {
            for (int i = rand.nextInt(MAX_POINTS); i > 0; --i)
            {
                ByteComparable key = randomPrefix(rand);
                mutator.apply(DeletionAwareTrie.singleton(key, VERSION, new LivePoint(key, 1 + rand.nextInt(MAX_TIMESTAMP))));
            }
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new AssertionError(e);
        }
    }

    private static InMemoryDeletionAwareTrie<LivePoint, DeletionMarker>.Mutator<LivePoint, DeletionMarker> mutator(InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie,
                                                                                                                   boolean deletionsAtRoot)
    {
        return trie.mutator(DataPoint::combineLive,
                            DataPoint::combineDeletion,
                            DataPoint::deleteLive,
                            DataPoint::deleteLive,
                            deletionsAtRoot,
                            v -> false);
    }

    private static int length(ByteComparable key)
    {
        return key.asByteComparableArray(VERSION).length;
    }

    /// A key of the tries, or a prefix of one, the empty one included.
    private ByteComparable randomPrefix(Random rand)
    {
        ByteComparable key = at(rand.nextInt(MAX_VALUE + 1));
        return rand.nextInt(3) == 0 ? key : ByteComparable.cut(key, rand.nextInt(length(key) + 1));
    }

    private TrieSet randomSet(Random rand)
    {
        int[] values = rand.ints(2 * (1 + rand.nextInt(3)), 0, MAX_VALUE + 1).sorted().distinct().toArray();
        ByteComparable[] boundaries = new ByteComparable[values.length & ~1];
        for (int i = 0; i < boundaries.length; ++i)
            boundaries[i] = at(values[i]);
        return TrieSet.ranges(VERSION, boundaries);
    }
}
