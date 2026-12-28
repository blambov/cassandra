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

package org.apache.cassandra.db.tries;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.vint.VIntCoding;

import static org.apache.cassandra.db.tries.TrieUtil.VERSION;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/// Tests the merging of branches in the form that they are stored in, with content that is nothing but bytes. The result
/// has to be what a writer makes of the merged content. ([OnDiskStoredBranchTest] tests the merger as a part of a trie
/// writer, and content that depends on what is above it.)
public class StoredBranchMergerTest
{
    /// Large enough for any branch that these tests make to be one piece.
    private static final int PAGE_SIZE = 1 << 22;

    @BeforeClass
    public static void setUp()
    {
        // The on-disk readers pull in BufferPools, whose static initializer needs configuration.
        DatabaseDescriptor.toolInitialization();
        OnDiskCursor.verifyPieces = true;
    }

    private static class Bytes implements OnDiskTrieWriter.DataSerializer<byte[]>, OnDiskCursor.DataDeserializer<byte[]>
    {
        @Override
        public void serialize(DataOutputPlus out, byte[] content) throws IOException
        {
            out.write(content);
        }

        @Override
        public byte[] deserialize(DataInputPlus in, int length) throws IOException
        {
            return ByteBufferUtil.getArray(ByteBufferUtil.read(in, length));
        }
    }

    /// What the merges make of the contents of a position: the greatest of the longest, followed by a byte for each of
    /// the others.
    private static byte[] combine(List<byte[]> contents)
    {
        byte[] greatest = null;
        for (byte[] content : contents)
            if (greatest == null || content.length > greatest.length || content.length == greatest.length && Arrays.compareUnsigned(content, greatest) > 0)
                greatest = content;
        byte[] combined = Arrays.copyOf(greatest, greatest.length + contents.size() - 1);
        Arrays.fill(combined, greatest.length, combined.length, (byte) contents.size());
        return combined;
    }

    private static class BytesMerger extends StoredBranchMerger
    {
        /// If not negative, the content with this in its first byte is refused.
        int refused = -1;
        /// If not negative, the content with this in its first byte merges to none.
        int dropped = -1;
        /// What [#ended] was called with.
        final List<Boolean> ended = new ArrayList<>();

        BytesMerger()
        {
            super(0);
        }

        @Override
        protected int mergeContents(Content[] contents, int count, boolean isAll, long[] contexts, int resultContext, int contextsBelow, byte[] target, int targetStart)
        {
            List<byte[]> bytes = new ArrayList<>();
            for (int i = 0; i < count; ++i)
            {
                byte[] content = Arrays.copyOfRange(contents[i].bytes, contents[i].start, contents[i].end);
                if (refused >= 0 && content.length > 0 && content[0] == refused)
                    return CANNOT_MERGE;
                if (dropped >= 0 && content.length > 0 && content[0] == dropped)
                    return NO_CONTENT;
                bytes.add(content);
            }
            byte[] combined = combine(bytes);
            System.arraycopy(combined, 0, target, targetStart, combined.length);
            return combined.length;
        }

        @Override
        protected void ended(boolean successful, int lengthNotCopied)
        {
            ended.add(successful);
        }
    }

    /// The stored form of a trie with the given keys and contents, which is one piece.
    private static byte[] store(Map<ByteBuffer, byte[]> map) throws IOException
    {
        InMemoryTrie<byte[]> trie = InMemoryTrie.shortLived(VERSION);
        try
        {
            for (Map.Entry<ByteBuffer, byte[]> entry : map.entrySet())
                trie.putRecursive(ByteComparable.preencoded(VERSION, entry.getKey()), entry.getValue(), (existing, update) -> update);
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new AssertionError(e);
        }
        try (DataOutputBuffer out = new TrieUtil.PagedDataOutputBuffer(PAGE_SIZE))
        {
            long root = OnDiskTrieWriter.write(trie, false, new Bytes(), out, OnDiskNodeWriter.Type.PAGE_AWARE_WITH_SPANS);
            byte[] stored = out.toByteArray();
            assertEquals(stored.length, root);
            assertOnePiece(stored);
            return stored;
        }
    }

    private static void assertOnePiece(byte[] stored)
    {
        assertEquals(0, OnDiskReadNodeType.branchStart(stored, stored[stored.length - 1] & 0xFF, stored.length - 1, 0, Integer.MAX_VALUE, OnDiskCursor.ContentStyle.UNORDERED));
    }

    private static Trie<byte[]> open(byte[] stored)
    {
        return OnDiskTrie.open(ByteBuffer.wrap(stored), new Bytes(), VERSION, false, OnDiskCursor.ChildOrder.FIRST_CLOSEST, stored.length);
    }

    private static TreeMap<ByteBuffer, byte[]> read(byte[] stored)
    {
        TreeMap<ByteBuffer, byte[]> map = new TreeMap<>();
        for (Map.Entry<ByteComparable.Preencoded, byte[]> entry : open(stored).entrySet())
            map.put(ByteBuffer.wrap(entry.getKey().asComparableBytes(VERSION).remainingBytesToArray()), entry.getValue());
        return map;
    }

    private static void assertSame(Map<ByteBuffer, byte[]> expected, Map<ByteBuffer, byte[]> actual)
    {
        assertEquals(new ArrayList<>(expected.keySet()), new ArrayList<>(actual.keySet()));
        for (Map.Entry<ByteBuffer, byte[]> entry : expected.entrySet())
            assertArrayEquals(ByteBufferUtil.bytesToHex(entry.getKey()), entry.getValue(), actual.get(entry.getKey()));
    }

    @SafeVarargs
    private static TreeMap<ByteBuffer, byte[]> merge(Map<ByteBuffer, byte[]>... maps)
    {
        TreeMap<ByteBuffer, List<byte[]>> contents = new TreeMap<>();
        for (Map<ByteBuffer, byte[]> map : maps)
            for (Map.Entry<ByteBuffer, byte[]> entry : map.entrySet())
                contents.computeIfAbsent(entry.getKey(), key -> new ArrayList<>()).add(entry.getValue());
        TreeMap<ByteBuffer, byte[]> merged = new TreeMap<>();
        for (Map.Entry<ByteBuffer, List<byte[]>> entry : contents.entrySet())
            merged.put(entry.getKey(), combine(entry.getValue()));
        return merged;
    }

    /// Merges the given units, and returns the result, or null if there is none.
    private static byte[] mergeStored(StoredBranchMerger merger, int maxLength, byte[]... units) throws IOException
    {
        return mergeStoredAt(new byte[0], merger, maxLength, units);
    }

    private static byte[] mergeStoredAt(byte[] path, StoredBranchMerger merger, int maxLength, byte[]... units) throws IOException
    {
        for (int i = 0; i < units.length; ++i)
            System.arraycopy(units[i], 0, merger.add(i, units[i].length), StoredBranchMerger.SLACK, units[i].length);
        int start = merger.mergedLength();
        if (!merger.merge(maxLength, path, path.length))
        {
            assertEquals(start, merger.mergedLength());
            return null;
        }
        return Arrays.copyOfRange(merger.mergedBytes(), start, merger.mergedLength());
    }

    /// Merges whole tries that are one piece each and have what is at and below the given path, for the tests of the mergers
    /// of other packages. `rootContext` is what the content at the root of a trie is read with, and `storedFormats` has
    /// what the tries give for the form that they are stored in. Returns null if they are not merged.
    public static byte[] mergeWhole(StoredBranchMerger merger, int maxLength, byte[] path, long[] rootContext, Object[] storedFormats, byte[]... tries) throws IOException
    {
        merger.start(tries.length);
        for (int i = 0; i <= tries.length; ++i)
            System.arraycopy(rootContext, 0, merger.contexts, merger.contextStart(i), rootContext.length);
        for (int i = 0; i < tries.length; ++i)
            merger.setSource(i, storedFormats[i]);
        return mergeStoredAt(path, merger, maxLength, tries);
    }

    private static byte[] randomContent(Random rand)
    {
        int length;
        switch (rand.nextInt(20))
        {
            case 0:
                // the lengths around the limits of the leaf nodes and of the bytes of the length
                length = 62 + rand.nextInt(4);
                break;
            case 1:
                length = 126 + rand.nextInt(4);
                break;
            case 2:
                length = rand.nextInt(20) == 0 ? (1 << 14) - 2 + rand.nextInt(4) : rand.nextInt(1000);
                break;
            default:
                length = rand.nextInt(20);
        }
        byte[] content = new byte[length];
        rand.nextBytes(content);
        return content;
    }

    /// Keys and contents for the given number of branches, which have some of the same keys. The keys are of one of
    /// several shapes: long ones that make chains, ones that give a node many children, and ones that are prefixes of
    /// others. There can be content at the root.
    private static List<TreeMap<ByteBuffer, byte[]>> randomBranches(Random rand, int count)
    {
        int keys;
        int length;
        int alphabet;
        switch (rand.nextInt(5))
        {
            case 0:
                keys = 1 + rand.nextInt(20);
                length = 1 + rand.nextInt(250);
                alphabet = 1 + rand.nextInt(2);
                break;
            case 1:
                keys = 1 + rand.nextInt(256);
                length = 1;
                alphabet = 256;
                break;
            case 2:
                keys = 1 + rand.nextInt(1000);
                length = 2;
                alphabet = 256;
                break;
            case 3:
                keys = 1 + rand.nextInt(60);
                length = 60;
                alphabet = 2;
                break;
            default:
                keys = 1 + rand.nextInt(300);
                length = 5;
                alphabet = 2 + rand.nextInt(30);
        }
        boolean prefixes = rand.nextBoolean();
        double share = rand.nextInt(4) == 0 ? 1 : rand.nextDouble();
        List<TreeMap<ByteBuffer, byte[]>> branches = new ArrayList<>();
        for (int i = 0; i < count; ++i)
            branches.add(new TreeMap<>());
        // The long keys follow one path as far as a random position.
        byte[] path = new byte[length];
        for (int b = 0; b < length; ++b)
            path[b] = (byte) rand.nextInt(alphabet);
        for (int k = 0; k < keys; ++k)
        {
            byte[] key = Arrays.copyOf(path, prefixes ? rand.nextInt(length + 1) : length);
            for (int b = length > 10 ? rand.nextInt(length) : 0; b < key.length; ++b)
                key[b] = (byte) rand.nextInt(alphabet);
            for (TreeMap<ByteBuffer, byte[]> branch : branches)
                if (rand.nextDouble() < share)
                    branch.put(ByteBuffer.wrap(key), randomContent(rand));
        }
        for (TreeMap<ByteBuffer, byte[]> branch : branches)
            if (branch.isEmpty())
                branch.put(ByteBuffer.wrap(path), randomContent(rand));
        return branches;
    }

    /// The result of a merge is the same bytes as what a writer makes of the merged content.
    @Test
    public void testMerge() throws IOException
    {
        for (int i = 0; i < 1000; ++i)
        {
            Random rand = new Random(i);
            BytesMerger merger = new BytesMerger();
            // One merger does many merges, for different numbers of sources.
            for (int round = 0; round < 3; ++round)
            {
                int count = 1 + rand.nextInt(5);
                merger.start(count);
                for (int unit = 0; unit < 2; ++unit)
                {
                    List<TreeMap<ByteBuffer, byte[]>> branches = randomBranches(rand, count);
                    byte[][] stored = new byte[count][];
                    for (int s = 0; s < count; ++s)
                        stored[s] = store(branches.get(s));

                    byte[] result = mergeStored(merger, PAGE_SIZE, stored);
                    assertNotNull(result);
                    assertOnePiece(result);
                    TreeMap<ByteBuffer, byte[]> expected = merge(branches.toArray(new TreeMap[0]));
                    assertSame(expected, read(result));
                    assertArrayEquals("Seed " + i, store(expected), result);
                }
            }
        }
    }

    /// What is longer than it can be is not merged, and what was merged before it stays.
    @Test
    public void testLengthLimit() throws IOException
    {
        for (int i = 0; i < 300; ++i)
        {
            Random rand = new Random(i);
            int count = 1 + rand.nextInt(4);
            byte[][] stored = new byte[count][];
            for (int s = 0; s < count; ++s)
                stored[s] = store(randomBranches(rand, 1).get(0));

            BytesMerger merger = new BytesMerger();
            merger.start(count);
            byte[] first = mergeStored(merger, PAGE_SIZE, stored);
            assertArrayEquals(first, mergeStored(merger, first.length, stored));
            // It knows that this has no use.
            assertNull(mergeStored(merger, first.length - 1, stored));
            assertArrayEquals(first, mergeStored(merger, first.length, stored));
            assertEquals(3 * first.length, merger.mergedLength());
            for (int unit = 0; unit < 3; ++unit)
                assertArrayEquals(first, Arrays.copyOfRange(merger.mergedBytes(), unit * first.length, (unit + 1) * first.length));
            assertEquals(List.of(true, true, true), merger.ended);

            // One that does not know finds out.
            merger = new BytesMerger();
            merger.start(count);
            assertNull(mergeStored(merger, rand.nextInt(first.length), stored));
            assertEquals(List.of(false), merger.ended);
            assertEquals(0, merger.mergedLength());
            merger = new BytesMerger();
            merger.start(count);
            assertNull(mergeStored(merger, first.length - 1, stored));
            assertArrayEquals(first, mergeStored(merger, first.length, stored));
            assertEquals(List.of(false, true), merger.ended);
            assertEquals(first.length, merger.mergedLength());
        }

        // nothing but content, short and long
        for (int length : new int[]{ 10, OnDiskWriteNodeType.MAX_LEAF_LENGTH_INCLUSIVE + 1 })
        {
            byte[] stored = store(new TreeMap<>(Map.of(key(), new byte[length])));
            BytesMerger merger = new BytesMerger();
            merger.start(1);
            assertNull(mergeStored(merger, stored.length - 1, stored));
            assertArrayEquals(stored, mergeStored(merger, stored.length, stored));
        }
    }

    /// The merger learns from its results which merges are not worth trying.
    @Test
    public void testExpectedLength() throws IOException
    {
        TreeMap<ByteBuffer, byte[]> one = new TreeMap<>();
        TreeMap<ByteBuffer, byte[]> other = new TreeMap<>();
        for (int i = 0; i < 100; ++i)
        {
            one.put(key(i), new byte[10]);
            other.put(key(100 + i), new byte[10]);
        }
        byte[] stored = store(one);
        byte[] storedOther = store(other);
        BytesMerger merger = new BytesMerger();
        merger.start(2);
        assertFalse("Nothing is known yet", merger.isExpectedToExceed(1000, 2, 100_000));

        // The same keys: the result is about half as long as what it is made of.
        assertNotNull(mergeStored(merger, PAGE_SIZE, stored, stored));
        assertFalse(merger.isExpectedToExceed(1000, 2, 1500));
        assertTrue(merger.isExpectedToExceed(1000, 2, 3000));

        // One unit, whether there is room for it or not, does not tell what several have in common.
        assertNotNull(mergeStored(merger, PAGE_SIZE, stored));
        assertNull(mergeStored(merger, stored.length - 1, stored));
        assertFalse(merger.isExpectedToExceed(1000, 2, 1500));
        assertTrue(merger.isExpectedToExceed(1000, 2, 3000));
        // It is expected to fit as it does.
        assertFalse(merger.isExpectedToExceed(1000, 1, 3000));

        // Different keys: about as long, which is found out also if there is no room for it.
        int length = stored.length + storedOther.length;
        assertNull(mergeStored(merger, length * 3 / 4, stored, storedOther));
        assertTrue(merger.isExpectedToExceed(length * 3 / 4, 2, length));
        assertFalse(merger.isExpectedToExceed(length * 3 / 4, 2, length / 2));

        // What fails for another reason says nothing.
        merger.refused = 0;
        assertNull(mergeStored(merger, 10_000, stored, stored));
        assertTrue(merger.isExpectedToExceed(length * 3 / 4, 2, length));
        assertFalse(merger.isExpectedToExceed(length * 3 / 4, 2, length / 2));
        merger.refused = -1;

        // The next result that there is room for is what counts.
        assertNotNull(mergeStored(merger, PAGE_SIZE, stored, stored));
        assertFalse(merger.isExpectedToExceed(1000, 2, 1500));
    }

    private static ByteBuffer key(int... bytes)
    {
        ByteBuffer key = ByteBuffer.allocate(bytes.length);
        for (int b : bytes)
            key.put((byte) b);
        key.flip();
        return key;
    }

    /// A position that is to have no content has only what is below it. A branch of which nothing is left has no form.
    @Test
    public void testNoContent() throws IOException
    {
        BytesMerger merger = new BytesMerger();
        merger.dropped = 7;
        merger.start(2);
        TreeMap<ByteBuffer, byte[]> one = new TreeMap<>(Map.of(key(1), new byte[]{ 7 }, key(1, 1), new byte[]{ 1 }));
        TreeMap<ByteBuffer, byte[]> other = new TreeMap<>(Map.of(key(1), new byte[]{ 7 }, key(1, 2), new byte[]{ 2 }));
        TreeMap<ByteBuffer, byte[]> expected = new TreeMap<>(Map.of(key(1, 1), new byte[]{ 1 }, key(1, 2), new byte[]{ 2 }));
        assertArrayEquals(store(expected), mergeStored(merger, PAGE_SIZE, store(one), store(other)));

        one.remove(key(1, 1));
        other.remove(key(1, 2));
        assertNull(mergeStored(merger, PAGE_SIZE, store(one), store(other)));
        assertEquals(List.of(true, false), merger.ended);
    }

    /// Content that the subclass cannot merge prevents a merge only if there is something to merge it with, or to
    /// write it again for.
    @Test
    public void testContentThatCannotBeMerged() throws IOException
    {
        BytesMerger merger = new BytesMerger();
        merger.refused = 7;
        merger.start(2);
        TreeMap<ByteBuffer, byte[]> one = new TreeMap<>(Map.of(key(1, 1), new byte[]{ 7 }, key(1, 2), new byte[]{ 1 }));
        TreeMap<ByteBuffer, byte[]> other = new TreeMap<>(Map.of(key(1, 2), new byte[]{ 2 }, key(1, 3), new byte[]{ 7 }));
        assertSame(merge(one, other), read(mergeStored(merger, PAGE_SIZE, store(one), store(other))));
        other.put(key(1, 1), new byte[]{ 0 });
        assertNull(mergeStored(merger, PAGE_SIZE, store(one), store(other)));
        assertEquals(List.of(true, false), merger.ended);
    }

    /// The depth of the recursion is limited: branches that have more nodes in common on one path are not merged.
    @Test
    public void testDepthLimit() throws IOException
    {
        BytesMerger merger = new BytesMerger();
        merger.start(2);
        // (The writers keep no more than 128 levels in one piece.)
        for (int depth = 1; depth < 120; ++depth)
        {
            TreeMap<ByteBuffer, byte[]> one = new TreeMap<>();
            TreeMap<ByteBuffer, byte[]> other = new TreeMap<>();
            for (int i = 1; i <= depth; ++i)
            {
                byte[] key = new byte[i];
                one.put(ByteBuffer.wrap(key), new byte[]{ 1 });
                other.put(ByteBuffer.wrap(key), new byte[]{ 2 });
            }
            byte[] result = mergeStored(merger, PAGE_SIZE, store(one), store(other));
            if (depth <= 60)
                assertNotNull("" + depth, result);
            if (depth > 70)
                assertNull("" + depth, result);
            if (result != null)
                assertSame(merge(one, other), read(result));

            // What only one of them has can be of any depth.
            other.clear();
            other.put(key(1), new byte[]{ 3 });
            assertSame(merge(one, other), read(mergeStored(merger, PAGE_SIZE, store(one), store(other))));
        }
    }

    /// Bytes that are not a stored branch give an error, or a result with something else in it, in the time that a
    /// merge takes.
    @Test
    public void testCorruptBranches() throws IOException
    {
        int errors = 0;
        for (int i = 0; i < 5000; ++i)
        {
            Random rand = new Random(i);
            int count = 1 + rand.nextInt(3);
            byte[][] stored = new byte[count][];
            List<TreeMap<ByteBuffer, byte[]>> branches = randomBranches(rand, count);
            for (int s = 0; s < count; ++s)
            {
                stored[s] = store(branches.get(s));
                for (int errorsLeft = rand.nextInt(4); errorsLeft > 0; --errorsLeft)
                {
                    int position = Math.max(0, stored[s].length - 1 - rand.nextInt(rand.nextBoolean() ? 10 : stored[s].length));
                    stored[s][position] = (byte) rand.nextInt(256);
                }
                if (rand.nextInt(10) == 0)
                    stored[s] = Arrays.copyOfRange(stored[s], rand.nextInt(stored[s].length), stored[s].length);
            }

            BytesMerger merger = new BytesMerger();
            merger.start(count);
            byte[] valid = store(new TreeMap<>(Map.of(key(1, 1), new byte[]{ 7 })));
            assertArrayEquals(valid, mergeStored(merger, PAGE_SIZE, valid));
            int start = valid.length;
            try
            {
                mergeStored(merger, 1 << 16, stored);
                start = merger.mergedLength();
            }
            catch (UncheckedIOException e)
            {
                ++errors;
                assertEquals(start, merger.mergedLength());
            }

            // The merges before and after it are not affected.
            assertArrayEquals(valid, mergeStored(merger, PAGE_SIZE, valid));
            assertEquals(start + valid.length, merger.mergedLength());
            assertArrayEquals(valid, Arrays.copyOf(merger.mergedBytes(), valid.length));
        }
        assertTrue("Errors: " + errors, errors > 1000);
    }

    /// What one branch has is not lost with what is damaged in another one: if a bit of that is wrong, there is an error,
    /// or a result that has it, or no result.
    @Test
    public void testDamagedBranch() throws IOException
    {
        int errors = 0;
        int results = 0;
        for (int i = 0; i < 500; ++i)
        {
            Random rand = new Random(i);
            List<TreeMap<ByteBuffer, byte[]>> branches = randomBranches(rand, 2);
            TreeMap<ByteBuffer, byte[]> good = branches.get(0);
            byte[] stored = store(good);
            byte[] damaged = store(branches.get(1));
            for (int j = 0; j < 20; ++j)
            {
                // mostly in the last node, which leads to all the others
                int position = damaged.length - 1 - rand.nextInt(rand.nextBoolean() ? damaged.length : Math.min(damaged.length, 100));
                int bit = 1 << rand.nextInt(8);
                damaged[position] ^= bit;

                BytesMerger merger = new BytesMerger();
                merger.start(2);
                byte[] result = null;
                try
                {
                    result = j % 2 == 0 ? mergeStored(merger, PAGE_SIZE, stored, damaged) : mergeStored(merger, PAGE_SIZE, damaged, stored);
                    // There is none if a node now has something in its ascent-side slot.
                    if (result != null)
                        ++results;
                }
                catch (UncheckedIOException e)
                {
                    ++errors;
                }
                for (Map.Entry<ByteBuffer, byte[]> entry : result != null ? good.entrySet() : Map.<ByteBuffer, byte[]>of().entrySet())
                {
                    ByteComparable key = ByteComparable.preencoded(VERSION, entry.getKey());
                    byte[] other = null;
                    try
                    {
                        other = open(damaged).get(key);
                    }
                    catch (UncheckedIOException e)
                    {
                        // This looks at the child after a missing one. The merge follows all that there is for the key.
                    }
                    byte[] expected = combine(other != null ? List.of(entry.getValue(), other) : List.of(entry.getValue()));
                    assertArrayEquals("Seed " + i + " position " + position, expected, open(result).get(key));
                }
                damaged[position] ^= bit;
            }
        }
        assertTrue("Errors: " + errors + ", results: " + results, errors > 1500 && results > 1500);
    }

    /// A node that leads out of the piece that it is in gives an error also if there is another node at that place,
    /// which would otherwise be taken for a part of the piece.
    @Test
    public void testNodesThatLeadToOtherPieces() throws IOException
    {
        byte chain = (byte) OnDiskWriteNodeType.CHAIN_BITS;
        byte[] leaf = { 7, 1 };
        byte[] chainToLeaf = { 7, 1, 5, chain };
        byte[] chainToNothing = { 5, chain };
        byte[] otherChainToLeaf = { 7, 1, 6, chain };
        byte[] nothing = {};

        // nothing after the transition, where the other has the same transition or another one
        assertMerges(true, chainToLeaf, chainToLeaf);
        assertMerges(true, chainToLeaf, otherChainToLeaf);
        assertMerges(false, chainToNothing, chainToLeaf);
        assertMerges(false, chainToNothing, otherChainToLeaf);
        // nothing after the second transition
        assertMerges(true, new byte[]{ 7, 1, 5, 5, (byte) (chain + 1) }, otherChainToLeaf);
        assertMerges(false, new byte[]{ 5, 5, (byte) (chain + 1) }, otherChainToLeaf);
        assertMerges(true, node(chainToLeaf, chainToLeaf), node(chainToLeaf, chainToLeaf));
        assertMerges(true, node(chainToLeaf, chainToLeaf), node(otherChainToLeaf, chainToLeaf));
        assertMerges(false, node(chainToNothing, chainToLeaf), node(chainToLeaf, chainToLeaf));
        assertMerges(false, node(chainToNothing, chainToLeaf), node(otherChainToLeaf, chainToLeaf));
        // a byte of content that is missing
        assertMerges(true, node(leaf, leaf), node(leaf, leaf));
        assertMerges(false, node(new byte[]{ 7, 2 }, leaf), node(leaf, leaf));
        // a node without the last of its children, which the other does not have
        assertMerges(true, node(node(leaf, leaf, leaf), chainToLeaf), node(node(leaf, leaf), chainToLeaf));
        assertMerges(false, node(node(leaf, leaf, nothing), chainToLeaf), node(node(leaf, leaf), chainToLeaf));
    }

    /// Nodes that do not account for all of the piece that they are in, or that list their children in another order
    /// than the one that they are stored in, give an error.
    @Test
    public void testNodesThatDoNotFitTheirPiece() throws IOException
    {
        byte[] leaf = { 7, 1 };
        byte[] other = node(leaf, leaf, leaf);
        // content that has something before it
        assertMerges(false, node(new byte[]{ 7, 7, 1 }, leaf, leaf), other);

        // The transitions are before the code, starting with the first.
        byte[] unit = node(leaf, leaf, leaf);
        assertMerges(true, unit, other);
        int second = unit.length - 3;
        assertEquals(2, unit[second]);
        for (int transition : new int[]{ 0, 1, 3, 4 })
        {
            unit[second] = (byte) transition;
            assertMerges(false, unit, other);
        }

        // A dense node says where its first child is. It is made to say that this is the leaf that the child leads to.
        byte[][] children = new byte[255][];
        Arrays.fill(children, leaf);
        children[0] = new byte[]{ 7, 1, 5, (byte) OnDiskWriteNodeType.CHAIN_BITS };
        unit = node(children);
        assertMerges(true, unit, other);
        int first = unit.length - 1 - 2 * 2;
        assertEquals(0, unit[first] | unit[first + 1]);
        unit[first] = 2;
        assertMerges(false, unit, other);

        // bitmap and dense nodes that have no children
        byte[] bitmap = new byte[33];
        bitmap[32] = (byte) 0xE0;
        assertMerges(false, bitmap, other);
        byte[] dense = new byte[257];
        Arrays.fill(dense, (byte) 0xFF);
        dense[256] = (byte) 0xE8;
        assertMerges(false, dense, other);

        // What is below content that others have as well is only copied if it is a node with children in the piece.
        unit = store(new TreeMap<>(Map.of(key(1), new byte[]{ 7 }, key(1, 1), new byte[]{ 7 }, key(1, 2), new byte[]{ 7 })));
        other = store(new TreeMap<>(Map.of(key(1), new byte[]{ 7 })));
        assertMerges(true, unit, other);
        // a sparse node, whose code is replaced by the one of a bitmap node
        int below = ByteBufferUtil.bytesToHex(ByteBuffer.wrap(unit)).lastIndexOf("020180") / 2 + 2;
        assertEquals((byte) 0x80, unit[below]);
        unit[below] = (byte) 0xE0;
        assertMerges(false, unit, other);
        unit[below] = (byte) 0x80;
        // the pointer to its second child
        assertEquals(2, unit[below - 3]);
        unit[below - 3] = 4;
        assertMerges(false, unit, other);
    }

    /// Distances that are too large give an error, and do not lead to nodes that have been visited.
    @Test
    public void testNodesThatLeadForward() throws IOException
    {
        // a sparse node with two children and pointers of four bytes, the second of which is the node itself
        byte[] nodeToItself = { 7, 1, (byte) (2 - 9), -1, -1, -1, 2, 1, (byte) 0x83 };
        assertMerges(false, nodeToItself, nodeToItself);
        // content with a length of 2^32 - 8 between a chain node and what it leads to, which is the chain node
        byte content = (byte) (OnDiskWriteNodeType.PREFIX_BITS | OnDiskWriteNodeType.PREFIX_HAS_DESCENT_CONTENT | OnDiskWriteNodeType.PREFIX_HAS_CHILD);
        byte[] chainToItself = { -8, -1, -1, -1, (byte) 0xF0, content, 1, (byte) OnDiskWriteNodeType.CHAIN_BITS };
        assertMerges(false, chainToItself, chainToItself);
    }

    private static void assertMerges(boolean valid, byte[] unit, byte[] other) throws IOException
    {
        for (byte[][] units : new byte[][][]{ { unit, other }, { other, unit } })
        {
            BytesMerger merger = new BytesMerger();
            merger.start(2);
            if (valid)
                assertSame(merge(read(units[0]), read(units[1])), read(mergeStored(merger, PAGE_SIZE, units)));
            else
                assertThatThrownBy(() -> mergeStored(merger, PAGE_SIZE, units)).isInstanceOf(UncheckedIOException.class)
                                                                               .hasMessageContaining("Corrupt");
        }
    }

    /// The stored form of a node which has the given ones as its children, with the transitions 1, 2 and so on.
    private static byte[] node(byte[]... children) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            long[] positions = new long[children.length];
            byte[] transitions = new byte[children.length];
            for (int i = 0; i < children.length; ++i)
            {
                // the last one is written first
                int child = children.length - 1 - i;
                out.write(children[child]);
                positions[i] = out.position();
                transitions[i] = (byte) (child + 1);
            }
            OnDiskWriteNodeType.selectChildrenType(out.position() - positions[0], children.length)
                               .writeChildren(out, positions, transitions, children.length, out.position());
            return out.toByteArray();
        }
    }

    /// The numbers that the subclasses read and write.
    @Test
    public void testVInts() throws IOException
    {
        byte[] bytes = new byte[64];
        Random rand = new Random(1);
        for (int bits = 0; bits <= 64; ++bits)
            for (int i = 0; i < 100; ++i)
            {
                long value = bits == 0 ? 0 : rand.nextLong() >>> (64 - bits);
                if (i == 0 && bits > 0)
                    value = -1L >>> (64 - bits);
                rand.nextBytes(bytes);
                int start = rand.nextInt(40);
                int length = StoredBranchMerger.writeUnsignedVInt(bytes, start, value);
                assertEquals(VIntCoding.computeUnsignedVIntSize(value), length);
                assertEquals(length, StoredBranchMerger.vintLength(bytes, start));
                assertEquals(value, StoredBranchMerger.unsignedVInt(bytes, start));
                try (DataOutputBuffer out = new DataOutputBuffer())
                {
                    out.writeUnsignedVInt(value);
                    assertArrayEquals(out.toByteArray(), Arrays.copyOfRange(bytes, start, start + length));
                }
            }
    }

    @Test
    public void testCopyFew()
    {
        Random rand = new Random(1);
        byte[] from = new byte[100];
        rand.nextBytes(from);
        for (int length = 0; length <= 50; ++length)
        {
            byte[] to = new byte[100];
            StoredBranchMerger.copyFew(from, 13, to, 27, length);
            assertArrayEquals(Arrays.copyOfRange(from, 13, 13 + length), Arrays.copyOfRange(to, 27, 27 + length));
            // It can write a little more, but nothing before the place that it is given.
            assertArrayEquals(new byte[27], Arrays.copyOf(to, 27));
            assertArrayEquals(new byte[100 - 27 - length - StoredBranchMerger.SLACK], Arrays.copyOfRange(to, 27 + length + StoredBranchMerger.SLACK, 100));
        }
    }
}
