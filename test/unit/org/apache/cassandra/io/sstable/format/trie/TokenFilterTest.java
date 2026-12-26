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

package org.apache.cassandra.io.sstable.format.trie;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.dht.ByteOrderedPartitioner;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.utils.BloomCalculations;
import org.apache.cassandra.utils.BloomFilter;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.IFilter;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class TokenFilterTest
{
    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    interface Tokens
    {
        long token(int index);
    }

    /// The given number of the given tokens, in their order.
    static long[] sorted(int count, Tokens tokens)
    {
        long[] sorted = new long[count];
        for (int i = 0; i < count; ++i)
            sorted[i] = tokens.token(i);
        Arrays.sort(sorted);
        return sorted;
    }

    static TokenFilter make(long[] sortedTokens, double chance) throws IOException
    {
        try (TokenFilter.Builder builder = new TokenFilter.Builder(chance, true, null))
        {
            for (long token : sortedTokens)
                builder.add(token);
            return builder.build();
        }
    }

    /// The share of `others` tokens that the filter does not have and passes; it must have all of the given ones.
    private static double falsePositives(TokenFilter filter, long[] added, int others, Tokens notAdded)
    {
        for (int i = 0; i < added.length; ++i)
            assertTrue("Token " + i + " of " + added.length, filter.isPresent(added[i]));

        int passed = 0;
        for (int i = 0; i < others; ++i)
            if (filter.isPresent(notAdded.token(i)))
                ++passed;
        return (double) passed / others;
    }

    static long hashed(long seed, int index)
    {
        // what java.util.SplittableRandom makes of a counter
        long z = seed + (index + 1) * 0x9E3779B97F4A7C15L;
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        return z ^ (z >>> 31);
    }

    /// A filter has the tokens that it is given, and passes no more of the others than the chance it is made for,
    /// whatever its size: with one lane that has no blocks, with one that has, and with several.
    @Test
    public void testFalsePositives() throws IOException
    {
        for (double chance : new double[]{ 0.1, 0.01, 0.001 })
            for (int count : new int[]{ 1, 7, 50, 1000, 30_000, TokenFilter.LANE_TOKENS, TokenFilter.LANE_TOKENS + 1, 400_000 })
            {
                long[] tokens = sorted(count, i -> hashed(1, i));
                try (TokenFilter filter = make(tokens, chance))
                {
                    assertEquals(count, filter.tokens);
                    int others = 400_000;
                    double passed = falsePositives(filter, tokens, others, i -> hashed(2, i));
                    // The smallest filters have a few bits more than their tokens need. A token outside of the
                    // ones of the filter is not passed, which leaves the small ones with fewer still.
                    assertThat(passed).as("Chance %s, %d tokens", chance, count).isLessThanOrEqualTo(chance * 1.05);
                    if (count >= 30_000)
                        assertThat(passed).as("Chance %s, %d tokens", chance, count).isGreaterThan(chance * 0.3);
                }
            }
    }

    /// The tokens need not be hashes: consecutive ones, and ones that differ in their highest bits only, are told
    /// apart as well.
    @Test
    public void testTokensThatAreNotHashes() throws IOException
    {
        int count = 200_000;
        // every second one of consecutive tokens, so that the ones that are asked about are among them
        long[] even = sorted(count, i -> 2L * i);
        try (TokenFilter filter = make(even, 0.01))
        {
            assertThat(falsePositives(filter, even, count, i -> 2L * i + 1)).isLessThanOrEqualTo(0.0105);
        }
        long[] high = sorted(count, i -> (long) 2 * i << 40);
        try (TokenFilter filter = make(high, 0.01))
        {
            assertThat(falsePositives(filter, high, count, i -> (long) (2 * i + 1) << 40)).isLessThanOrEqualTo(0.0105);
        }
        // negative ones as well, i.e. the first half of the tokens
        long[] negative = sorted(count, i -> Long.MIN_VALUE + 2L * i);
        try (TokenFilter filter = make(negative, 0.01))
        {
            assertThat(falsePositives(filter, negative, count, i -> Long.MIN_VALUE + 2L * i + 1)).isLessThanOrEqualTo(0.0105);
        }
    }

    /// An sstable has the tokens of the ranges that its node owns: many tokens in a few stretches, and nothing
    /// between them. The lanes do not depend on where the tokens are, so the chance is the same for the tokens that
    /// are asked about inside the stretches, and the tokens between them are found in the lanes around them.
    @Test
    public void testTokensInStretches() throws IOException
    {
        Random rand = new Random(5);
        int stretches = 40;
        int inStretch = 10_000;
        long width = 1L << 44;
        long[] starts = new long[stretches];
        for (int i = 0; i < stretches; ++i)
            starts[i] = rand.nextLong() & -width;

        long[] tokens = sorted(stretches * inStretch, i -> starts[i % stretches] + (hashed(7, i) & (width - 1) & ~1L));
        try (TokenFilter filter = make(tokens, 0.01))
        {
            // tokens of the same stretches that the filter was not given: the odd ones
            double passedInside = falsePositives(filter, tokens, 400_000, i -> starts[i % stretches] + (hashed(8, i) & (width - 1) | 1L));
            assertThat(passedInside).isLessThanOrEqualTo(0.0105).isGreaterThan(0.003);
            // tokens anywhere, nearly all of which are between the stretches
            double passedAnywhere = falsePositives(filter, tokens, 400_000, i -> hashed(9, i) | 1L);
            assertThat(passedAnywhere).isLessThanOrEqualTo(0.0105);
        }
    }

    /// The first and the last token of every lane are found, and the ones around them are not passed more often
    /// than others; the first and last of all tokens are the ends of what the filter passes.
    @Test
    public void testEndsOfLanes() throws IOException
    {
        int count = 5 * TokenFilter.LANE_TOKENS + 17;
        long[] tokens = sorted(count, i -> hashed(11, i) & ~1L);
        try (TokenFilter filter = make(tokens, 0.001))
        {
            int passed = 0;
            for (int lane = 0; lane <= 5; ++lane)
                for (int i = Math.max(0, lane * TokenFilter.LANE_TOKENS - 3); i < Math.min(count, lane * TokenFilter.LANE_TOKENS + 3); ++i)
                {
                    assertTrue(filter.isPresent(tokens[i]));
                    if (filter.isPresent(tokens[i] + 1))
                        ++passed;
                }
            assertThat(passed).isLessThanOrEqualTo(1);
            assertFalse(filter.isPresent(tokens[0] - 2));
            assertFalse(filter.isPresent(tokens[count - 1] + 2));
            assertFalse(filter.isPresent(Long.MIN_VALUE));
            assertFalse(filter.isPresent(Long.MAX_VALUE));
        }

        // all tokens there are, from the first to the last
        long[] ends = { Long.MIN_VALUE, -1, 0, Long.MAX_VALUE };
        try (TokenFilter filter = make(ends, 0.01))
        {
            for (long token : ends)
                assertTrue(filter.isPresent(token));
            assertEquals(4, filter.tokens);
        }

        try (TokenFilter none = make(new long[0], 0.01))
        {
            assertEquals(0, none.tokens);
            assertFalse(none.isPresent(0));
            assertFalse(none.isPresent(Long.MIN_VALUE));
            assertTrue(none.isInformative());
        }
    }

    /// The tokens are given in their order; one that is given again is taken once.
    @Test
    public void testOrder() throws IOException
    {
        try (TokenFilter.Builder builder = new TokenFilter.Builder(0.01, true, null))
        {
            builder.add(-5);
            builder.add(-5);
            builder.add(3);
            builder.add(3);
            assertEquals(2, builder.tokens());
            assertThatThrownBy(() -> builder.add(2)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> builder.add(-6)).isInstanceOf(IllegalArgumentException.class);
            builder.add(4);
            try (TokenFilter filter = builder.build())
            {
                assertEquals(3, filter.tokens);
                assertTrue(filter.isPresent(-5));
                assertTrue(filter.isPresent(3));
                assertTrue(filter.isPresent(4));
                assertThatThrownBy(() -> filter.add(Murmur3Partitioner.instance.decorateKey(ByteBufferUtil.bytes("key"))))
                    .isInstanceOf(UnsupportedOperationException.class);
            }
        }
    }

    /// The filter is asked about keys, of which it takes the token, which is what the path of the partition in the
    /// trie begins with.
    @Test
    public void testKeys() throws IOException
    {
        int count = 5000;
        DecoratedKey[] keys = new DecoratedKey[2 * count];
        for (int i = 0; i < keys.length; ++i)
        {
            keys[i] = Murmur3Partitioner.instance.decorateKey(ByteBufferUtil.bytes("key" + i));
            byte[] path = ByteSourceInverse.readBytes(keys[i].asComparableBytes(TrieBackedPartition.BYTE_COMPARABLE_VERSION));
            assertEquals(keys[i].getToken().getLongValue(), TokenFilter.token(path));
        }
        try (TokenFilter filter = make(sorted(count, i -> keys[i].getToken().getLongValue()), 0.01))
        {
            int passed = 0;
            for (int i = 0; i < 2 * count; ++i)
            {
                if (i < count)
                    assertTrue(filter.isPresent(keys[i]));
                else if (filter.isPresent(keys[i]))
                    ++passed;
            }
            assertThat(passed).isLessThan(count / 50);
        }
    }

    /// A filter is saved and loaded with its lanes, a copy shares its memory, and the memory is counted as that of
    /// bloom filters for as long as one of them is open.
    @Test
    public void testSavedAndShared() throws IOException
    {
        long before = BloomFilter.memoryLimiter.memoryAllocated();
        for (int count : new int[]{ 0, 1, 20_000, 3 * TokenFilter.LANE_TOKENS + 5 })
        {
            long[] tokens = sorted(count, i -> hashed(3, i));
            try (TokenFilter filter = make(tokens, 0.01);
                 DataOutputBuffer out = new DataOutputBuffer())
            {
                assertTrue(filter.isInformative());
                assertTrue(filter.isSerializable());
                assertEquals(before + filter.offHeapSize(), BloomFilter.memoryLimiter.memoryAllocated());

                filter.serialize(out, false);
                assertEquals(filter.serializedSize(false), out.getLength());
                TokenFilter read;
                try (DataInputBuffer in = new DataInputBuffer(out.toByteArray()))
                {
                    read = TokenFilter.deserialize(in, out.getLength());
                }
                try (IFilter closed = read;
                     TokenFilter copy = (TokenFilter) read.sharedCopy())
                {
                    assertEquals(filter.offHeapSize(), read.offHeapSize());
                    assertEquals(count, read.tokens);
                    assertEquals(before + 2 * filter.offHeapSize(), BloomFilter.memoryLimiter.memoryAllocated());
                    int passed = 0;
                    for (int i = 0; i < count; ++i)
                    {
                        assertTrue(read.isPresent(tokens[i]));
                        assertTrue(copy.isPresent(tokens[i]));
                        assertEquals(filter.isPresent(hashed(4, i)), read.isPresent(hashed(4, i)));
                        if (copy.isPresent(hashed(4, i)))
                            ++passed;
                    }
                    assertThat(passed).isLessThanOrEqualTo(count / 80);
                }

                // what is not a filter of tokens, not all of one, or not what was written, is refused
                byte[] bytes = out.toByteArray();
                for (int length : new int[]{ 0, 7, 20, bytes.length - 1 })
                {
                    if (length >= bytes.length)
                        continue;
                    assertThatThrownBy(() -> TokenFilter.deserialize(new DataInputBuffer(Arrays.copyOf(bytes, length)), length))
                        .isInstanceOf(IOException.class);
                }
                Random rand = new Random(count);
                for (int round = 0; round < 60; ++round)
                {
                    int position = round < 40 ? Math.min(round, bytes.length - 1) : rand.nextInt(bytes.length);
                    int bit = 1 << rand.nextInt(8);
                    bytes[position] ^= bit;
                    assertThatThrownBy(() -> TokenFilter.deserialize(new DataInputBuffer(bytes), bytes.length))
                        .as("Byte %d of %d changed", position, bytes.length).isInstanceOf(IOException.class);
                    bytes[position] ^= bit;
                }
                TokenFilter.deserialize(new DataInputBuffer(bytes), bytes.length).close();
            }
        }
        assertEquals(before, BloomFilter.memoryLimiter.memoryAllocated());
    }

    /// The tokens of every lane are given to what is to write them down, whether the filter was given them one by one
    /// or several at a time.
    @Test
    public void testLanesGiven() throws IOException
    {
        int count = 2 * TokenFilter.LANE_TOKENS + 100;
        long[] tokens = sorted(count, i -> hashed(15, i));
        Random rand = new Random(15);
        for (int longest : new int[]{ 0, 1, 500, 3 * TokenFilter.LANE_TOKENS })
        {
            long[] given = new long[count];
            List<Integer> lanes = new ArrayList<>();
            int[] total = new int[1];
            try (TokenFilter.Builder builder = new TokenFilter.Builder(0.01, true, (lane, laneCount) -> {
                System.arraycopy(lane, 0, given, total[0], laneCount);
                total[0] += laneCount;
                lanes.add(laneCount);
            }))
            {
                for (int i = 0; i < count; )
                {
                    if (longest == 0 || rand.nextInt(3) == 0)
                    {
                        builder.add(tokens[i++]);
                        continue;
                    }
                    // from the last one that was given on, now and then, which is taken once
                    int end = Math.min(count, i + rand.nextInt(longest + 1));
                    builder.add(tokens, i > 0 && rand.nextBoolean() ? i - 1 : i, end);
                    i = Math.max(i, end);
                    assertEquals(i, builder.tokens());
                }
                assertThatThrownBy(() -> builder.add(tokens, 0, 5)).isInstanceOf(IllegalArgumentException.class);
                try (TokenFilter filter = builder.build())
                {
                    assertEquals(count, filter.tokens);
                    for (long token : tokens)
                        assertTrue(filter.isPresent(token));
                }
            }
            assertEquals(List.of(TokenFilter.LANE_TOKENS, TokenFilter.LANE_TOKENS, 100), lanes);
            assertArrayEquals(tokens, given);
        }
    }

    /// Only the sstables of a table whose tokens are longs have filters of tokens.
    @Test
    public void testWhereUsed()
    {
        assertTrue(TokenFilter.isUsedWith(Murmur3Partitioner.instance));
        assertFalse(TokenFilter.isUsedWith(ByteOrderedPartitioner.instance));
        assertEquals(1.0, TokenFilter.chanceToMakeFor(1.0), 0);
        assertThat(TokenFilter.chanceToMakeFor(0.01)).isLessThan(0.01);

        // A filter can be made for the lowest chance that a table can ask for.
        double lowest = Math.nextUp(BloomCalculations.minSupportedBloomFilterFpChance());
        assertThat(TokenFilter.chanceToMakeFor(lowest)).isGreaterThanOrEqualTo(BloomCalculations.minSupportedBloomFilterFpChance());
    }
}
