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
import org.apache.cassandra.utils.BloomFilterSerializer;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FilterFactory;
import org.apache.cassandra.utils.IFilter;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class TokenFilterTest
{
    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    private static TokenFilter make(long tokens, double chance)
    {
        return (TokenFilter) TokenFilter.over(FilterFactory.getFilter(tokens, TokenFilter.chanceToMakeFor(chance)), Murmur3Partitioner.instance);
    }

    private interface Tokens
    {
        long token(int index);
    }

    /// The share of `others` tokens that the filter does not have and passes, after it is given `count` tokens,
    /// all of which it must then have.
    private static double falsePositives(TokenFilter filter, int count, Tokens added, int others, Tokens notAdded)
    {
        for (int i = 0; i < count; ++i)
            filter.addToken(added.token(i));
        for (int i = 0; i < count; ++i)
            assertTrue("Token " + i + " of " + count, filter.isPresent(added.token(i)));

        int passed = 0;
        for (int i = 0; i < others; ++i)
            if (filter.isPresent(notAdded.token(i)))
                ++passed;
        return (double) passed / others;
    }

    private static long hashed(long seed, int index)
    {
        // what java.util.SplittableRandom makes of a counter
        long z = seed + (index + 1) * 0x9E3779B97F4A7C15L;
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        return z ^ (z >>> 31);
    }

    /// A filter has the tokens that it is given, and passes no more of the others than the chance it is made for,
    /// whatever its size.
    @Test
    public void testFalsePositives()
    {
        for (double chance : new double[]{ 0.1, 0.01, 0.001 })
            for (int count : new int[]{ 1, 7, 50, 1000, 30_000, 400_000 })
            {
                try (TokenFilter filter = make(count, chance))
                {
                    int others = 400_000;
                    double passed = falsePositives(filter, count, i -> hashed(1, i), others, i -> hashed(2, i));
                    // The smallest filters have a few bits more than their tokens need.
                    assertThat(passed).as("Chance %s, %d tokens", chance, count).isLessThanOrEqualTo(chance * 1.05);
                    if (count >= 30_000)
                        assertThat(passed).as("Chance %s, %d tokens", chance, count).isGreaterThan(chance * 0.3);
                }
            }
    }

    /// The tokens need not be hashes: consecutive ones, and ones that differ in their highest bits only, are told
    /// apart as well.
    @Test
    public void testTokensThatAreNotHashes()
    {
        int count = 200_000;
        try (TokenFilter filter = make(count, 0.01))
        {
            assertThat(falsePositives(filter, count, i -> i, count, i -> count + i)).isLessThanOrEqualTo(0.0105);
        }
        try (TokenFilter filter = make(count, 0.01))
        {
            assertThat(falsePositives(filter, count, i -> (long) i << 40, count, i -> (long) (count + i) << 40)).isLessThanOrEqualTo(0.0105);
        }
    }

    /// The filter is asked about keys, of which it takes the token, which is what the path of the partition in the
    /// trie begins with.
    @Test
    public void testKeys()
    {
        Random rand = new Random(1);
        int count = 5000;
        try (TokenFilter filter = make(count, 0.01))
        {
            for (int i = 0; i < count; ++i)
            {
                DecoratedKey key = Murmur3Partitioner.instance.decorateKey(ByteBufferUtil.bytes("key" + i));
                byte[] path = ByteSourceInverse.readBytes(key.asComparableBytes(TrieBackedPartition.BYTE_COMPARABLE_VERSION));
                assertEquals(key.getToken().getLongValue(), TokenFilter.token(path));
                if (rand.nextBoolean())
                    filter.add(key);
                else
                    filter.addToken(TokenFilter.token(path));
            }
            int passed = 0;
            for (int i = 0; i < 2 * count; ++i)
            {
                DecoratedKey key = Murmur3Partitioner.instance.decorateKey(ByteBufferUtil.bytes("key" + i));
                if (i < count)
                    assertTrue(filter.isPresent(key));
                else if (filter.isPresent(key))
                    ++passed;
            }
            assertThat(passed).isLessThan(count / 50);
        }
    }

    /// The bits are saved and loaded as the ones of a bloom filter of the other formats, and a copy shares them.
    @Test
    public void testSavedAndShared() throws IOException
    {
        int count = 20_000;
        try (TokenFilter filter = make(count, 0.01);
             DataOutputBuffer out = new DataOutputBuffer())
        {
            for (int i = 0; i < count; ++i)
                filter.addToken(hashed(3, i));
            assertTrue(filter.isInformative());
            assertTrue(filter.isSerializable());

            filter.serialize(out, false);
            assertEquals(filter.serializedSize(false), out.getLength());
            IFilter loaded;
            try (DataInputBuffer in = new DataInputBuffer(out.toByteArray()))
            {
                loaded = BloomFilterSerializer.forVersion(false).deserialize(in);
            }
            assertThat(loaded).isInstanceOf(BloomFilter.class);
            // closing the filter of tokens closes what it is over
            try (TokenFilter read = (TokenFilter) TokenFilter.over(loaded, Murmur3Partitioner.instance);
                 TokenFilter copy = (TokenFilter) read.sharedCopy())
            {
                assertEquals(filter.offHeapSize(), read.offHeapSize());
                int passed = 0;
                for (int i = 0; i < count; ++i)
                {
                    assertTrue(read.isPresent(hashed(3, i)));
                    assertTrue(copy.isPresent(hashed(3, i)));
                    assertEquals(filter.isPresent(hashed(4, i)), read.isPresent(hashed(4, i)));
                    if (copy.isPresent(hashed(4, i)))
                        ++passed;
                }
                assertThat(passed).isLessThan(count / 80);
            }
        }
    }

    /// Only a filter of a table whose tokens are longs is made one of tokens, and one that passes everything is
    /// left as it is.
    @Test
    public void testWhereUsed()
    {
        assertTrue(TokenFilter.isUsedWith(Murmur3Partitioner.instance));
        assertFalse(TokenFilter.isUsedWith(ByteOrderedPartitioner.instance));
        assertSame(FilterFactory.AlwaysPresent, TokenFilter.over(FilterFactory.AlwaysPresent, Murmur3Partitioner.instance));
        assertSame(FilterFactory.AlwaysPresentForLazyLoading, TokenFilter.over(FilterFactory.AlwaysPresentForLazyLoading, Murmur3Partitioner.instance));
        assertSame(null, TokenFilter.over(null, Murmur3Partitioner.instance));
        try (IFilter filter = FilterFactory.getFilter(100, 0.01))
        {
            assertSame(filter, TokenFilter.over(filter, ByteOrderedPartitioner.instance));
        }
        assertEquals(1.0, TokenFilter.chanceToMakeFor(1.0), 0);
        assertThat(TokenFilter.chanceToMakeFor(0.01)).isLessThan(0.01);

        // A filter can be made for the lowest chance that a table can ask for.
        double lowest = Math.nextUp(BloomCalculations.minSupportedBloomFilterFpChance());
        assertThat(TokenFilter.chanceToMakeFor(lowest)).isBetween(BloomCalculations.minSupportedBloomFilterFpChance(), lowest);
        try (TokenFilter filter = make(1000, lowest))
        {
            assertEquals(0, falsePositives(filter, 1000, i -> hashed(5, i), 100_000, i -> hashed(6, i)), 0.0005);
        }
    }
}
