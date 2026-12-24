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

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.io.util.DataOutputStreamPlus;
import org.apache.cassandra.utils.BloomCalculations;
import org.apache.cassandra.utils.BloomFilter;
import org.apache.cassandra.utils.IFilter;
import org.apache.cassandra.utils.concurrent.Ref;
import org.apache.cassandra.utils.obs.IBitSet;

/// The bloom filter of an sstable of the trie format whose partitioner has tokens that are longs: a filter of the
/// tokens of the partitions and not of their keys. It answers the same question, with the false positives of the
/// partitions that share a token with one of the sstable on top of its own.
///
/// The token is the beginning of the path of a partition in the trie (see [#TOKEN_END]), so such a filter can be
/// given the partitions of a branch of a trie without any of their keys being put together, which a filter of keys
/// needs: this is what lets a compaction take whole partitions in the form that they are stored in for a table that
/// has a filter.
///
/// The bits of a token are all in one block of [#BLOCK_BITS] bits, the size of a line of the processor's cache,
/// which one hash of the token selects and another gives the positions in. Adding a token and looking one up thus
/// reads one place in memory, where the filter of the other formats reads one for every bit and divides to find
/// it; when partitions are taken as they are stored, giving their tokens to the filter is most of what is done
/// for them.
/// The price is that the blocks are not equally full, and the chance of a false positive is higher than that of a
/// filter of the same size without blocks. To make up for it the filter is made for a lower chance than the table
/// asks for (see [#chanceToMakeFor]). A filter of fewer than [#MIN_BLOCKS] blocks, which is in the cache as a
/// whole, has no blocks: too few of them can be far from equally full.
///
/// The tokens that are added are set a batch at a time ([#BATCH]): the blocks of a batch are all read before any
/// is written, so that the processor fetches many of them at once. A compaction that takes partitions as they are
/// stored moves so much data through the caches between its additions that every block is otherwise fetched from
/// memory by itself, which was most of the time of such a compaction.
///
/// The filter component has a bloom filter in the form of the other formats, whose bits and number of hashes this
/// uses, but they are not set as that filter sets them, so it can only be used through this class.
final class TokenFilter implements IFilter
{
    /// The length of the beginning of the path of a partition that has its token: the separator that precedes the
    /// first component of a key, and the 8 bytes of the token.
    static final int TOKEN_END = 1 + Long.BYTES;

    private static final int BLOCK_SHIFT = 9;
    /// The size of a block in bits.
    static final int BLOCK_BITS = 1 << BLOCK_SHIFT;
    /// The number of positions in a block that one hash gives, each from bits of its own.
    private static final int POSITIONS_PER_HASH = Long.SIZE / BLOCK_SHIFT;
    /// The least number of blocks that a filter is divided into.
    static final int MIN_BLOCKS = 64;

    /// What holds the bits, and loads and saves them.
    private final BloomFilter filter;
    private final IBitSet bits;
    private final int hashCount;
    /// The number of tokens that are set together.
    private static final int BATCH = 256;
    /// The tokens that have been added and are not set yet, and the first bits of their blocks. A filter that is
    /// only read has none.
    private long[] pendingTokens;
    private long[] pendingBlocks;
    private int pending;
    /// Something that depends on what was read of the blocks of a batch, so that it is read.
    private long fetched;

    /// The number of blocks, 0 if the filter is not divided into blocks. What is left of the bits after the last
    /// whole block is not used.
    private final long blocks;
    /// The number of bits.
    private final long capacity;

    private TokenFilter(BloomFilter filter)
    {
        this.filter = filter;
        this.bits = filter.bitset;
        this.hashCount = filter.hashCount;
        this.capacity = bits.capacity();
        long wholeBlocks = capacity >>> BLOCK_SHIFT;
        this.blocks = wholeBlocks >= MIN_BLOCKS ? wholeBlocks : 0;
        // The block of a token is found by a multiplication that must not overflow.
        if (blocks >= 1L << 31)
            throw new IllegalArgumentException("A filter of " + capacity + " bits is too large");
    }

    /// Whether the sstables of tables with the given partitioner have filters of tokens. If not, they have filters
    /// of keys, as the sstables of the other formats do.
    static boolean isUsedWith(IPartitioner partitioner)
    {
        return partitioner.getMinimumToken() instanceof Murmur3Partitioner.LongToken;
    }

    /// The filter that an sstable of a table with the given partitioner uses, given the one that is made for it or
    /// loaded from its component: a filter of tokens over it where such filters are used, if it is a filter at all
    /// (one that passes everything is given back as it is, so that it can be told by its identity).
    static IFilter over(IFilter filter, IPartitioner partitioner)
    {
        return filter instanceof BloomFilter && isUsedWith(partitioner) ? new TokenFilter((BloomFilter) filter) : filter;
    }

    /// The chance of a false positive that a bloom filter of the other formats is to be sized for, so that a
    /// filter of tokens with its bits has no more than the given chance. With this factor it was measured to have
    /// 0.5 to 0.9 times the given chance for chances from 0.1 to 0.001, and takes one bit per partition more than
    /// a filter of the other formats. A chance that is close to the lowest one that a filter can be made for is
    /// not met.
    static double chanceToMakeFor(double chance)
    {
        return chance < 1 ? Math.max(chance * 0.6, Math.min(chance, BloomCalculations.minSupportedBloomFilterFpChance())) : chance;
    }

    /// The token at the beginning of the given path of a partition, which must have at least [#TOKEN_END] bytes.
    static long token(byte[] path)
    {
        long value = 0;
        for (int i = 1; i < TOKEN_END; ++i)
            value = (value << 8) | (path[i] & 0xFF);
        // The first bit is flipped to make the bytes compare as the signed values do.
        return value ^ Long.MIN_VALUE;
    }

    private static long token(FilterKey key)
    {
        return ((DecoratedKey) key).getToken().getLongValue();
    }

    /// A hash of the given token for what estimates the number of keys of sstables, which then counts tokens.
    static long estimatorHash(long token)
    {
        return mix(token);
    }

    /// The first bit of the block of a token, given the first hash of the token.
    private long blockStart(long hash)
    {
        return (((hash >>> 32) * blocks) >>> 32) << BLOCK_SHIFT;
    }

    /// Adds a token. A filter is added to by one thread at a time, and is not asked about tokens by another while
    /// it is.
    void addToken(long token)
    {
        if (blocks == 0)
        {
            // The tokens need not be hashes themselves: a partitioner can be given the tokens to use.
            long first = mix(token);
            long second = mix(token + 0x9E3779B97F4A7C15L);
            for (int i = 0; i < hashCount; ++i)
                bits.set(Long.remainderUnsigned(mix(first + i * second), capacity));
            return;
        }

        if (pendingTokens == null)
        {
            pendingTokens = new long[BATCH];
            pendingBlocks = new long[BATCH];
        }
        pendingTokens[pending++] = token;
        if (pending == BATCH)
            setPending();
    }

    /// Sets the bits of the tokens that have been added since this was last done.
    private void setPending()
    {
        int count = pending;
        if (count == 0)
            return;
        pending = 0;

        long[] tokens = pendingTokens;
        long[] blockStarts = pendingBlocks;
        long read = 0;
        for (int i = 0; i < count; ++i)
        {
            long blockStart = blockStart(mix(tokens[i]));
            blockStarts[i] = blockStart;
            if (bits.get(blockStart))
                ++read;
        }
        fetched += read;

        for (int i = 0; i < count; ++i)
        {
            long blockStart = blockStarts[i];
            long second = mix(tokens[i] + 0x9E3779B97F4A7C15L);
            long positions = second;
            for (int h = 0; h < hashCount; ++h)
            {
                if (h > 0 && h % POSITIONS_PER_HASH == 0)
                    positions = second = mix(second + h);
                bits.set(blockStart + (positions & (BLOCK_BITS - 1)));
                positions >>>= BLOCK_SHIFT;
            }
        }
    }

    boolean isPresent(long token)
    {
        if (pending > 0)
            setPending();
        long first = mix(token);
        long second = mix(token + 0x9E3779B97F4A7C15L);
        if (blocks == 0)
        {
            for (int i = 0; i < hashCount; ++i)
                if (!bits.get(Long.remainderUnsigned(mix(first + i * second), capacity)))
                    return false;
            return true;
        }

        long blockStart = blockStart(first);
        long positions = second;
        for (int i = 0; i < hashCount; ++i)
        {
            if (i > 0 && i % POSITIONS_PER_HASH == 0)
                positions = second = mix(second + i);
            if (!bits.get(blockStart + (positions & (BLOCK_BITS - 1))))
                return false;
            positions >>>= BLOCK_SHIFT;
        }
        return true;
    }

    /// The finalizer of MurmurHash3.
    private static long mix(long k)
    {
        k ^= k >>> 33;
        k *= 0xff51afd7ed558ccdL;
        k ^= k >>> 33;
        k *= 0xc4ceb9fe1a85ec53L;
        k ^= k >>> 33;
        return k;
    }

    @Override
    public void add(FilterKey key)
    {
        addToken(token(key));
    }

    @Override
    public boolean isPresent(FilterKey key)
    {
        return isPresent(token(key));
    }

    @Override
    public void clear()
    {
        pending = 0;
        filter.clear();
    }

    @Override
    public long serializedSize(boolean oldSerializationFormat)
    {
        return filter.serializedSize(oldSerializationFormat);
    }

    @Override
    public void serialize(DataOutputStreamPlus out, boolean oldSerializationFormat) throws IOException
    {
        setPending();
        filter.serialize(out, oldSerializationFormat);
    }

    @Override
    public void close()
    {
        filter.close();
    }

    @Override
    public Throwable close(Throwable accumulate)
    {
        return filter.close(accumulate);
    }

    @Override
    public void addTo(Ref.IdentityCollection identities)
    {
        filter.addTo(identities);
    }

    @Override
    public IFilter sharedCopy()
    {
        setPending();
        return new TokenFilter((BloomFilter) filter.sharedCopy());
    }

    @Override
    public long offHeapSize()
    {
        return filter.offHeapSize();
    }

    @Override
    public boolean isInformative()
    {
        return filter.isInformative();
    }

    @Override
    public boolean isSerializable()
    {
        return filter.isSerializable();
    }

    @Override
    public String toString()
    {
        return "TokenFilter(" + filter + ')';
    }
}
