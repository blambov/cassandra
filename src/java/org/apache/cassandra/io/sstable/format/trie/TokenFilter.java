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

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.zip.CRC32;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.DataOutputStreamPlus;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileInputStreamPlus;
import org.apache.cassandra.io.util.Memory;
import org.apache.cassandra.utils.BloomCalculations;
import org.apache.cassandra.utils.BloomFilter;
import org.apache.cassandra.utils.IFilter;
import org.apache.cassandra.utils.concurrent.WrappedSharedCloseable;
import org.apache.cassandra.utils.obs.MemoryLimiter;

/// The bloom filter of an sstable of the trie format whose partitioner has tokens that are longs: a filter of the
/// tokens of the partitions and not of their keys. It answers the same question, with the false positives of the
/// partitions that share a token with one of the sstable on top of its own.
///
/// The token is the beginning of the path of a partition in the trie (see [#TOKEN_END]), and the filter follows the
/// order of the tokens: it is made of _lanes_, each a bloom filter of [#LANE_TOKENS] tokens that follow each other
/// (the last one of fewer). A lane takes what a filter of that many tokens does, whatever the sstable has in all,
/// so a filter is made lane by lane from tokens that are given in their order, with no need to know how many there
/// will be, and what is in memory while a lane is filled is that lane. This is what lets the filter of what a
/// compaction writes be made from the tokens of what it reads, which the sstables keep in that order
/// ([StoredTokens]), in the place of the partitions themselves: the ones that a compaction takes in the form that
/// they are stored in need not show their keys (see [StoredTokens.Section] for what it has to tell).
///
/// Inside a lane the bits of a token are all in one block of [#BLOCK_BITS] bits, the size of a line of the
/// processor's cache, which a hash of the token selects and another arrangement of the same hash gives the
/// positions in. Looking a token up thus reads one place in memory, after the lane is found among the first tokens
/// of the lanes, which are few. The price is that the blocks are not equally full, and the chance of a false
/// positive is higher than that of a filter of the same size without blocks. To make up for it the filter is made
/// for a lower chance than the table asks for (see [#chanceToMakeFor]). A lane of fewer than [#MIN_BLOCKS] blocks
/// has no blocks: too few of them can be far from equally full.
final class TokenFilter extends WrappedSharedCloseable implements IFilter
{
    /// The length of the beginning of the path of a partition that has its token: the separator that precedes the
    /// first component of a key, and the 8 bytes of the token.
    static final int TOKEN_END = 1 + Long.BYTES;

    /// The number of tokens of a lane, of all lanes but the last.
    static final int LANE_TOKENS = 1 << 16;

    private static final int BLOCK_SHIFT = 9;
    /// The size of a block in bits.
    static final int BLOCK_BITS = 1 << BLOCK_SHIFT;
    /// The number of positions in a block that one hash gives, each from bits of its own.
    private static final int POSITIONS_PER_HASH = Long.SIZE / BLOCK_SHIFT;
    /// The least number of blocks that a lane is divided into.
    static final int MIN_BLOCKS = 64;
    /// The bits that a lane without blocks has on top of the ones of its tokens, as the filters of the other formats.
    private static final int EXCESS_BITS = 20;

    private static final long MAGIC = 0x544F4B46494C5431L;

    private final int hashCount;
    private final int bitsPerToken;
    /// The number of tokens that the filter was made of.
    final long tokens;

    private final Lanes lanes;
    /// The first token of every lane, and the last token of the filter.
    private final long[] firstTokens;
    private final long lastToken;

    private TokenFilter(int hashCount, int bitsPerToken, long tokens, Lanes lanes, long lastToken)
    {
        super(lanes);
        this.hashCount = hashCount;
        this.bitsPerToken = bitsPerToken;
        this.tokens = tokens;
        this.lanes = lanes;
        this.firstTokens = Arrays.copyOf(lanes.firstTokens, lanes.count);
        this.lastToken = lastToken;
    }

    private TokenFilter(TokenFilter copy)
    {
        super(copy);
        this.hashCount = copy.hashCount;
        this.bitsPerToken = copy.bitsPerToken;
        this.tokens = copy.tokens;
        this.lanes = copy.lanes;
        this.firstTokens = copy.firstTokens;
        this.lastToken = copy.lastToken;
    }

    /// Whether the sstables of tables with the given partitioner have filters of tokens. If not, they have filters
    /// of keys, as the sstables of the other formats do.
    static boolean isUsedWith(IPartitioner partitioner)
    {
        return partitioner.getMinimumToken() instanceof Murmur3Partitioner.LongToken;
    }

    /// The chance of a false positive that the lanes are to be sized for, as bloom filters of the other formats
    /// are, so that a filter of tokens has no more than the given chance. With this factor it was measured to have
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

    /// The number of blocks of a lane of the given number of bits, 0 if it is not divided into blocks.
    private static int blocksOf(long capacity)
    {
        long wholeBlocks = capacity >>> BLOCK_SHIFT;
        return wholeBlocks >= MIN_BLOCKS ? (int) wholeBlocks : 0;
    }

    /// What gives the positions in a block of a token whose hash is `first`, the first bits of which have given the
    /// block: another arrangement of all bits of the hash.
    private static long second(long first)
    {
        long second = first * 0xC6A4A7935BD1E995L;
        return second ^ (second >>> 31);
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

    boolean isPresent(long token)
    {
        if (firstTokens.length == 0 || token < firstTokens[0] || token > lastToken)
            return false;
        // The last lane that begins at or before the token is the one that has it if the filter does.
        int index = Arrays.binarySearch(firstTokens, token);
        return isPresent(lanes.bits[index >= 0 ? index : -2 - index], hashCount, token);
    }

    private static boolean isPresent(Memory bits, int hashCount, long token)
    {
        // The tokens need not be hashes themselves: a partitioner can be given the tokens to use.
        long first = mix(token);
        long second = second(first);
        long capacity = bits.size() << 3;
        int blocks = blocksOf(capacity);
        if (blocks == 0)
        {
            for (int i = 0; i < hashCount; ++i)
                if (!isSet(bits, Long.remainderUnsigned(mix(first + i * second), capacity)))
                    return false;
            return true;
        }

        long blockStart = (((first >>> 32) * blocks) >>> 32) << BLOCK_SHIFT;
        long positions = second;
        for (int i = 0; i < hashCount; ++i)
        {
            if (i > 0 && i % POSITIONS_PER_HASH == 0)
                positions = second = mix(second + i);
            if (!isSet(bits, blockStart + (positions & (BLOCK_BITS - 1))))
                return false;
            positions >>>= BLOCK_SHIFT;
        }
        return true;
    }

    private static boolean isSet(Memory bits, long index)
    {
        return (bits.getLong((index >>> 6) << 3) & (1L << index)) != 0;
    }

    /// Sets the bits that [#isPresent] looks at for the given token in the words of a lane of the given number of
    /// bits.
    private static void add(long[] words, long capacity, int hashCount, long token)
    {
        long first = mix(token);
        long second = second(first);
        int blocks = blocksOf(capacity);
        if (blocks == 0)
        {
            for (int i = 0; i < hashCount; ++i)
            {
                long index = Long.remainderUnsigned(mix(first + i * second), capacity);
                words[(int) (index >>> 6)] |= 1L << index;
            }
            return;
        }

        int blockStart = (int) (((first >>> 32) * blocks) >>> 32) << BLOCK_SHIFT;
        long positions = second;
        for (int i = 0; i < hashCount; ++i)
        {
            if (i > 0 && i % POSITIONS_PER_HASH == 0)
                positions = second = mix(second + i);
            int index = blockStart + (int) (positions & (BLOCK_BITS - 1));
            words[index >>> 6] |= 1L << index;
            positions >>>= BLOCK_SHIFT;
        }
    }

    @Override
    public void add(FilterKey key)
    {
        throw new UnsupportedOperationException("A filter of tokens is made by its builder, from tokens in their order");
    }

    @Override
    public boolean isPresent(FilterKey key)
    {
        return isPresent(token(key));
    }

    @Override
    public void clear()
    {
        throw new UnsupportedOperationException();
    }

    // The serialized form is a header, a directory of the lanes with the first token, the size and the checksum of
    // the bits of each, a checksum of all this, and the bits of the lanes as they are in memory. A bit that is lost
    // is a partition that reads do not find, and a filter that is not what was written can be made again of the
    // tokens that the sstable keeps.

    private static final int HEADER_BYTES = 3 * Long.BYTES + 4 * Integer.BYTES;
    private static final int LANE_ENTRY_BYTES = Long.BYTES + 2 * Integer.BYTES;

    @Override
    public long serializedSize(boolean oldSerializationFormat)
    {
        return HEADER_BYTES + (long) lanes.count * LANE_ENTRY_BYTES + Integer.BYTES + lanes.bytes();
    }

    @Override
    public void serialize(DataOutputStreamPlus out, boolean oldSerializationFormat) throws IOException
    {
        serialize(out);
    }

    void serialize(DataOutputPlus out) throws IOException
    {
        CRC32 crc = new CRC32();
        int laneCount = lanes.count;
        ByteBuffer header = ByteBuffer.allocate(HEADER_BYTES + laneCount * LANE_ENTRY_BYTES + Integer.BYTES);
        header.putLong(MAGIC);
        header.putInt(hashCount);
        header.putInt(bitsPerToken);
        header.putInt(laneCount);
        header.putInt(0);
        header.putLong(tokens);
        header.putLong(lastToken);
        for (int i = 0; i < laneCount; ++i)
        {
            Memory bits = lanes.bits[i];
            crc.reset();
            crc.update(bits.asByteBuffer(0, (int) bits.size()));
            header.putLong(firstTokens[i]);
            header.putInt((int) bits.size());
            header.putInt((int) crc.getValue());
        }
        crc.reset();
        crc.update(header.array(), 0, header.position());
        header.putInt((int) crc.getValue());
        out.write(header.array());
        for (int i = 0; i < laneCount; ++i)
            out.write(lanes.bits[i].asByteBuffer(0, (int) lanes.bits[i].size()));
    }

    /// The filter that the filter component of the given sstable has, null if there is no such component. One that is
    /// empty is taken not to be there: no filter is written like this, and what was interrupted as it was written
    /// can be left like this.
    static IFilter loadComponent(Descriptor descriptor) throws IOException
    {
        File file = descriptor.fileFor(SSTableFormat.Components.FILTER);
        if (!file.exists() || file.length() == 0)
            return null;
        try
        {
            return load(file);
        }
        catch (IOException e)
        {
            throw new IOException("Failed to load the filter of tokens of " + descriptor.baseFile(), e);
        }
    }

    /// Makes the filter of the tokens that the given file has ([StoredTokens]), for the given chance of a false
    /// positive: what the filter of the sstable that the file is of was, or would have been for that chance.
    static TokenFilter ofStoredTokens(File tokens, double chance) throws IOException
    {
        try (StoredTokens.Source source = new StoredTokens.Source(tokens);
             Builder builder = new Builder(chance, true, null))
        {
            source.moveThrough(Long.MAX_VALUE, builder);
            TokenFilter filter = builder.build();
            if (filter == null)
                throw new IOException("Could not make the filter of " + tokens, builder.failure());
            return filter;
        }
    }

    /// The filter that the given file has, which is one that [#serialize] wrote.
    static TokenFilter load(File file) throws IOException
    {
        try (FileInputStreamPlus in = file.newInputStream())
        {
            return deserialize(in, file.length());
        }
    }

    /// Reads a filter of the given number of bytes, which must be what was written.
    static TokenFilter deserialize(DataInputPlus in, long length) throws IOException
    {
        CRC32 crc = new CRC32();
        ByteBuffer header = ByteBuffer.allocate(HEADER_BYTES);
        in.readFully(header.array());
        crc.update(header.array());
        if (header.getLong() != MAGIC)
            throw new IOException("Not a filter of tokens");
        int hashCount = header.getInt();
        int bitsPerToken = header.getInt();
        int laneCount = header.getInt();
        int reserved = header.getInt();
        long tokens = header.getLong();
        long lastToken = header.getLong();
        if (hashCount <= 0 || bitsPerToken <= 0 || reserved != 0 || tokens < 0 || laneCount < 0 || (tokens > 0) != (laneCount > 0)
            || HEADER_BYTES + (long) laneCount * LANE_ENTRY_BYTES + Integer.BYTES > length)
            throw new IOException("Not a filter of tokens that this can read");

        ByteBuffer directory = ByteBuffer.allocate(laneCount * LANE_ENTRY_BYTES);
        in.readFully(directory.array());
        crc.update(directory.array());
        if (in.readInt() != (int) crc.getValue())
            throw new IOException("A filter of tokens that does not begin with what it was written with");

        Lanes lanes = new Lanes(true);
        try
        {
            byte[] bytes = new byte[0];
            for (int i = 0; i < laneCount; ++i)
            {
                long firstToken = directory.getLong();
                int size = directory.getInt();
                int checksum = directory.getInt();
                if (size <= 0 || (size & (Long.BYTES - 1)) != 0 || size > length)
                    throw new IOException("A filter of tokens with a lane that it cannot have");
                if (bytes.length < size)
                    bytes = new byte[size];
                in.readFully(bytes, 0, size);
                crc.reset();
                crc.update(bytes, 0, size);
                if ((int) crc.getValue() != checksum)
                    throw new IOException("Lane " + i + " of a filter of tokens does not have the checksum that it was written with");
                lanes.add(firstToken, size).setBytes(0, bytes, 0, size);
            }
            return new TokenFilter(hashCount, bitsPerToken, tokens, lanes, lastToken);
        }
        catch (Throwable t)
        {
            lanes.close();
            throw t;
        }
    }

    @Override
    public IFilter sharedCopy()
    {
        return new TokenFilter(this);
    }

    @Override
    public long offHeapSize()
    {
        return lanes.bytes();
    }

    @Override
    public boolean isInformative()
    {
        return true;
    }

    @Override
    public boolean isSerializable()
    {
        return true;
    }

    @Override
    public String toString()
    {
        return String.format("TokenFilter(%d tokens in %d lanes, %d hashes, %d bits per token, %d bytes)",
                             tokens, lanes.count, hashCount, bitsPerToken, lanes.bytes());
    }

    /// The memory of the lanes of a filter, which is counted as memory of bloom filters.
    private static final class Lanes implements AutoCloseable
    {
        private final boolean failOnLimit;
        long[] firstTokens = new long[1];
        Memory[] bits = new Memory[1];
        int count;
        private long bytes;

        Lanes(boolean failOnLimit)
        {
            this.failOnLimit = failOnLimit;
        }

        long bytes()
        {
            return bytes;
        }

        /// Adds a lane of the given size, with no bits set.
        Memory add(long firstToken, long size) throws IOException
        {
            try
            {
                BloomFilter.memoryLimiter.increment(size, failOnLimit);
            }
            catch (MemoryLimiter.ReachedMemoryLimitException e)
            {
                throw new IOException(e.getMessage(), e);
            }
            Memory memory;
            try
            {
                memory = Memory.allocate(size);
            }
            catch (Throwable t)
            {
                BloomFilter.memoryLimiter.decrement(size);
                throw t;
            }
            memory.setMemory(0, size, (byte) 0);
            if (count == bits.length)
            {
                firstTokens = Arrays.copyOf(firstTokens, count * 2);
                bits = Arrays.copyOf(bits, count * 2);
            }
            firstTokens[count] = firstToken;
            bits[count++] = memory;
            bytes += size;
            return memory;
        }

        @Override
        public void close()
        {
            for (int i = 0; i < count; ++i)
            {
                bits[i].free();
                bits[i] = null;
            }
            BloomFilter.memoryLimiter.decrement(bytes);
            bytes = 0;
            count = 0;
        }
    }

    /// What is given the tokens of every lane of a filter that is being made, e.g. to write them down.
    interface LaneReceiver
    {
        /// Called when a lane is complete, with its tokens, which are the first `count` of `lane`, in their order.
        void lane(long[] lane, int count) throws IOException;
    }

    /// Makes a filter of the tokens that it is given, which must come in their order. A token that is given more
    /// than once is taken once.
    static final class Builder implements StoredTokens.Receiver, Closeable
    {
        private final int hashCount;
        private final int bitsPerToken;
        private final LaneReceiver receiver;

        private Lanes lanes;
        /// What stopped the lanes from being made, e.g. the limit of the memory of bloom filters, if something did.
        private Throwable failure;
        /// The tokens of the lane that is being filled.
        private long[] lane = new long[64];
        private int inLane;
        /// The bits of the lane that is being made, which are set here before they are put where the filter has
        /// them: a lane fits the caches of the processor.
        private long[] laneWords = new long[0];
        private long tokens;
        private long last;

        /// @param chance the chance of a false positive that the table asks for
        /// @param failOnLimit whether to make no filter if that would take the memory of bloom filters over its limit
        /// @param receiver what is given the tokens of every lane, null if nothing is
        Builder(double chance, boolean failOnLimit, LaneReceiver receiver)
        {
            if (!(chance > 0 && chance < 1))
                throw new IllegalArgumentException("A filter of tokens for a chance of " + chance);
            BloomCalculations.BloomSpecification specification =
                BloomCalculations.computeBloomSpec(BloomCalculations.maxBucketsPerElement(LANE_TOKENS), chanceToMakeFor(chance));
            this.hashCount = specification.K;
            this.bitsPerToken = specification.bucketsPerElement;
            this.receiver = receiver;
            this.lanes = new Lanes(failOnLimit);
        }

        /// The number of different tokens given so far.
        long tokens()
        {
            return tokens;
        }

        /// Whether the given token is the one that was given last. Fails if it is less.
        private boolean isLast(long token)
        {
            if (tokens == 0 || token > last)
                return false;
            if (token < last)
                throw new IllegalArgumentException("Token " + token + " given to a filter after " + last);
            return true;
        }

        @Override
        public void add(long token) throws IOException
        {
            if (isLast(token))
                return;
            if (inLane == lane.length)
                makeRoom(1);
            lane[inLane++] = last = token;
            ++tokens;
        }

        @Override
        public void add(long[] given, int from, int to) throws IOException
        {
            if (from < to && isLast(given[from]))
                ++from;
            if (from == to)
                return;
            last = given[to - 1];
            tokens += to - from;
            while (from < to)
            {
                if (lane.length - inLane < to - from)
                    makeRoom(to - from);
                int count = Math.min(to - from, lane.length - inLane);
                System.arraycopy(given, from, lane, inLane, count);
                inLane += count;
                from += count;
            }
        }

        /// Makes room for at least one more token in the lane, and for the given number of them if a lane has it.
        private void makeRoom(int count) throws IOException
        {
            if (inLane == LANE_TOKENS)
                endLane();
            else if (lane.length < LANE_TOKENS)
                lane = Arrays.copyOf(lane, Math.min(LANE_TOKENS, Math.max(inLane + count, lane.length * 4)));
        }

        private void endLane() throws IOException
        {
            int count = inLane;
            if (count == 0)
                return;
            inLane = 0;
            if (receiver != null)
                receiver.lane(lane, count);
            if (failure != null)
                return;

            long bits = (long) count * bitsPerToken;
            long size = blocksOf(bits + BLOCK_BITS - 1) > 0
                        ? ((bits + BLOCK_BITS - 1) >>> BLOCK_SHIFT) << (BLOCK_SHIFT - 3)
                        : ((bits + EXCESS_BITS + Long.SIZE - 1) >>> 6) << 3;
            Memory memory;
            try
            {
                memory = lanes.add(lane[0], size);
            }
            catch (IOException | OutOfMemoryError e)
            {
                failure = e;
                lanes.close();
                return;
            }
            int wordCount = (int) (size >>> 3);
            if (laneWords.length < wordCount)
                laneWords = new long[wordCount];
            else
                Arrays.fill(laneWords, 0, wordCount, 0);
            long[] words = laneWords;
            for (int i = 0; i < count; ++i)
                TokenFilter.add(words, size << 3, hashCount, lane[i]);
            for (int i = 0; i < wordCount; ++i)
                memory.setLong((long) i << 3, words[i]);
        }

        /// What stopped the filter from being made, null if nothing did. The tokens are still given to the receiver.
        Throwable failure()
        {
            return failure;
        }

        /// The filter of the tokens given, after which nothing more can be; null if it could not be made (see
        /// [#failure]). The filter is to be closed, as well as this.
        TokenFilter build() throws IOException
        {
            endLane();
            if (failure != null)
                return null;
            TokenFilter filter = new TokenFilter(hashCount, bitsPerToken, tokens, lanes, last);
            lanes = null;
            return filter;
        }

        @Override
        public void close()
        {
            if (lanes != null)
                lanes.close();
            lanes = null;
        }
    }
}
