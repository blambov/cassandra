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

package org.apache.cassandra.utils;

import java.io.IOException;
import java.util.Arrays;
import java.util.zip.CRC32;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputStreamPlus;
import org.apache.cassandra.io.util.Memory;
import org.apache.cassandra.utils.concurrent.Ref;
import org.apache.cassandra.utils.concurrent.WrappedSharedCloseable;
import org.apache.cassandra.utils.obs.MemoryLimiter;

/**
 * A quotient filter of the tokens of an sstable's partitions, usable in place of a {@link BloomFilter} with partitioners
 * whose tokens are uniformly distributed longs. Unlike Bloom filters, the filters of several sstables can be merged, and
 * the result can be limited to a range of tokens (see {@link QuotientFilterMerger}).
 * <p>
 * The filter follows the order of the tokens. It consists of lanes, each for up to {@link #LANE_TOKENS} consecutive
 * tokens, which makes it possible to create it from a sorted stream of any length without knowing the number of tokens.
 * <p>
 * <b>Precision.</b> Merging cannot recover information that its sources do not have: if filters only kept what they need
 * for their own false positive rate, every merge would add the rates of its sources. Therefore the serialized form has
 * the first {@link #PRECISION} bits of each token. The ones that are not needed for the false positive rate are in an
 * extension at the end of the file, which is only read by merges and never kept in memory by readers. The rate starts to
 * suffer only when the token space has more than {@code fpChance * 2^PRECISION} partitions.
 * <p>
 * <b>Lanes.</b> A lane is a rank-and-select quotient filter (Pandey et al., "A General-Purpose Counting Filter: Making
 * Every Bit Count", SIGMOD 2017). The range of its tokens is divided evenly among its slots, and each slot's part is
 * divided into cells. A token is stored as the index of its cell, the remainder, ideally in the slot of the token, the
 * quotient. The remainders with the same quotient form a run of consecutive slots. Runs are ordered by quotient, and start
 * at the slot of their quotient or, if that is taken, right after the previous run. Two bits per slot are enough to find
 * them: "occupied" tells if the slot's quotient has a run, "run end" tells if the remainder stored in the slot is the last
 * of its run. The n-th occupied bit corresponds to the n-th run end. To avoid counting from the start, slots are divided
 * in blocks of 64, each with the number of its slots that are taken by runs of quotients of earlier blocks.
 */
public class QuotientFilter extends WrappedSharedCloseable implements IFilter
{
    /**
     * Starts the serialized form, in the place of the hash count of a Bloom filter. As it is negative and followed by the
     * number of 8-byte words that remain (without the extension), code that only knows Bloom filters reads the filter as
     * one that has no hashes to check and thus contains every key.
     */
    static final int SERIALIZATION_MARKER = 0xFF514601;

    /** The number of tokens in a lane, except the last one and ones that had to be split. */
    static final int LANE_TOKENS = 1 << 16;

    /** The number of leading bits of tokens that are kept for merging. */
    public static final int PRECISION = 48;
    static final int UNIT_SHIFT = Long.SIZE - PRECISION;

    static final int HEADER_BYTES = 4 * Integer.BYTES + Long.BYTES;
    static final int LANE_ENTRY_BYTES = 4 * Long.BYTES + 6 * Integer.BYTES;
    /** The checksum of the header and directory, and padding. */
    static final int HEADER_CHECKSUM_BYTES = 2 * Integer.BYTES;

    private static final int FLAG_EXTENSION = 1;

    private final Lane[] lanes;
    private final long[] firstTokens;
    private final boolean mergeable;

    /**
     * @param mergeable whether the file of the filter has the extension
     * @param resources what owns the memory of the lanes, to be closed with the last copy of the filter
     */
    QuotientFilter(Lane[] lanes, boolean mergeable, AutoCloseable... resources)
    {
        super(resources);
        this.lanes = lanes;
        this.mergeable = mergeable;
        this.firstTokens = new long[lanes.length];
        for (int i = 0; i < lanes.length; ++i)
            firstTokens[i] = lanes[i].first;
    }

    private QuotientFilter(QuotientFilter copy)
    {
        super(copy);
        this.lanes = copy.lanes;
        this.mergeable = copy.mergeable;
        this.firstTokens = copy.firstTokens;
    }

    /**
     * Whether quotient filters can be used with the given partitioner: the order of keys must be the order of uniformly
     * distributed longs.
     */
    public static boolean supports(IPartitioner partitioner)
    {
        return partitioner instanceof Murmur3Partitioner;
    }

    static long token(FilterKey key)
    {
        return ((DecoratedKey) key).getToken().getLongValue();
    }

    /**
     * Clears the bits of the token that are beyond the precision of filters, which preserves the order of tokens.
     */
    static long truncate(long token)
    {
        return token & (-1L << UNIT_SHIFT);
    }

    @Override
    public boolean isPresent(FilterKey key)
    {
        return isPresent(token(key));
    }

    boolean isPresent(long token)
    {
        token = truncate(token);
        int index = Arrays.binarySearch(firstTokens, token);
        if (index >= 0)
            return true;
        index = -2 - index;
        return index >= 0 && lanes[index].contains(token);
    }

    @Override
    public void add(FilterKey key)
    {
        throw new UnsupportedOperationException("Quotient filters are created by QuotientFilterBuilder");
    }

    @Override
    public void clear()
    {
        throw new UnsupportedOperationException();
    }

    @Override
    public QuotientFilter sharedCopy()
    {
        return new QuotientFilter(this);
    }

    @Override
    public void addTo(Ref.IdentityCollection identities)
    {
        super.addTo(identities);
        for (Lane lane : lanes)
            identities.add(lane.memory);
    }

    @Override
    public long offHeapSize()
    {
        return laneBytes(lanes, lanes.length);
    }

    long tokenCount()
    {
        return tokenCount(lanes, lanes.length);
    }

    int laneCount()
    {
        return lanes.length;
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
    public long serializedSize(boolean oldSerializationFormat)
    {
        return serializedSize(lanes, lanes.length, null);
    }

    @Override
    public long fileSize(boolean oldSerializationFormat)
    {
        long size = serializedSize(oldSerializationFormat);
        if (mergeable)
            for (Lane lane : lanes)
                size += lane.extensionByteSize();
        return size;
    }

    /**
     * Writes the filter without the extension: the result cannot be merged. The format is the same for all sstable versions.
     */
    @Override
    public void serialize(DataOutputStreamPlus out, boolean oldSerializationFormat) throws IOException
    {
        serialize(out, lanes, lanes.length, null);
    }

    @Override
    public String toString()
    {
        return String.format("QuotientFilter[tokens=%d;lanes=%d;bytes=%d]", tokenCount(), lanes.length, offHeapSize());
    }

    static long tokenCount(Lane[] lanes, int laneCount)
    {
        long count = 0;
        for (int i = 0; i < laneCount; ++i)
            count += lanes[i].count;
        return count;
    }

    static long laneBytes(Lane[] lanes, int laneCount)
    {
        long bytes = 0;
        for (int i = 0; i < laneCount; ++i)
            bytes += lanes[i].byteSize();
        return bytes;
    }

    private static long bodySize(Lane[] lanes, int laneCount)
    {
        return HEADER_BYTES + (long) laneCount * LANE_ENTRY_BYTES + HEADER_CHECKSUM_BYTES + laneBytes(lanes, laneCount);
    }

    /**
     * @param extensions the extension of each lane, null if the filter is to be written without them
     */
    static long serializedSize(Lane[] lanes, int laneCount, Memory[] extensions)
    {
        long size = 2 * Integer.BYTES + bodySize(lanes, laneCount);
        if (extensions != null)
            for (int i = 0; i < laneCount; ++i)
                size += lanes[i].extensionByteSize();
        return size;
    }

    /**
     * The serialized form is the marker, the size of the body, the body and the extensions of all lanes. The body is a
     * header, a directory of the lanes, the checksum of both, and the memory of the lanes. Everything is protected by
     * checksums because damage can make the filter hide keys, also in the results of future merges.
     */
    static void serialize(DataOutputStreamPlus out, Lane[] lanes, int laneCount, Memory[] extensions) throws IOException
    {
        out.writeInt(SERIALIZATION_MARKER);
        out.writeInt(Math.toIntExact(bodySize(lanes, laneCount) / Long.BYTES));

        byte[] header;
        try (DataOutputBuffer buffer = new DataOutputBuffer(HEADER_BYTES + laneCount * LANE_ENTRY_BYTES))
        {
            buffer.writeInt(PRECISION);
            buffer.writeInt(extensions != null ? FLAG_EXTENSION : 0);
            buffer.writeInt(laneCount);
            buffer.writeInt(0);
            buffer.writeLong(tokenCount(lanes, laneCount));
            for (int i = 0; i < laneCount; ++i)
                lanes[i].writeEntry(buffer, extensions != null ? extensions[i] : null);
            header = buffer.toByteArray();
        }
        out.write(header);
        out.writeInt(checksum(header));
        out.writeInt(0);
        for (int i = 0; i < laneCount; ++i)
            out.write(lanes[i].memory, 0, lanes[i].byteSize());
        if (extensions != null)
            for (int i = 0; i < laneCount; ++i)
                if (extensions[i] != null)
                    out.write(extensions[i], 0, extensions[i].size());
    }

    static int checksum(byte[] bytes)
    {
        CRC32 crc = new CRC32();
        crc.update(bytes, 0, bytes.length);
        return (int) crc.getValue();
    }

    static int checksum(Memory memory)
    {
        CRC32 crc = new CRC32();
        crc.update(memory.asByteBuffer(0, Math.toIntExact(memory.size())));
        return (int) crc.getValue();
    }

    /** What precedes the lanes in the serialized form. */
    static class Header
    {
        final boolean hasExtension;
        final long tokenCount;
        /** The lanes, not loaded yet. */
        final LaneEntry[] entries;

        /**
         * @param in the serialized form after its marker
         */
        Header(DataInputPlus in) throws IOException
        {
            long words = in.readInt();
            byte[] start = new byte[HEADER_BYTES];
            in.readFully(start);
            try (DataInputPlus.DataInputStreamPlus header = stream(start))
            {
                int precision = header.readInt();
                int flags = header.readInt();
                int laneCount = header.readInt();
                int reserved = header.readInt();
                tokenCount = header.readLong();
                hasExtension = (flags & FLAG_EXTENSION) != 0;
                if (precision != PRECISION || flags != (flags & FLAG_EXTENSION) || reserved != 0
                    || laneCount < 0 || laneCount > words * Long.BYTES / LANE_ENTRY_BYTES)
                    throw new IOException("Invalid quotient filter header");
                entries = new LaneEntry[laneCount];
            }

            byte[] directory = new byte[Math.multiplyExact(entries.length, LANE_ENTRY_BYTES)];
            in.readFully(directory);
            CRC32 crc = new CRC32();
            crc.update(start, 0, start.length);
            crc.update(directory, 0, directory.length);
            if (in.readInt() != (int) crc.getValue())
                throw new IOException("Invalid checksum of quotient filter header");
            in.readInt();

            try (DataInputPlus.DataInputStreamPlus entryStream = stream(directory))
            {
                for (int i = 0; i < entries.length; ++i)
                    entries[i] = new LaneEntry(entryStream);
            }
        }

        private static DataInputPlus.DataInputStreamPlus stream(byte[] bytes)
        {
            return new DataInputBuffer(bytes);
        }

        /** The position of the first lane from the start of the serialized form. */
        long lanesPosition()
        {
            return 2 * Integer.BYTES + HEADER_BYTES + (long) entries.length * LANE_ENTRY_BYTES + HEADER_CHECKSUM_BYTES;
        }

        /** The position of the extension of the first lane, if there is one. */
        long extensionsPosition()
        {
            long position = lanesPosition();
            for (LaneEntry entry : entries)
                position += entry.lane.byteSize();
            return position;
        }

        /** The length of the serialized form. */
        long length()
        {
            long length = extensionsPosition();
            if (hasExtension)
                for (LaneEntry entry : entries)
                    length += entry.lane.extensionByteSize();
            return length;
        }
    }

    /** The directory entry of a lane. */
    static class LaneEntry
    {
        final Lane lane;
        final int checksum;
        final int extensionChecksum;

        LaneEntry(DataInputPlus in) throws IOException
        {
            long first = in.readLong();
            long last = in.readLong();
            long slotWidth = in.readLong();
            long cellWidth = in.readLong();
            int count = in.readInt();
            int slots = in.readInt();
            int blocks = in.readInt();
            int remainderBits = in.readInt();
            lane = new Lane(null, first, last, slotWidth, cellWidth, count, slots, blocks, remainderBits);
            checksum = in.readInt();
            extensionChecksum = in.readInt();
        }

        Lane load(Memory memory) throws IOException
        {
            if (checksum(memory) != checksum)
                throw new IOException("Invalid checksum of quotient filter lane");
            return new Lane(memory, lane.first, lane.last, lane.slotWidth, lane.cellWidth, lane.count, lane.slots, lane.blocks, lane.remainderBits);
        }
    }

    /**
     * Reads a filter whose {@link #SERIALIZATION_MARKER} has already been consumed. Does not read the extension.
     */
    static QuotientFilter deserializeAfterMarker(DataInputPlus in, MemoryLimiter memoryLimiter)
    throws IOException, MemoryLimiter.ReachedMemoryLimitException
    {
        Header header = new Header(in);
        LaneList lanes = new LaneList(memoryLimiter, true);
        try
        {
            byte[] buffer = new byte[1 << 16];
            for (LaneEntry entry : header.entries)
            {
                // The list frees the memory in case of failure.
                Memory memory = lanes.allocate(entry.lane.byteSize());
                for (long position = 0; position < memory.size(); )
                {
                    int length = (int) Math.min(buffer.length, memory.size() - position);
                    in.readFully(buffer, 0, length);
                    memory.setBytes(position, buffer, 0, length);
                    position += length;
                }
                lanes.add(entry.load(memory));
            }
        }
        catch (Throwable t)
        {
            lanes.close();
            throw t;
        }
        return new QuotientFilter(lanes.toArray(), header.hasExtension, lanes);
    }

    /** Lanes and the ownership of their memory. */
    static class LaneList implements AutoCloseable
    {
        private final MemoryLimiter memoryLimiter;
        private final boolean failOnExceedingLimit;

        Lane[] lanes = new Lane[1];
        int count;

        private Memory[] allocated = new Memory[1];
        private int allocatedCount;
        private long bytes;

        LaneList(MemoryLimiter memoryLimiter, boolean failOnExceedingLimit)
        {
            this.memoryLimiter = memoryLimiter;
            this.failOnExceedingLimit = failOnExceedingLimit;
        }

        Memory allocate(long size) throws MemoryLimiter.ReachedMemoryLimitException
        {
            Memory memory = QuotientFilter.allocate(size, memoryLimiter, failOnExceedingLimit);
            if (allocatedCount == allocated.length)
                allocated = Arrays.copyOf(allocated, allocatedCount * 2);
            allocated[allocatedCount++] = memory;
            bytes += size;
            return memory;
        }

        void add(Lane lane)
        {
            if (count == lanes.length)
                lanes = Arrays.copyOf(lanes, count * 2);
            lanes[count++] = lane;
        }

        Lane[] toArray()
        {
            return Arrays.copyOf(lanes, count);
        }

        long bytes()
        {
            return bytes;
        }

        @Override
        public void close()
        {
            for (int i = 0; i < allocatedCount; ++i)
                allocated[i].free();
            memoryLimiter.decrement(bytes);
            allocatedCount = 0;
            bytes = 0;
        }
    }

    static Memory allocate(long size, MemoryLimiter memoryLimiter, boolean failOnExceedingLimit) throws MemoryLimiter.ReachedMemoryLimitException
    {
        memoryLimiter.increment(size, failOnExceedingLimit);
        try
        {
            return Memory.allocate(size);
        }
        catch (Throwable t)
        {
            memoryLimiter.decrement(size);
            throw t;
        }
    }

    /**
     * A block of a lane consists of its offset (1 byte), occupied bits (8 bytes), run end bits (8 bytes) and remainders
     * (8 bytes per remainder bit).
     */
    static class Lane
    {
        static final int BLOCK_SLOTS = 64;
        static final int MAX_OFFSET = 255;

        private static final int OCCUPIED = 1;
        private static final int RUN_ENDS = 9;
        private static final int REMAINDERS = 17;

        final Memory memory;
        /** The first and the last token, truncated to the precision of filters. */
        final long first;
        final long last;
        /**
         * The number of token values (at the filter's precision) that share a quotient, and the number of these that share
         * a remainder.
         */
        final long slotWidth;
        final long cellWidth;
        final int count;
        final int slots;
        /** This includes the blocks for runs that are pushed beyond the slot of the last quotient. */
        final int blocks;
        final int remainderBits;

        private final long remainderMask;
        private final int blockBytes;

        Lane(Memory memory, long first, long last, long slotWidth, long cellWidth, int count, int slots, int blocks, int remainderBits)
        {
            this.memory = memory;
            this.first = first;
            this.last = last;
            this.slotWidth = slotWidth;
            this.cellWidth = cellWidth;
            this.count = count;
            this.slots = slots;
            this.blocks = blocks;
            this.remainderBits = remainderBits;
            this.remainderMask = (1L << remainderBits) - 1;
            this.blockBytes = blockBytes(remainderBits);
        }

        static int blockBytes(int remainderBits)
        {
            return REMAINDERS + Long.BYTES * remainderBits;
        }

        static long byteSize(long blocks, int remainderBits)
        {
            // Remainders are read 8 bytes at a time, which needs up to 7 bytes after the last block.
            return (blocks * blockBytes(remainderBits) + 7 + 7) & -8L;
        }

        long byteSize()
        {
            return byteSize(blocks, remainderBits);
        }

        void writeEntry(DataOutputBuffer out, Memory extension) throws IOException
        {
            out.writeLong(first);
            out.writeLong(last);
            out.writeLong(slotWidth);
            out.writeLong(cellWidth);
            out.writeInt(count);
            out.writeInt(slots);
            out.writeInt(blocks);
            out.writeInt(remainderBits);
            out.writeInt(checksum(memory));
            out.writeInt(extension != null ? checksum(extension) : 0);
        }

        /**
         * The number of bits per token in the extension, which tell its position in the cell. The extension has these for
         * all tokens in their order.
         */
        int extensionBits()
        {
            return Long.SIZE - Long.numberOfLeadingZeros(cellWidth - 1);
        }

        long extensionByteSize()
        {
            int bits = extensionBits();
            return bits == 0 ? 0 : (((long) count * bits + 7) / 8 + 7 + 7) & -8L;
        }

        static long extension(Memory extension, int bits, long index)
        {
            long bit = index * bits;
            return extension.getLong(bit >>> 3) >>> (bit & 7) & ((1L << bits) - 1);
        }

        static void setExtension(Memory extension, int bits, long index, long value)
        {
            long bit = index * bits;
            extension.setLong(bit >>> 3, extension.getLong(bit >>> 3) | value << (bit & 7));
        }

        /**
         * @param token a token truncated to the precision of the filter, not smaller than {@link #first}
         */
        boolean contains(long token)
        {
            if (token > last)
                return false;
            // As both are truncated the difference is a multiple of the unit of the filter's precision. It is unsigned.
            long position = (token - first) >>> UNIT_SHIFT;
            long quotient = position / slotWidth;
            if (!isOccupied(quotient))
                return false;

            long remainder = (position - quotient * slotWidth) / cellWidth;
            for (long slot = usedEnd(quotient) - 1; slot >= quotient; --slot)
            {
                long stored = remainder(slot);
                if (stored <= remainder)
                    return stored == remainder;
                if (slot > quotient && isRunEnd(slot - 1))
                    return false;
            }
            return false;
        }

        /**
         * Restores the tokens, truncated to the precision of the filter.
         *
         * @param tokens receives the tokens, and must have space for {@link #count} of them
         */
        void decode(Memory extension, long[] tokens) throws IOException
        {
            int extensionBits = extensionBits();
            int index = 0;
            long slot = 0;
            for (long block = 0; block < blocks; ++block)
            {
                for (long bits = occupiedBits(block); bits != 0; bits &= bits - 1)
                {
                    long quotient = block * BLOCK_SLOTS + Long.numberOfTrailingZeros(bits);
                    slot = Math.max(slot, quotient);
                    boolean end;
                    do
                    {
                        if (index == count || slot >= (long) blocks * BLOCK_SLOTS)
                            throw new IOException("Invalid quotient filter lane");
                        long position = quotient * slotWidth + remainder(slot) * cellWidth;
                        if (extensionBits > 0)
                            position += extension(extension, extensionBits, index);
                        tokens[index++] = first + (position << UNIT_SHIFT);
                        end = isRunEnd(slot++);
                    }
                    while (!end);
                }
            }
            if (index != count)
                throw new IOException("Invalid quotient filter lane");
        }

        /**
         * @return the slot after the last one that is taken by the runs of the given quotient, which must be occupied, and
         *         the ones before it
         */
        private long usedEnd(long quotient)
        {
            long block = quotient / BLOCK_SLOTS;
            long start = block * BLOCK_SLOTS + (memory.getByte(block * blockBytes) & 0xFF);
            int runs = Long.bitCount(occupiedBits(block) & (-1L >>> (63 - quotient % BLOCK_SLOTS)));

            block = start / BLOCK_SLOTS;
            long bits = runEndBits(block) & (-1L << (start % BLOCK_SLOTS));
            int bitCount;
            while ((bitCount = Long.bitCount(bits)) < runs)
            {
                runs -= bitCount;
                bits = runEndBits(++block);
            }
            return block * BLOCK_SLOTS + select(bits, runs) + 1;
        }

        /**
         * @return the position of the n-th set bit, where n starts from 1 and is not greater than the number of set bits
         */
        static int select(long bits, int n)
        {
            // Compute in each byte the number of bits set in it and the ones below.
            long sums = bits - ((bits >>> 1) & 0x5555555555555555L);
            sums = (sums & 0x3333333333333333L) + ((sums >>> 2) & 0x3333333333333333L);
            sums = ((sums + (sums >>> 4)) & 0x0F0F0F0F0F0F0F0FL) * 0x0101010101010101L;
            // The top bit of each byte tells if its sum is at least n. The sums are at most 64, so there are no borrows.
            long reached = ((sums | 0x8080808080808080L) - n * 0x0101010101010101L) & 0x8080808080808080L;
            int shift = Long.numberOfTrailingZeros(reached) - 7;
            n -= (int) (((sums << 8) >>> shift) & 0xFF);
            long selected = bits >>> shift;
            while (--n > 0)
                selected &= selected - 1;
            return shift + Long.numberOfTrailingZeros(selected);
        }

        void setOffset(long block, int offset)
        {
            memory.setByte(block * blockBytes, (byte) offset);
        }

        private long occupiedBits(long block)
        {
            return memory.getLong(block * blockBytes + OCCUPIED);
        }

        private boolean isOccupied(long quotient)
        {
            return (occupiedBits(quotient / BLOCK_SLOTS) >>> (quotient % BLOCK_SLOTS) & 1) != 0;
        }

        void setOccupied(long quotient)
        {
            setBit(quotient, OCCUPIED);
        }

        private long runEndBits(long block)
        {
            return memory.getLong(block * blockBytes + RUN_ENDS);
        }

        private boolean isRunEnd(long slot)
        {
            return (runEndBits(slot / BLOCK_SLOTS) >>> (slot % BLOCK_SLOTS) & 1) != 0;
        }

        void setRunEnd(long slot)
        {
            setBit(slot, RUN_ENDS);
        }

        private void setBit(long slot, int field)
        {
            long position = slot / BLOCK_SLOTS * blockBytes + field;
            memory.setLong(position, memory.getLong(position) | 1L << (slot % BLOCK_SLOTS));
        }

        private long remainder(long slot)
        {
            long bit = slot % BLOCK_SLOTS * remainderBits;
            long position = slot / BLOCK_SLOTS * blockBytes + REMAINDERS + bit / 8;
            return memory.getLong(position) >>> (bit % 8) & remainderMask;
        }

        /** Sets the remainder of a slot that has none yet. */
        void setRemainder(long slot, long remainder)
        {
            long bit = slot % BLOCK_SLOTS * remainderBits;
            long position = slot / BLOCK_SLOTS * blockBytes + REMAINDERS + bit / 8;
            memory.setLong(position, memory.getLong(position) | remainder << (bit % 8));
        }
    }
}
