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
import java.nio.ByteBuffer;
import java.util.Arrays;

import org.apache.cassandra.io.util.Memory;
import org.apache.cassandra.utils.QuotientFilter.Lane;

/**
 * Converts between ordered tokens and the lanes of {@link QuotientFilter}s. The bits of a lane are collected in arrays, one
 * for each kind, which is several times faster than accessing single slots of the memory of a lane.
 * <p>
 * An instance keeps its arrays for the next lane, thus it is not thread-safe.
 */
class QuotientLaneCodec
{
    private static final int BLOCK_SLOTS = Lane.BLOCK_SLOTS;

    /** The number of slots of each block that are taken by runs of quotients of earlier blocks. */
    private int[] offsets = new int[0];
    /** The bits of the slots of each block. */
    private long[] occupied = new long[0];
    private long[] runEnds = new long[0];
    /** The remainders of all slots. As a block has as many slots as a word has bits, its remainders take whole words. */
    private long[] remainders = new long[0];
    private long[] extension = new long[0];

    /** The quotients that have a run. */
    private int[] runs = new int[0];

    /**
     * Prepares a lane, to be written by {@link #writeLane} and {@link #writeExtension}.
     *
     * @param tokens           different tokens in their order, truncated to the precision of filters
     * @param slots            the number of slots to divide the range of the tokens among
     * @param maxRemainderBits the number of bits of the remainders, unless the range is so small that they need fewer
     * @return the lane without its memory, or null if the tokens are distributed too unevenly to be in the same lane
     */
    Lane encode(long[] tokens, int from, int to, int slots, int maxRemainderBits)
    {
        int count = to - from;
        long first = tokens[from];
        long last = tokens[to - 1];
        long units = ((last - first) >>> QuotientFilter.UNIT_SHIFT) + 1;
        long slotWidth = divideUp(units, slots);
        int remainderBits = Math.min(maxRemainderBits, Math.max(1, QuotientFilter.ceilLog2(slotWidth)));
        long cellWidth = divideUp(slotWidth, 1L << remainderBits);

        long slotReciprocal = QuotientFilter.reciprocal(slotWidth);
        int slotLog = QuotientFilter.ceilLog2(slotWidth);
        long cellReciprocal = QuotientFilter.reciprocal(cellWidth);
        int extensionBits = QuotientFilter.ceilLog2(cellWidth);
        clear(slots / BLOCK_SLOTS + Lane.MAX_OFFSET / BLOCK_SLOTS + 2, remainderBits, (long) count * extensionBits);

        // The first token is the start of the first cell, so all its numbers are 0.
        occupied[0] = 1;
        int quotient = 0;
        int slot = 0;
        for (int i = 1; i < count; ++i)
        {
            int previous = quotient;
            long position = (tokens[from + i] - first) >>> QuotientFilter.UNIT_SHIFT;
            quotient = (int) QuotientFilter.divide(position, slotReciprocal, slotLog);
            position -= quotient * slotWidth;
            long remainder = QuotientFilter.divide(position, cellReciprocal, extensionBits);
            position -= remainder * cellWidth;

            // Without a branch, as it is not predictable where runs end: 1 if the quotient is greater than the previous one.
            runEnds[word(slot)] |= (long) (previous - quotient) >>> 63 << slot;
            setOffsets(word(previous), word(quotient), slot);

            slot = Math.max(slot + 1, quotient);
            // the offset of the block after the one of the quotient
            if (slot - (quotient | (BLOCK_SLOTS - 1)) > Lane.MAX_OFFSET)
                return null;
            occupied[word(quotient)] |= 1L << quotient;
            setBits(remainders, (long) slot * remainderBits, remainder);
            setBits(extension, (long) i * extensionBits, position);
        }
        int lastBlock = word(slot);
        runEnds[lastBlock] |= 1L << slot;
        setOffsets(word(quotient), lastBlock, slot);
        return new Lane(null, first, last, slotWidth, cellWidth, count, quotient + 1, lastBlock + 1, remainderBits);
    }

    private void clear(int blocks, int remainderBits, long extensionBits)
    {
        // Bits are set and read in two words at a time.
        int remainderWords = blocks * remainderBits + 1;
        int extensionWords = (int) (extensionBits / Long.SIZE) + 3;
        reserve(blocks, remainderWords, extensionWords);
        Arrays.fill(occupied, 0, blocks, 0);
        Arrays.fill(runEnds, 0, blocks, 0);
        Arrays.fill(remainders, 0, remainderWords, 0);
        Arrays.fill(extension, 0, extensionWords, 0);
    }

    private void reserve(int blocks, int remainderWords, int extensionWords)
    {
        if (occupied.length < blocks)
        {
            offsets = new int[blocks];
            occupied = new long[blocks];
            runEnds = new long[blocks];
        }
        if (remainders.length < remainderWords)
            remainders = new long[remainderWords];
        if (extension.length < extensionWords)
            extension = new long[extensionWords];
    }

    /**
     * Sets the offsets of the blocks after the given one, up to another one.
     *
     * @param slot the last slot that is taken by runs of quotients of the blocks before these
     */
    private void setOffsets(int after, int to, int slot)
    {
        for (int block = after + 1; block <= to; ++block)
            offsets[block] = Math.max(0, slot + 1 - block * BLOCK_SLOTS);
    }

    private static long divideUp(long value, long divisor)
    {
        return (value + divisor - 1) / divisor;
    }

    /** The word that has the bit with the given index, which is also the block of a slot. */
    private static int word(long index)
    {
        // a division would have to take care of negative numbers
        return (int) (index >>> 6);
    }

    /** Sets bits that are 0. */
    private static void setBits(long[] words, long index, long value)
    {
        int word = word(index);
        words[word] |= value << index;
        // the bits that did not fit, which are none if the index is the start of a word
        words[word + 1] |= value >>> 1 >>> ~index;
    }

    private static long getBits(long[] words, long index, long mask)
    {
        int word = word(index);
        return (words[word] >>> index | words[word + 1] << 1 << ~index) & mask;
    }

    /**
     * @param lane   what {@link #encode} returned last
     * @param memory the memory for the lane, of {@link Lane#byteSize} bytes
     */
    void writeLane(Lane lane, Memory memory)
    {
        long position = 0;
        int word = 0;
        for (int block = 0; block < lane.blocks; ++block)
        {
            memory.setByte(position, (byte) offsets[block]);
            memory.setLong(position + Lane.OCCUPIED, occupied[block]);
            memory.setLong(position + Lane.RUN_ENDS, runEnds[block]);
            position += Lane.REMAINDERS;
            for (int i = 0; i < lane.remainderBits; ++i, position += Long.BYTES)
                memory.setLong(position, remainders[word++]);
        }
        memory.setMemory(position, memory.size() - position, (byte) 0);
    }

    /**
     * @param lane   what {@link #encode} returned last
     * @param memory the memory for its extension, of {@link Lane#extensionByteSize} bytes
     */
    void writeExtension(Lane lane, Memory memory)
    {
        assert memory.size() == lane.extensionByteSize();
        int size = Math.toIntExact(memory.size());
        memory.asByteBuffer(0, size).asLongBuffer().put(extension, 0, size / Long.BYTES);
    }

    /**
     * Restores the tokens of a lane, truncated to the precision of filters.
     *
     * @param laneBytes      the memory of the lane, in little-endian order
     * @param extensionBytes the extension of the lane, in the same order. Has no bytes if the lane has none.
     * @param tokens         receives the tokens, and must have space for {@link Lane#count} of them
     */
    void decode(Lane lane, ByteBuffer laneBytes, ByteBuffer extensionBytes, long[] tokens) throws IOException
    {
        int remainderBits = lane.remainderBits;
        int extensionBits = lane.extensionBits();
        reserve(lane.blocks, lane.blocks * remainderBits + 1, extensionBytes.remaining() / Long.BYTES + 2);
        extensionBytes.asLongBuffer().get(extension, 0, extensionBytes.remaining() / Long.BYTES);

        int slots = lane.blocks * BLOCK_SLOTS;
        if (runs.length <= slots)
            runs = new int[slots + 1];
        int runCount = 0;
        int position = laneBytes.position();
        int word = 0;
        for (int block = 0; block < lane.blocks; ++block)
        {
            for (long bits = laneBytes.getLong(position + Lane.OCCUPIED); bits != 0; bits &= bits - 1)
                runs[runCount++] = block * BLOCK_SLOTS + Long.numberOfTrailingZeros(bits);
            runEnds[block] = laneBytes.getLong(position + Lane.RUN_ENDS);
            position += Lane.REMAINDERS;
            for (int i = 0; i < remainderBits; ++i, position += Long.BYTES)
                remainders[word++] = laneBytes.getLong(position);
        }
        // Any tokens after the last run are beyond the last slot.
        runs[runCount] = slots;

        long remainderMask = (1L << remainderBits) - 1;
        long extensionMask = (1L << extensionBits) - 1;
        int run = 0;
        int slot = -1;
        for (int i = 0; i < lane.count; ++i)
        {
            int quotient = runs[run];
            slot = Math.max(slot + 1, quotient);
            if (slot >= slots)
                throw new IOException("Invalid quotient filter lane");
            long offset = quotient * lane.slotWidth
                          + getBits(remainders, (long) slot * remainderBits, remainderMask) * lane.cellWidth
                          + getBits(extension, (long) i * extensionBits, extensionMask);
            tokens[i] = lane.first + (offset << QuotientFilter.UNIT_SHIFT);
            // Without a branch, as it is not predictable where runs end.
            run += (int) (runEnds[word(slot)] >>> slot) & 1;
        }
        if (run != runCount)
            throw new IOException("Invalid quotient filter lane");
    }
}
