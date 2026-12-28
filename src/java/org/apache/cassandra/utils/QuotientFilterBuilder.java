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

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.exceptions.BloomFilterTooLargeException;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.util.DataOutputStreamPlus;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.Memory;
import org.apache.cassandra.utils.QuotientFilter.Lane;
import org.apache.cassandra.utils.QuotientFilter.LaneList;
import org.apache.cassandra.utils.concurrent.Ref;
import org.apache.cassandra.utils.concurrent.WrappedSharedCloseable;
import org.apache.cassandra.utils.obs.MemoryLimiter;

/**
 * Creates a {@link QuotientFilter} from the keys of an sstable, given in their order, and from the filters of the sstables
 * that keys come from, if there are any. What these have between two of the given keys becomes a part of the filter unless
 * it is left out by {@link #skip}. It is thus enough to give the first and the last of the keys that these filters have.
 * <p>
 * Shared copies are filters of the keys given so far, which are not affected by later ones. Only the first call of
 * {@link #serialize} on this object writes the extension that makes the result mergeable. It then frees the extension,
 * which can be larger than the filter.
 * <p>
 * Not thread-safe. The shared copies are.
 */
public class QuotientFilterBuilder implements IFilter
{
    private static final Logger logger = LoggerFactory.getLogger(QuotientFilterBuilder.class);

    /** The ratio of taken slots for which lanes are sized. */
    private static final double TARGET_LOAD = 0.9;
    private static final int MAX_REMAINDER_BITS = 24;

    private final double fpChance;
    private final MemoryLimiter memoryLimiter;
    private final boolean failOnExceedingLimit;
    /** What the filter is made of in addition to the given keys. Closed and null after completion. */
    private QuotientFilterMerger merger;
    private final boolean merging;

    /** The completed lanes, shared with the filters returned by {@link #sharedCopy}. */
    private final LaneList lanes;
    private final SharedLanes sharedLanes;
    /** The extensions of the completed lanes. Null after serialization, or if there was no memory for them. */
    private Memory[] extensions = new Memory[1];
    private long extensionBytes;
    /** Whether the serialized form has the extensions. */
    private boolean mergeable = true;

    /** The truncated tokens that are not in a completed lane yet, without duplicates. */
    private long[] buffer = new long[64];
    private int buffered;

    private boolean hasTokens;
    private long lastToken;
    /** The truncated token of the last key that was added or skipped. */
    private boolean hasKeys;
    private long lastKeyToken;
    /** The truncated tokens that are to be skipped when the given keys get there, in descending order. */
    private long[] toSkip = new long[4];
    private int toSkipCount;

    /** Set if the filter could not be created. It then has all keys. */
    private boolean failed;
    private boolean completed;

    /** Null after completion. */
    private QuotientLaneCodec codec = new QuotientLaneCodec();

    /**
     * @param merger the filters that the filter is made of in addition to the given keys, owned by this object, or null if
     *               there are none
     */
    QuotientFilterBuilder(double fpChance, MemoryLimiter memoryLimiter, boolean failOnExceedingLimit, QuotientFilterMerger merger)
    {
        assert fpChance > 0 && fpChance < 1 : "Invalid probability";
        this.fpChance = fpChance;
        this.memoryLimiter = memoryLimiter;
        this.failOnExceedingLimit = failOnExceedingLimit;
        this.merger = merger;
        this.merging = merger != null;
        this.lanes = new LaneList(memoryLimiter, failOnExceedingLimit);
        this.sharedLanes = new SharedLanes(lanes);
    }

    /**
     * @return the approximate size of a filter for the given number of keys
     */
    public static long offHeapSize(long numElements, double fpChance)
    {
        long fullLanes = numElements / QuotientFilter.LANE_TOKENS;
        int rest = (int) (numElements % QuotientFilter.LANE_TOKENS);
        long units = 1L << QuotientFilter.PRECISION;
        return fullLanes * new Dimensions(QuotientFilter.LANE_TOKENS, units, fpChance).byteSize()
               + (rest > 0 ? new Dimensions(rest, units, fpChance).byteSize() : 0);
    }

    @VisibleForTesting
    boolean isMerging()
    {
        return merging;
    }

    @Override
    public void add(FilterKey key)
    {
        add(QuotientFilter.token(key));
    }

    /**
     * Adds a key with the given token, and everything that the merged filters have between the previous given key and this
     * one. The first {@link QuotientFilter#PRECISION} bits of the token are enough.
     */
    public void add(long token)
    {
        long truncated = QuotientFilter.truncate(token);
        merge(truncated, false);
        append(truncated);
    }

    /**
     * Adds everything that the merged filters have up to the given key, which must be in the new sstable. Does nothing if
     * this was already done because a later key was given.
     */
    public void addThrough(FilterKey key)
    {
        long token = QuotientFilter.token(key);
        if (!hasKeys || QuotientFilter.truncate(token) >= lastKeyToken)
            add(token);
    }

    /**
     * Leaves out what the merged filters have for the token of a key that is not in the new sstable, but not what they have
     * between the previous given key and this one. This has no effect on other keys with the same token if they are added,
     * no matter if that happens before or after this call.
     */
    public void skip(FilterKey key)
    {
        merge(QuotientFilter.truncate(QuotientFilter.token(key)), true);
    }

    /**
     * As {@link #skip}, for a token that can be greater than the ones of some of the keys that are still to be given, of
     * which the first {@link QuotientFilter#PRECISION} bits are enough. Must not be less than the token of any key given so
     * far, of which there must be one. If no key with this token or a greater one is given after this, it has no effect.
     */
    public void skipAhead(long token)
    {
        long truncated = QuotientFilter.truncate(token);
        if (!hasKeys || truncated < lastKeyToken)
            throw new IllegalArgumentException("Token " + truncated + " to be skipped by a quotient filter after " + (hasKeys ? lastKeyToken : "none"));
        // The tokens of one call after the other mostly come in descending order, and before all others.
        int index = toSkipCount;
        while (index > 0 && toSkip[index - 1] < truncated)
            --index;
        if (index > 0 && toSkip[index - 1] == truncated)
            return;
        if (toSkipCount == toSkip.length)
            toSkip = Arrays.copyOf(toSkip, toSkipCount * 2);
        System.arraycopy(toSkip, index, toSkip, index + 1, toSkipCount - index);
        toSkip[index] = truncated;
        ++toSkipCount;
    }

    /**
     * Adds what the merged filters have below the truncated token of the next given key, without what is to be skipped, and
     * moves past that token if told.
     */
    private void merge(long truncated, boolean skip)
    {
        while (toSkipCount > 0 && toSkip[toSkipCount - 1] <= truncated)
            mergeBelow(toSkip[--toSkipCount], true);
        mergeBelow(truncated, skip);
    }

    private void mergeBelow(long truncated, boolean skip)
    {
        if (completed)
            throw new IllegalStateException("The filter is already completed");
        if (hasKeys && truncated < lastKeyToken)
            throw new IllegalArgumentException("Token " + truncated + " given to a quotient filter after " + lastKeyToken);

        if (merger != null && !failed)
        {
            try
            {
                if (!hasKeys)
                    merger.seek(truncated);
                merger.moveBelow(truncated, this);
                if (skip)
                    merger.skip(truncated);
            }
            catch (CorruptSSTableException e)
            {
                // Compaction does not depend on the filter, and the damaged file goes away with it. Depending on its format,
                // the new sstable gets a filter when it is loaded the next time, or when it is compacted.
                logger.error("Cannot merge quotient filters - continuing without a filter but this will have severe " +
                             "performance implications until the new sstable is reloaded or compacted", e);
                abandon();
            }
        }
        hasKeys = true;
        lastKeyToken = truncated;
    }

    private void append(long truncated)
    {
        if (failed || hasTokens && truncated == lastToken || !makeRoom())
            return;

        buffer[buffered++] = truncated;
        lastToken = truncated;
        hasTokens = true;
    }

    /**
     * Adds truncated tokens, which must be ordered and different, and not smaller than any that were added before.
     */
    void append(long[] tokens, int from, int to)
    {
        if (from < to && hasTokens && tokens[from] == lastToken)
            ++from;
        while (from < to && !failed && makeRoom())
        {
            int length = Math.min(to - from, buffer.length - buffered);
            System.arraycopy(tokens, from, buffer, buffered, length);
            buffered += length;
            from += length;
            lastToken = tokens[from - 1];
            hasTokens = true;
        }
    }

    /**
     * Adds the next lane of a merged filter as it is, if this filter can have such a lane: if it was made for the same false
     * positive rate, and is not so short that there could be too many lanes.
     *
     * @param source a filter of which the next lane has all tokens that are to be added next, which are not smaller than any
     *               that were added before. It is moved past the lane if this is added.
     * @return false if the lane was not added, so its tokens have to be
     */
    boolean appendLane(QuotientFilterMerger.Source source)
    {
        Lane lane = source.nextLane();
        if (failed
            || lane.count < QuotientFilter.LANE_TOKENS / 2
            || hasTokens && lane.first == lastToken
            || !Dimensions.of(lane.count, lane.first, lane.last, fpChance).areOf(lane))
            return false;

        if (buffered > 0)
            completeLanes(0, buffered);
        buffered = 0;
        if (failed)
            return false;

        try
        {
            Memory memory = allocateLane(lanes, lane.byteSize());
            source.takeNextLane(memory, allocateExtension(lane, lanes.count));
            lanes.add(lane.withMemory(memory));
            checkSize();
        }
        catch (MemoryLimiter.ReachedMemoryLimitException | OutOfMemoryError e)
        {
            fail(e);
            return false;
        }
        lastToken = lane.last;
        hasTokens = true;
        return true;
    }

    /**
     * Makes room for at least one more token in the buffer.
     *
     * @return false if the filter could not be created
     */
    private boolean makeRoom()
    {
        if (buffered < buffer.length)
            return true;

        if (buffered == QuotientFilter.LANE_TOKENS)
        {
            completeLanes(0, buffered);
            buffered = 0;
        }
        else
            buffer = Arrays.copyOf(buffer, buffered * 4);
        return !failed;
    }

    /**
     * @return the number of different truncated tokens in the filter, or -1 if it could not be created
     */
    public long tokenCount()
    {
        return failed ? -1 : QuotientFilter.tokenCount(lanes.lanes, lanes.count) + buffered;
    }

    private void completeLanes(int from, int to)
    {
        try
        {
            encode(from, to, lanes, true);
            checkSize();
        }
        catch (MemoryLimiter.ReachedMemoryLimitException | OutOfMemoryError e)
        {
            fail(e);
        }
    }

    private void checkSize()
    {
        if (lanes.bytes() / Long.BYTES > Integer.MAX_VALUE)
            throw new BloomFilterTooLargeException(lanes.bytes());
    }

    private void fail(Throwable e)
    {
        logger.error("Failed to create quotient filter with more than {} elements: ({}) - " +
                     "continuing but this will have severe performance implications. Consider increasing FP chance " +
                     "(bloom_filter_fp_chance) or increasing system ram space or " +
                     "lowering number of sstables through compaction", QuotientFilter.tokenCount(lanes.lanes, lanes.count), e.getMessage());
        FilterFactory.metrics.incrementOOMError();
        abandon();
    }

    private void abandon()
    {
        failed = true;
        buffered = 0;
        releaseExtensions();
        // The memory can be of use to other filters, and it can take a compaction long to close this one.
        sharedLanes.close();
    }

    private void releaseExtensions()
    {
        if (extensions == null)
            return;
        for (Memory extension : extensions)
            if (extension != null)
                extension.free();
        memoryLimiter.decrement(extensionBytes);
        extensionBytes = 0;
        extensions = null;
    }

    /** The size of a lane without the space for runs that are pushed beyond the last slot, and what it is divided into. */
    static class Dimensions
    {
        final int slots;
        final int remainderBits;
        /** As in {@link Lane}. */
        final long slotWidth;
        final long cellWidth;

        /**
         * Finds the smallest lane with the given false positive rate, which is the number of tokens divided by the number of
         * cells.
         *
         * @param units the length of the range of the tokens at the precision of filters
         */
        Dimensions(int count, long units, double fpChance)
        {
            double cells = count / fpChance;
            int minSlots = roundUpToBlock(count / TARGET_LOAD);
            int bits = 1;
            while (bits < MAX_REMAINDER_BITS && Math.scalb((double) minSlots, bits) < cells)
                ++bits;

            // More slots with shorter remainders can take less space than slots at the target load.
            int moreSlots = roundUpToBlock(Math.scalb(cells, 1 - bits));
            boolean shorter = bits > 1 && byteSize(moreSlots, bits - 1) < byteSize(minSlots, bits);
            if (shorter)
                --bits;
            this.slots = shorter ? moreSlots : minSlots;
            this.slotWidth = divideUp(units, slots);
            // The remainders of a small range can need fewer bits.
            this.remainderBits = Math.min(bits, Math.max(1, QuotientFilter.ceilLog2(slotWidth)));
            this.cellWidth = divideUp(slotWidth, 1L << remainderBits);
        }

        /** The dimensions for the tokens of a range that has them at both ends. */
        static Dimensions of(int count, long first, long last, double fpChance)
        {
            return new Dimensions(count, ((last - first) >>> QuotientFilter.UNIT_SHIFT) + 1, fpChance);
        }

        private static long divideUp(long value, long divisor)
        {
            return (value + divisor - 1) / divisor;
        }

        private static int roundUpToBlock(double slots)
        {
            return Math.max(1, (int) Math.ceil(slots / Lane.BLOCK_SLOTS)) * Lane.BLOCK_SLOTS;
        }

        private static long byteSize(int slots, int remainderBits)
        {
            return Lane.byteSize(slots / Lane.BLOCK_SLOTS, remainderBits);
        }

        long byteSize()
        {
            return byteSize(slots, remainderBits);
        }

        boolean areOf(Lane lane)
        {
            return lane.slotWidth == slotWidth && lane.cellWidth == cellWidth && lane.remainderBits == remainderBits;
        }
    }

    /**
     * Adds a lane with the buffered tokens in the given range to a list. This can take more than one lane if the tokens are
     * distributed too unevenly, for example because the node does not have some part of the range.
     */
    private void encode(int from, int to, LaneList target, boolean withExtension) throws MemoryLimiter.ReachedMemoryLimitException
    {
        Lane lane = codec.encode(buffer, from, to, Dimensions.of(to - from, buffer[from], buffer[to - 1], fpChance));
        if (lane == null)
        {
            int middle = (from + to) >>> 1;
            encode(from, middle, target, withExtension);
            encode(middle, to, target, withExtension);
            return;
        }

        Memory memory = allocateLane(target, lane.byteSize());
        codec.writeLane(lane, memory);
        Memory extension = withExtension ? allocateExtension(lane, target.count) : null;
        if (extension != null)
            codec.writeExtension(lane, extension);
        target.add(lane.withMemory(memory));
    }

    private Memory allocateLane(LaneList target, long size) throws MemoryLimiter.ReachedMemoryLimitException
    {
        try
        {
            return target.allocate(size);
        }
        catch (MemoryLimiter.ReachedMemoryLimitException | OutOfMemoryError e)
        {
            if (extensions == null)
                throw e;
            // The filter is more important than being able to merge it.
            abandonExtensions(e);
            return target.allocate(size);
        }
    }

    private void abandonExtensions(Throwable e)
    {
        logger.warn("No memory to make a quotient filter mergeable: {}", e.getMessage());
        mergeable = false;
        releaseExtensions();
    }

    /**
     * @return the memory for the extension of the lane with the given index, or null if it has none, or if there is no memory
     *         for the extensions
     */
    private Memory allocateExtension(Lane lane, int index)
    {
        if (extensions == null)
            return null;

        long size = lane.extensionByteSize();
        if (index == extensions.length)
            extensions = Arrays.copyOf(extensions, index * 2);
        if (size == 0)
            return null;

        try
        {
            extensions[index] = QuotientFilter.allocate(size, memoryLimiter, failOnExceedingLimit);
            extensionBytes += size;
            return extensions[index];
        }
        catch (MemoryLimiter.ReachedMemoryLimitException | OutOfMemoryError e)
        {
            abandonExtensions(e);
            return null;
        }
    }

    /**
     * Releases everything that is only needed for adding keys, which is not possible any more.
     */
    @Override
    public void complete()
    {
        if (completed)
            return;

        if (buffered > 0)
            completeLanes(0, buffered);
        completed = true;
        buffered = 0;
        buffer = new long[0];
        codec = null;
        FileUtils.closeQuietly(merger);
        merger = null;
    }

    @Override
    public boolean isPresent(FilterKey key)
    {
        if (failed)
            return true;

        long token = QuotientFilter.truncate(QuotientFilter.token(key));
        if (Arrays.binarySearch(buffer, 0, buffered, token) >= 0)
            return true;
        for (int i = 0; i < lanes.count; ++i)
            if (token >= lanes.lanes[i].first && lanes.lanes[i].contains(token))
                return true;
        return false;
    }

    /**
     * @return a filter with the keys added so far
     */
    @Override
    public IFilter sharedCopy()
    {
        if (failed)
            return FilterFactory.AlwaysPresent;

        LaneList tail = new LaneList(memoryLimiter, failOnExceedingLimit);
        try
        {
            if (buffered > 0)
                encode(0, buffered, tail, false);
        }
        catch (MemoryLimiter.ReachedMemoryLimitException | OutOfMemoryError e)
        {
            tail.close();
            logger.error("Failed to create quotient filter: {}", e.getMessage());
            FilterFactory.metrics.incrementOOMError();
            return FilterFactory.AlwaysPresent;
        }
        Lane[] all = Arrays.copyOf(lanes.lanes, lanes.count + tail.count);
        System.arraycopy(tail.lanes, 0, all, lanes.count, tail.count);
        return new QuotientFilter(all, mergeable, sharedLanes.sharedCopy(), tail);
    }

    @Override
    public long serializedSize(boolean oldSerializationFormat)
    {
        complete();
        return failed ? 0 : QuotientFilter.serializedSize(lanes.lanes, lanes.count, extensions);
    }

    @Override
    public void serialize(DataOutputStreamPlus out, boolean oldSerializationFormat) throws IOException
    {
        complete();
        if (failed)
            throw new IllegalStateException("Not enough memory to create the filter");
        QuotientFilter.serialize(out, lanes.lanes, lanes.count, extensions);
        releaseExtensions();
    }

    @Override
    public boolean isInformative()
    {
        return !failed;
    }

    @Override
    public boolean isSerializable()
    {
        complete();
        return !failed;
    }

    /**
     * Whether the result can be merged with other filters. If not, compactions of its sstable have to look at all keys.
     */
    public boolean isMergeable()
    {
        complete();
        return mergeable && !failed;
    }

    /**
     * The size of the completed lanes, without the extensions, which are not used by readers.
     */
    @Override
    public long offHeapSize()
    {
        return lanes.bytes();
    }

    @Override
    public void clear()
    {
        throw new UnsupportedOperationException();
    }

    @Override
    public void close()
    {
        Throwables.maybeFail(close(null));
    }

    @Override
    public Throwable close(Throwable accumulate)
    {
        releaseExtensions();
        return Throwables.close(accumulate, FBUtilities.immutableListWithFilteredNulls(sharedLanes, merger));
    }

    @Override
    public void addTo(Ref.IdentityCollection identities)
    {
        sharedLanes.addTo(identities);
    }

    @Override
    public String toString()
    {
        return String.format("QuotientFilterBuilder[lanes=%d;buffered=%d%s]", lanes.count, buffered, failed ? ";failed" : "");
    }

    /** Frees the completed lanes when neither the builder nor any filter uses them. */
    private static class SharedLanes extends WrappedSharedCloseable
    {
        SharedLanes(LaneList lanes)
        {
            super(lanes);
        }

        private SharedLanes(SharedLanes copy)
        {
            super(copy);
        }

        @Override
        public SharedLanes sharedCopy()
        {
            return new SharedLanes(this);
        }
    }
}
