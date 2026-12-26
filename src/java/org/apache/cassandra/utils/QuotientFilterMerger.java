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

import java.io.Closeable;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileInputStreamPlus;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.Memory;
import org.apache.cassandra.utils.QuotientFilter.LaneEntry;

/**
 * The union of the tokens of serialized {@link QuotientFilter}s, truncated to the precision of filters, in their order.
 * It is read from the files a lane at a time, so the memory that a merge needs depends only on the number of files. Where
 * only one of the files has tokens, its lanes can be taken as they are.
 * <p>
 * The union has everything that any of the sstables has, including partitions that a compaction drops, unless whoever
 * uses it knows what they are (see {@link QuotientFilterBuilder#skip}).
 */
public abstract class QuotientFilterMerger implements Closeable
{
    private static final Logger logger = LoggerFactory.getLogger(QuotientFilterMerger.class);

    private static final int MERGED_BLOCK_TOKENS = 1024;

    /** The tokens to be returned next, from the index {@code next} to the index {@code count}. */
    long[] block = new long[0];
    int next;
    int count;

    /** The next token when {@link #moveBelow} was last done, thus not greater than any that remains. */
    private long lowerBound = Long.MIN_VALUE;

    /**
     * Opens the given filter files for merging.
     *
     * @return null if any of them is missing, is not a mergeable quotient filter, or cannot be read. The filter then has to
     *         be created from keys.
     */
    public static QuotientFilterMerger open(List<File> files)
    {
        if (files.isEmpty())
            return null;

        QuotientLaneCodec codec = new QuotientLaneCodec();
        List<QuotientFilterMerger> sources = new ArrayList<>(files.size());
        QuotientFilterMerger merger = null;
        try
        {
            for (File file : files)
            {
                Source source = Source.open(file, codec);
                if (source == null)
                    return null;
                sources.add(source);
            }
            merger = union(sources);
            return merger;
        }
        catch (IOException e)
        {
            logger.warn("Cannot merge quotient filters", e);
            return null;
        }
        finally
        {
            if (merger == null)
                sources.forEach(FileUtils::closeQuietly);
        }
    }

    private static QuotientFilterMerger union(List<QuotientFilterMerger> sources)
    {
        int size = sources.size();
        if (size == 1)
            return sources.get(0);
        return new Union(union(sources.subList(0, size / 2)), union(sources.subList(size / 2, size)));
    }

    /**
     * Replaces the content of the block, which has been consumed, with the tokens that follow.
     *
     * @return false if there are no more tokens. The block is empty then.
     */
    abstract boolean readBlock();

    /**
     * Skips tokens that are smaller than the given one. Some of them can remain.
     */
    abstract void skipBlocks(long token);

    final boolean hasNext()
    {
        return next < count || readBlock();
    }

    /**
     * @return the next token, which can be told without reading it, or {@link Long#MAX_VALUE} if there is none. That is not a
     *         truncated token.
     */
    abstract long peek();

    /**
     * @return the file whose next lane has the next tokens of the union, and all of them up to the lane's last one, which is
     *         smaller than the given token. Null if there is no such lane, or if a part of it was already read.
     */
    abstract Source nextLaneBelow(long token);

    /** Only valid after {@link #hasNext} has returned true. */
    final long next()
    {
        return block[next++];
    }

    /**
     * Skips all tokens that are smaller than the given one.
     */
    final void seek(long token)
    {
        if (next == count || block[count - 1] < token)
        {
            next = count;
            skipBlocks(token);
        }
        while (peek() < token && hasNext())
            ++next;
    }

    /**
     * Adds all tokens that are smaller than the given one to a filter, and moves past them.
     */
    final void moveBelow(long token, QuotientFilterBuilder to)
    {
        // Finding the next token can take a look at every file, which is too much for each of the keys before it.
        while (lowerBound < token && (lowerBound = peek()) < token)
        {
            Source source = nextLaneBelow(token);
            if (source != null && to.appendLane(source))
                continue;

            if (next == count)
                readBlock();
            int end = indexOf(token);
            to.append(block, next, end);
            next = end;
        }
    }

    /** The index in the block of the first remaining token that is not smaller than the given one, or the end of the block. */
    final int indexOf(long token)
    {
        if (block[count - 1] < token)
            return count;
        int index = Arrays.binarySearch(block, next, count, token);
        return index < 0 ? -1 - index : index;
    }

    /**
     * Moves past the given token if it is the next one.
     */
    final void skip(long token)
    {
        if (lowerBound <= token && peek() == token && hasNext())
            ++next;
    }

    @Override
    public abstract void close();

    private static class Union extends QuotientFilterMerger
    {
        private final QuotientFilterMerger left;
        private final QuotientFilterMerger right;

        Union(QuotientFilterMerger left, QuotientFilterMerger right)
        {
            this.left = left;
            this.right = right;
        }

        @Override
        boolean readBlock()
        {
            next = 0;
            count = 0;
            long nextLeft = left.peek();
            long nextRight = right.peek();
            QuotientFilterMerger lower = nextLeft < nextRight ? left : right;
            QuotientFilterMerger upper = lower == left ? right : left;
            if (!lower.hasNext())
                return false;

            if (block.length == 0)
                block = new long[MERGED_BLOCK_TOKENS];
            // The other side is not read before its next token is, even if the block does not get full: that may never be
            // needed, or be the first one of a lane that can be taken as a whole.
            int end = upper.next < upper.count ? lower.next : lower.indexOf(Math.max(nextLeft, nextRight));
            if (end > lower.next)
                copyBlock(lower, end);
            else if (upper.hasNext())
                mergeBlocks();
            return true;
        }

        @Override
        long peek()
        {
            return next < count ? block[next] : Math.min(left.peek(), right.peek());
        }

        @Override
        Source nextLaneBelow(long token)
        {
            if (next < count)
                return null;
            long nextLeft = left.peek();
            long nextRight = right.peek();
            return nextLeft < nextRight ? left.nextLaneBelow(Math.min(token, nextRight))
                                        : right.nextLaneBelow(Math.min(token, nextLeft));
        }

        private void mergeBlocks()
        {
            long[] leftBlock = left.block;
            long[] rightBlock = right.block;
            int l = left.next;
            int r = right.next;
            int leftCount = left.count;
            int rightCount = right.count;
            int to = 0;
            while (l < leftCount && r < rightCount && to < block.length)
            {
                long leftToken = leftBlock[l];
                long rightToken = rightBlock[r];
                // Without branches, because the order of tokens of different sstables is unpredictable.
                block[to++] = Math.min(leftToken, rightToken);
                l += leftToken <= rightToken ? 1 : 0;
                r += rightToken <= leftToken ? 1 : 0;
            }
            left.next = l;
            right.next = r;
            count = to;
        }

        private void copyBlock(QuotientFilterMerger from, int end)
        {
            count = Math.min(end - from.next, block.length);
            System.arraycopy(from.block, from.next, block, 0, count);
            from.next += count;
        }

        @Override
        void skipBlocks(long token)
        {
            left.seek(token);
            right.seek(token);
        }

        @Override
        public void close()
        {
            left.close();
            right.close();
        }
    }

    /** The tokens of one file. */
    static class Source extends QuotientFilterMerger
    {
        private final File file;
        /** Null until a lane is read. */
        private FileChannel channel;
        private final LaneEntry[] entries;
        private final int maxLaneTokens;
        private int nextLane;
        /** The position in the file of the next lane, and of the extension of that lane. */
        private long lanePosition;
        private long extensionPosition;
        /** Shared by the sources of a merge. */
        private final QuotientLaneCodec codec;

        private Source(File file, QuotientFilter.Header header, int maxLaneTokens, QuotientLaneCodec codec)
        {
            this.file = file;
            this.codec = codec;
            this.entries = header.entries;
            this.maxLaneTokens = maxLaneTokens;
            this.lanePosition = header.lanesPosition();
            this.extensionPosition = header.extensionsPosition();
        }

        static Source open(File file, QuotientLaneCodec codec) throws IOException
        {
            if (!file.exists() || file.length() == 0)
                return null;

            QuotientFilter.Header header;
            try (FileInputStreamPlus in = file.newInputStream())
            {
                if (in.readInt() != QuotientFilter.SERIALIZATION_MARKER)
                    return null;
                header = new QuotientFilter.Header(in);
            }
            if (!header.hasExtension)
                return null;
            if (file.length() != header.length())
                throw new IOException("Invalid length of quotient filter " + file);

            int maxLaneTokens = 0;
            for (LaneEntry entry : header.entries)
                maxLaneTokens = Math.max(maxLaneTokens, entry.lane.count);
            return new Source(file, header, maxLaneTokens, codec);
        }

        @Override
        void skipBlocks(long token)
        {
            while (nextLane < entries.length && entries[nextLane].lane.last < token)
                skipLane();
        }

        @Override
        long peek()
        {
            if (next < count)
                return block[next];
            return nextLane < entries.length ? entries[nextLane].lane.first : Long.MAX_VALUE;
        }

        @Override
        Source nextLaneBelow(long token)
        {
            return next == count && nextLane < entries.length && entries[nextLane].lane.last < token ? this : null;
        }

        /** The dimensions of the next lane. */
        QuotientFilter.Lane nextLane()
        {
            return entries[nextLane].lane;
        }

        /**
         * Reads the next lane as it is stored, and moves past it.
         *
         * @param memory    receives the lane, and must have its {@link QuotientFilter.Lane#byteSize}
         * @param extension receives the extension, and must have its {@link QuotientFilter.Lane#extensionByteSize}, or null if
         *                  that is not needed
         */
        void takeNextLane(Memory memory, Memory extension)
        {
            LaneEntry entry = entries[nextLane];
            try
            {
                read(lanePosition, QuotientFilter.asByteBuffer(memory), entry.checksum);
                if (extension != null)
                    read(extensionPosition, QuotientFilter.asByteBuffer(extension), entry.extensionChecksum);
            }
            catch (IOException e)
            {
                throw new CorruptSSTableException(e, file);
            }
            skipLane();
        }

        private void skipLane()
        {
            QuotientFilter.Lane lane = entries[nextLane++].lane;
            lanePosition += lane.byteSize();
            extensionPosition += lane.extensionByteSize();
        }

        @Override
        boolean readBlock()
        {
            next = 0;
            count = 0;
            if (nextLane == entries.length)
                return false;

            if (block.length == 0)
                block = new long[maxLaneTokens];
            LaneEntry entry = entries[nextLane];
            try
            {
                codec.decode(entry.lane,
                             read(lanePosition, allocate(entry.lane.byteSize()), entry.checksum),
                             read(extensionPosition, allocate(entry.lane.extensionByteSize()), entry.extensionChecksum),
                             block);
            }
            catch (IOException e)
            {
                // A part of the filter may already be merged and in use, thus it is too late to start over.
                throw new CorruptSSTableException(e, file);
            }
            count = entry.lane.count;
            skipLane();
            return true;
        }

        private static ByteBuffer allocate(long size)
        {
            return ByteBuffer.allocate(Math.toIntExact(size)).order(ByteOrder.LITTLE_ENDIAN);
        }

        /**
         * Fills the buffer.
         *
         * @return the buffer, ready to be read
         */
        private ByteBuffer read(long position, ByteBuffer bytes, int checksum) throws IOException
        {
            if (channel == null)
                channel = file.newReadChannel();
            while (bytes.hasRemaining())
                if (channel.read(bytes, position + bytes.position()) < 0)
                    throw new EOFException();
            bytes.flip();
            if (bytes.hasRemaining() && QuotientFilter.checksum(bytes.duplicate()) != checksum)
                throw new IOException("Invalid checksum of quotient filter lane");
            return bytes;
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(channel);
        }
    }
}
