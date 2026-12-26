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
 * It is read from the files a lane at a time, so the memory that a merge needs depends only on the number of files.
 * <p>
 * The union has everything that any of the sstables has, including partitions that a compaction drops, unless whoever
 * uses it knows what they are (see {@link QuotientFilterBuilder#skip}).
 */
public abstract class QuotientFilterMerger implements Closeable
{
    private static final Logger logger = LoggerFactory.getLogger(QuotientFilterMerger.class);

    private static final int MERGED_BLOCK_TOKENS = 1024;

    /** The tokens to be returned next, from the index {@code next} to the index {@code count}. */
    final long[] block;
    int next;
    int count;

    private QuotientFilterMerger(int blockTokens)
    {
        this.block = new long[blockTokens];
    }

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

        List<QuotientFilterMerger> sources = new ArrayList<>(files.size());
        QuotientFilterMerger merger = null;
        try
        {
            for (File file : files)
            {
                Source source = Source.open(file);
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

    /** The next token. Only valid after {@link #hasNext} has returned true, as {@link #next}. */
    final long peek()
    {
        return block[next];
    }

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
        while (hasNext() && peek() < token)
            ++next;
    }

    /**
     * Adds all tokens that are smaller than the given one to a filter, and moves past them.
     */
    final void moveBelow(long token, QuotientFilterBuilder to)
    {
        while (hasNext() && peek() < token)
        {
            int end = count;
            if (block[count - 1] >= token)
            {
                end = Arrays.binarySearch(block, next, count, token);
                if (end < 0)
                    end = -1 - end;
            }
            to.append(block, next, end);
            next = end;
        }
    }

    /**
     * Moves past the given token if it is the next one.
     */
    final void skip(long token)
    {
        if (hasNext() && peek() == token)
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
            super(MERGED_BLOCK_TOKENS);
            this.left = left;
            this.right = right;
        }

        @Override
        boolean readBlock()
        {
            next = 0;
            count = 0;
            while (count < block.length)
            {
                boolean hasLeft = left.hasNext();
                boolean hasRight = right.hasNext();
                if (hasLeft && hasRight)
                    mergeBlocks();
                else if (hasLeft)
                    copyBlock(left);
                else if (hasRight)
                    copyBlock(right);
                else
                    break;
            }
            return count > 0;
        }

        private void mergeBlocks()
        {
            long[] leftBlock = left.block;
            long[] rightBlock = right.block;
            int l = left.next;
            int r = right.next;
            int leftCount = left.count;
            int rightCount = right.count;
            int to = count;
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

        private void copyBlock(QuotientFilterMerger from)
        {
            int length = Math.min(from.count - from.next, block.length - count);
            System.arraycopy(from.block, from.next, block, count, length);
            from.next += length;
            count += length;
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
    private static class Source extends QuotientFilterMerger
    {
        private final File file;
        private final FileChannel channel;
        private final LaneEntry[] entries;
        private int nextLane;
        /** The position in the file of the next lane, and of the extension of that lane. */
        private long lanePosition;
        private long extensionPosition;
        private ByteBuffer readBuffer = ByteBuffer.allocate(0);

        private Source(File file, FileChannel channel, QuotientFilter.Header header, int maxLaneTokens)
        {
            super(maxLaneTokens);
            this.file = file;
            this.channel = channel;
            this.entries = header.entries;
            this.lanePosition = header.lanesPosition();
            this.extensionPosition = header.extensionsPosition();
        }

        static Source open(File file) throws IOException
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
            return new Source(file, file.newReadChannel(), header, maxLaneTokens);
        }

        @Override
        void skipBlocks(long token)
        {
            while (nextLane < entries.length && entries[nextLane].lane.last < token)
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

            LaneEntry entry = entries[nextLane];
            long extensionSize = entry.lane.extensionByteSize();
            try (Memory memory = read(lanePosition, entry.lane.byteSize());
                 Memory extension = extensionSize > 0 ? read(extensionPosition, extensionSize) : null)
            {
                if (extension != null && QuotientFilter.checksum(extension) != entry.extensionChecksum)
                    throw new IOException("Invalid checksum of quotient filter extension");
                entry.load(memory).decode(extension, block);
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

        private Memory read(long position, long size) throws IOException
        {
            if (readBuffer.capacity() < size)
                readBuffer = ByteBuffer.allocate(Math.toIntExact(size));
            readBuffer.clear().limit((int) size);
            while (readBuffer.hasRemaining())
                if (channel.read(readBuffer, position + readBuffer.position()) < 0)
                    throw new EOFException();
            Memory memory = Memory.allocate(size);
            memory.setBytes(0, readBuffer.array(), 0, (int) size);
            return memory;
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(channel);
        }
    }
}
