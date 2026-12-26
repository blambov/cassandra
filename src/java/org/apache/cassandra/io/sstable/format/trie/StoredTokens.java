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
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.List;
import java.util.zip.CRC32;

import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileOutputStreamPlus;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.SyncUtil;

/// The tokens of the partitions of an sstable of the trie format, in their order, in a component of their own: what
/// the bloom filter of the sstable ([TokenFilter]) is made of, kept so that the filter of what a compaction writes
/// can be made of the tokens of what it reads, without any of them being read from the partitions. A bloom filter
/// cannot be made of bloom filters: the bits of two can only be put together in a filter of the same size, which
/// the tokens of both are too many for. A list of tokens can be merged with others ([Tokens#union]), cut at a
/// token, and have tokens taken out ([Section]), and the result is the list that the partitions of the result would
/// have given. It is read by compactions, and when the filter of an sstable has to be made again; it is not kept in
/// memory.
///
/// The component has the tokens in _runs_, one for every lane of the filter, i.e. of [TokenFilter#LANE_TOKENS]
/// tokens. A run is made of blocks of up to [#BLOCK_TOKENS] tokens: the number of tokens of the block less one in a
/// byte, the number of bits that the largest difference between two of its tokens that follow each other takes in
/// another, the first token in 8 bytes, and the differences in that many bits each, the lowest bits first, padded
/// to a whole byte. With tokens that are spread evenly this is about 2.5 bits more than the binary logarithm of the
/// distance between them for every token, and half a bit for what precedes the differences.
///
/// After the runs comes a directory with the first token, the position, the number of tokens and the checksum of
/// every run, by which a reader starts at the run that a token is in, and then the number of runs, the number of
/// tokens, the position of the directory, and a checksum of all that follows the runs. A reader checks a run before
/// it gives any of its tokens: a token that is lost here is a partition that the filters made of the list deny.
final class StoredTokens
{
    static final int BLOCK_TOKENS = 128;
    /// The words of 8 bytes that an array of bytes has at any of its indexes, with the first byte as the lowest.
    private static final VarHandle LONGS = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
    private static final long MAGIC = 0x544F4B454E533031L;
    /// What a block has before its differences.
    private static final int HEADER_BYTES = 2 + Long.BYTES;
    private static final int DIRECTORY_ENTRY_BYTES = 2 * Long.BYTES + 2 * Integer.BYTES;
    /// The bytes after the directory, and the ones of them that their checksum is of.
    private static final int FOOTER_BYTES = 3 * Long.BYTES + 4 * Integer.BYTES;
    private static final int FOOTER_CHECKED_BYTES = 2 * Long.BYTES + 3 * Integer.BYTES;

    private StoredTokens()
    {
    }

    /// Writes the component from the lanes of the filter that is made of the same tokens.
    static final class Writer implements TokenFilter.LaneReceiver, Closeable
    {
        private final File file;
        private FileOutputStreamPlus out;
        private long position;
        private long tokens;

        private long[] firstTokens = new long[4];
        private long[] positions = new long[4];
        private int[] counts = new int[4];
        private int[] checksums = new int[4];
        private int runs;

        private byte[] buffer = new byte[0];
        private final CRC32 crc = new CRC32();

        Writer(File file)
        {
            this.file = file;
        }

        @Override
        public void lane(long[] lane, int count) throws IOException
        {
            if (out == null)
                out = file.newOutputStream(File.WriteMode.OVERWRITE);
            if (runs == firstTokens.length)
            {
                firstTokens = Arrays.copyOf(firstTokens, runs * 2);
                positions = Arrays.copyOf(positions, runs * 2);
                counts = Arrays.copyOf(counts, runs * 2);
                checksums = Arrays.copyOf(checksums, runs * 2);
            }

            int length = 0;
            for (int start = 0; start < count; start += BLOCK_TOKENS)
            {
                int blockCount = Math.min(BLOCK_TOKENS, count - start);
                // with room for a whole word to be written for the last bytes
                int needed = length + HEADER_BYTES + blockCount * Long.BYTES;
                if (buffer.length < needed)
                    buffer = Arrays.copyOf(buffer, Math.max(needed, buffer.length * 2));
                length = block(lane, start, start + blockCount, buffer, length);
            }
            crc.reset();
            crc.update(buffer, 0, length);
            out.write(buffer, 0, length);

            firstTokens[runs] = lane[0];
            positions[runs] = position;
            counts[runs] = count;
            checksums[runs++] = (int) crc.getValue();
            position += length;
            tokens += count;
        }

        /// Writes the tokens of `lane` from `start` to `end` as a block at the given position of the buffer, and
        /// returns where it ends.
        private static int block(long[] lane, int start, int end, byte[] buffer, int position)
        {
            long bits = 0;
            for (int i = start + 1; i < end; ++i)
                bits |= lane[i] - lane[i - 1];
            int width = Long.SIZE - Long.numberOfLeadingZeros(bits);

            buffer[position] = (byte) (end - start - 1);
            buffer[position + 1] = (byte) width;
            LONGS.set(buffer, position + 2, Long.reverseBytes(lane[start]));
            position += HEADER_BYTES;

            // The differences one after the other, a word at a time.
            long word = 0;
            int filled = 0;
            for (int i = start + 1; i < end; ++i)
            {
                long difference = lane[i] - lane[i - 1];
                word |= difference << filled;
                filled += width;
                if (filled >= Long.SIZE)
                {
                    LONGS.set(buffer, position, word);
                    position += Long.BYTES;
                    filled -= Long.SIZE;
                    // what did not fit; nothing of the difference if it ended with the word
                    word = filled > 0 ? difference >>> (width - filled) : 0;
                }
            }
            LONGS.set(buffer, position, word);
            return position + ((filled + Byte.SIZE - 1) >>> 3);
        }

        /// Writes what follows the runs, and makes sure that the component is in its file.
        void finish() throws IOException
        {
            if (out == null)
                out = file.newOutputStream(File.WriteMode.OVERWRITE);
            ByteBuffer end = ByteBuffer.allocate(runs * DIRECTORY_ENTRY_BYTES + FOOTER_BYTES);
            for (int i = 0; i < runs; ++i)
            {
                end.putLong(firstTokens[i]);
                end.putLong(positions[i]);
                end.putInt(counts[i]);
                end.putInt(checksums[i]);
            }
            end.putInt(0);
            end.putInt(runs);
            end.putLong(tokens);
            end.putLong(position);
            end.putInt(0);
            crc.reset();
            crc.update(end.array(), 0, end.position());
            end.putInt((int) crc.getValue());
            end.putLong(MAGIC);
            out.write(end.array());
            out.flush();
            SyncUtil.force(out.getChannel(), true);
            out.close();
            out = null;
        }

        /// Forgets what was written, for the tokens to be given again from the first.
        void restart() throws IOException
        {
            if (out != null)
            {
                out.close();
                out = null;
            }
            position = 0;
            tokens = 0;
            runs = 0;
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(out);
            out = null;
        }
    }

    /// What tokens are given to, in their order.
    interface Receiver
    {
        /// Takes a token that is no less than the ones given before. One that is given again is taken once.
        void add(long token) throws IOException;

        /// Takes the tokens that `tokens` has from the index `from` to the index `to`, each of which is greater than
        /// the one before it, and the first no less than the ones given before.
        void add(long[] tokens, int from, int to) throws IOException;
    }

    /// Tokens that are read in their order, each once.
    abstract static class Tokens implements Closeable
    {
        /// The tokens that were read last and are given next, from the index `next` to the index `count`.
        final long[] block;
        int next;
        int count;

        Tokens(int blockSize)
        {
            block = new long[blockSize];
        }

        /// Puts the tokens that follow the ones of `block` in their place, at least one of them, and `next` at the
        /// first. Returns false if there are none, and leaves `block` empty. To be called when all of the ones in
        /// `block` have been given.
        abstract boolean readBlock();

        /// Goes on to a place from which [#readBlock] gives all tokens that are no less than the given one, and can
        /// give some that are less. To be called when all of `block` is less.
        abstract void skipBlocks(long token);

        /// The union of the given tokens. It takes over the given ones, which are closed with it.
        static Tokens union(List<? extends Tokens> tokens)
        {
            int size = tokens.size();
            if (size == 0)
                return new None();
            return size == 1 ? tokens.get(0) : new Merged(union(tokens.subList(0, size / 2)), union(tokens.subList(size / 2, size)));
        }

        final boolean hasNext()
        {
            return next < count || readBlock();
        }

        /// The next token. To be called after [#hasNext] has said that there is one, as [#next].
        final long peek()
        {
            return block[next];
        }

        final long next()
        {
            return block[next++];
        }

        /// The index of the first token of `block` from `next` on that is no less than the given one, where the
        /// last one is no less.
        private int indexOf(long token)
        {
            int index = Arrays.binarySearch(block, next, count, token);
            return index >= 0 ? index : -1 - index;
        }

        /// Goes on to the first token that is no less than the given one, which is then the next. Does nothing if
        /// the next token is already no less.
        final void seek(long token)
        {
            if (next == count || block[count - 1] < token)
            {
                next = count;
                skipBlocks(token);
                while (readBlock() && block[count - 1] < token)
                    next = count;
                if (next == count)
                    return;
            }
            next = indexOf(token);
        }

        /// Gives the tokens below the given one to the given receiver, and goes on to the ones after them.
        final void moveBelow(long token, Receiver to) throws IOException
        {
            while (hasNext() && block[next] < token)
            {
                int end = block[count - 1] < token ? count : indexOf(token);
                to.add(block, next, end);
                next = end;
            }
        }

        /// Gives the tokens up to and including the given one to the given receiver, and goes on to the ones after
        /// them.
        final void moveThrough(long token, Receiver to) throws IOException
        {
            moveBelow(token, to);
            if (hasNext() && block[next] == token)
                to.add(block[next++]);
        }

        /// Leaves the given token out, if it is the next one.
        final void skip(long token)
        {
            if (hasNext() && block[next] == token)
                ++next;
        }

        @Override
        public abstract void close();
    }

    private static final class None extends Tokens
    {
        None()
        {
            super(0);
        }

        @Override
        boolean readBlock()
        {
            return false;
        }

        @Override
        void skipBlocks(long token)
        {
        }

        @Override
        public void close()
        {
        }
    }

    /// The tokens of a component. One that turns out not to be what was written when a run is read is reported as
    /// corruption of its file, and a failure to read it as a read error of that file: it is not what is being
    /// written that has failed.
    static final class Source extends Tokens
    {
        private final File file;
        private final FileChannel channel;
        private final long totalTokens;
        private final long[] firstTokens;
        private final long[] positions;
        private final int[] counts;
        private final int[] checksums;
        private final long directoryPosition;
        private final CRC32 crc = new CRC32();

        /// The run that is being read, and how many of its tokens are still to be taken from its bytes; -1 if these
        /// have not been read.
        private int run;
        private int leftInRun = -1;
        /// The bytes of the run, which are read and checked as a whole before any of its tokens is given, with room
        /// after them for whole words to be read of the last ones; where the next block starts in them, and where
        /// they end.
        private byte[] bytes = new byte[0];
        private int offset;
        private int limit;

        Source(File file) throws IOException
        {
            super(BLOCK_TOKENS);
            this.file = file;
            channel = FileChannel.open(file.toPath(), StandardOpenOption.READ);
            try
            {
                long length = channel.size();
                if (length < FOOTER_BYTES)
                    throw new IOException(file + " is too short to be the tokens of an sstable: " + length + " bytes");
                ByteBuffer footer = ByteBuffer.allocate(FOOTER_BYTES);
                readFully(footer, length - FOOTER_BYTES);
                int reserved = footer.getInt();
                int runs = footer.getInt();
                totalTokens = footer.getLong();
                directoryPosition = footer.getLong();
                footer.getInt();
                int checksum = footer.getInt();
                if (footer.getLong() != MAGIC)
                    throw new IOException(file + " is not the tokens of an sstable");
                if (reserved != 0 || runs < 0 || totalTokens < 0 || directoryPosition < 0
                    || directoryPosition + (long) runs * DIRECTORY_ENTRY_BYTES + FOOTER_BYTES != length)
                    throw new IOException(file + " is not the whole of the tokens of an sstable");

                ByteBuffer directory = ByteBuffer.allocate(runs * DIRECTORY_ENTRY_BYTES);
                readFully(directory, directoryPosition);
                crc.update(directory.array(), 0, directory.limit());
                crc.update(footer.array(), 0, FOOTER_CHECKED_BYTES);
                if ((int) crc.getValue() != checksum)
                    throw new IOException(file + " does not end with what it was written with");

                firstTokens = new long[runs];
                positions = new long[runs];
                counts = new int[runs];
                checksums = new int[runs];
                long tokens = 0;
                for (int i = 0; i < runs; ++i)
                {
                    firstTokens[i] = directory.getLong();
                    positions[i] = directory.getLong();
                    counts[i] = directory.getInt();
                    checksums[i] = directory.getInt();
                    tokens += counts[i];
                    if (counts[i] <= 0 || positions[i] < 0 || positions[i] >= directoryPosition
                        || i > 0 && (positions[i] <= positions[i - 1] || firstTokens[i] <= firstTokens[i - 1]))
                        throw new IOException(file + " has a run of tokens that it cannot have");
                }
                if (tokens != totalTokens)
                    throw new IOException(file + " has " + tokens + " tokens in its runs, and says that it has " + totalTokens);
            }
            catch (Throwable t)
            {
                close();
                throw t;
            }
        }

        /// Fills the given buffer, which must be at its start, from the given position of the file.
        private void readFully(ByteBuffer into, long position) throws IOException
        {
            while (into.hasRemaining())
            {
                int read = channel.read(into, position + into.position());
                if (read < 0)
                    throw new IOException(file + " ends at " + (position + into.position()) + ", before it should");
            }
            into.flip();
        }

        /// The number of tokens of the component.
        long tokens()
        {
            return totalTokens;
        }

        private CorruptSSTableException corrupt(String message, Object... arguments)
        {
            return new CorruptSSTableException(new IOException(String.format(message, arguments)), file);
        }

        @Override
        void skipBlocks(long token)
        {
            // On to the last run that begins at or before the token, if that is not one that has been left behind.
            int index = Arrays.binarySearch(firstTokens, token);
            int last = index >= 0 ? index : -2 - index;
            if (last > run)
            {
                run = last;
                leftInRun = -1;
            }
        }

        /// Reads the bytes of the run that is being read, which must be what was written.
        private void readRun()
        {
            long start = positions[run];
            long length = (run + 1 < positions.length ? positions[run + 1] : directoryPosition) - start;
            // No run of this many tokens is longer.
            if (length > (long) counts[run] * (Long.BYTES + 1) + HEADER_BYTES)
                throw corrupt("Run %d has %d bytes for %d tokens", run, length, counts[run]);
            if (bytes.length < length + 2 * Long.BYTES)
                bytes = new byte[(int) length + 2 * Long.BYTES];
            try
            {
                readFully(ByteBuffer.wrap(bytes, 0, (int) length), start);
            }
            catch (IOException e)
            {
                throw new FSReadError(e, file);
            }
            crc.reset();
            crc.update(bytes, 0, (int) length);
            if ((int) crc.getValue() != checksums[run])
                throw corrupt("Run %d does not have the checksum that it was written with", run);
            offset = 0;
            limit = (int) length;
            leftInRun = counts[run];
        }

        @Override
        boolean readBlock()
        {
            if (leftInRun == 0)
            {
                if (offset != limit)
                    throw corrupt("Run %d has more than its tokens", run);
                ++run;
                leftInRun = -1;
            }
            if (leftInRun < 0)
            {
                if (run >= firstTokens.length)
                {
                    next = count = 0;
                    return false;
                }
                readRun();
            }

            byte[] bytes = this.bytes;
            if (limit - offset < HEADER_BYTES)
                throw corrupt("Run %d ends before its tokens do", run);
            int size = (bytes[offset] & 0xFF) + 1;
            int width = bytes[offset + 1];
            long value = Long.reverseBytes((long) LONGS.get(bytes, offset + 2));
            int length = HEADER_BYTES + (int) (((long) (size - 1) * width + Byte.SIZE - 1) >>> 3);
            if (size > leftInRun || size > BLOCK_TOKENS || width < 0 || width > Long.SIZE || limit - offset < length)
                throw corrupt("Run %d has a block that it cannot have", run);

            long[] block = this.block;
            block[0] = value;
            long mask = width == Long.SIZE ? -1L : (1L << width) - 1;
            int start = offset + HEADER_BYTES;
            long bit = 0;
            for (int i = 1; i < size; ++i, bit += width)
            {
                int at = start + (int) (bit >>> 3);
                int inByte = (int) bit & 7;
                long difference = (long) LONGS.get(bytes, at) >>> inByte;
                if (inByte + width > Long.SIZE)
                    difference |= (long) bytes[at + Long.BYTES] << (Long.SIZE - inByte);
                value += difference & mask;
                block[i] = value;
            }
            offset += length;
            leftInRun -= size;
            next = 0;
            count = size;
            return true;
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(channel);
        }
    }

    /// The tokens that at least one of two others has. The ones of more than two are put together in pairs, which
    /// takes every token through as many of these as the logarithm of their number.
    private static final class Merged extends Tokens
    {
        private final Tokens left;
        private final Tokens right;

        Merged(Tokens left, Tokens right)
        {
            super(4 * BLOCK_TOKENS);
            this.left = left;
            this.right = right;
        }

        @Override
        boolean readBlock()
        {
            int size = 0;
            while (size < block.length)
            {
                boolean hasLeft = left.hasNext();
                boolean hasRight = right.hasNext();
                if (hasLeft && hasRight)
                    size = merge(size);
                else if (hasLeft)
                    size = take(left, size);
                else if (hasRight)
                    size = take(right, size);
                else
                    break;
            }
            next = 0;
            count = size;
            return size > 0;
        }

        /// Takes as many of the tokens in the block of the given one as there is room for after `size` tokens, and
        /// returns the number of tokens with these.
        private int take(Tokens from, int size)
        {
            int length = Math.min(from.count - from.next, block.length - size);
            System.arraycopy(from.block, from.next, block, size, length);
            from.next += length;
            return size + length;
        }

        /// Merges the tokens in the blocks of the two, until those of one are all taken or there is no more room.
        private int merge(int size)
        {
            // Where the two do not overlap, as when sstables have ranges of tokens of their own.
            if (left.block[left.count - 1] < right.block[right.next])
                return take(left, size);
            if (right.block[right.count - 1] < left.block[left.next])
                return take(right, size);

            long[] block = this.block;
            long[] leftBlock = left.block;
            long[] rightBlock = right.block;
            int l = left.next;
            int r = right.next;
            while (true)
            {
                // Every step takes at most one token of each.
                int steps = Math.min(block.length - size, Math.min(left.count - l, right.count - r));
                if (steps == 0)
                    break;
                for (; steps > 0; --steps)
                {
                    long fromLeft = leftBlock[l];
                    long fromRight = rightBlock[r];
                    // Which one is less cannot be predicted, so this is not to be made of branches.
                    block[size++] = Math.min(fromLeft, fromRight);
                    l += fromLeft <= fromRight ? 1 : 0;
                    r += fromRight <= fromLeft ? 1 : 0;
                }
            }
            left.next = l;
            right.next = r;
            return size;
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

    /// The tokens of a section of what a compaction writes, i.e. of one of its sstables, which the filter and the
    /// list of the tokens of that sstable are made of. Some partitions of the section are taken from the sources of
    /// the compaction in the form that they are stored in, without the writer seeing their keys, so their tokens
    /// are taken from the lists of these sources: the section has all tokens that the sources have from the token of
    /// its first partition to the one of its last, but for the ones of the partitions that were walked and of which
    /// nothing was left ([#dropped]). Another partition can have the token of one of these. It is then below the
    /// node of that token in the trie, which the walk has been in, so it was either walked as well or taken there,
    /// and what is written of either is told ([#present]) and has its token given whatever the lists have. The
    /// tokens of the partitions that are walked and written are told in any case, as they can be of sources whose
    /// lists are not among these.
    ///
    /// What is told must come in the order of the tokens. This is the order in which a walk leaves the partitions,
    /// and in which it is in the nodes of their tokens. Of what is taken whole above these nodes, or with them, which
    /// can be ahead of the walk, nothing is to be told: no partition with a token of it is walked, so none can be
    /// dropped, and the lists have its tokens.
    static final class Section
    {
        private final Tokens sources;
        private final Receiver to;

        /// @param sources the tokens of the sources that partitions can be taken from, of which the next one is the
        ///                first that is no less than the token of the first partition of the section
        /// @param to what is given the tokens of the section
        Section(Tokens sources, Receiver to)
        {
            this.sources = sources;
            this.to = to;
        }

        /// Tells that the section has something with the given token, which is no less than any told before.
        void present(long token) throws IOException
        {
            sources.moveBelow(token, to);
            to.add(token);
        }

        /// Tells that nothing was left of a partition with the given token, which is no less than any told before.
        void dropped(long token) throws IOException
        {
            sources.moveBelow(token, to);
            sources.skip(token);
        }

        /// Ends the section, whose last partition that was written has the given token.
        void end(long last) throws IOException
        {
            sources.moveThrough(last, to);
        }
    }
}
