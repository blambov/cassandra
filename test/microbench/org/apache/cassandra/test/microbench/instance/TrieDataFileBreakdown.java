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

package org.apache.cassandra.test.microbench.instance;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Locale;

import org.apache.cassandra.db.partitions.PartitionTriePayloads;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;

/// Says what the bytes of the data files of trie sstables are used for.
///
/// A data file is one on-disk trie whose root is at the end of the file. [#add] visits every node of it from the
/// root, reading the nodes as `OnDiskTrie.md` describes them and their payloads as [PartitionTriePayloads] describes
/// them, and adds each byte to one of the categories that [#report] lists:
/// - the bytes of the nodes that make up the paths (transition bytes, node codes, pointers to children, the bitmaps
///   of bitmap nodes, relays), by the part of the key that the path stands for: token and partition key, clustering,
///   column, cell path;
/// - the bytes of the nodes that hold content (node code, the length of the content, the pointer to a deletion
///   branch) and of the content itself (flags, timestamp, TTL and local deletion time, value), by what the
///   content is: partition marker, row marker, complex column marker, cell;
/// - the paths and the markers of the deletion branches, which are not taken apart further;
/// - padding, which is what no node covers: the page-aware writer leaves it where nothing fits the rest of a page.
///
/// This reads the bytes by itself instead of going through the reader of the format, which is how it can tell what
/// each of them is, and the price is that it has to be changed together with the format. It checks what it can: no
/// byte may belong to two nodes, every payload must be exactly as long as its fields, and what is left over as
/// padding is reported separately if it is not zeros. A file that fails a check, or has something this does not know,
/// is refused with an exception.
public class TrieDataFileBreakdown
{
    // The part of the key that the path a node is on stands for. Content moves the walk to the next one.
    private static final int KEY = 0;
    private static final int CLUSTERING = 1;
    private static final int COLUMN = 2;
    private static final int CELL_PATH = 3;
    private static final int DELETION = 4;
    private static final String[] LEVELS = { "partition key path", "clustering path", "column path", "cell path", "deletion branch paths" };

    // What the bytes of the nodes that lead to children are.
    private static final int TRANSITIONS = 0;
    private static final int NODE_CODES = 1;
    private static final int POINTERS = 2;
    private static final int BITMAPS = 3;
    private static final int RELAYS = 4;
    private static final int SPANS = 5;
    private static final int MARKERS = 6;
    private static final String[] PATH_PARTS = { "transitions", "node codes", "pointers", "bitmaps", "relays", "spans", "scattered markers" };

    // The node that gives the span of the children of a node which were written away from it.
    private static final int SPAN_CODE = 0xF1;
    private static final int SPAN_BYTES = 6;
    // The marker of a node whose children are not stored directly before it as one piece.
    private static final int SCATTERED_CODE = 0xF0;

    // What a node with a payload holds.
    private static final int PARTITION = 0;
    private static final int ROW = 1;
    private static final int COMPLEX_COLUMN = 2;
    private static final int CELL = 3;
    private static final int DELETION_MARKER = 4;
    /// A node of the live branch that has a deletion branch and no content.
    private static final int NO_CONTENT = 5;
    /// A payload that only gives a context to what is below it, where a branch was copied from another sstable.
    private static final int CONTEXT = 6;
    private static final String[] KINDS = { "partition marker", "row marker", "complex column marker", "cell", "deletion markers", "nodes with only a deletion branch", "context of copied branch" };

    // What the bytes of a node with a payload are.
    private static final int CODE = 0;
    private static final int LENGTH = 1;
    private static final int BRANCH_POINTER = 2;
    private static final int FLAGS = 3;
    private static final int TIMESTAMP = 4;
    private static final int EXPIRATION = 5;
    private static final int VALUE = 6;
    private static final String[] CONTENT_PARTS = { "node code", "content length", "deletion branch pointer", "flags", "timestamp", "ttl and local deletion time", "value" };

    private static final int[] EXPIRATION_FLAGS = { PartitionTriePayloads.HAS_TTL, PartitionTriePayloads.HAS_LOCAL_TIME };

    private final long[][] paths = new long[LEVELS.length][PATH_PARTS.length];
    private final long[][] contents = new long[KINDS.length][CONTENT_PARTS.length];
    private long padding;
    private long nonZeroPadding;
    private long bytes;
    private int files;

    // The file being walked.
    private ByteBuffer buffer;
    private BitSet covered;
    private long[] stack = new long[1 << 12];
    private int stackSize;

    /// The number of files added.
    public int files()
    {
        return files;
    }

    /// Adds the bytes of the given data file of a trie sstable, which must be smaller than 2 GiB.
    public void add(File dataFile) throws IOException
    {
        try (FileChannel channel = FileChannel.open(dataFile.toPath(), StandardOpenOption.READ))
        {
            long length = channel.size();
            if (length > Integer.MAX_VALUE)
                throw new IllegalArgumentException(dataFile + " is too large to break down: " + length + " bytes");
            if (length == 0)
                return;

            buffer = channel.map(FileChannel.MapMode.READ_ONLY, 0, length);
            try
            {
                covered = new BitSet((int) length);
                walk((int) length);

                long uncovered = length - covered.cardinality();
                for (int i = covered.nextClearBit(0); i < length; i = covered.nextClearBit(i + 1))
                    if (buffer.get(i) != 0)
                        ++nonZeroPadding;
                padding += uncovered;
                bytes += length;
                ++files;
            }
            finally
            {
                FileUtils.clean(buffer);
                buffer = null;
                covered = null;
            }
        }
    }

    private int unsignedByte(int position)
    {
        return buffer.get(position) & 0xFF;
    }

    private void push(long position, int level)
    {
        if (position <= 0 || position > buffer.limit())
            throw new IllegalStateException("A pointer leads outside the file, to " + position);
        if (stackSize == stack.length)
            stack = Arrays.copyOf(stack, stackSize * 2);
        stack[stackSize++] = ((long) level << 32) | position;
    }

    private void cover(int from, int to)
    {
        if (from < 0)
            throw new IllegalStateException("A node that ends at " + to + " starts before the file");
        int set = covered.nextSetBit(from);
        if (set >= 0 && set < to)
            throw new IllegalStateException("Byte " + set + " belongs to two nodes");
        covered.set(from, to);
    }

    /// A pointer of the given number of bytes, stored with its lowest byte first.
    private long pointer(int from, int length)
    {
        long delta = 0;
        for (int i = 0; i < length; ++i)
            delta |= (long) unsignedByte(from + i) << (8 * i);
        return delta;
    }

    /// The size of the unsigned vint that starts at the given position.
    private int vintSize(int position)
    {
        return 1 + Integer.numberOfLeadingZeros(~unsignedByte(position) & 0xFF) - 24;
    }

    // The byte-reversed unsigned vint that ends before a position, as read by readReversedVInt.
    private long reversedVInt;
    private int reversedVIntSize;

    private void readReversedVInt(int end)
    {
        int first = unsignedByte(end - 1);
        int extra = Integer.numberOfLeadingZeros(~first & 0xFF) - 24;
        long value = first & (0xFF >> extra);
        for (int i = 1; i <= extra; ++i)
            value = (value << 8) | unsignedByte(end - 1 - i);
        reversedVInt = value;
        reversedVIntSize = extra + 1;
    }

    // What the last payload was, and where the walk continues below it, as set by content.
    private int kind;
    private int levelBelow;

    /// Adds the payload of the given position and length, of a node at the given level.
    private void content(int start, int length, int level)
    {
        if (level == DELETION)
        {
            kind = DELETION_MARKER;
            levelBelow = DELETION;
            contents[kind][VALUE] += length;
            return;
        }

        int position = start + 1;
        int flags = buffer.get(start);
        if ((flags & (PartitionTriePayloads.KIND_MASK | PartitionTriePayloads.STATE_MASK)) == PartitionTriePayloads.CONTEXT_ONLY)
        {
            kind = CONTEXT;
            levelBelow = level;
        }
        else switch (flags & PartitionTriePayloads.KIND_MASK)
        {
            case PartitionTriePayloads.KIND_PARTITION:
                kind = PARTITION;
                levelBelow = CLUSTERING;
                break;
            case PartitionTriePayloads.KIND_COMPLEX_COLUMN:
                kind = COMPLEX_COLUMN;
                levelBelow = CELL_PATH;
                break;
            case PartitionTriePayloads.KIND_ROW:
                kind = ROW;
                levelBelow = COLUMN;
                break;
            default:
                kind = CELL;
                levelBelow = level;
                break;
        }
        contents[kind][FLAGS] += 1;
        if ((flags & PartitionTriePayloads.HAS_TIMESTAMP) != 0)
        {
            int size = vintSize(position);
            contents[kind][TIMESTAMP] += size;
            position += size;
        }
        for (int flag : EXPIRATION_FLAGS)
        {
            if ((flags & flag) != 0)
            {
                int size = vintSize(position);
                contents[kind][EXPIRATION] += size;
                position += size;
            }
        }
        // The value of a cell is the rest of its payload.
        if (kind == CELL && position <= start + length)
        {
            contents[kind][VALUE] += start + length - position;
            position = start + length;
        }
        if (position != start + length)
            throw new IllegalStateException("The payload at " + start + " (" + KINDS[kind] + ") has " + length +
                                            " bytes, and its fields take " + (position - start));
    }

    private void walk(int root)
    {
        push(root, KEY);
        while (stackSize > 0)
        {
            long top = stack[--stackSize];
            int position = (int) top;
            int level = (int) (top >>> 32);
            int code = unsignedByte(position - 1);
            int type = code >> 3;
            if (type < 8)
            {
                // Leaf, 00nnnnnn: n bytes of content.
                int length = code & 0x3F;
                cover(position - 1 - length, position);
                content(position - 1 - length, length, level);
                contents[kind][CODE] += 1;
            }
            else if (type < 16)
            {
                // Chain, 01nnnnnn: n + 1 transitions, and the child before them.
                int length = (code & 0x3F) + 1;
                cover(position - 1 - length, position);
                paths[level][TRANSITIONS] += length;
                paths[level][NODE_CODES] += 1;
                push(position - 1 - length, level);
            }
            else if (type < 28)
            {
                // Sparse, 1nnnnnbb: n + 2 transitions, and a pointer of b + 1 bytes for each child but the first.
                int count = ((code >> 2) & 0x1F) + 2;
                int pointerSize = (code & 3) + 1;
                int transitions = position - 1 - count;
                int start = transitions - (count - 1) * pointerSize;
                cover(start, position);
                paths[level][TRANSITIONS] += count;
                paths[level][NODE_CODES] += 1;
                paths[level][POINTERS] += (count - 1) * pointerSize;
                push(start, level);
                for (int i = 1; i < count; ++i)
                    push(start - pointer(transitions - i * pointerSize, pointerSize), level);
            }
            else if (type == 28)
            {
                // Bitmap, 11100bbb: 32 bytes of bitmap, and a pointer of b + 1 bytes for each child but the first.
                int pointerSize = (code & 7) + 1;
                int bitmap = position - 33;
                int count = 0;
                for (int i = bitmap; i < position - 1; ++i)
                    count += Integer.bitCount(unsignedByte(i));
                int start = bitmap - (count - 1) * pointerSize;
                cover(start, position);
                paths[level][BITMAPS] += 32;
                paths[level][NODE_CODES] += 1;
                paths[level][POINTERS] += (count - 1) * pointerSize;
                push(start, level);
                for (int i = 1; i < count; ++i)
                    push(start - pointer(bitmap - i * pointerSize, pointerSize), level);
            }
            else if (type == 29)
            {
                // Dense, 11101bbb: 256 pointers of b + 1 bytes, all ones where there is no child.
                int pointerSize = (code & 7) + 1;
                int start = position - 1 - 256 * pointerSize;
                cover(start, position);
                paths[level][NODE_CODES] += 1;
                paths[level][POINTERS] += 256 * pointerSize;
                long none = pointerSize == 8 ? -1L : (1L << (8 * pointerSize)) - 1;
                for (int transition = 0; transition < 256; ++transition)
                {
                    long delta = pointer(position - 1 - (transition + 1) * pointerSize, pointerSize);
                    if (delta != none)
                        push(start - delta, level);
                }
            }
            else if (code == SCATTERED_CODE)
            {
                // Scattered marker, 11110000, before the node that lists the children.
                cover(position - 1, position);
                paths[level][MARKERS] += 1;
                push(position - 1, level);
            }
            else if (code == SPAN_CODE)
            {
                // Span, 11110001: the distance to the start of the span of the children, before the node that
                // lists them.
                int start = position - 1 - SPAN_BYTES;
                cover(start, position);
                paths[level][SPANS] += 1 + SPAN_BYTES;
                push(start, level);
            }
            else if (type == 30)
            {
                // Generic content, 11110dap: descent-side content and what is in the ascent-side slot, each before
                // its length, and the node that lists the children before these if p is set.
                int end = position - 1;
                kind = NO_CONTENT;
                levelBelow = level;
                long lengthBytes = 0;
                if ((code & 4) != 0)
                {
                    readReversedVInt(end);
                    int length = Math.toIntExact(reversedVInt);
                    int start = end - reversedVIntSize - length;
                    lengthBytes += reversedVIntSize;
                    content(start, length, level);
                    end = start;
                }
                int nodeKind = kind;
                int below = levelBelow;
                long branch = -1;
                if ((code & 2) != 0)
                {
                    readReversedVInt(end);
                    int length = Math.toIntExact(reversedVInt);
                    int start = end - reversedVIntSize - length;
                    if (level == DELETION)
                    {
                        // A range trie has content here.
                        nodeKind = DELETION_MARKER;
                        contents[nodeKind][VALUE] += length;
                        lengthBytes += reversedVIntSize;
                    }
                    else
                    {
                        // The live branch has the pointer to the node's deletion branch.
                        contents[nodeKind][BRANCH_POINTER] += reversedVIntSize + length;
                        branch = start - pointer(start, length);
                    }
                    end = start;
                }
                cover(end, position);
                contents[nodeKind][CODE] += 1;
                contents[nodeKind][LENGTH] += lengthBytes;
                if (branch >= 0)
                    push(branch, DELETION);
                if ((code & 1) != 0)
                    push(end, below);
            }
            else
            {
                // Relay, 11111bbb: a pointer of b + 1 bytes to the node it stands for.
                int pointerSize = (code & 7) + 1;
                int start = position - 1 - pointerSize;
                cover(start, position);
                paths[level][RELAYS] += 1 + pointerSize;
                push(start - pointer(start, pointerSize), level);
            }
        }
    }

    /// The breakdown of the files added, in bytes per row for the given number of rows: one line for each category
    /// that has something, with its parts in brackets.
    public String report(long rows)
    {
        StringBuilder out = new StringBuilder();
        out.append(String.format(Locale.ROOT, "Data file breakdown, %,d bytes in %d file%s, in bytes per row for %,d rows:%n",
                                 bytes, files, files == 1 ? "" : "s", rows));
        long total = 0;
        // In the order of the keys: each path is followed by what is found at its end.
        total += line(out, LEVELS[KEY], PATH_PARTS, paths[KEY], rows);
        total += line(out, KINDS[PARTITION], CONTENT_PARTS, contents[PARTITION], rows);
        total += line(out, LEVELS[CLUSTERING], PATH_PARTS, paths[CLUSTERING], rows);
        total += line(out, KINDS[ROW], CONTENT_PARTS, contents[ROW], rows);
        total += line(out, LEVELS[COLUMN], PATH_PARTS, paths[COLUMN], rows);
        total += line(out, KINDS[COMPLEX_COLUMN], CONTENT_PARTS, contents[COMPLEX_COLUMN], rows);
        total += line(out, LEVELS[CELL_PATH], PATH_PARTS, paths[CELL_PATH], rows);
        total += line(out, KINDS[CELL], CONTENT_PARTS, contents[CELL], rows);
        total += line(out, KINDS[NO_CONTENT], CONTENT_PARTS, contents[NO_CONTENT], rows);
        total += line(out, KINDS[CONTEXT], CONTENT_PARTS, contents[CONTEXT], rows);
        total += line(out, LEVELS[DELETION], PATH_PARTS, paths[DELETION], rows);
        total += line(out, KINDS[DELETION_MARKER], CONTENT_PARTS, contents[DELETION_MARKER], rows);
        if (nonZeroPadding > 0)
            out.append(String.format(Locale.ROOT, "  %,d of the bytes counted as padding are not zero%n", nonZeroPadding));
        total += line(out, "padding", null, new long[]{ padding }, rows);
        if (total != bytes)
            throw new IllegalStateException("The categories add up to " + total + " bytes of " + bytes);
        line(out, "total", null, new long[]{ total }, rows);
        return out.toString();
    }

    private static long line(StringBuilder out, String name, String[] partNames, long[] parts, long rows)
    {
        long sum = 0;
        for (long part : parts)
            sum += part;
        if (sum == 0)
            return 0;

        out.append(String.format(Locale.ROOT, "  %-34s %8.3f", name, sum / (double) rows));
        if (partNames != null)
        {
            String separator = "  (";
            for (int i = 0; i < parts.length; ++i)
            {
                if (parts[i] == 0)
                    continue;
                out.append(String.format(Locale.ROOT, "%s%s %.3f", separator, partNames[i], parts[i] / (double) rows));
                separator = ", ";
            }
            out.append(')');
        }
        out.append(String.format("%n"));
        return sum;
    }
}
