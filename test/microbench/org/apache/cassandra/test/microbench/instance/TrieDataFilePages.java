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
import java.util.Locale;

import org.apache.cassandra.db.partitions.PartitionTriePayloads;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;

/// Says which pages of the data files of trie sstables the reads of their rows touch, i.e. what the layout of the
/// nodes costs a read that finds nothing in memory, and how much has to be in memory for a read to cost a given
/// number of pages.
///
/// [#add] visits every row of a file from the root, as [TrieDataFileBreakdown] visits every node, and takes the read
/// of a row to touch the bytes that a walk to it reads: of every node on the path to the row what is needed to find
/// the next one (the transitions of a chain or a sparse node, the bitmap of a bitmap node, and the one pointer that
/// is followed), the payloads on the path, and all bytes of the row marker and of what is below it. The deletion
/// branches are left out.
///
/// [#report] gives the number of different pages that a read touches, and the number of them that it does not find
/// when the pages that the most reads touch are kept, for several sizes of what is kept. Every row is read once,
/// so this is what a cache of that size can do at best for reads that are spread evenly over the rows.
public class TrieDataFilePages
{
    private static final int PAGE_SHIFT = 12;
    private static final int SPAN_CODE = 0xF1;
    private static final int SPAN_BYTES = 6;
    private static final int SCATTERED_CODE = 0xF0;
    private static final int MAX_COUNTED = 15;

    /// The rows whose reads touch each page, for all pages of the files added, in no particular order.
    private long[] touches = new long[1 << 16];
    private int pages;
    private long rows;
    private long partitions;
    private int files;
    private long deletionBranches;
    /// The reads of rows, and the walks to the markers of partitions, by the number of pages that they touch.
    private final long[] rowReadsByPages = new long[MAX_COUNTED + 1];
    /// The reads of rows by the number of runs of adjacent pages that the pages which they touch make.
    private final long[] rowReadsByRuns = new long[MAX_COUNTED + 1];
    private final long[] partitionWalksByPages = new long[MAX_COUNTED + 1];
    /// What these add up to, as they have the reads of many pages together.
    private long rowReadPages;
    private long rowReadRuns;
    private long partitionWalkPages;

    // The file being walked.
    private ByteBuffer buffer;
    /// The nodes of the path that the walk is on that touch each page.
    private int[] onPath;
    /// The number of rows seen before each page got on the path.
    private long[] rowsBefore;
    private long[] fileTouches;
    private int pathPages;
    /// The pages on the path, in the order in which they got on it.
    private int[] pathPageStack = new int[64];
    /// The pages of the row that is being read which are not on the path to it.
    private int[] rowPages = new int[16];
    private int rowPageCount;

    public int files()
    {
        return files;
    }

    /// Adds the reads of the rows of the given data file of a trie sstable, which must be smaller than 2 GiB.
    public void add(File dataFile) throws IOException
    {
        try (FileChannel channel = FileChannel.open(dataFile.toPath(), StandardOpenOption.READ))
        {
            long length = channel.size();
            if (length > Integer.MAX_VALUE)
                throw new IllegalArgumentException(dataFile + " is too large: " + length + " bytes");
            if (length == 0)
                return;

            buffer = channel.map(FileChannel.MapMode.READ_ONLY, 0, length);
            try
            {
                int filePages = (int) ((length + (1 << PAGE_SHIFT) - 1) >> PAGE_SHIFT);
                onPath = new int[filePages];
                rowsBefore = new long[filePages];
                fileTouches = new long[filePages];
                pathPages = 0;
                walk((int) length);

                if (pages + filePages > touches.length)
                    touches = Arrays.copyOf(touches, Math.max(touches.length * 2, pages + filePages));
                System.arraycopy(fileTouches, 0, touches, pages, filePages);
                pages += filePages;
                ++files;
            }
            finally
            {
                FileUtils.clean(buffer);
                buffer = null;
                onPath = null;
                rowsBefore = null;
                fileTouches = null;
            }
        }
    }

    private int unsignedByte(int position)
    {
        return buffer.get(position) & 0xFF;
    }

    /// A pointer of the given number of bytes, stored with its lowest byte first.
    private long pointer(int from, int length)
    {
        long delta = 0;
        for (int i = 0; i < length; ++i)
            delta |= (long) unsignedByte(from + i) << (8 * i);
        return delta;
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

    /// Puts the pages of the given bytes on the path.
    private void enter(int from, int to)
    {
        for (int page = from >> PAGE_SHIFT; page <= (to - 1) >> PAGE_SHIFT; ++page)
            if (onPath[page]++ == 0)
            {
                rowsBefore[page] = rows;
                if (pathPages == pathPageStack.length)
                    pathPageStack = Arrays.copyOf(pathPageStack, pathPages * 2);
                pathPageStack[pathPages++] = page;
            }
    }

    /// Takes the pages of the given bytes off the path: the rows that were read since a page got on it touch it.
    private void leave(int from, int to)
    {
        for (int page = from >> PAGE_SHIFT; page <= (to - 1) >> PAGE_SHIFT; ++page)
            if (--onPath[page] == 0)
            {
                fileTouches[page] += rows - rowsBefore[page];
                --pathPages;
            }
    }

    /// Adds the pages of the given bytes to the ones of the row that is being read.
    private void touchForRow(int from, int to)
    {
        pages:
        for (int page = from >> PAGE_SHIFT; page <= (to - 1) >> PAGE_SHIFT; ++page)
        {
            if (onPath[page] > 0)
                continue;
            for (int i = 0; i < rowPageCount; ++i)
                if (rowPages[i] == page)
                    continue pages;
            if (rowPageCount == rowPages.length)
                rowPages = Arrays.copyOf(rowPages, rowPageCount * 2);
            rowPages[rowPageCount++] = page;
        }
    }

    private static final int OTHER = 0;
    private static final int ROW = 1;
    private static final int PARTITION = 2;

    private int kind(int contentStart)
    {
        int flags = buffer.get(contentStart);
        if ((flags & (PartitionTriePayloads.KIND_MASK | PartitionTriePayloads.STATE_MASK)) == PartitionTriePayloads.CONTEXT_ONLY)
            return OTHER;
        switch (flags & PartitionTriePayloads.KIND_MASK)
        {
            case PartitionTriePayloads.KIND_ROW:
                return ROW;
            case PartitionTriePayloads.KIND_PARTITION:
                return PARTITION;
            default:
                return OTHER;
        }
    }

    /// Walks the nodes below the one that ends at the given position, which is on the path to the rows below it.
    private void walk(int position)
    {
        int code = unsignedByte(position - 1);
        int type = code >> 3;
        if (type < 8)
        {
            // Leaf, 00nnnnnn: n bytes of content.
            int start = position - 1 - (code & 0x3F);
            enter(start, position);
            reached(kind(start), -1);
            leave(start, position);
        }
        else if (type < 16)
        {
            // Chain, 01nnnnnn: n + 1 transitions, and the child before them.
            int start = position - 2 - (code & 0x3F);
            enter(start, position);
            walk(start);
            leave(start, position);
        }
        else if (type < 28)
        {
            // Sparse, 1nnnnnbb: n + 2 transitions, and a pointer of b + 1 bytes for each child but the first.
            int count = ((code >> 2) & 0x1F) + 2;
            int pointerSize = (code & 3) + 1;
            int transitions = position - 1 - count;
            int start = transitions - (count - 1) * pointerSize;
            enter(transitions, position);
            walk(start);
            for (int i = 1; i < count; ++i)
            {
                int slot = transitions - i * pointerSize;
                enter(slot, slot + pointerSize);
                walk((int) (start - pointer(slot, pointerSize)));
                leave(slot, slot + pointerSize);
            }
            leave(transitions, position);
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
            enter(bitmap, position);
            walk(start);
            for (int i = 1; i < count; ++i)
            {
                int slot = bitmap - i * pointerSize;
                enter(slot, slot + pointerSize);
                walk((int) (start - pointer(slot, pointerSize)));
                leave(slot, slot + pointerSize);
            }
            leave(bitmap, position);
        }
        else if (type == 29)
        {
            // Dense, 11101bbb: 256 pointers of b + 1 bytes, all ones where there is no child.
            int pointerSize = (code & 7) + 1;
            int start = position - 1 - 256 * pointerSize;
            long none = pointerSize == 8 ? -1L : (1L << (8 * pointerSize)) - 1;
            enter(position - 1, position);
            for (int transition = 0; transition < 256; ++transition)
            {
                int slot = position - 1 - (transition + 1) * pointerSize;
                long delta = pointer(slot, pointerSize);
                if (delta == none)
                    continue;
                enter(slot, slot + pointerSize);
                walk((int) (start - delta));
                leave(slot, slot + pointerSize);
            }
            leave(position - 1, position);
        }
        else if (code == SCATTERED_CODE || code == SPAN_CODE)
        {
            // What precedes the node that lists the children, of which a reader takes the code only.
            enter(position - 1, position);
            walk(position - 1 - (code == SPAN_CODE ? SPAN_BYTES : 0));
            leave(position - 1, position);
        }
        else if (type == 30)
        {
            // Generic content, 11110dap: descent-side content and what is in the ascent-side slot, each before
            // its length, and the node that lists the children before these if p is set.
            int end = position - 1;
            int kind = OTHER;
            if ((code & 4) != 0)
            {
                readReversedVInt(end);
                end -= reversedVIntSize + Math.toIntExact(reversedVInt);
                kind = kind(end);
            }
            if ((code & 2) != 0)
            {
                // The pointer to the node's deletion branch, which is not followed.
                readReversedVInt(end);
                end -= reversedVIntSize + Math.toIntExact(reversedVInt);
                ++deletionBranches;
            }
            enter(end, position);
            reached(kind, (code & 1) != 0 ? end : -1);
            leave(end, position);
        }
        else
        {
            // Relay, 11111bbb: a pointer of b + 1 bytes to the node it stands for.
            int pointerSize = (code & 7) + 1;
            int start = position - 1 - pointerSize;
            enter(start, position);
            walk((int) (start - pointer(start, pointerSize)));
            leave(start, position);
        }
    }

    /// The walk has reached content of the given kind, whose node is on the path, with what is below it ending at
    /// the given position, if that is not negative.
    private void reached(int kind, int below)
    {
        if (kind == ROW)
        {
            rowPageCount = 0;
            if (below >= 0)
                touchBelow(below);
            int pages = pathPages + rowPageCount;
            ++rowReadsByPages[Math.min(pages, MAX_COUNTED)];
            rowReadPages += pages;
            int runs = runs();
            ++rowReadsByRuns[Math.min(runs, MAX_COUNTED)];
            rowReadRuns += runs;
            ++rows;
            for (int i = 0; i < rowPageCount; ++i)
                ++fileTouches[rowPages[i]];
            return;
        }

        if (kind == PARTITION)
        {
            ++partitions;
            ++partitionWalksByPages[Math.min(pathPages, MAX_COUNTED)];
            partitionWalkPages += pathPages;
        }
        if (below >= 0)
            walk(below);
    }

    private int[] sortedPages = new int[64];

    /// The number of runs of adjacent pages among the pages on the path and the ones of the row that is being read.
    private int runs()
    {
        int count = pathPages + rowPageCount;
        if (sortedPages.length < count)
            sortedPages = new int[count * 2];
        int[] sorted = sortedPages;
        for (int i = 0; i < count; ++i)
        {
            int page = i < pathPages ? pathPageStack[i] : rowPages[i - pathPages];
            int index = i;
            for (; index > 0 && sorted[index - 1] > page; --index)
                sorted[index] = sorted[index - 1];
            sorted[index] = page;
        }
        int runs = count > 0 ? 1 : 0;
        for (int i = 1; i < count; ++i)
            if (sorted[i] != sorted[i - 1] + 1)
                ++runs;
        return runs;
    }

    /// Adds all bytes of the nodes below the one that ends at the given position to what the read of a row touches.
    private void touchBelow(int position)
    {
        int code = unsignedByte(position - 1);
        int type = code >> 3;
        if (type < 8)
        {
            touchForRow(position - 1 - (code & 0x3F), position);
        }
        else if (type < 16)
        {
            int start = position - 2 - (code & 0x3F);
            touchForRow(start, position);
            touchBelow(start);
        }
        else if (type < 28)
        {
            int count = ((code >> 2) & 0x1F) + 2;
            int pointerSize = (code & 3) + 1;
            int transitions = position - 1 - count;
            int start = transitions - (count - 1) * pointerSize;
            touchForRow(start, position);
            touchBelow(start);
            for (int i = 1; i < count; ++i)
                touchBelow((int) (start - pointer(transitions - i * pointerSize, pointerSize)));
        }
        else if (type == 28)
        {
            int pointerSize = (code & 7) + 1;
            int bitmap = position - 33;
            int count = 0;
            for (int i = bitmap; i < position - 1; ++i)
                count += Integer.bitCount(unsignedByte(i));
            int start = bitmap - (count - 1) * pointerSize;
            touchForRow(start, position);
            touchBelow(start);
            for (int i = 1; i < count; ++i)
                touchBelow((int) (start - pointer(bitmap - i * pointerSize, pointerSize)));
        }
        else if (type == 29)
        {
            int pointerSize = (code & 7) + 1;
            int start = position - 1 - 256 * pointerSize;
            long none = pointerSize == 8 ? -1L : (1L << (8 * pointerSize)) - 1;
            touchForRow(start, position);
            for (int transition = 0; transition < 256; ++transition)
            {
                long delta = pointer(position - 1 - (transition + 1) * pointerSize, pointerSize);
                if (delta != none)
                    touchBelow((int) (start - delta));
            }
        }
        else if (code == SCATTERED_CODE || code == SPAN_CODE)
        {
            touchForRow(position - 1, position);
            touchBelow(position - 1 - (code == SPAN_CODE ? SPAN_BYTES : 0));
        }
        else if (type == 30)
        {
            int end = position - 1;
            if ((code & 4) != 0)
            {
                readReversedVInt(end);
                end -= reversedVIntSize + Math.toIntExact(reversedVInt);
            }
            if ((code & 2) != 0)
            {
                readReversedVInt(end);
                end -= reversedVIntSize + Math.toIntExact(reversedVInt);
                ++deletionBranches;
            }
            touchForRow(end, position);
            if ((code & 1) != 0)
                touchBelow(end);
        }
        else
        {
            int pointerSize = (code & 7) + 1;
            int start = position - 1 - pointerSize;
            touchForRow(start, position);
            touchBelow((int) (start - pointer(start, pointerSize)));
        }
    }

    /// The shares of the pages of the files that are kept in the lines of the report.
    private static final double[] KEPT_SHARES = { 0, 0.0005, 0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5 };
    /// The numbers of pages not found per read that the report gives the least size of what is kept for.
    private static final double[] MISSES = { 2, 1.5, 1.3, 1.2, 1.1, 1.05, 1.02, 1.01 };

    /// What the reads of the rows of the files added touch.
    public String report()
    {
        StringBuilder out = new StringBuilder();
        out.append(String.format(Locale.ROOT, "Pages read, %,d rows of %,d partitions in %d file%s of %,d pages of %d bytes:%n",
                                 rows, partitions, files, files == 1 ? "" : "s", pages, 1 << PAGE_SHIFT));
        if (rows == 0)
            return out.toString();

        distribution(out, "pages touched by the read of a row", rowReadsByPages, rowReadPages, rows);
        distribution(out, "runs of adjacent pages among them", rowReadsByRuns, rowReadRuns, rows);
        distribution(out, "pages touched to reach a partition", partitionWalksByPages, partitionWalkPages, partitions);
        if (deletionBranches > 0)
            out.append(String.format(Locale.ROOT, "  %,d deletion branches were left out%n", deletionBranches));

        long[] sorted = Arrays.copyOf(touches, pages);
        Arrays.sort(sorted);
        // The pages that the most reads touch first.
        long total = 0;
        for (long count : sorted)
            total += count;

        out.append("  pages not found by a read when the pages that the most reads touch are kept:\n");
        long found = 0;
        int kept = 0;
        for (double share : KEPT_SHARES)
        {
            int keep = (int) Math.ceil(pages * share);
            for (; kept < keep; ++kept)
                found += sorted[pages - 1 - kept];
            out.append(String.format(Locale.ROOT, "    %7.3f%% of the pages kept (%,d, %.3f bytes per row): %.3f%n",
                                     share * 100, kept, ((long) kept << PAGE_SHIFT) / (double) rows, (total - found) / (double) rows));
        }

        out.append("  what has to be kept for a read to find all but the given number of pages:\n");
        found = 0;
        kept = 0;
        for (double misses : MISSES)
        {
            while (kept < pages && (total - found) / (double) rows > misses)
                found += sorted[pages - 1 - kept++];
            out.append(String.format(Locale.ROOT, "    %.2f pages: %,d pages kept (%.3f%% of them, %.3f bytes per row)%n",
                                     misses, kept, kept * 100.0 / pages, ((long) kept << PAGE_SHIFT) / (double) rows));
        }
        return out.toString();
    }

    private static void distribution(StringBuilder out, String name, long[] counts, long sum, long of)
    {
        if (of == 0)
            return;
        out.append(String.format(Locale.ROOT, "  %s: %.3f on average", name, (double) sum / of));
        for (int i = 0; i < counts.length; ++i)
            if (counts[i] > 0)
                out.append(String.format(Locale.ROOT, ", %d%s: %.2f%%", i, i == MAX_COUNTED ? " or more" : "", counts[i] * 100.0 / of));
        out.append('\n');
    }

    /// Prints the report for the data files given as arguments.
    public static void main(String[] args) throws IOException
    {
        TrieDataFilePages pages = new TrieDataFilePages();
        for (String arg : args)
            pages.add(new File(arg));
        System.out.print(pages.report());
    }
}
