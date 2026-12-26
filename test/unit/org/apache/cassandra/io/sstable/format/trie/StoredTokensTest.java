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
import java.io.RandomAccessFile;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.TreeSet;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/// The tokens of an sstable are written down as its filter is made, and read back in their order: all of them, from
/// a token on, and together with the ones of other sstables, each once. What is read is what was written, whatever
/// the tokens are, and a file that is not what was written is refused.
public class StoredTokensTest
{
    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    private static File write(long[] sortedTokens) throws IOException
    {
        File file = FileUtils.createTempFile("tokens", ".db");
        file.deleteOnExit();
        StoredTokens.Writer writer = new StoredTokens.Writer(file);
        try (TokenFilter.Builder builder = new TokenFilter.Builder(0.1, true, writer))
        {
            for (long token : sortedTokens)
                builder.add(token);
            builder.build().close();
            writer.finish();
        }
        finally
        {
            writer.close();
        }
        return file;
    }

    private static long[] read(File file) throws IOException
    {
        try (StoredTokens.Source source = new StoredTokens.Source(file))
        {
            long[] tokens = new long[Math.toIntExact(source.tokens())];
            int count = 0;
            while (source.hasNext())
            {
                assertEquals(source.peek(), source.peek());
                tokens[count++] = source.next();
            }
            assertEquals(tokens.length, count);
            assertFalse(source.hasNext());
            return tokens;
        }
    }

    private static long[] distinct(long[] sorted)
    {
        long[] distinct = new long[sorted.length];
        int count = 0;
        for (long token : sorted)
            if (count == 0 || distinct[count - 1] != token)
                distinct[count++] = token;
        return Arrays.copyOf(distinct, count);
    }

    private static List<long[]> shapes()
    {
        Random rand = new Random(21);
        List<long[]> shapes = new ArrayList<>();
        shapes.add(new long[0]);
        shapes.add(new long[]{ 42 });
        shapes.add(new long[]{ Long.MIN_VALUE });
        shapes.add(new long[]{ Long.MIN_VALUE, Long.MAX_VALUE });
        shapes.add(new long[]{ Long.MIN_VALUE, -1, 0, 1, Long.MAX_VALUE });
        // the sizes around the ends of the blocks and of the lanes
        for (int count : new int[]{ 2, StoredTokens.BLOCK_TOKENS - 1, StoredTokens.BLOCK_TOKENS, StoredTokens.BLOCK_TOKENS + 1, 1000,
                                    TokenFilter.LANE_TOKENS - 1, TokenFilter.LANE_TOKENS, TokenFilter.LANE_TOKENS + 1,
                                    3 * TokenFilter.LANE_TOKENS + 77 })
        {
            shapes.add(TokenFilterTest.sorted(count, i -> TokenFilterTest.hashed(count, i)));
            // consecutive tokens, whose differences take one bit
            shapes.add(TokenFilterTest.sorted(count, i -> -count / 2 + i));
        }
        // differences of every size, the largest of which take all bits
        long[] mixed = new long[5000];
        for (int i = 0; i < mixed.length; ++i)
            mixed[i] = rand.nextLong() >> rand.nextInt(64);
        Arrays.sort(mixed);
        shapes.add(mixed);
        // tokens in a few stretches
        shapes.add(TokenFilterTest.sorted(200_000, i -> ((long) (i % 7) << 60) + (TokenFilterTest.hashed(3, i) & ((1L << 40) - 1))));
        return shapes;
    }

    @Test
    public void testWrittenAndRead() throws IOException
    {
        for (long[] tokens : shapes())
        {
            File file = write(tokens);
            long[] expected = distinct(tokens);
            assertThat(read(file)).as("%d tokens", tokens.length).isEqualTo(expected);
            try (StoredTokens.Source source = new StoredTokens.Source(file))
            {
                assertEquals(expected.length, source.tokens());
            }
            file.delete();
        }
    }

    /// With tokens that are spread evenly a token takes about 2.5 bits more than the distance between two does.
    @Test
    public void testSize() throws IOException
    {
        int count = 1_000_000;
        File file = write(TokenFilterTest.sorted(count, i -> TokenFilterTest.hashed(5, i)));
        double bitsPerToken = file.length() * 8.0 / count;
        assertThat(bitsPerToken).isBetween(64 - Math.log(count) / Math.log(2) + 1.5, 64 - Math.log(count) / Math.log(2) + 3.5);
        file.delete();
    }

    @Test
    public void testSeek() throws IOException
    {
        Random rand = new Random(23);
        long[] tokens = TokenFilterTest.sorted(3 * TokenFilter.LANE_TOKENS + 1234, i -> TokenFilterTest.hashed(6, i) & ~1L);
        File file = write(tokens);
        for (int round = 0; round < 30; ++round)
        {
            try (StoredTokens.Source source = new StoredTokens.Source(file))
            {
                int index = 0;
                // ever further, to tokens that the file has and to ones that it has not
                while (index < tokens.length)
                {
                    index = Math.min(tokens.length - 1, index + rand.nextInt(round < 5 ? 3 : 60_000));
                    boolean exact = rand.nextBoolean();
                    source.seek(exact ? tokens[index] : tokens[index] - 1);
                    assertTrue(source.hasNext());
                    assertEquals(tokens[index], source.peek());
                    // going back does nothing
                    source.seek(tokens[rand.nextInt(index + 1)]);
                    assertEquals(tokens[index], source.peek());
                    for (int i = rand.nextInt(5); i > 0 && index < tokens.length; --i)
                    {
                        assertTrue(source.hasNext());
                        assertEquals(tokens[index++], source.next());
                    }
                    if (rand.nextInt(20) == 0)
                        break;
                }
                source.seek(tokens[tokens.length - 1] + 1);
                assertFalse(source.hasNext());
            }
        }
        try (StoredTokens.Source source = new StoredTokens.Source(file))
        {
            source.seek(Long.MIN_VALUE);
            assertEquals(tokens[0], source.peek());
            source.seek(Long.MAX_VALUE);
            assertFalse(source.hasNext());
        }
        file.delete();
    }

    /// What the tokens are given to, which makes sure that they come as they are to.
    private static final class Given implements StoredTokens.Receiver
    {
        final List<Long> tokens = new ArrayList<>();

        @Override
        public void add(long token)
        {
            long last = tokens.isEmpty() ? Long.MIN_VALUE : tokens.get(tokens.size() - 1);
            assertTrue(token >= last);
            if (tokens.isEmpty() || token != last)
                tokens.add(token);
        }

        @Override
        public void add(long[] given, int from, int to)
        {
            assertTrue(from < to);
            for (int i = from; i < to; ++i)
            {
                assertTrue(i == from || given[i - 1] < given[i]);
                add(given[i]);
            }
        }
    }

    /// The tokens of several files come in their order, each once, and are given up to a token, with or without
    /// it, or left out.
    @Test
    public void testUnion() throws IOException
    {
        Random rand = new Random(25);
        for (int round = 0; round < 60; ++round)
        {
            int sourceCount = rand.nextInt(8);
            // the tokens that the sources share are few, many or all, or every source has a range of its own
            int universe = 1 + rand.nextInt(round % 4 == 0 ? 300_000 : 5000);
            boolean ranges = round % 3 == 0;
            TreeSet<Long> all = new TreeSet<>();
            List<File> files = new ArrayList<>();
            List<StoredTokens.Source> sources = new ArrayList<>();
            for (int s = 0; s < sourceCount; ++s)
            {
                int seed = round;
                long start = ranges ? ((long) s << 60) - (1L << 62) : 0;
                int count = rand.nextInt(universe + 1);
                long[] tokens = TokenFilterTest.sorted(count, i -> {
                    long token = TokenFilterTest.hashed(seed, rand.nextInt(universe));
                    return ranges ? start + (token >>> 4) : token;
                });
                for (long token : tokens)
                    all.add(token);
                File file = write(tokens);
                files.add(file);
                sources.add(new StoredTokens.Source(file));
            }

            long[] expected = all.stream().mapToLong(Long::longValue).toArray();
            Given given = new Given();
            List<Long> wanted = new ArrayList<>();
            try (StoredTokens.Tokens union = StoredTokens.Tokens.union(sources))
            {
                int index = 0;
                while (index < expected.length)
                {
                    assertTrue(union.hasNext());
                    assertEquals(expected[index], union.peek());
                    int to = Math.min(expected.length - 1, index + rand.nextInt(1 + expected.length / 10));
                    switch (rand.nextInt(5))
                    {
                        case 0:
                            union.moveBelow(expected[to], given);
                            for (; index < to; ++index)
                                wanted.add(expected[index]);
                            break;
                        case 1:
                            union.moveThrough(expected[to], given);
                            for (; index <= to; ++index)
                                wanted.add(expected[index]);
                            break;
                        case 2:
                            // only the next token is left out
                            union.skip(expected[to]);
                            if (to == index)
                                ++index;
                            break;
                        case 3:
                            // to a token that the sources have, or to one before it; going back does nothing
                            union.seek(expected[to] - (to > 0 && expected[to - 1] < expected[to] - 1 ? rand.nextInt(2) : 0));
                            index = to;
                            assertEquals(expected[to], union.peek());
                            union.seek(expected[rand.nextInt(to + 1)]);
                            assertEquals(expected[to], union.peek());
                            break;
                        default:
                            assertEquals(expected[index], union.next());
                            ++index;
                            break;
                    }
                }
                assertFalse(union.hasNext());
                union.moveThrough(Long.MAX_VALUE, given);
                union.seek(Long.MAX_VALUE);
                union.skip(0);
                assertFalse(union.hasNext());
            }
            assertEquals(wanted, given.tokens);
            files.forEach(File::delete);
        }
    }

    /// The ends of the tokens: the first and the last token that there can be are given like the others.
    @Test
    public void testUnionOfAllTokens() throws IOException
    {
        long[] ends = { Long.MIN_VALUE, -1, 0, Long.MAX_VALUE };
        File one = write(ends);
        File other = write(new long[]{ Long.MIN_VALUE, 5, Long.MAX_VALUE });
        Given given = new Given();
        try (StoredTokens.Tokens union = StoredTokens.Tokens.union(List.of(new StoredTokens.Source(one), new StoredTokens.Source(other))))
        {
            union.seek(Long.MIN_VALUE);
            union.moveThrough(Long.MIN_VALUE, given);
            assertEquals(List.of(Long.MIN_VALUE), given.tokens);
            union.moveThrough(Long.MAX_VALUE, given);
            assertFalse(union.hasNext());
        }
        assertEquals(List.of(Long.MIN_VALUE, -1L, 0L, 5L, Long.MAX_VALUE), given.tokens);
        one.delete();
        other.delete();
    }

    // What becomes of a partition of a compaction.
    private static final int TAKEN_ABOVE = 0;   // taken as it is stored with others, nothing told
    private static final int TAKEN_BELOW = 1;   // taken as it is stored below the node of its token, the token told
    private static final int WRITTEN = 2;       // walked and written
    private static final int DROPPED = 3;       // walked, and nothing left of it

    /// The sections of a compaction have the tokens of the partitions that are written to them, in whatever way,
    /// and no others: not the ones of the partitions that were dropped, unless another partition with the same
    /// token was not, nor the ones of the sections before and after them.
    @Test
    public void testSections() throws IOException
    {
        Random rand = new Random(29);
        for (int round = 0; round < 300; ++round)
        {
            int count = 1 + rand.nextInt(round % 10 == 0 ? 3 * StoredTokens.BLOCK_TOKENS : 60);
            boolean dense = rand.nextBoolean();
            TreeSet<Long> distinct = new TreeSet<>();
            while (distinct.size() < count)
                distinct.add(dense ? (long) rand.nextInt(4 * count) - count : rand.nextLong());
            long[] tokens = distinct.stream().mapToLong(Long::longValue).toArray();

            // The partitions of every token, and whether a source that partitions can be taken from has the token.
            int sourceCount = 1 + rand.nextInt(4);
            List<List<Long>> ofSources = new ArrayList<>();
            for (int s = 0; s < sourceCount; ++s)
                ofSources.add(new ArrayList<>());
            int[][] fates = new int[count][];
            int droppedShare = rand.nextInt(4);
            for (int i = 0; i < count; ++i)
            {
                fates[i] = new int[1 + (rand.nextInt(4) == 0 ? rand.nextInt(3) : 0)];
                boolean above = rand.nextInt(3) == 0;
                boolean inSource = above;
                for (int p = 0; p < fates[i].length; ++p)
                {
                    fates[i][p] = above ? TAKEN_ABOVE
                                        : rand.nextInt(4) < droppedShare ? DROPPED
                                                                         : rand.nextBoolean() ? WRITTEN : TAKEN_BELOW;
                    inSource |= fates[i][p] == TAKEN_BELOW || rand.nextInt(4) > 0;
                }
                if (inSource)
                    for (int s = rand.nextInt(sourceCount), copies = 1 + rand.nextInt(2); copies > 0; --copies, s = (s + 1) % sourceCount)
                        ofSources.get(s).add(tokens[i]);
            }

            List<File> files = new ArrayList<>();
            List<StoredTokens.Source> sources = new ArrayList<>();
            for (List<Long> ofSource : ofSources)
            {
                File file = write(ofSource.stream().mapToLong(Long::longValue).distinct().toArray());
                files.add(file);
                sources.add(new StoredTokens.Source(file));
            }

            try (StoredTokens.Tokens union = StoredTokens.Tokens.union(sources))
            {
                // Sections of the tokens, of which some at both ends are of no section.
                int start = rand.nextInt(Math.min(count, 4));
                int end = count - rand.nextInt(Math.min(count - start, 4));
                while (start < end)
                {
                    int sectionEnd = rand.nextInt(3) == 0 ? end : start + 1 + rand.nextInt(end - start);
                    // The first partition of a section is walked.
                    if (fates[start][0] == TAKEN_ABOVE)
                        Arrays.fill(fates[start], WRITTEN);
                    else if (fates[start][0] == TAKEN_BELOW)
                        fates[start][0] = WRITTEN;

                    Given given = new Given();
                    union.seek(tokens[start]);
                    StoredTokens.Section section = new StoredTokens.Section(union, given);
                    List<Long> expected = new ArrayList<>();
                    for (int i = start; i < sectionEnd; ++i)
                    {
                        boolean has = false;
                        // what is told of the partitions of a token comes in any order
                        int[] ofToken = fates[i].clone();
                        for (int p = ofToken.length - 1; p > 0; --p)
                        {
                            int other = rand.nextInt(p + 1);
                            int fate = ofToken[p];
                            ofToken[p] = ofToken[other];
                            ofToken[other] = fate;
                        }
                        for (int fate : ofToken)
                        {
                            has |= fate != DROPPED;
                            if (fate == DROPPED)
                                section.dropped(tokens[i]);
                            else if (fate != TAKEN_ABOVE)
                                section.present(tokens[i]);
                        }
                        if (has)
                            expected.add(tokens[i]);
                    }
                    // A section of which nothing is left is not ended: nothing is written for it.
                    if (!expected.isEmpty())
                        section.end(expected.get(expected.size() - 1));
                    else
                        given.tokens.clear();
                    assertEquals("Round " + round + ", section of tokens " + start + " to " + sectionEnd + " of " + count, expected, given.tokens);
                    start = sectionEnd;
                }
            }
            files.forEach(File::delete);
        }
    }

    /// A file that is not what was written is refused: when it is opened if what is damaged is its end, and
    /// otherwise when the run that has the damage is reached, before any token of that run is given.
    @Test
    public void testDamagedFiles() throws IOException
    {
        long[] tokens = TokenFilterTest.sorted(TokenFilter.LANE_TOKENS + 5000, i -> TokenFilterTest.hashed(9, i));
        File file = write(tokens);
        long length = file.length();
        assertEquals(tokens.length, read(file).length);

        Random rand = new Random(27);
        int refusedWhenOpened = 0;
        int refusedInFirstRun = 0;
        int refusedInSecondRun = 0;
        for (int round = 0; round < 80; ++round)
        {
            long position = round < 40 ? rand.nextInt((int) length)
                                       : round < 60 ? length - 1 - rand.nextInt(100) : length - 200 - rand.nextInt(20_000);
            int bit = 1 << rand.nextInt(8);
            flip(file, position, bit);
            StoredTokens.Source source = null;
            int given = 0;
            try
            {
                source = new StoredTokens.Source(file);
                while (source.hasNext())
                    assertEquals(tokens[given++], source.next());
                throw new AssertionError("Read " + given + " tokens from a file with byte " + position + " of " + length + " changed");
            }
            catch (CorruptSSTableException e)
            {
                assertEquals(file, e.file);
                assertThat(given).isIn(0, TokenFilter.LANE_TOKENS);
                if (given == 0)
                    ++refusedInFirstRun;
                else
                    ++refusedInSecondRun;
            }
            catch (IOException e)
            {
                assertEquals(null, source);
                ++refusedWhenOpened;
            }
            finally
            {
                if (source != null)
                    source.close();
            }
            flip(file, position, bit);
        }
        assertThat(refusedWhenOpened).isGreaterThan(5);
        assertThat(refusedInFirstRun).isGreaterThan(5);
        assertThat(refusedInSecondRun).isGreaterThan(5);
        assertThat(read(file)).isEqualTo(tokens);

        for (long left : new long[]{ length - 1, 3 })
        {
            try (RandomAccessFile truncated = new RandomAccessFile(file.toJavaIOFile(), "rw"))
            {
                truncated.setLength(left);
            }
            assertThatThrownBy(() -> new StoredTokens.Source(file)).isInstanceOf(IOException.class);
        }
        file.delete();
    }

    private static void flip(File file, long position, int bit) throws IOException
    {
        try (RandomAccessFile access = new RandomAccessFile(file.toJavaIOFile(), "rw"))
        {
            access.seek(position);
            int value = access.read();
            access.seek(position);
            access.write(value ^ bit);
        }
    }

    /// A writer that is started anew writes only what it is given after that.
    @Test
    public void testRestart() throws IOException
    {
        File file = FileUtils.createTempFile("tokens", ".db");
        StoredTokens.Writer writer = new StoredTokens.Writer(file);
        long[] first = TokenFilterTest.sorted(TokenFilter.LANE_TOKENS + 10, i -> TokenFilterTest.hashed(10, i));
        long[] second = TokenFilterTest.sorted(500, i -> TokenFilterTest.hashed(11, i));
        try
        {
            try (TokenFilter.Builder builder = new TokenFilter.Builder(0.1, true, writer))
            {
                for (long token : first)
                    builder.add(token);
            }
            writer.restart();
            try (TokenFilter.Builder builder = new TokenFilter.Builder(0.1, true, writer))
            {
                for (long token : second)
                    builder.add(token);
                builder.build().close();
            }
            writer.finish();
        }
        finally
        {
            writer.close();
        }
        assertThat(read(file)).isEqualTo(second);
        file.delete();
    }
}
