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

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.LongStream;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.LocalPartitioner;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.util.DataInputPlus.DataInputStreamPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.obs.MemoryLimiter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class QuotientFilterTest
{
    /** The distance of tokens that the filter can tell apart. */
    private static final long UNIT = 1L << QuotientFilter.UNIT_SHIFT;
    private static final int LANE = QuotientFilter.LANE_TOKENS;

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private MemoryLimiter memoryLimiter;

    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Before
    public void setup()
    {
        memoryLimiter = limiter(Long.MAX_VALUE);
    }

    @After
    public void allMemoryIsReleased()
    {
        assertThat(memoryLimiter.memoryAllocated()).isZero();
    }

    private static MemoryLimiter limiter(long limit)
    {
        return new MemoryLimiter(limit, "Allocating %s would reach max of %s (current %s)");
    }

    private static IFilter.FilterKey key(long token)
    {
        return new BufferDecoratedKey(new Murmur3Partitioner.LongToken(token), ByteBufferUtil.EMPTY_BYTE_BUFFER);
    }

    private QuotientFilterBuilder builder(double fpChance)
    {
        return new QuotientFilterBuilder(fpChance, memoryLimiter, true, null);
    }

    private QuotientFilterBuilder build(long[] sorted, double fpChance)
    {
        QuotientFilterBuilder builder = builder(fpChance);
        for (long token : sorted)
            builder.add(token);
        return builder;
    }

    private QuotientFilterBuilder merge(double fpChance, long first, long last, List<File> sources)
    {
        QuotientFilterMerger merger = QuotientFilterMerger.open(sources);
        assertThat(merger).isNotNull();
        QuotientFilterBuilder builder = new QuotientFilterBuilder(fpChance, memoryLimiter, true, merger);
        builder.add(first);
        builder.add(last);
        return builder;
    }

    private static long[] randomTokens(long seed, int count)
    {
        return new Random(seed).longs(count).sorted().toArray();
    }

    private static long[] union(long[]... tokens)
    {
        TreeSet<Long> all = new TreeSet<>();
        for (long[] some : tokens)
            for (long token : some)
                all.add(token);
        return all.stream().mapToLong(Long::longValue).toArray();
    }

    private static long[] truncated(long[] tokens)
    {
        return Arrays.stream(tokens).map(QuotientFilter::truncate).distinct().toArray();
    }

    /** The truncated tokens that a mergeable filter file has. */
    public static long[] tokens(File file)
    {
        List<Long> tokens = new ArrayList<>();
        try (QuotientFilterMerger merger = QuotientFilterMerger.open(List.of(file)))
        {
            assertThat(merger).as("%s", file).isNotNull();
            while (merger.hasNext())
                tokens.add(merger.next());
        }
        return tokens.stream().mapToLong(Long::longValue).toArray();
    }

    private File file(byte[] content) throws IOException
    {
        java.io.File file = folder.newFile();
        Files.write(file.toPath(), content);
        return new File(file);
    }

    private File file(long[] sorted, double fpChance) throws IOException
    {
        try (QuotientFilterBuilder builder = build(sorted, fpChance))
        {
            return file(serialize(builder));
        }
    }

    private static byte[] serialize(IFilter filter) throws IOException
    {
        long size = filter.serializedSize(false);
        DataOutputBuffer out = new DataOutputBuffer();
        filter.serialize(out, false);
        assertThat((long) out.getLength()).isEqualTo(size);
        return out.toByteArray();
    }

    private IFilter deserialize(byte[] bytes) throws IOException
    {
        return FilterFactory.deserialize(Util.DataInputStreamPlusImpl.wrap(new ByteArrayInputStream(bytes)), false, memoryLimiter);
    }

    private static void assertContainsAll(IFilter filter, long[] tokens)
    {
        for (long token : tokens)
            if (!filter.isPresent(key(token)))
                throw new AssertionError("Missing " + token + " in " + filter);
    }

    private static double falsePositiveRate(IFilter filter)
    {
        Random random = new Random(-1);
        int tries = 200_000;
        int found = 0;
        for (int i = 0; i < tries; ++i)
            if (filter.isPresent(key(random.nextLong())))
                ++found;
        return (double) found / tries;
    }

    private static void assertFalsePositiveRate(IFilter filter, double fpChance)
    {
        double deviation = Math.sqrt(fpChance / 200_000);
        assertThat(falsePositiveRate(filter)).as("%s, chance %s", filter, fpChance).isLessThan(fpChance + 5 * deviation);
    }

    /** Distributions of tokens, including ones that Murmur3 does not produce. */
    private static List<long[]> distributions()
    {
        List<long[]> all = new ArrayList<>();
        for (int count : new int[]{ 1, 2, 3, 57, 58, 64, 1000, LANE - 1, LANE, LANE + 1, 2 * LANE + 1000 })
            all.add(randomTokens(count, count));
        all.add(new long[]{ Long.MIN_VALUE });
        all.add(new long[]{ Long.MAX_VALUE });
        all.add(new long[]{ Long.MIN_VALUE, Long.MAX_VALUE });
        all.add(new long[]{ -1, 0, 1 });

        Random random = new Random(1);
        // consecutive tokens at the precision of the filter, and beyond it
        all.add(random.longs(5000, 0, 6000).map(x -> x * UNIT).sorted().toArray());
        all.add(random.longs(5000, 0, 100 * UNIT).sorted().toArray());
        // owned ranges of different density, with a lot of nothing in between
        all.add(union(random.longs(3000, 0, 1L << 40).toArray(), random.longs(10, Long.MIN_VALUE, 0).toArray()));
        all.add(union(random.longs(LANE, 0, 1L << 50).toArray(), random.longs(LANE, 1L << 62, (1L << 62) + (1L << 55)).toArray()));
        return all;
    }

    @Test
    public void falsePositiveRateIsWithinTheChance()
    {
        for (double fpChance : new double[]{ 0.5, 0.1, 0.01, 0.001, 0.0001 })
        {
            for (int keys : new int[]{ 1, 57, 58, 1000, 100_000 })
            {
                long[] tokens = randomTokens(keys, keys);
                try (QuotientFilterBuilder builder = build(tokens, fpChance);
                     IFilter filter = builder.sharedCopy())
                {
                    assertContainsAll(filter, tokens);
                    assertFalsePositiveRate(filter, fpChance);
                }
            }
        }
    }

    @Test
    public void offHeapSizeIsPredicted()
    {
        assertThat(QuotientFilterBuilder.offHeapSize(0, 0.01)).isZero();
        for (int keys : new int[]{ 1000, LANE, 300_000 })
        {
            try (QuotientFilterBuilder builder = build(randomTokens(1, keys), 0.01);
                 IFilter filter = builder.sharedCopy())
            {
                assertThat((double) filter.offHeapSize() / QuotientFilterBuilder.offHeapSize(keys, 0.01)).isBetween(0.9, 1.1);
            }
        }
    }

    @Test
    public void emptyFilter() throws IOException
    {
        try (QuotientFilterBuilder builder = builder(0.01);
             IFilter filter = builder.sharedCopy();
             IFilter read = deserialize(serialize(builder)))
        {
            assertThat(filter.isPresent(key(1))).isFalse();
            assertThat(read.isPresent(key(1))).isFalse();
        }
    }

    @Test
    public void serializationKeepsTheFirstBitsOfAllTokens() throws IOException
    {
        for (long[] tokens : distributions())
        {
            for (double fpChance : new double[]{ 0.5, 0.01, 0.0001 })
            {
                byte[] bytes;
                try (QuotientFilterBuilder builder = build(tokens, fpChance))
                {
                    assertThat(builder.isMergeable()).isTrue();
                    bytes = serialize(builder);
                    try (IFilter copy = builder.sharedCopy())
                    {
                        assertThat(copy.fileSize(false)).isEqualTo(bytes.length);
                    }
                }

                try (IFilter read = deserialize(bytes))
                {
                    assertThat(read.fileSize(false)).isEqualTo(bytes.length);
                    assertContainsAll(read, tokens);
                    // outside the range of tokens there are no false positives
                    long first = QuotientFilter.truncate(tokens[0]);
                    long last = QuotientFilter.truncate(tokens[tokens.length - 1]) + (UNIT - 1);
                    if (first > Long.MIN_VALUE)
                        assertThat(read.isPresent(key(first - 1))).isFalse();
                    if (last < Long.MAX_VALUE)
                        assertThat(read.isPresent(key(last + 1))).isFalse();
                }

                assertThat(tokens(file(bytes))).isEqualTo(truncated(tokens));
            }
        }
    }

    /** The same tokens must result in the same file, no matter how they were divided among sources. */
    @Test
    public void mergedFilterIsIdenticalToTheBuiltOne() throws IOException
    {
        List<long[]> distributions = distributions();
        Random random = new Random(1);
        for (int round = 0; round < 60; ++round)
        {
            int count = 1 + random.nextInt(9);
            long[][] tokens = new long[count][];
            List<File> files = new ArrayList<>();
            for (int i = 0; i < count; ++i)
            {
                // also overlapping ones, as the same distribution can be chosen again
                tokens[i] = distributions.get(random.nextInt(distributions.size()));
                // sources can have any false positive rate
                files.add(file(tokens[i], random.nextBoolean() ? 0.1 : 0.001));
            }
            long[] all = union(tokens);

            assertMergedIsBuilt(files, all, all[0], all[all.length - 1]);
            // the ranges of three sstables that are written by the same compaction
            int split1 = random.nextInt(all.length);
            int split2 = split1 + random.nextInt(all.length - split1);
            assertMergedIsBuilt(files, all, all[0], all[split1]);
            assertMergedIsBuilt(files, all, all[split1], all[split2]);
            assertMergedIsBuilt(files, all, all[split2], all[all.length - 1]);
        }
    }

    private void assertMergedIsBuilt(List<File> files, long[] all, long first, long last) throws IOException
    {
        // The source can have no more than the truncated token.
        long[] expected = Arrays.stream(truncated(all)).filter(t -> t >= QuotientFilter.truncate(first) && t <= last).toArray();
        try (QuotientFilterBuilder built = build(expected, 0.01);
             QuotientFilterBuilder merged = merge(0.01, first, last, files);
             IFilter copy = merged.sharedCopy())
        {
            assertThat(merged.isMerging()).isTrue();
            assertThat(Arrays.equals(serialize(merged), serialize(built))).isTrue();
            assertContainsAll(copy, expected);
        }
    }

    /**
     * What compaction does with keys that it writes one by one, and with ones of which it leaves nothing, some of which it
     * tells before it gets there. The keys can be among the ones of the sources or not.
     */
    @Test
    public void mergedFilterHasAddedKeysAndNoSkippedOnes() throws IOException
    {
        List<long[]> distributions = distributions();
        Random random = new Random(2);
        for (int round = 0; round < 60; ++round)
        {
            List<File> files = new ArrayList<>();
            long[] sources = {};
            for (int i = random.nextInt(4); i >= 0; --i)
            {
                long[] tokens = distributions.get(random.nextInt(distributions.size()));
                files.add(file(tokens, 0.01));
                sources = union(sources, tokens);
            }
            // from some keys far from each other to most of the ones that there are
            int share = 1 << random.nextInt(14);
            long[] some = Arrays.stream(sources).filter(t -> random.nextInt(share) == 0).toArray();
            long[] given = union(some,
                                 Arrays.stream(some).map(t -> t ^ random.nextInt(1 << 20)).toArray(),
                                 random.longs(1 + random.nextInt(20)).toArray());
            mergeWithGivenKeys(random, files, sources, given);
        }
    }

    private void mergeWithGivenKeys(Random random, List<File> files, long[] sources, long[] given) throws IOException
    {
        TreeSet<Long> expected = new TreeSet<>();
        Set<Long> added = new HashSet<>();
        long from = QuotientFilter.truncate(given[0]);
        long to = QuotientFilter.truncate(given[given.length - 1]);
        for (long token : truncated(sources))
            if (token >= from && token <= to)
                expected.add(token);
        try (QuotientFilterBuilder builder = new QuotientFilterBuilder(0.01, memoryLimiter, true, QuotientFilterMerger.open(files)))
        {
            for (long token : given)
            {
                long truncated = QuotientFilter.truncate(token);
                if (random.nextInt(3) > 0)
                {
                    builder.add(key(token));
                    added.add(truncated);
                    expected.add(truncated);
                }
                else
                {
                    builder.skip(key(token));
                    if (!added.contains(truncated))
                        expected.remove(truncated);
                }
                if (random.nextInt(given.length) < 3)
                    assertThat(builder.tokenCount()).isEqualTo(expected.headSet(truncated, true).size());
                if (random.nextInt(4) == 0)
                    skipAhead(random, builder, truncated, sources, expected, added);
            }
            // nothing changes if a key is given that is not the last one
            long count = builder.tokenCount();
            builder.addThrough(key(given[random.nextInt(given.length)]));
            assertThat(builder.tokenCount()).isBetween(count, count + 1);
            if (builder.tokenCount() > count)
                expected.add(to);

            long[] tokens = expected.stream().mapToLong(Long::longValue).toArray();
            assertThat(builder.tokenCount()).isEqualTo(tokens.length);
            try (IFilter copy = builder.sharedCopy())
            {
                assertContainsAll(copy, tokens);
            }
            assertThat(Arrays.equals(tokens(file(serialize(builder))), tokens)).isTrue();
        }
    }

    /** Skips some of the tokens from the given one on, which mostly are close to each other, in no particular order. */
    private static void skipAhead(Random random, QuotientFilterBuilder builder, long from, long[] sources, TreeSet<Long> expected, Set<Long> added)
    {
        int first = Arrays.binarySearch(sources, from);
        first = first < 0 ? -1 - first : first;
        int range = 1 + random.nextInt(1 << random.nextInt(14));
        for (int i = random.nextInt(10); i >= 0; --i)
        {
            int index = first + random.nextInt(range);
            long token = index < sources.length ? sources[index] : from + random.nextInt(1000);
            if (token < from)
                continue;
            // The bits that the filter does not have do not matter.
            builder.skipAhead(QuotientFilter.truncate(token) + random.nextInt(1000));
            if (!added.contains(QuotientFilter.truncate(token)))
                expected.remove(QuotientFilter.truncate(token));
        }
    }

    /** Where only one source has tokens its lanes can be taken as they are, next to ones that cannot. */
    @Test
    public void mergeOfSeparateAndCommonRanges() throws IOException
    {
        Random random = new Random(3);
        long[] tokens = randomTokens(3, 8 * LANE);
        for (int round = 0; round < 40; ++round)
        {
            LongStream.Builder[] builders = new LongStream.Builder[1 + random.nextInt(4)];
            Arrays.setAll(builders, i -> LongStream.builder());
            LongStream.Builder all = LongStream.builder();
            for (int from = 0, to; from < tokens.length; from = to)
            {
                to = Math.min(tokens.length, from + 1 + random.nextInt(4 * LANE));
                // a range that no source has, or one, or two that have the same tokens or share them
                int kind = random.nextInt(8);
                LongStream.Builder source = builders[random.nextInt(builders.length)];
                LongStream.Builder other = builders[random.nextInt(builders.length)];
                for (int i = from; i < to && kind > 0; ++i)
                {
                    all.add(tokens[i]);
                    (kind >= 3 && kind <= 5 && random.nextBoolean() ? other : source).add(tokens[i]);
                    if (kind == 2 && other != source)
                        other.add(tokens[i]);
                }
            }

            List<File> files = new ArrayList<>();
            // Few keys are given, or no lane would be whole. Some are next to the end of a lane.
            long[] given = union(random.longs(random.nextInt(3)).toArray(), new long[]{ tokens[random.nextInt(tokens.length)] });
            for (LongStream.Builder builder : builders)
            {
                long[] source = builder.build().toArray();
                files.add(file(source, random.nextInt(8) > 0 ? 0.01 : 0.1));
                int laneEnds = source.length / LANE;
                if (laneEnds > 0 && random.nextBoolean())
                    given = union(given, new long[]{ source[(1 + random.nextInt(laneEnds)) * LANE - 1 - random.nextInt(1000)] });
            }
            mergeWithGivenKeys(random, files, all.build().toArray(), given);
        }
    }

    /** Also the source of a later merge can have such lanes. */
    @Test
    public void lanesOfSeparateRangesAreKept() throws IOException
    {
        long[] tokens = randomTokens(1, 6 * LANE);
        int split = 2 * LANE + LANE / 4;
        List<File> files = List.of(file(Arrays.copyOfRange(tokens, split, tokens.length), 0.01), file(Arrays.copyOf(tokens, split), 0.01));

        // If none was taken as it is, there would be no short lane before the last one.
        byte[] merged = mergeAll(files, tokens, 0.01);
        assertThat(laneSizes(merged)).containsExactly(LANE, LANE, LANE / 4, LANE, LANE, LANE, 3 * LANE / 4);
        assertThat(Arrays.equals(mergeAll(List.of(file(merged)), tokens, 0.01), merged)).isTrue();
        try (IFilter filter = deserialize(merged))
        {
            assertFalsePositiveRate(filter, 0.01);
        }

        // They have the wrong size for another false positive rate.
        for (double fpChance : new double[]{ 0.1, 0.001 })
        {
            byte[] other = mergeAll(files, tokens, fpChance);
            assertThat(laneSizes(other)).containsExactly(LANE, LANE, LANE, LANE, LANE, LANE);
            try (IFilter filter = deserialize(other))
            {
                assertFalsePositiveRate(filter, fpChance);
            }
        }

        // What comes after the range of an sstable is not read: damage there does not matter.
        List<File> withOthers = new ArrayList<>(files);
        for (int i = 0; i < 3; ++i)
        {
            byte[] bytes = Files.readAllBytes(file(LongStream.range(0, LANE).map(j -> (j - LANE) * UNIT).toArray(), 0.01).toPath());
            withOthers.add(file(flip(bytes, bytes.length / 4)));
        }
        long[] below = Arrays.stream(tokens).filter(token -> token < -LANE * UNIT).toArray();
        assertThat(below.length).isGreaterThan(2 * LANE);
        mergeAll(withOthers, below, 0.01);

        // Many short lanes would make a filter slow.
        List<File> pieces = new ArrayList<>();
        for (int i = 0; i < 16; ++i)
            pieces.add(file(Arrays.copyOfRange(tokens, i * LANE / 4, (i + 1) * LANE / 4), 0.01));
        assertThat(laneSizes(mergeAll(pieces, Arrays.copyOf(tokens, 4 * LANE), 0.01))).containsExactly(LANE, LANE, LANE, LANE);
    }

    private byte[] mergeAll(List<File> files, long[] tokens, double fpChance) throws IOException
    {
        try (QuotientFilterBuilder builder = merge(fpChance, tokens[0], tokens[tokens.length - 1], files))
        {
            byte[] merged = serialize(builder);
            assertThat(Arrays.equals(tokens(file(merged)), truncated(tokens))).isTrue();
            return merged;
        }
    }

    private static int[] laneSizes(byte[] filter) throws IOException
    {
        try (DataInputStreamPlus in = Util.DataInputStreamPlusImpl.wrap(new ByteArrayInputStream(filter)))
        {
            assertThat(in.readInt()).isEqualTo(QuotientFilter.SERIALIZATION_MARKER);
            return Arrays.stream(new QuotientFilter.Header(in).entries).mapToInt(entry -> entry.lane.count).toArray();
        }
    }

    /** The end of what is written is known by its last key, which can be one that was added or skipped before. */
    @Test
    public void mergeThroughLastKey() throws IOException
    {
        long[] tokens = LongStream.range(0, 100).map(i -> i * UNIT).toArray();
        List<File> files = List.of(file(tokens, 0.01));
        try (QuotientFilterBuilder builder = new QuotientFilterBuilder(0.01, memoryLimiter, true, QuotientFilterMerger.open(files)))
        {
            builder.addThrough(key(10 * UNIT));
            assertThat(builder.tokenCount()).isEqualTo(1);
            builder.addThrough(key(20 * UNIT + 5));
            assertThat(builder.tokenCount()).isEqualTo(11);
            builder.skip(key(30 * UNIT));
            assertThat(builder.tokenCount()).isEqualTo(20);
            builder.addThrough(key(29 * UNIT));
            assertThat(builder.tokenCount()).isEqualTo(20);
            assertThat(builder.isPresent(key(29 * UNIT))).isTrue();
            assertThat(builder.isPresent(key(30 * UNIT))).isFalse();
            // a key that has the token of the skipped one, as far as the filter can tell
            builder.addThrough(key(30 * UNIT + 5));
            assertThat(builder.tokenCount()).isEqualTo(21);
            assertThat(builder.isPresent(key(30 * UNIT))).isTrue();

            // What is skipped ahead of the keys is not there when they get there, unless it is one of them.
            for (int i : new int[]{ 40, 35, 45, 40, 30, 50 })
                builder.skipAhead(i * UNIT);
            assertThat(builder.tokenCount()).isEqualTo(21);
            builder.addThrough(key(35 * UNIT));
            assertThat(builder.tokenCount()).isEqualTo(26);
            builder.addThrough(key(45 * UNIT));
            assertThat(builder.tokenCount()).isEqualTo(35);
            for (int i = 30; i <= 45; ++i)
                assertThat(builder.isPresent(key(i * UNIT))).as("%d", i).isEqualTo(i != 40);
        }
    }

    /** Without the extension the rate of the result would be the sum of the rates of all sources. */
    @Test
    public void repeatedMergesKeepTheFalsePositiveRate() throws IOException
    {
        List<File> files = new ArrayList<>();
        long[][] tokens = new long[32][];
        for (int i = 0; i < tokens.length; ++i)
        {
            tokens[i] = randomTokens(i, 5000);
            files.add(file(tokens[i], 0.01));
        }
        while (files.size() > 1)
        {
            List<File> merged = new ArrayList<>();
            for (int i = 0; i < files.size(); i += 2)
                try (QuotientFilterBuilder builder = merge(0.01, Long.MIN_VALUE, Long.MAX_VALUE, files.subList(i, i + 2)))
                {
                    merged.add(file(serialize(builder)));
                }
            files = merged;
        }
        try (IFilter filter = deserialize(Files.readAllBytes(files.get(0).toPath())))
        {
            assertContainsAll(filter, union(tokens));
            assertFalsePositiveRate(filter, 0.01);
            assertThat(falsePositiveRate(filter)).isGreaterThan(0.005);
        }
    }

    @Test
    public void onlyMergeableFiltersAreOpened() throws IOException
    {
        long[] tokens = randomTokens(1, 1000);
        File good = file(tokens, 0.01);
        assertThat(QuotientFilterMerger.open(List.of())).isNull();
        assertThat(QuotientFilterMerger.open(List.of(good, new File(folder.getRoot().toPath().resolve("missing"))))).isNull();
        assertThat(QuotientFilterMerger.open(List.of(good, file(new byte[0])))).isNull();
        assertThat(QuotientFilterMerger.open(List.of(good, file(new byte[3])))).isNull();

        byte[] bytes = Files.readAllBytes(good.toPath());
        for (int length : new int[]{ 50, 100, bytes.length - 1, bytes.length + 1 })
            assertThat(QuotientFilterMerger.open(List.of(good, file(Arrays.copyOf(bytes, length))))).isNull();
        bytes[40] ^= 1;
        assertThat(QuotientFilterMerger.open(List.of(good, file(bytes)))).isNull();

        try (IFilter bloom = FilterFactory.getFilter(1000, 0.01, memoryLimiter))
        {
            assertThat(QuotientFilterMerger.open(List.of(good, file(serialize(bloom))))).isNull();
        }
        // what readers have in memory is not enough
        try (QuotientFilterBuilder builder = build(tokens, 0.01);
             IFilter copy = builder.sharedCopy())
        {
            File file = file(serialize(copy));
            assertThat(QuotientFilterMerger.open(List.of(good, file))).isNull();
            try (IFilter read = deserialize(Files.readAllBytes(file.toPath())))
            {
                assertContainsAll(read, tokens);
            }
        }
    }

    @Test
    public void corruptedFilterIsRejected() throws IOException
    {
        long[] tokens = randomTokens(1, 1000);
        byte[] bytes;
        int bodyLength;
        try (QuotientFilterBuilder builder = build(tokens, 0.01);
             IFilter copy = builder.sharedCopy())
        {
            bytes = serialize(builder);
            bodyLength = serialize(copy).length;
        }
        assertThat(bodyLength).isLessThan(bytes.length);

        int padding = 2 * Integer.BYTES + QuotientFilter.HEADER_BYTES + QuotientFilter.LANE_ENTRY_BYTES + Integer.BYTES;
        for (int position = 0; position < bodyLength; ++position)
        {
            // the length of the body is only for readers of Bloom filters, the padding for nothing
            if (position >= 4 && position < 8 || position >= padding && position < padding + 4)
                continue;
            byte[] corrupted = bytes.clone();
            corrupted[position] ^= 0x10;
            assertThatThrownBy(() -> deserialize(corrupted)).as("byte %s", position).isInstanceOf(IOException.class);
        }
        for (int length : new int[]{ 3, 4, 20, 60, bodyLength - 1 })
            assertThatThrownBy(() -> deserialize(Arrays.copyOf(bytes, length))).isInstanceOf(IOException.class);

        // Damage that is found after a part of the filter was made.
        long[] many = randomTokens(2, 3 * LANE);
        byte[] manyBytes = Files.readAllBytes(file(many, 0.01).toPath());
        List<File> damagedAtEnd = List.of(file(flip(manyBytes, manyBytes.length - 20)));
        try (QuotientFilterBuilder merged = new QuotientFilterBuilder(0.01, memoryLimiter, true, QuotientFilterMerger.open(damagedAtEnd)))
        {
            merged.add(key(many[0]));
            merged.skip(key(many[2 * LANE - 1]));
            assertThat(merged.tokenCount()).isEqualTo(2 * LANE - 1);
            try (IFilter before = merged.sharedCopy())
            {
                merged.add(key(many[3 * LANE - 1]));
                assertThat(merged.tokenCount()).isEqualTo(-1);
                merged.skip(key(many[3 * LANE - 1]));
                merged.addThrough(key(many[3 * LANE - 1]));
                assertAbandoned(merged);
                assertContainsAll(before, Arrays.copyOf(many, 2 * LANE - 1));
            }
        }

        // In lanes that would be taken as they are, and in their extensions.
        int manyBodyLength;
        try (IFilter read = deserialize(manyBytes))
        {
            manyBodyLength = serialize(read).length;
        }
        for (int position : new int[]{ manyBodyLength / 2, (manyBodyLength + manyBytes.length) / 2 })
        {
            try (QuotientFilterBuilder merged = merge(0.01, many[0], many[3 * LANE - 1], List.of(file(flip(manyBytes, position)))))
            {
                assertAbandoned(merged);
            }
        }

        // Damage that is found while merging: in a lane and in the extension.
        for (byte[] damaged : List.of(flip(bytes, bodyLength - 20), flip(bytes, bodyLength + 20)))
        {
            try (QuotientFilterBuilder merged = merge(0.01, tokens[0], tokens[999], List.of(file(tokens, 0.01), file(damaged))))
            {
                assertThat(merged.sharedCopy()).isSameAs(FilterFactory.AlwaysPresent);
                assertAbandoned(merged);
            }
        }
    }

    private static byte[] flip(byte[] bytes, int position)
    {
        byte[] corrupted = bytes.clone();
        corrupted[position] ^= 1;
        return corrupted;
    }

    private static void assertAbandoned(QuotientFilterBuilder builder)
    {
        assertThat(builder.isMergeable()).isFalse();
        assertThat(builder.sharedCopy()).isSameAs(FilterFactory.AlwaysPresent);
        assertThat(builder.isSerializable()).isFalse();
        assertThat(builder.isInformative()).isFalse();
        assertThat(builder.isPresent(key(5))).isTrue();
        assertThat(builder.serializedSize(false)).isZero();
        assertThatThrownBy(() -> builder.serialize(new DataOutputBuffer(), false)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    public void outOfMemory() throws IOException
    {
        long[] tokens = randomTokens(1, 3 * LANE);
        long size = QuotientFilterBuilder.offHeapSize(tokens.length, 0.01);
        long errors = FilterFactory.metrics.oomErrors();
        memoryLimiter = limiter(size / 2);
        try (QuotientFilterBuilder builder = build(tokens, 0.01))
        {
            assertAbandoned(builder);
            assertThat(FilterFactory.metrics.oomErrors()).isEqualTo(errors + 1);
            // other filters can use the memory
            allMemoryIsReleased();
        }

        memoryLimiter = limiter(Long.MAX_VALUE);
        List<File> source = List.of(file(tokens, 0.01));
        memoryLimiter = limiter(size / 2);
        try (QuotientFilterBuilder builder = merge(0.01, tokens[0], tokens[tokens.length - 1], source))
        {
            assertAbandoned(builder);
            assertThat(FilterFactory.metrics.oomErrors()).isEqualTo(errors + 2);
            allMemoryIsReleased();
        }

        // An sstable can be read without its filter, so this must not be an exception.
        assertThat(deserialize(Files.readAllBytes(source.get(0).toPath()))).isSameAs(FilterFactory.AlwaysPresent);
        assertThat(FilterFactory.metrics.oomErrors()).isEqualTo(errors + 3);
        allMemoryIsReleased();

        // Enough for the filter, but not for the extension. The memory runs out with a lane or with its extension.
        for (long limit : new long[]{ size + size / 4, size + size / 2 })
        {
            for (boolean merging : new boolean[]{ false, true })
            {
                memoryLimiter = limiter(limit);
                try (QuotientFilterBuilder builder = merging ? merge(0.01, tokens[0], tokens[tokens.length - 1], source)
                                                             : build(tokens, 0.01))
                {
                    assertThat(builder.isMergeable()).isFalse();
                    File file = file(serialize(builder));
                    assertThat(QuotientFilterMerger.open(List.of(file))).isNull();
                    try (IFilter copy = builder.sharedCopy())
                    {
                        assertContainsAll(copy, tokens);
                        assertThat(copy.fileSize(false)).isEqualTo(file.length());
                    }
                }
                allMemoryIsReleased();
            }
        }
        assertThat(FilterFactory.metrics.oomErrors()).isEqualTo(errors + 3);
    }

    @Test
    public void keysMustBeAddedInOrderBeforeCompletion()
    {
        try (QuotientFilterBuilder builder = builder(0.01))
        {
            assertThatThrownBy(() -> builder.skipAhead(10 * UNIT)).isInstanceOf(IllegalArgumentException.class);
            builder.add(key(10 * UNIT));
            builder.add(key(10 * UNIT));
            assertThatThrownBy(() -> builder.add(key(9 * UNIT))).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> builder.skip(key(9 * UNIT))).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> builder.skipAhead(9 * UNIT)).isInstanceOf(IllegalArgumentException.class);
            builder.add(key(11 * UNIT));
            builder.complete();
            builder.complete();
            assertThatThrownBy(() -> builder.add(key(12 * UNIT))).isInstanceOf(IllegalStateException.class);
            assertThat(builder.isPresent(key(10 * UNIT))).isTrue();
        }
    }

    @Test
    public void divisionByReciprocalIsExact()
    {
        Random random = new Random(1);
        long max = (1L << QuotientFilter.PRECISION) - 1;
        List<Long> divisors = new ArrayList<>();
        for (int bits = 0; bits <= QuotientFilter.PRECISION; ++bits)
        {
            divisors.add(1L << bits);
            if (bits > 0)
                divisors.add((1L << bits) - 1);
            if (bits < QuotientFilter.PRECISION)
                divisors.add((1L << bits) + 1);
            for (int i = 0; i < 1000; ++i)
                divisors.add(1 + (random.nextLong() & (1L << bits) - 1));
        }
        for (long divisor : divisors)
        {
            long reciprocal = QuotientFilter.reciprocal(divisor);
            int log = QuotientFilter.ceilLog2(divisor);
            for (int i = 0; i < 100; ++i)
            {
                // the largest multiple of the divisor, smaller ones, and the numbers next to these
                long multiple = (max / divisor >>> (i < 2 ? 0 : random.nextInt(QuotientFilter.PRECISION))) * divisor;
                for (long dividend : new long[]{ multiple - 1, multiple, multiple + 1, random.nextLong() & max, max })
                    if (dividend >= 0 && dividend <= max && QuotientFilter.divide(dividend, reciprocal, log) != dividend / divisor)
                        throw new AssertionError(dividend + " / " + divisor);
            }
        }
    }

    /** Nodes without quotient filters can get one through streaming or a downgrade. */
    @Test
    public void bloomFilterReaderSeesAllKeysAsPresent() throws IOException
    {
        try (QuotientFilterBuilder builder = build(randomTokens(1, 1000), 0.01))
        {
            for (boolean oldFormat : new boolean[]{ false, true })
            {
                ByteArrayInputStream in = new ByteArrayInputStream(serialize(builder));
                try (BloomFilter read = BloomFilterSerializer.forVersion(oldFormat)
                                                             .deserialize(Util.DataInputStreamPlusImpl.wrap(in), memoryLimiter))
                {
                    assertThat(falsePositiveRate(read)).isEqualTo(1.0);
                }
            }
        }
    }

    /** Sstables that are opened early use a copy of the filter while the writer adds more keys to it. */
    @Test
    public void sharedCopiesCanBeReadWhileKeysAreAdded() throws Exception
    {
        long[] tokens = randomTokens(1, 4 * LANE);
        List<File> files = List.of(file(Arrays.stream(tokens).filter(t -> (t & UNIT) == 0).toArray(), 0.01),
                                   file(Arrays.stream(tokens).filter(t -> (t & UNIT) != 0).toArray(), 0.01));
        ExecutorService executor = Executors.newFixedThreadPool(3);
        try
        {
            for (boolean merge : new boolean[]{ false, true })
            {
                AtomicBoolean done = new AtomicBoolean();
                List<Future<?>> futures = new ArrayList<>();
                QuotientFilterMerger merger = merge ? QuotientFilterMerger.open(files) : null;
                try (QuotientFilterBuilder builder = new QuotientFilterBuilder(0.01, memoryLimiter, true, merger))
                {
                    int added = 0;
                    for (int count : new int[]{ LANE / 2, LANE, 3 * LANE + 5, 4 * LANE })
                    {
                        for (; added < count; ++added)
                            builder.add(tokens[added]);
                        IFilter copy = builder.sharedCopy();
                        long[] early = Arrays.copyOf(tokens, count);
                        futures.add(executor.submit(() -> {
                            try
                            {
                                do
                                {
                                    assertContainsAll(copy, early);
                                    if (early.length < tokens.length)
                                        assertThat(copy.isPresent(key(tokens[tokens.length - 1]))).isFalse();
                                }
                                while (!done.get());
                            }
                            finally
                            {
                                copy.close();
                            }
                        }));
                    }
                }
                finally
                {
                    done.set(true);
                }
                for (Future<?> future : futures)
                    future.get();
            }
        }
        finally
        {
            executor.shutdownNow();
        }
    }

    @Test
    public void factoryCreatesSelectedType() throws IOException
    {
        LocalPartitioner local = new LocalPartitioner(Int32Type.instance);
        List<File> sources = List.of(file(randomTokens(1, 1000), 0.01));
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.SSTABLE_FILTER_TYPE, "bloom"))
        {
            checkFactory(Murmur3Partitioner.instance, sources, BloomFilter.class);
        }
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.SSTABLE_FILTER_TYPE, "quotient"))
        {
            checkFactory(Murmur3Partitioner.instance, null, QuotientFilterBuilder.class);
            checkFactory(Murmur3Partitioner.instance, sources, QuotientFilterBuilder.class);
            checkFactory(local, sources, BloomFilter.class);
        }
    }

    private void checkFactory(IPartitioner partitioner, List<File> sources, Class<? extends IFilter> type)
    {
        assertThat(FilterFactory.createFilter(1000, 1.0, partitioner, sources, memoryLimiter, true)).isSameAs(FilterFactory.AlwaysPresent);
        try (IFilter filter = FilterFactory.createFilter(1000, 0.01, partitioner, sources, memoryLimiter, true))
        {
            assertThat(filter).isInstanceOf(type);
            if (filter instanceof QuotientFilterBuilder)
                assertThat(((QuotientFilterBuilder) filter).isMerging()).isEqualTo(sources != null);
        }
    }
}
