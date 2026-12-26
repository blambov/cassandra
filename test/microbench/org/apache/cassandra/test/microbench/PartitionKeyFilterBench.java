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

package org.apache.cassandra.test.microbench;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.PreHashedDecoratedKey;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileOutputStreamPlus;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FilterFactory;
import org.apache.cassandra.utils.IFilter;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

/**
 * Compares the types of partition key filters. The cost of hashing the key and of creating key objects, which is the same
 * for all, is left out.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(value = 1, jvmArgsAppend = { "-Xmx4g" })
@State(Scope.Benchmark)
public class PartitionKeyFilterBench
{
    private static final int BATCH = 1 << 16;

    @Param({ "bloom", "quotient" })
    String type;

    @Param({ "100000", "10000000" })
    int keys;

    @Param({ "0.1", "0.01", "0.001" })
    double fpChance;

    /** The number of filters to merge in {@link #mergeAll}. */
    @Param({ "4" })
    int sources;

    private long[] tokens;
    private final IFilter.FilterKey[] present = new IFilter.FilterKey[BATCH];
    private final IFilter.FilterKey[] absent = new IFilter.FilterKey[BATCH];
    private IFilter filter;
    private List<File> files;

    private static IFilter.FilterKey key(long token)
    {
        return new PreHashedDecoratedKey(new Murmur3Partitioner.LongToken(token), ByteBufferUtil.EMPTY_BYTE_BUFFER, token, mix(token));
    }

    private static long mix(long v)
    {
        v = (v ^ (v >>> 30)) * 0xbf58476d1ce4e5b9L;
        v = (v ^ (v >>> 27)) * 0x94d049bb133111ebL;
        return v ^ (v >>> 31);
    }

    @Setup(Level.Trial)
    public void setup() throws IOException
    {
        DatabaseDescriptor.daemonInitialization();
        CassandraRelevantProperties.SSTABLE_FILTER_TYPE.setString(type);
        Random random = new Random(1);
        tokens = random.longs(keys).toArray();

        files = new ArrayList<>();
        for (int i = 0; i < sources; ++i)
        {
            long[] part = Arrays.copyOfRange(tokens, (int) ((long) keys * i / sources), (int) ((long) keys * (i + 1) / sources));
            Arrays.sort(part);
            File file = FileUtils.createTempFile("filter", ".db");
            try (IFilter source = build(part);
                 FileOutputStreamPlus out = file.newOutputStream(File.WriteMode.OVERWRITE))
            {
                source.serialize(out, false);
            }
            files.add(file);
        }

        for (int i = 0; i < BATCH; ++i)
        {
            present[i] = key(tokens[random.nextInt(keys)]);
            absent[i] = key(random.nextLong());
        }
        Arrays.sort(tokens);
        try (IFilter built = build(tokens))
        {
            filter = built.sharedCopy();
        }

        int falsePositives = 0;
        int tries = 1_000_000;
        for (int i = 0; i < tries; ++i)
            if (filter.isPresent(key(random.nextLong())))
                ++falsePositives;
        long fileBytes = 0;
        for (File file : files)
            fileBytes += file.length();
        System.out.printf("%n%s: %.2f bits per key, %.2f in source files, false positive rate %.5f%n",
                          filter, filter.offHeapSize() * 8.0 / keys, fileBytes * 8.0 / keys, (double) falsePositives / tries);
    }

    private IFilter build(long[] sorted)
    {
        IFilter built = FilterFactory.getFilter(sorted.length, fpChance, Murmur3Partitioner.instance);
        for (long token : sorted)
            built.add(key(token));
        built.complete();
        return built;
    }

    @TearDown(Level.Trial)
    public void tearDown()
    {
        filter.close();
        for (File file : files)
            file.delete();
    }

    private int lookup(IFilter.FilterKey[] keys)
    {
        int found = 0;
        for (IFilter.FilterKey key : keys)
            if (filter.isPresent(key))
                ++found;
        return found;
    }

    @Benchmark
    @OperationsPerInvocation(BATCH)
    public int present()
    {
        return lookup(present);
    }

    @Benchmark
    @OperationsPerInvocation(BATCH)
    public int absent()
    {
        return lookup(absent);
    }

    /** The time to build the whole filter from sorted keys, to be divided by the number of keys. */
    @Benchmark
    @BenchmarkMode(Mode.SingleShotTime)
    @OutputTimeUnit(TimeUnit.MILLISECONDS)
    @Warmup(iterations = 3)
    @Measurement(iterations = 5)
    public void buildAll()
    {
        build(tokens).close();
    }

    /** The time to make the whole filter from the files of its parts. Bloom filters have to be built from the keys. */
    @Benchmark
    @BenchmarkMode(Mode.SingleShotTime)
    @OutputTimeUnit(TimeUnit.MILLISECONDS)
    @Warmup(iterations = 3)
    @Measurement(iterations = 5)
    public void mergeAll()
    {
        try (IFilter merged = FilterFactory.getFilterForWrite(keys, fpChance, OperationType.COMPACTION, Murmur3Partitioner.instance, files))
        {
            merged.add(key(tokens[0]));
            merged.add(key(tokens[keys - 1]));
            merged.complete();
        }
    }
}
