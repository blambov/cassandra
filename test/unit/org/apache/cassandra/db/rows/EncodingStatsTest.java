/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.db.rows;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.Function;

import com.google.common.collect.ImmutableList;
import org.junit.Assert;
import org.junit.Test;

import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;

import static org.quicktheories.QuickTheory.qt;
import static org.quicktheories.generators.SourceDSL.integers;
import static org.quicktheories.generators.SourceDSL.longs;

public class EncodingStatsTest
{
    /** What the minimum timestamp of stats is when there is no timestamp to bound. */
    private static final long NO_TIMESTAMPS = Long.MAX_VALUE;

    /** The epochs, which are what the stats that were not collected are encoded relative to. */
    private static final long TIMESTAMP_EPOCH = EncodingStats.TIMESTAMP_EPOCH;
    private static final long DELETION_TIME_EPOCH = EncodingStats.NOT_COLLECTED.localDeletionTimeBase();
    private static final int TTL_EPOCH = EncodingStats.NOT_COLLECTED.ttlBase();

    @Test
    public void testMergeOfEmpty()
    {
        EncodingStats none = EncodingStats.merge(ImmutableList.of(
            EncodingStats.EMPTY,
            EncodingStats.EMPTY,
            EncodingStats.EMPTY
        ), Function.identity());
        Assert.assertEquals(none, EncodingStats.EMPTY);
        Assert.assertEquals(EncodingStats.EMPTY, EncodingStats.merge(ImmutableList.of(), Function.identity()));
    }

    /**
     * Stats that were collected without finding anything are the ones of something empty.
     */
    @Test
    public void testNothingCollectedIsEmpty()
    {
        Assert.assertEquals(EncodingStats.EMPTY, new EncodingStats.Collector().get());

        EncodingStats.Collector collector = new EncodingStats.Collector();
        collector.update(LivenessInfo.EMPTY);
        collector.update(DeletionTime.LIVE);
        Assert.assertEquals(EncodingStats.EMPTY, collector.get());
    }

    /**
     * {@code NOT_COLLECTED} says that the content can hold anything. A merge that has it among its inputs says so too,
     * whatever the others say.
     */
    @Test
    public void testNotCollectedTakesOverMerge()
    {
        EncodingStats some = new EncodingStats(1, 2, 3);
        EncodingStats other = new EncodingStats(4, 5, 6);
        for (int count = 1; count <= 4; ++count)
        {
            Assert.assertEquals("Merging " + count,
                                EncodingStats.NOT_COLLECTED,
                                EncodingStats.merge(Collections.nCopies(count, EncodingStats.NOT_COLLECTED), Function.identity()));

            // in any position among others
            for (int position = 0; position < count; ++position)
            {
                List<EncodingStats> stats = new ArrayList<>(Collections.nCopies(count, some));
                stats.set(position, EncodingStats.NOT_COLLECTED);
                Assert.assertEquals("At " + position + " of " + count,
                                    EncodingStats.NOT_COLLECTED,
                                    EncodingStats.merge(stats, Function.identity()));
                if (count > 1)
                {
                    stats.set((position + 1) % count, other);
                    Assert.assertEquals("At " + position + " of " + count,
                                        EncodingStats.NOT_COLLECTED,
                                        EncodingStats.merge(stats, Function.identity()));
                    stats.set((position + 1) % count, EncodingStats.EMPTY);
                    Assert.assertEquals("At " + position + " of " + count,
                                        EncodingStats.NOT_COLLECTED,
                                        EncodingStats.merge(stats, Function.identity()));
                }
            }
        }

        // Stats of something empty are different, and add nothing.
        Assert.assertNotEquals(EncodingStats.NOT_COLLECTED, EncodingStats.EMPTY);
        Assert.assertEquals(some, EncodingStats.merge(ImmutableList.of(EncodingStats.EMPTY, some), Function.identity()));
        Assert.assertEquals(some, EncodingStats.merge(ImmutableList.of(some, EncodingStats.EMPTY), Function.identity()));
    }

    /**
     * {@code mergeWith} is applied for every update that a memtable takes, most of which change nothing: it must
     * give one of its sides when that one holds the result, rather than a new object.
     */
    @Test
    public void testMergeWith()
    {
        EncodingStats some = new EncodingStats(1, 2, 3);
        EncodingStats above = new EncodingStats(4, 5, 6);
        EncodingStats mixed = new EncodingStats(0, 5, 6);

        Assert.assertSame(EncodingStats.EMPTY, EncodingStats.EMPTY.mergeWith(EncodingStats.EMPTY));
        Assert.assertSame(some, EncodingStats.EMPTY.mergeWith(some));
        Assert.assertSame(some, some.mergeWith(EncodingStats.EMPTY));

        Assert.assertSame(EncodingStats.NOT_COLLECTED, EncodingStats.NOT_COLLECTED.mergeWith(EncodingStats.NOT_COLLECTED));
        Assert.assertSame(EncodingStats.NOT_COLLECTED, EncodingStats.NOT_COLLECTED.mergeWith(some));
        Assert.assertSame(EncodingStats.NOT_COLLECTED, some.mergeWith(EncodingStats.NOT_COLLECTED));
        Assert.assertSame(EncodingStats.NOT_COLLECTED, EncodingStats.NOT_COLLECTED.mergeWith(EncodingStats.EMPTY));
        Assert.assertSame(EncodingStats.NOT_COLLECTED, EncodingStats.EMPTY.mergeWith(EncodingStats.NOT_COLLECTED));

        Assert.assertSame(some, some.mergeWith(above));
        Assert.assertSame(some, above.mergeWith(some));
        Assert.assertSame(some, some.mergeWith(new EncodingStats(1, 2, 3)));

        Assert.assertEquals(new EncodingStats(0, 2, 3), some.mergeWith(mixed));
        Assert.assertEquals(new EncodingStats(0, 2, 3), mixed.mergeWith(some));
    }

    @Test
    public void testCollectWithNoStatsWithEmpty()
    {
        EncodingStats none = EncodingStats.merge(ImmutableList.of(
            EncodingStats.EMPTY,
            EncodingStats.EMPTY,
            new EncodingStats(NO_TIMESTAMPS, LivenessInfo.NO_EXPIRATION_TIME, LivenessInfo.NO_TTL)
        ), Function.identity());
        Assert.assertEquals(none, EncodingStats.EMPTY);
    }

    @Test
    public void testCollectWithNoStatsWithTimestamp()
    {
        EncodingStats single = new EncodingStats(1, LivenessInfo.NO_EXPIRATION_TIME, 0);
        EncodingStats result = EncodingStats.merge(ImmutableList.of(
            EncodingStats.EMPTY,
            EncodingStats.EMPTY,
            single,
            EncodingStats.EMPTY
        ), Function.identity());
        Assert.assertEquals(single, result);
    }

    @Test
    public void testCollectWithNoStatsWithExpires()
    {
        EncodingStats single = new EncodingStats(NO_TIMESTAMPS, 1, 0);
        EncodingStats result = EncodingStats.merge(ImmutableList.of(
        EncodingStats.EMPTY,
        single,
        EncodingStats.EMPTY
        ), Function.identity());
        Assert.assertEquals(single, result);
    }

    @Test
    public void testCollectWithNoStatsWithTTL()
    {
        EncodingStats single = new EncodingStats(NO_TIMESTAMPS, LivenessInfo.NO_EXPIRATION_TIME, 1);
        EncodingStats result = EncodingStats.merge(ImmutableList.of(
            EncodingStats.EMPTY,
            single,
            EncodingStats.EMPTY
        ), Function.identity());
        Assert.assertEquals(single, result);
    }

    @Test
    public void testCollectOneEach()
    {
        EncodingStats tsp = new EncodingStats(1, LivenessInfo.NO_EXPIRATION_TIME, 0);
        EncodingStats exp = new EncodingStats(NO_TIMESTAMPS, 1, 0);
        EncodingStats ttl = new EncodingStats(NO_TIMESTAMPS, LivenessInfo.NO_EXPIRATION_TIME, 1);
        EncodingStats result = EncodingStats.merge(ImmutableList.of(
            tsp,
            exp,
            ttl
        ), Function.identity());
        Assert.assertEquals(new EncodingStats(1, 1, 1), result);
    }

    @Test
    public void testTimestamp()
    {
        EncodingStats one = new EncodingStats(1, LivenessInfo.NO_EXPIRATION_TIME, 0);
        EncodingStats two = new EncodingStats(2, LivenessInfo.NO_EXPIRATION_TIME, 0);
        EncodingStats thr = new EncodingStats(3, LivenessInfo.NO_EXPIRATION_TIME, 0);
        EncodingStats result = EncodingStats.merge(ImmutableList.of(
            one,
            two,
            thr
        ), Function.identity());
        Assert.assertEquals(one, result);
    }

    @Test
    public void testExpires()
    {
        EncodingStats one = new EncodingStats(NO_TIMESTAMPS,1, 0);
        EncodingStats two = new EncodingStats(NO_TIMESTAMPS,2, 0);
        EncodingStats thr = new EncodingStats(NO_TIMESTAMPS,3, 0);
        EncodingStats result = EncodingStats.merge(ImmutableList.of(
            one,
            two,
            thr
        ), Function.identity());
        Assert.assertEquals(one, result);
    }

    @Test
    public void testTTL()
    {
        EncodingStats one = new EncodingStats(NO_TIMESTAMPS, LivenessInfo.NO_EXPIRATION_TIME,1);
        EncodingStats two = new EncodingStats(NO_TIMESTAMPS, LivenessInfo.NO_EXPIRATION_TIME,2);
        EncodingStats thr = new EncodingStats(NO_TIMESTAMPS, LivenessInfo.NO_EXPIRATION_TIME,3);
        EncodingStats result = EncodingStats.merge(ImmutableList.of(
            thr,
            one,
            two
        ), Function.identity());
        Assert.assertEquals(one, result);
    }

    @Test
    public void testEncodingStatsCollectWithNone()
    {
        qt().forAll(longs().between(Long.MIN_VALUE+1, Long.MAX_VALUE),
                    integers().between(0, Integer.MAX_VALUE-1),
                    integers().allPositive())
            .asWithPrecursor(EncodingStats::new)
            .check((timestamp, expires, ttl, stats) ->
                   {
                       EncodingStats result = EncodingStats.merge(ImmutableList.of(
                           EncodingStats.EMPTY,
                           stats,
                           EncodingStats.EMPTY
                       ), Function.identity());
                       return result.minTTL == ttl
                              && result.minLocalDeletionTime == expires
                              && result.minTimestamp == timestamp;
                   });
    }

    /**
     * The encoding is relative to the bounds, and to the epochs where a bound cannot serve: where it is not known,
     * and for local deletion times and TTLs also where there is none to bound.
     */
    @Test
    public void testBases()
    {
        assertBases(TIMESTAMP_EPOCH, DELETION_TIME_EPOCH, TTL_EPOCH, EncodingStats.NOT_COLLECTED);
        assertBases(Long.MAX_VALUE, DELETION_TIME_EPOCH, TTL_EPOCH, EncodingStats.EMPTY);
        assertBases(1, 2, 3, new EncodingStats(1, 2, 3));
        assertBases(1, DELETION_TIME_EPOCH, TTL_EPOCH, new EncodingStats(1, LivenessInfo.NO_EXPIRATION_TIME, LivenessInfo.NO_TTL));
        assertBases(1, DELETION_TIME_EPOCH, TTL_EPOCH, new EncodingStats(1, Long.MIN_VALUE, Integer.MIN_VALUE));
        assertBases(TIMESTAMP_EPOCH, 2, 3, new EncodingStats(LivenessInfo.NO_TIMESTAMP, 2, 3));
        // not the epoch, which only stands in for what is not usable
        Assert.assertEquals(0, TTL_EPOCH);
        Assert.assertNotEquals(0, TIMESTAMP_EPOCH);
        Assert.assertNotEquals(0, DELETION_TIME_EPOCH);
    }

    /**
     * What stats are serialized as did not change: three values relative to the epochs, each in one byte where a
     * bound is not usable.
     */
    @Test
    public void testSerializedForm() throws IOException
    {
        Assert.assertArrayEquals(new byte[]{ 0, 0, 0 }, serialize(EncodingStats.NOT_COLLECTED));
        Assert.assertArrayEquals(new byte[]{ 5, 0, 0 },
                                 serialize(new EncodingStats(TIMESTAMP_EPOCH + 5, LivenessInfo.NO_EXPIRATION_TIME, LivenessInfo.NO_TTL)));
        Assert.assertArrayEquals(new byte[]{ 5, 6, 7 },
                                 serialize(new EncodingStats(TIMESTAMP_EPOCH + 5, DELETION_TIME_EPOCH + 6, 7)));
        Assert.assertArrayEquals(new byte[]{ 0, 6, 7 },
                                 serialize(new EncodingStats(LivenessInfo.NO_TIMESTAMP, DELETION_TIME_EPOCH + 6, 7)));
    }

    /**
     * Reading gives back stats that are encoded relative to the same values, whatever they are: something was
     * written relative to them. This includes a minimum timestamp of {@code Long.MAX_VALUE}, which content written
     * only at that timestamp has.
     */
    @Test
    public void testSerializationKeepsBases() throws IOException
    {
        long[] timestamps = { Long.MIN_VALUE, Long.MIN_VALUE + 1, -1, 0, 1, TIMESTAMP_EPOCH - 1, TIMESTAMP_EPOCH,
                              TIMESTAMP_EPOCH + 1, Long.MAX_VALUE - 1, Long.MAX_VALUE };
        // The base of local deletion times is read in 32 bits, and only comes back as it was up to this maximum.
        long[] deletionTimes = { Long.MIN_VALUE, 0, 1, DELETION_TIME_EPOCH - 1, DELETION_TIME_EPOCH,
                                 DELETION_TIME_EPOCH + 1, Integer.MAX_VALUE, Long.MAX_VALUE };
        int[] ttls = { Integer.MIN_VALUE, 0, 1, 2, 20 * 365 * 24 * 60 * 60, Integer.MAX_VALUE };
        for (long timestamp : timestamps)
            for (long deletionTime : deletionTimes)
                for (int ttl : ttls)
                {
                    EncodingStats stats = new EncodingStats(timestamp, deletionTime, ttl);
                    byte[] bytes = serialize(stats);
                    Assert.assertEquals(stats.toString(), bytes.length, EncodingStats.serializer.serializedSize(stats));
                    EncodingStats read = deserialize(bytes);
                    assertBases(stats.timestampBase(), stats.localDeletionTimeBase(), stats.ttlBase(), read);
                    Assert.assertArrayEquals(stats.toString(), bytes, serialize(read));
                }
    }

    /**
     * Which of the bounds that are written as an epoch were not known is not written. Stats that are all epochs are
     * what the ones that were not collected are written as, and must be read as that; where anything else was
     * written the stats were collected, so there is nothing where a deletion time or a TTL is missing, while a
     * timestamp is only missing when it is not known.
     */
    @Test
    public void testDeserializedBounds() throws IOException
    {
        Assert.assertEquals(EncodingStats.NOT_COLLECTED, deserialize(serialize(EncodingStats.NOT_COLLECTED)));
        Assert.assertEquals(EncodingStats.EMPTY, deserialize(serialize(EncodingStats.EMPTY)));

        for (EncodingStats stats : ImmutableList.of(new EncodingStats(1, 2, 3),
                                                    new EncodingStats(1, LivenessInfo.NO_EXPIRATION_TIME, LivenessInfo.NO_TTL),
                                                    new EncodingStats(1, 2, LivenessInfo.NO_TTL),
                                                    new EncodingStats(1, LivenessInfo.NO_EXPIRATION_TIME, 3),
                                                    new EncodingStats(LivenessInfo.NO_TIMESTAMP, 2, 3),
                                                    new EncodingStats(Long.MAX_VALUE, 2, 3)))
            Assert.assertEquals(stats, deserialize(serialize(stats)));

        // a timestamp at the epoch cannot be told from one that is not known
        Assert.assertEquals(new EncodingStats(LivenessInfo.NO_TIMESTAMP, 2, 3),
                            deserialize(serialize(new EncodingStats(TIMESTAMP_EPOCH, 2, 3))));
        Assert.assertEquals(EncodingStats.NOT_COLLECTED,
                            deserialize(serialize(new EncodingStats(TIMESTAMP_EPOCH, LivenessInfo.NO_EXPIRATION_TIME, LivenessInfo.NO_TTL))));
        // nor can a deletion time or a TTL that is not known be told from none when the timestamp is known
        Assert.assertEquals(new EncodingStats(1, LivenessInfo.NO_EXPIRATION_TIME, LivenessInfo.NO_TTL),
                            deserialize(serialize(new EncodingStats(1, Long.MIN_VALUE, Integer.MIN_VALUE))));
    }

    private static void assertBases(long timestampBase, long localDeletionTimeBase, int ttlBase, EncodingStats stats)
    {
        Assert.assertEquals(stats.toString(), timestampBase, stats.timestampBase());
        Assert.assertEquals(stats.toString(), localDeletionTimeBase, stats.localDeletionTimeBase());
        Assert.assertEquals(stats.toString(), ttlBase, stats.ttlBase());
    }

    private static byte[] serialize(EncodingStats stats) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            EncodingStats.serializer.serialize(stats, out);
            return out.toByteArray();
        }
    }

    private static EncodingStats deserialize(byte[] bytes) throws IOException
    {
        try (DataInputBuffer in = new DataInputBuffer(bytes))
        {
            EncodingStats read = EncodingStats.serializer.deserialize(in);
            Assert.assertEquals(0, in.available());
            return read;
        }
    }
}
