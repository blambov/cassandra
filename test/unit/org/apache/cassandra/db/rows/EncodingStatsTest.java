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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.Function;

import com.google.common.collect.ImmutableList;
import org.junit.Assert;
import org.junit.Test;

import org.apache.cassandra.db.LivenessInfo;

import static org.quicktheories.QuickTheory.qt;
import static org.quicktheories.generators.SourceDSL.integers;
import static org.quicktheories.generators.SourceDSL.longs;

public class EncodingStatsTest
{
    /**
     * Statistics that were collected and found nothing. They have the values of {@code NO_STATS}, which says that
     * statistics were not collected, without being that object.
     */
    private static final EncodingStats NOTHING = new EncodingStats.Collector().get();

    @Test
    public void testCollectWithNoStats()
    {
        EncodingStats none = EncodingStats.merge(ImmutableList.of(
            EncodingStats.NO_STATS,
            EncodingStats.NO_STATS,
            EncodingStats.NO_STATS
        ), Function.identity());
        Assert.assertEquals(none, EncodingStats.NO_STATS);
    }

    /**
     * {@code NO_STATS} says that statistics were not collected, and is recognised by identity. A merge that has it
     * among its inputs has no statistics either, whatever the others say, and must give the object itself.
     */
    @Test
    public void testMergeWithNoStatsIsNoStats()
    {
        EncodingStats some = new EncodingStats(1, 2, 3);
        EncodingStats other = new EncodingStats(4, 5, 6);
        for (int count = 1; count <= 4; ++count)
        {
            Assert.assertSame("Merging " + count,
                              EncodingStats.NO_STATS,
                              EncodingStats.merge(Collections.nCopies(count, EncodingStats.NO_STATS), Function.identity()));

            // in any position among others
            for (int position = 0; position < count; ++position)
            {
                List<EncodingStats> stats = new ArrayList<>(Collections.nCopies(count, some));
                stats.set(position, EncodingStats.NO_STATS);
                Assert.assertSame("At " + position + " of " + count,
                                  EncodingStats.NO_STATS,
                                  EncodingStats.merge(stats, Function.identity()));
                if (count > 1)
                {
                    stats.set((position + 1) % count, other);
                    Assert.assertSame("At " + position + " of " + count,
                                      EncodingStats.NO_STATS,
                                      EncodingStats.merge(stats, Function.identity()));
                }
            }
        }

        // Statistics that were collected and found nothing say the same but are not that object, and do not win.
        Assert.assertEquals(EncodingStats.NO_STATS, NOTHING);
        Assert.assertNotSame(EncodingStats.NO_STATS, NOTHING);
        Assert.assertEquals(some, EncodingStats.merge(ImmutableList.of(NOTHING, some), Function.identity()));
        Assert.assertEquals(some, EncodingStats.merge(ImmutableList.of(some, NOTHING), Function.identity()));
    }

    /**
     * {@code mergeWith} accumulates statistics starting from {@code NO_STATS}, which thus has nothing to add to the
     * other side. Merged with itself it must give the object itself.
     */
    @Test
    public void testMergeWithOfNoStats()
    {
        Assert.assertSame(EncodingStats.NO_STATS, EncodingStats.NO_STATS.mergeWith(EncodingStats.NO_STATS));

        EncodingStats some = new EncodingStats(1, 2, 3);
        Assert.assertEquals(some, EncodingStats.NO_STATS.mergeWith(some));
        Assert.assertEquals(some, some.mergeWith(EncodingStats.NO_STATS));
        Assert.assertEquals(some, NOTHING.mergeWith(some));
        Assert.assertEquals(some, some.mergeWith(NOTHING));
    }

    @Test
    public void testCollectWithNoStatsWithEmpty()
    {
        EncodingStats none = EncodingStats.merge(ImmutableList.of(
            EncodingStats.NO_STATS,
            EncodingStats.NO_STATS,
            new EncodingStats(LivenessInfo.NO_TIMESTAMP, LivenessInfo.NO_EXPIRATION_TIME, 0)
        ), Function.identity());
        Assert.assertEquals(none, EncodingStats.NO_STATS);
    }

    @Test
    public void testCollectWithNoStatsWithTimestamp()
    {
        EncodingStats single = new EncodingStats(1, LivenessInfo.NO_EXPIRATION_TIME, 0);
        EncodingStats result = EncodingStats.merge(ImmutableList.of(
            NOTHING,
            NOTHING,
            single,
            NOTHING
        ), Function.identity());
        Assert.assertEquals(single, result);
    }

    @Test
    public void testCollectWithNoStatsWithExpires()
    {
        EncodingStats single = new EncodingStats(LivenessInfo.NO_TIMESTAMP, 1, 0);
        EncodingStats result = EncodingStats.merge(ImmutableList.of(
        NOTHING,
        single,
        NOTHING
        ), Function.identity());
        Assert.assertEquals(single, result);
    }

    @Test
    public void testCollectWithNoStatsWithTTL()
    {
        EncodingStats single = new EncodingStats(LivenessInfo.NO_TIMESTAMP, LivenessInfo.NO_EXPIRATION_TIME, 1);
        EncodingStats result = EncodingStats.merge(ImmutableList.of(
            NOTHING,
            single,
            NOTHING
        ), Function.identity());
        Assert.assertEquals(single, result);
    }

    @Test
    public void testCollectOneEach()
    {
        EncodingStats tsp = new EncodingStats(1, LivenessInfo.NO_EXPIRATION_TIME, 0);
        EncodingStats exp = new EncodingStats(LivenessInfo.NO_TIMESTAMP, 1, 0);
        EncodingStats ttl = new EncodingStats(LivenessInfo.NO_TIMESTAMP, LivenessInfo.NO_EXPIRATION_TIME, 1);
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
        EncodingStats one = new EncodingStats(LivenessInfo.NO_TIMESTAMP,1, 0);
        EncodingStats two = new EncodingStats(LivenessInfo.NO_TIMESTAMP,2, 0);
        EncodingStats thr = new EncodingStats(LivenessInfo.NO_TIMESTAMP,3, 0);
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
        EncodingStats one = new EncodingStats(LivenessInfo.NO_TIMESTAMP, LivenessInfo.NO_EXPIRATION_TIME,1);
        EncodingStats two = new EncodingStats(LivenessInfo.NO_TIMESTAMP, LivenessInfo.NO_EXPIRATION_TIME,2);
        EncodingStats thr = new EncodingStats(LivenessInfo.NO_TIMESTAMP, LivenessInfo.NO_EXPIRATION_TIME,3);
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
                           NOTHING,
                           stats,
                           NOTHING
                       ), Function.identity());
                       return result.minTTL == ttl
                              && result.minLocalDeletionTime == expires
                              && result.minTimestamp == timestamp;
                   });
    }

}
