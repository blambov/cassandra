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
import java.util.*;
import java.util.function.Function;

import org.apache.cassandra.cache.IMeasurableMemory;
import org.apache.cassandra.db.*;
import org.apache.cassandra.db.partitions.PartitionStatisticsCollector;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.utils.ObjectSizes;

/**
 * Stats used for the encoding of the rows and tombstones of a given source.
 * <p>
 * Those stats are used to optimize the on-wire and on-disk storage of rows. More precisely,
 * the {@code minTimestamp}, {@code minLocalDeletionTime} and {@code minTTL} stats are used to
 * delta-encode those information for the sake of vint encoding.
 * <p>
 * Each of the three is a lower bound of the values of its kind in the content of the source. The highest value of its
 * type says that the content has no value of that kind, and the lowest that nothing is known about them. So
 * {@link #EMPTY}, the stats of something without content, holds the highest value of each, and {@link #NOT_COLLECTED},
 * the stats of content whose values were not collected, the lowest. Merging takes the lower of each value
 * ({@link #mergeWith}, {@link #merge}), so {@link #EMPTY} adds nothing to a merge and {@link #NOT_COLLECTED} takes it
 * over without either having to be recognised.
 * <p>
 * Note that due to their use, those stats can suffer to be somewhat inaccurate (the more incurrate
 * they are, the less effective the storage will be, but provided the stats are not completly wacky,
 * this shouldn't have too huge an impact on performance) and in fact they will not always be
 * accurate for reasons explained in {@link SerializationHeader#make}.
 * <p>
 * {@code minTimestamp} is relied on beyond the encoding, though: it is at or below every timestamp of
 * the content (liveness, cells, complex, row, range and partition deletions). It may be loose, but never above. The
 * memtable's minimum timestamp is merged from the stats of each update it takes, and compaction uses it to decide
 * which tombstones it may purge; and {@code TriePartitionUpdateSerializer} reads in place an update of a column
 * dropped and added again when the bound is above the drop. {@code minLocalDeletionTime} tells whether the content
 * may hold something deleted or expired: only if it is not above the current time.
 * <p>
 * The encoding itself is relative to {@link #timestampBase}, {@link #localDeletionTimeBase} and {@link #ttlBase},
 * which are also what is serialized: the bound, or a fixed epoch where the bound cannot serve. The epochs are not
 * used for anything else.
 */
public class EncodingStats implements IMeasurableMemory
{
    // The values the encoding is relative to when a bound cannot serve, also the ones an EncodingStats is serialized
    // relative to. Basically, we encode the diff of each value of to these epoch, which give values with better vint encoding.
    public static final long TIMESTAMP_EPOCH;
    private static final int DELETION_TIME_EPOCH;
    private static final int TTL_EPOCH = 0;

    static
    {
        // We want a fixed epoch, but that provide small values when substracted from our timestamp and deletion time.
        // So we somewhat arbitrary use the date of the summit 2015, which should hopefully roughly correspond to 3.0 release.
        Calendar c = Calendar.getInstance(TimeZone.getTimeZone("GMT-0"), Locale.US);
        c.set(Calendar.YEAR, 2015);
        c.set(Calendar.MONTH, Calendar.SEPTEMBER);
        c.set(Calendar.DAY_OF_MONTH, 22);
        c.set(Calendar.HOUR_OF_DAY, 0);
        c.set(Calendar.MINUTE, 0);
        c.set(Calendar.SECOND, 0);
        c.set(Calendar.MILLISECOND, 0);

        TIMESTAMP_EPOCH = c.getTimeInMillis() * 1000; // timestamps should be in microseconds by convention
        DELETION_TIME_EPOCH = (int)(c.getTimeInMillis() / 1000); // local deletion times are in seconds
    }

    /**
     * The stats of something that has no content: there is nothing to bound. This is also what stats that are
     * accumulated start from (e.g. the ones of a memtable).
     */
    public static final EncodingStats EMPTY = new EncodingStats(Long.MAX_VALUE, Long.MAX_VALUE, Integer.MAX_VALUE);

    /**
     * Stats that were not collected: the content may hold any timestamp, local deletion time and TTL. We should use
     * this sparingly obviously: whatever takes such content in can no longer tell what it holds.
     */
    public static final EncodingStats NOT_COLLECTED = new EncodingStats(Long.MIN_VALUE, Long.MIN_VALUE, Integer.MIN_VALUE);

    public static final long HEAP_SIZE = ObjectSizes.measure(EMPTY);

    public static final Serializer serializer = new Serializer();

    /**
     * At or below every timestamp of the content: {@code Long.MAX_VALUE} if it has none, {@code Long.MIN_VALUE}
     * ({@link LivenessInfo#NO_TIMESTAMP}, which no content can have) if they are not known.
     */
    public final long minTimestamp;

    /**
     * At or below the local deletion time of everything deleted or expiring in the content: {@code Long.MAX_VALUE}
     * ({@link Cell#NO_DELETION_TIME}) if there is no such thing, {@code Long.MIN_VALUE} if they are not known.
     */
    public final long minLocalDeletionTime;

    /**
     * At or below every TTL of the content: {@code Integer.MAX_VALUE} if nothing in it expires,
     * {@code Integer.MIN_VALUE} if they are not known. Only the encoding uses it.
     */
    public final int minTTL;

    /**
     * @param minTimestamp see {@link #minTimestamp}
     * @param minLocalDeletionTime see {@link #minLocalDeletionTime}
     * @param minTTL see {@link #minTTL}; {@link LivenessInfo#NO_TTL} is also taken to say that there is nothing to
     *               bound, because it is the minimum a source reports when it counts in what does not expire (e.g.
     *               the metadata of an sstable)
     */
    public EncodingStats(long minTimestamp,
                         long minLocalDeletionTime,
                         int minTTL)
    {
        this.minTimestamp = minTimestamp;
        this.minLocalDeletionTime = minLocalDeletionTime;
        this.minTTL = minTTL == LivenessInfo.NO_TTL ? Integer.MAX_VALUE : minTTL;
    }

    /**
     * The value timestamps are encoded relative to: the bound, or the epoch if it is not known. Note that, beyond
     * the lower bound the class javadoc requires of minTimestamp, the exact value of those don't impact correctness,
     * just the efficiency of the encoding, as long as what reads uses the value that what wrote did.
     * <p>
     * A bound of {@code Long.MAX_VALUE} is left as it is, although it also stands for content without timestamps:
     * it is what content written only at that timestamp has, and such a base is already in sstables and on the wire.
     */
    public long timestampBase()
    {
        return minTimestamp == Long.MIN_VALUE ? TIMESTAMP_EPOCH : minTimestamp;
    }

    /**
     * The value local deletion times are encoded relative to: the bound, or the epoch if it is not known or there is
     * nothing to bound. In the latter cases what value we use doesn't matter, and it's thus more efficient to use our
     * EPOCH numbers, since it will result in a guaranteed 1 byte encoding.
     */
    public long localDeletionTimeBase()
    {
        return minLocalDeletionTime == Long.MAX_VALUE || minLocalDeletionTime == Long.MIN_VALUE ? DELETION_TIME_EPOCH
                                                                                                 : minLocalDeletionTime;
    }

    /**
     * The value TTLs are encoded relative to: the bound, or the epoch (no TTL) if it is not known or there is nothing
     * to bound.
     */
    public int ttlBase()
    {
        return minTTL == Integer.MAX_VALUE || minTTL == Integer.MIN_VALUE ? TTL_EPOCH : minTTL;
    }

    /**
     * Merge this stats with another one.
     * <p>
     * The comments of {@link SerializationHeader#make} applies here too, i.e. the result of
     * merging will be not totally accurate but we can live with that.
     */
    public EncodingStats mergeWith(EncodingStats that)
    {
        long minTimestamp = Math.min(this.minTimestamp, that.minTimestamp);
        long minLocalDeletionTime = Math.min(this.minLocalDeletionTime, that.minLocalDeletionTime);
        int minTTL = Math.min(this.minTTL, that.minTTL);

        // this is done for every update a memtable takes, most of which change nothing
        if (this.holds(minTimestamp, minLocalDeletionTime, minTTL))
            return this;
        if (that.holds(minTimestamp, minLocalDeletionTime, minTTL))
            return that;
        return new EncodingStats(minTimestamp, minLocalDeletionTime, minTTL);
    }

    private boolean holds(long minTimestamp, long minLocalDeletionTime, int minTTL)
    {
        return this.minTimestamp == minTimestamp
               && this.minLocalDeletionTime == minLocalDeletionTime
               && this.minTTL == minTTL;
    }

    /**
     * Merge one or more EncodingStats, that are lazily materialized from some list of arbitrary type by the provided function
     */
    public static <V, F extends Function<V, EncodingStats>> EncodingStats merge(List<V> values, F function)
    {
        if (values.size() == 1)
            return function.apply(values.get(0));

        long minTimestamp = Long.MAX_VALUE;
        long minLocalDeletionTime = Long.MAX_VALUE;
        int minTTL = Integer.MAX_VALUE;
        for (int i=0, isize=values.size(); i<isize; i++)
        {
            EncodingStats stats = function.apply(values.get(i));
            minTimestamp = Math.min(minTimestamp, stats.minTimestamp);
            minLocalDeletionTime = Math.min(minLocalDeletionTime, stats.minLocalDeletionTime);
            minTTL = Math.min(minTTL, stats.minTTL);
        }
        return new EncodingStats(minTimestamp, minLocalDeletionTime, minTTL);
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;

        EncodingStats that = (EncodingStats) o;

        return this.minLocalDeletionTime == that.minLocalDeletionTime
            && this.minTTL == that.minTTL
            && this.minTimestamp == that.minTimestamp;
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(minTimestamp, minLocalDeletionTime, minTTL);
    }

    public long unsharedHeapSize()
    {
        if (this == EMPTY || this == NOT_COLLECTED)
            return 0;
        return HEAP_SIZE;
    }

    @Override
    public String toString()
    {
        return String.format("EncodingStats(ts=%d, ldt=%d, ttl=%d)", minTimestamp, minLocalDeletionTime, minTTL);
    }

    public static class Collector implements PartitionStatisticsCollector
    {
        private long minTimestamp = Long.MAX_VALUE;
        private long minDeletionTime = Long.MAX_VALUE;
        private int minTTL = Integer.MAX_VALUE;

        public void update(LivenessInfo info)
        {
            if (info.isEmpty())
                return;

            updateTimestamp(info.timestamp());

            if (info.isExpiring())
            {
                updateTTL(info.ttl());
                updateLocalDeletionTime(info.localExpirationTime());
            }
        }

        public void update(CellData<?, ?> cell)
        {
            updateTimestamp(cell.timestamp());
            if (cell.isExpiring())
            {
                updateTTL(cell.ttl());
                updateLocalDeletionTime(cell.localDeletionTime());
            }
            else if (cell.isTombstone())
            {
                updateLocalDeletionTime(cell.localDeletionTime());
            }
        }

        public void update(DeletionTime deletionTime)
        {
            if (deletionTime.isLive())
                return;

            updateTimestamp(deletionTime.markedForDeleteAt());
            updateLocalDeletionTime(deletionTime.localDeletionTime());
        }

        @Override
        public void updatePartitionDeletion(DeletionTime dt)
        {
            update(dt);
        }

        public void updateTimestamp(long timestamp)
        {
            minTimestamp = Math.min(minTimestamp, timestamp);
        }

        public void updateLocalDeletionTime(long deletionTime)
        {
            minDeletionTime = Math.min(minDeletionTime, deletionTime);
        }

        public void updateTTL(int ttl)
        {
            minTTL = Math.min(minTTL, ttl);
        }

        public void updateColumnSetPerRow(long columnSetInRow)
        {
        }

        public void updateHasLegacyCounterShards(boolean hasLegacyCounterShards)
        {
            // We don't care about this but this come with PartitionStatisticsCollector
        }

        public EncodingStats get()
        {
            return new EncodingStats(minTimestamp, minDeletionTime, minTTL);
        }

        public static EncodingStats collect(Row staticRow, Iterator<Row> rows, DeletionInfo deletionInfo)
        {
            Collector collector = new Collector();
            deletionInfo.collectStats(collector);
            if (!staticRow.isEmpty())
                Rows.collectStats(staticRow, collector);
            while (rows.hasNext())
                Rows.collectStats(rows.next(), collector);
            return collector.get();
        }

        public static EncodingStats forRow(Row row)
        {
            Collector collector = new Collector();
            Rows.collectStats(row, collector);
            return collector.get();
        }
    }

    public static class Serializer
    {
        public void serialize(EncodingStats stats, DataOutputPlus out) throws IOException
        {
            out.writeUnsignedVInt(stats.timestampBase() - TIMESTAMP_EPOCH);
            out.writeUnsignedVInt32((int)(stats.localDeletionTimeBase() - DELETION_TIME_EPOCH));
            out.writeUnsignedVInt32(stats.ttlBase() - TTL_EPOCH);
        }

        public int serializedSize(EncodingStats stats)
        {
            return TypeSizes.sizeofUnsignedVInt(stats.timestampBase() - TIMESTAMP_EPOCH)
                   + TypeSizes.sizeofUnsignedVInt(stats.localDeletionTimeBase() - DELETION_TIME_EPOCH)
                   + TypeSizes.sizeofUnsignedVInt(stats.ttlBase() - TTL_EPOCH);
        }

        /**
         * Gives stats that are encoded relative to the values that were written. Where one of those is an epoch, what
         * stood behind it was not written. Three epochs are what stats that were not collected are written as, and
         * are read as that. Otherwise the stats were collected, and an epoch stands for a timestamp that is not known,
         * and for the absence of anything with a local deletion time or a TTL.
         */
        public EncodingStats deserialize(DataInputPlus in) throws IOException
        {
            long timestampBase = in.readUnsignedVInt() + TIMESTAMP_EPOCH;
            long localDeletionTimeBase = in.readUnsignedVInt32() + DELETION_TIME_EPOCH;
            int ttlBase = in.readUnsignedVInt32() + TTL_EPOCH;
            if (timestampBase == TIMESTAMP_EPOCH && localDeletionTimeBase == DELETION_TIME_EPOCH && ttlBase == TTL_EPOCH)
                return NOT_COLLECTED;

            return new EncodingStats(timestampBase == TIMESTAMP_EPOCH ? Long.MIN_VALUE : timestampBase,
                                     localDeletionTimeBase == DELETION_TIME_EPOCH ? Long.MAX_VALUE : localDeletionTimeBase,
                                     ttlBase == TTL_EPOCH ? Integer.MAX_VALUE : ttlBase);
        }
    }
}
