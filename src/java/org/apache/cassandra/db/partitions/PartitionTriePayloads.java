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

package org.apache.cassandra.db.partitions;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;

import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.rows.BufferCellData;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.db.tries.OnDiskTrieWriter;
import org.apache.cassandra.db.tries.StoredBranchMerger;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.CassandraUInt;

/// The serialized form of the payloads of an on-disk trie of partitions: of the trie of a serialized partition update
/// ([TriePartitionUpdateSerializer]) and of the one of an sstable of the trie format. The live branch has the markers
/// of the partitions and of the complex columns, the liveness of the rows, which also marks their roots, and the
/// cells; the deletion branches have [TrieTombstoneMarker]s.
///
/// The form has two aims. One is that the times of a payload, by which the versions of a row or a cell are reconciled
/// and by which data is purged, are all at its start and in the same place for every kind of payload, so that a merge
/// can come to choose between payloads, and a compaction to decide what to do with one, without building the objects
/// that they stand for. The other is that a payload depends on nothing outside its partition, i.e. that nothing is
/// encoded against a property of the whole trie, like the smallest timestamp of an sstable: the branch of a partition
/// is then the same bytes wherever it is written, which is what copying branches between tries takes.
///
/// ## Context
///
/// To be compact without a base for the whole trie, timestamps are written as differences from the closest payload
/// above them on their path, and TTLs are left out when they are the same as there: a cell is encoded against the
/// liveness of its row, and the liveness of a row against the marker of its partition. The cells that are written
/// together with their row, which are most of them, thus spend no bytes on their times.
///
/// What a payload gives to the payloads below it is the _context_ that those are read with: a timestamp, a TTL, and
/// the timestamp that the marker of the partition gave, which is what deletions are encoded against. The cursors of
/// the on-disk tries keep it for the path that they are on ([OnDiskCursor.DataDeserializer#contextSize]); a deletion
/// branch is read with the context at the node that it belongs to. With no payload above, the timestamp is
/// [#TIMESTAMP_EPOCH] and there is no TTL.
///
/// The marker of a partition and the liveness of a row that has none (one written by updates only) have no times of
/// their own. They can still carry a timestamp and a TTL, which are then only the context for what is below them,
/// and which the writer takes from the first payload below them that has need of one. The timestamp in the marker
/// of a partition is in effect the absolute base of the partition, written once. The liveness of a row that does not
/// expire can carry a TTL in this way too. Only a merge of stored branches (see below) writes such a one, so that what
/// is below the row can be copied where the result has another TTL above it than its source.
///
/// ## Live payloads
///
/// A live payload is a byte of flags, up to three numbers, and for a cell its value, which takes the rest of the
/// payload (the trie records the length):
///
/// `<flags> [<timestamp>] [<TTL>] [<local time>] [<value>]`
///
/// - The flags give the kind of the payload ([#KIND_MASK]), its state ([#STATE_MASK]: live, expiring, deleted, or
///   none for the payloads without times of their own), and which of the numbers follow.
/// - The timestamp, present with [#HAS_TIMESTAMP], is the payload's less the context's, as a signed vint. Without
///   it the payload has the timestamp of the context.
/// - The TTL, present with [#HAS_TTL], is an unsigned vint. Without it an expiring payload has the TTL of the context.
///   In a payload that does not expire it is only context.
/// - The local time, present with [#HAS_LOCAL_TIME] in expiring and deleted payloads, is a signed vint: the local
///   deletion (or expiration) time less the second that the timestamp falls in, taken as microseconds, and less the
///   TTL. This is the difference between the clock that stamped the write and the one of the node that took it, and
///   mostly 0, in which case it is not written.
///
/// The context below a payload is the timestamp and the TTL that the payload has or carries, where it has them, and
/// is otherwise what the payload was read with; the marker of a partition also sets the partition's timestamp to
/// the result. Cells and the markers of complex columns leave the context as it is.
///
/// A cell's column and path are its key in the trie. Whether it is a counter is not written either: it is one if it
/// is not deleted and its table is a counter table, all of whose columns outside the primary key hold counters.
///
/// ## Branches that are copied
///
/// A writer can take a branch of another trie in the form that it is stored in, without its content passing through
/// the serializers (see [OnDiskContentForm#storedFormat]). What is copied was encoded against the context
/// that its source had above it. The context of a branch that has the marker of its partition is the fixed one of
/// the root, but one that is a part of a partition depends on the payloads that its source had above it, which the
/// trie that is being written may not have. Where the two differ, a payload of the kind [#CONTEXT_ONLY] at the root
/// of what is copied changes the one to the other: it has the timestamp and the TTL that the context is to be for
/// what is below it, each written (as a payload's own are) if it differs from the context that the payload is read
/// with, and is nothing to the readers of the trie, which do not see it as content. If the branch has a payload
/// that gives the context to all that is below it, the times of this one can be written again instead (see
/// [PartitionTriePayloadMerger]).
///
/// The marker of a partition and a liveness without times take what they carry from the first branch copied below
/// them like they do from a payload, so that the branches of the first source of a partition need no such payload.
///
/// Branches that several tries have at the same place are merged in the form that they are stored in as well, by
/// comparing the times at the start of the payloads and copying the one that wins. What it has after its TTL depends on
/// nothing but its own times, and is always taken as it is; the times are written again only where the result has
/// another context (see [PartitionTriePayloadMerger]). Their deletions are merged by their times too.
///
/// If something may have to be purged ([StoredPurger]), the merger is also given the branches that only one trie has. It
/// leaves out what is to be purged, and writes a tombstone for every expired cell that has to stay.
///
/// ## Deletions
///
/// A deletion marker is a byte of flags ([#MARKER_HAS_RIGHT] and the ones after it) followed by the deletions that
/// it has: the one that applies after its position (which a merge that walks forward needs to follow, and finds
/// first), the one that applies before it, and the one that applies at its position only. Each of them is
///
/// `<kind and flags> [<timestamp>] [<local time>]`
///
/// with the kind of the deletion in the low bits, the timestamp as a signed vint less the timestamp of the partition
/// (with [#DELETION_HAS_TIMESTAMP]; without it the deletion has that timestamp), and the local time as above (with
/// [#DELETION_HAS_LOCAL_TIME]).
public final class PartitionTriePayloads
{
    /// The timestamp that the ones with no payload above them are encoded against, in practice the ones that the
    /// markers of the partitions carry: 2026-01-01 in microseconds, which gives 7 bytes to the timestamps of the
    /// nine years before and after it, and 8 to the others.
    public static final long TIMESTAMP_EPOCH = 1_767_225_600_000_000L;

    /// The size of the context that the payloads are read with, see [OnDiskCursor.DataDeserializer#contextSize].
    public static final int CONTEXT_SIZE = 3;
    static final int CONTEXT_TIMESTAMP = 0;
    static final int CONTEXT_TTL = 1;
    static final int CONTEXT_PARTITION_TIMESTAMP = 2;

    /// The kind of a live payload.
    public static final int KIND_MASK = 0x03;
    public static final int KIND_CELL = 0x00;
    /// The liveness of a row, at the root of the row.
    public static final int KIND_ROW = 0x01;
    public static final int KIND_COMPLEX_COLUMN = 0x02;
    public static final int KIND_PARTITION = 0x03;

    /// The state of a live payload. A payload in a state other than [#STATE_NONE] has a timestamp of its own, an
    /// expiring one also a TTL, and expiring and deleted ones a local deletion time.
    public static final int STATE_MASK = 0x0C;
    /// A marker, or the liveness of a row that has none: what it carries is only the context for what is below it.
    public static final int STATE_NONE = 0x00;
    public static final int STATE_LIVE = 0x04;
    public static final int STATE_EXPIRING = 0x08;
    public static final int STATE_DELETED = 0x0C;

    public static final int HAS_TIMESTAMP = 0x10;
    public static final int HAS_TTL = 0x20;
    public static final int HAS_LOCAL_TIME = 0x40;
    // 0x80 is not used. Readers ignore it, so that it is free for a flag that adds no field.

    /// The kind and state of a payload that is not content: all that it does is give its timestamp and TTL, where it
    /// has them, to what is below it. See "Branches that are copied" in the class documentation. A cell always has
    /// a state, so this is not one.
    public static final int CONTEXT_ONLY = KIND_CELL | STATE_NONE;

    /// The marker has a deletion that applies after its position, i.e. to what follows it in forward order.
    public static final int MARKER_HAS_RIGHT = 0x01;
    /// The marker has a deletion that applies before its position, which is written.
    public static final int MARKER_HAS_LEFT = 0x02;
    /// The marker has a deletion that applies only at its position.
    public static final int MARKER_HAS_POINT = 0x04;
    /// The deletion that applies before the marker's position is the one that applies after it, and is written once.
    public static final int MARKER_LEFT_IS_RIGHT = 0x08;
    /// The marker is at the root of a row.
    public static final int MARKER_ROW_LEVEL = 0x10;

    /// The bits of the first byte of a deletion that hold the ordinal of its [TrieTombstoneMarker.Kind].
    public static final int DELETION_KIND_MASK = 0x07;
    public static final int DELETION_HAS_TIMESTAMP = 0x08;
    public static final int DELETION_HAS_LOCAL_TIME = 0x10;

    private static final long MICROSECONDS_PER_SECOND = 1_000_000L;

    private static final TrieTombstoneMarker.Kind[] KINDS = TrieTombstoneMarker.Kind.values();

    static
    {
        assert KINDS.length <= DELETION_KIND_MASK + 1 : "The kinds of deletions no longer fit the bits that they have";
        // Only the level of rows has a flag.
        assert TrieTombstoneMarker.LevelMarker.values().length == 1 : "Only the ROW level marker can be encoded";
    }

    private PartitionTriePayloads()
    {
    }

    /// The local deletion time of a payload with the given timestamp and TTL (0 if it is deleted rather than
    /// expiring) when it is written without a local time, which is what the local time is the difference from.
    static long impliedLocalDeletionTime(long timestamp, long ttl)
    {
        return Math.floorDiv(timestamp, MICROSECONDS_PER_SECOND) + ttl;
    }

    /// The serializers of the payloads of one trie, for one walk of it: one for the live branch and one for the
    /// deletion branches, which share what they know of the path that the walk is on (see
    /// [OnDiskTrieWriter.DataSerializer#reached]).
    public static Serializers serializers()
    {
        return new Serializers(null, false, null, null);
    }

    /// As above, for a writer that can take the branches of other tries in the form that they are stored in:
    /// `storedForm` identifies everything other than these payloads that the bytes of a branch depend on, e.g. the
    /// columns that the cells of the trie are keyed by. The branches of the tries whose deserializer was given an
    /// equal object ([#liveDeserializer(DeserializationHelper, boolean, Object, long, long, long, int)]) are taken where
    /// they can be, and merged where several of them have something at the same place ([PartitionTriePayloadMerger]).
    /// The bounds of the times in a trie, which that takes too, tell what of it need not be looked at for this.
    ///
    /// @param isCounterTable whether the trie is of a counter table
    public static Serializers serializers(Object storedForm, boolean isCounterTable)
    {
        return serializers(storedForm, isCounterTable, null, null);
    }

    /// As above, for a writer that leaves out what the given object says is to be purged of the branches that it takes.
    /// The tries of which something may have to be ([StoredPurger#mayChange]) must not be the ones of a counter table.
    ///
    /// @param purger tells what is purged, null if nothing is
    /// @param listener is told what becomes of the branches that something can be purged of, not used if there is no purger
    public static Serializers serializers(Object storedForm, boolean isCounterTable, StoredPurger purger, PurgeListener listener)
    {
        return new Serializers(storedForm, isCounterTable, purger, listener);
    }

    /// The deserializer of the payloads of the live branch. Cells are read as [CellData], which do not hold a column:
    /// the cell's key in the trie gives it.
    ///
    /// @param isCounterTable whether the trie is of a counter table, all of whose cells that are not deleted are counters
    public static OnDiskCursor.DataDeserializer<Object> liveDeserializer(DeserializationHelper helper, boolean isCounterTable)
    {
        return new LiveDeserializer(helper, isCounterTable, null);
    }

    /// As above, for a trie whose stored branches a writer can take as they are, see
    /// [#serializers(Object, boolean)].
    ///
    /// @param minTimestamp not greater than any timestamp of what the trie has
    /// @param maxTimestamp not less than any of them. Where branches of several tries are merged, these two tell what the
    ///                     deletions of others delete, or do not apply to, as a whole.
    /// @param minLocalDeletionTime not greater than the time of any deletion in the trie or the expiration of anything in it
    /// @param maxTTL not less than the TTL of anything in the trie. These two tell whether anything of it can be purged, see
    ///               [StoredPurger#mayChange].
    public static OnDiskCursor.DataDeserializer<Object> liveDeserializer(DeserializationHelper helper,
                                                                         boolean isCounterTable,
                                                                         Object storedForm,
                                                                         long minTimestamp,
                                                                         long maxTimestamp,
                                                                         long minLocalDeletionTime,
                                                                         int maxTTL)
    {
        return new LiveDeserializer(helper, isCounterTable, new StoredFormat(storedForm, minTimestamp, maxTimestamp, minLocalDeletionTime, maxTTL));
    }

    /// What the serializers and deserializers of this class give as the form that their content is stored in, which
    /// is the same for two of them if they were given equal objects for the rest of what it depends on. The one of a
    /// deserializer also has bounds of what its trie has.
    static final class StoredFormat
    {
        private final Object form;
        final long minTimestamp;
        final long maxTimestamp;
        final long minLocalDeletionTime;
        final int maxTTL;

        StoredFormat(Object form, long minTimestamp, long maxTimestamp, long minLocalDeletionTime, int maxTTL)
        {
            this.form = form;
            this.minTimestamp = minTimestamp;
            this.maxTimestamp = maxTimestamp;
            this.minLocalDeletionTime = minLocalDeletionTime;
            this.maxTTL = maxTTL;
        }

        /// Whether what the trie has must be looked at when it is taken, because some of it may have to be purged.
        boolean mustBeExamined(StoredPurger purger)
        {
            return purger != null && purger.mayChange(minLocalDeletionTime, maxTTL);
        }

        @Override
        public boolean equals(Object other)
        {
            return other instanceof StoredFormat && form.equals(((StoredFormat) other).form);
        }

        @Override
        public int hashCode()
        {
            return form.hashCode();
        }
    }

    /// Is told what becomes of the branches that have to be looked at when they are taken in the form that they are stored
    /// in, because something in them may have to be purged (see [StoredPurger#mayChange]).
    public interface PurgeListener
    {
        /// Called for all that was written of some of these branches, after they were merged with each other and with
        /// others: with the content and deletions that were looked at, and the size of all but what was copied of the others
        /// as a whole, which is not among them. `insideRows` is the size of what was copied to rows that are.
        void purged(Statistics written, long size, long insideRows);

        /// The number of bytes of the beginning of a path that [#leftOut] is given.
        int prefixLength();

        /// Called where nothing is left of all partitions whose paths begin with the [#prefixLength] bytes of `path` that
        /// start at `start`, or of some of them. In the latter case some of the others are in the trie that is written, or
        /// were left out, by the walk. This is called ahead of the walk, for paths after its position in any order.
        void leftOut(byte[] path, int start);
    }

    /// What there is to know of content and deletions that were written, for the statistics of an sstable.
    public static final class Statistics
    {
        private long rows;
        private long cells;
        private long minTimestamp;
        private long maxTimestamp;
        private int minTTL;
        private int maxTTL;
        private long minLocalDeletionTime;
        private long maxLocalDeletionTime;
        private boolean havePartitionDeletion;
        /// The local deletion times of everything that has one.
        private long[] localDeletionTimes = new long[16];
        private int withLocalDeletionTime;

        Statistics()
        {
            clear();
        }

        void clear()
        {
            rows = 0;
            cells = 0;
            minTimestamp = Long.MAX_VALUE;
            maxTimestamp = Long.MIN_VALUE;
            minTTL = Integer.MAX_VALUE;
            maxTTL = Integer.MIN_VALUE;
            minLocalDeletionTime = Long.MAX_VALUE;
            maxLocalDeletionTime = Long.MIN_VALUE;
            havePartitionDeletion = false;
            withLocalDeletionTime = 0;
        }

        public long rows()
        {
            return rows;
        }

        public long cells()
        {
            return cells;
        }

        void addRow()
        {
            ++rows;
        }

        void addCell()
        {
            ++cells;
        }

        /// Adds the times of a cell, or of the liveness of a row.
        void addTimes(long timestamp, int ttl, long localDeletionTime)
        {
            minTTL = Math.min(minTTL, ttl);
            maxTTL = Math.max(maxTTL, ttl);
            addTimes(timestamp, localDeletionTime);
        }

        void addDeletion(long timestamp, long localDeletionTime, boolean isOfPartition)
        {
            havePartitionDeletion |= isOfPartition;
            addTimes(timestamp, localDeletionTime);
        }

        private void addTimes(long timestamp, long localDeletionTime)
        {
            minTimestamp = Math.min(minTimestamp, timestamp);
            maxTimestamp = Math.max(maxTimestamp, timestamp);
            minLocalDeletionTime = Math.min(minLocalDeletionTime, localDeletionTime);
            maxLocalDeletionTime = Math.max(maxLocalDeletionTime, localDeletionTime);
            if (localDeletionTime == CellData.NO_DELETION_TIME)
                return;
            if (withLocalDeletionTime == localDeletionTimes.length)
                localDeletionTimes = Arrays.copyOf(localDeletionTimes, withLocalDeletionTime * 2);
            localDeletionTimes[withLocalDeletionTime++] = localDeletionTime;
        }

        void add(Statistics other)
        {
            rows += other.rows;
            cells += other.cells;
            minTimestamp = Math.min(minTimestamp, other.minTimestamp);
            maxTimestamp = Math.max(maxTimestamp, other.maxTimestamp);
            minTTL = Math.min(minTTL, other.minTTL);
            maxTTL = Math.max(maxTTL, other.maxTTL);
            minLocalDeletionTime = Math.min(minLocalDeletionTime, other.minLocalDeletionTime);
            maxLocalDeletionTime = Math.max(maxLocalDeletionTime, other.maxLocalDeletionTime);
            havePartitionDeletion |= other.havePartitionDeletion;
            int count = withLocalDeletionTime + other.withLocalDeletionTime;
            if (count > localDeletionTimes.length)
                localDeletionTimes = Arrays.copyOf(localDeletionTimes, count * 2);
            System.arraycopy(other.localDeletionTimes, 0, localDeletionTimes, withLocalDeletionTime, other.withLocalDeletionTime);
            withLocalDeletionTime = count;
        }

        /// Gives the times to the collector of the statistics of the sstable that has what was written.
        public void collectTimes(MetadataCollector collector)
        {
            if (minTimestamp <= maxTimestamp)
                collector.updateTimes(minTimestamp, maxTimestamp, minLocalDeletionTime, maxLocalDeletionTime, havePartitionDeletion);
            if (minTTL <= maxTTL)
                collector.updateTTLs(minTTL, maxTTL);
            for (int i = 0; i < withLocalDeletionTime; ++i)
                collector.addDropTime(localDeletionTimes[i]);
        }
    }

    /// The content of a payload that only gives a context to what is below it, see [#CONTEXT_ONLY].
    private static final class Context
    {
        final long timestamp;
        final int ttl;

        Context(long timestamp, int ttl)
        {
            this.timestamp = timestamp;
            this.ttl = ttl;
        }

        @Override
        public String toString()
        {
            return "CONTEXT(" + timestamp + ", " + ttl + ')';
        }
    }

    /// The deserializer of the deletion markers of the deletion branches.
    public static OnDiskCursor.DataDeserializer<TrieTombstoneMarker> deletionDeserializer()
    {
        return DeletionDeserializer.instance;
    }

    /// See [#serializers].
    public static final class Serializers
    {
        // The payloads on the path of the walk that give context: the markers of partitions and the liveness of
        // rows. A cell and the marker of a complex column give none, and are not listed.
        private static final int TIMESTAMP_SET = 1;
        /// The payload has no timestamp of its own, and carries the one that the first payload below it needs.
        private static final int TIMESTAMP_FROM_BELOW = 2;
        private static final int TTL_SET = 4;
        private static final int TTL_FROM_BELOW = 8;
        private static final int IS_PARTITION = 16;
        /// A deletion was encoded against the timestamp that the payload carries.
        private static final int USED_BY_DELETIONS = 32;
        /// The merger was given what the payload carries, but may have left out everything that it would be for.
        private static final int GIVEN_TO_MERGER = 64;

        private long[] timestamps = new long[4];
        private int[] ttls = new int[4];
        private byte[] states = new byte[4];
        private int size;

        private final Live live = new Live();
        private final Deletions deletions = new Deletions();
        private final StoredFormat storedFormat;
        /// Merges the branches that are taken, null if none are.
        private final PartitionTriePayloadMerger merger;
        private final StoredPurger purger;

        private Serializers(Object storedForm, boolean isCounterTable, StoredPurger purger, PurgeListener listener)
        {
            this.storedFormat = storedForm != null
                                ? new StoredFormat(storedForm, Long.MIN_VALUE, Long.MAX_VALUE, Long.MIN_VALUE, Integer.MAX_VALUE)
                                : null;
            this.merger = storedForm != null ? new PartitionTriePayloadMerger(isCounterTable, purger, listener) : null;
            this.purger = purger;
        }

        /// The serializer of the payloads of the live branch: [CellData], [LivenessInfo], and the markers of complex
        /// columns and of partitions (any [TrieBackedPartition.PartitionMarker], all of which are written the same).
        public OnDiskTrieWriter.DataSerializer<Object> live()
        {
            return live;
        }

        /// The serializer of the deletion markers of the deletion branches.
        public OnDiskTrieWriter.DataSerializer<TrieTombstoneMarker> deletions()
        {
            return deletions;
        }

        /// The number of partitions that were merged from the stored forms that several tries have of them, by the
        /// number of these tries. At the index 1 it is the number of ones that only one trie has and that had to be looked
        /// at. The serializers were not given these partitions.
        public long[] mergedPartitions()
        {
            return merger.mergedPartitions();
        }

        /// The number of these partitions of which nothing was left.
        public long partitionsLeftOut()
        {
            return merger.partitionsLeftOut();
        }

        /// The number of rows that were merged from the stored forms that several tries have of them, or had to be looked
        /// at, by the number of these tries as in [#mergedPartitions].
        public long[] mergedRows()
        {
            return merger.mergedRows();
        }

        private void push(int state, long timestamp, int ttl)
        {
            if (size == states.length)
            {
                timestamps = Arrays.copyOf(timestamps, size * 2);
                ttls = Arrays.copyOf(ttls, size * 2);
                states = Arrays.copyOf(states, size * 2);
            }
            timestamps[size] = timestamp;
            ttls[size] = ttl;
            states[size] = (byte) state;
            ++size;
        }

        /// The timestamp that the payloads listed up to `top` give to one below them that has the timestamp `needed`.
        /// If none of them has one, the closest that carries the timestamp for what is below it is given `needed`.
        private long timestampAbove(int top, long needed)
        {
            for (int i = top; i >= 0; --i)
            {
                int state = states[i];
                if ((state & TIMESTAMP_SET) != 0)
                    return timestamps[i];
                if ((state & TIMESTAMP_FROM_BELOW) != 0)
                {
                    timestamps[i] = needed;
                    states[i] |= TIMESTAMP_SET;
                    return needed;
                }
            }
            return TIMESTAMP_EPOCH;
        }

        /// As [#timestampAbove], for the TTL of an expiring payload.
        private int ttlAbove(int top, int needed)
        {
            for (int i = top; i >= 0; --i)
            {
                int state = states[i];
                if ((state & TTL_SET) != 0)
                    return ttls[i];
                if ((state & TTL_FROM_BELOW) != 0)
                {
                    ttls[i] = needed;
                    states[i] |= TTL_SET;
                    return needed;
                }
            }
            return CellData.NO_TTL;
        }

        private final class Live implements OnDiskTrieWriter.DataSerializer<Object>
        {
            @Override
            public void started()
            {
                if (size != 0)
                    throw new IllegalStateException("The serializers of a trie are used while another trie is written with them");
            }

            @Override
            public void reached(Object content)
            {
                if (content instanceof LivenessInfo)
                {
                    LivenessInfo info = (LivenessInfo) content;
                    if (info.isEmpty())
                        push(TIMESTAMP_FROM_BELOW | TTL_FROM_BELOW, 0, 0);
                    else if (info.isExpiring())
                        push(TIMESTAMP_SET | TTL_SET, info.timestamp(), info.ttl());
                    else
                        push(TIMESTAMP_SET, info.timestamp(), 0);
                }
                else if (TrieBackedPartition.isPartitionBoundary(content))
                    push(TIMESTAMP_FROM_BELOW | TTL_FROM_BELOW | IS_PARTITION, 0, 0);
                else if (content instanceof Context)
                    push(TIMESTAMP_SET | TTL_SET, ((Context) content).timestamp, ((Context) content).ttl);
            }

            @Override
            public Object storedFormat()
            {
                return storedFormat;
            }

            @Override
            public boolean hasContext(long[] context, int offset)
            {
                // A payload above that has yet to take what it carries takes it from this, like from a payload. The
                // timestamp of the partition is not compared: only deletions are read with it.
                long timestamp = context[offset + CONTEXT_TIMESTAMP];
                int ttl = (int) context[offset + CONTEXT_TTL];
                return timestampAbove(size - 1, timestamp) == timestamp && ttlAbove(size - 1, ttl) == ttl;
            }

            @Override
            public boolean hasAlternateBranchContext(long[] context, int offset)
            {
                return deletions.hasPartitionTimestamp(context[offset + CONTEXT_PARTITION_TIMESTAMP]);
            }

            @Override
            public StoredBranchMerger storedBranchMerger()
            {
                return merger;
            }

            @Override
            public boolean alternateBranchesAtFixedPoints()
            {
                return true;    // the roots of the partitions
            }

            @Override
            public boolean needsMerger(Object storedFormat)
            {
                return ((StoredFormat) storedFormat).mustBeExamined(purger);
            }

            @Override
            public void contextBelow(long[] contexts, int preferred, int offset)
            {
                // The timestamp of the partition is not needed, see hasContext.
                contexts[offset + CONTEXT_TIMESTAMP] = timestampAbove(size - 1, contexts[preferred + CONTEXT_TIMESTAMP]);
                contexts[offset + CONTEXT_TTL] = ttlAbove(size - 1, (int) contexts[preferred + CONTEXT_TTL]);
                for (int i = 0; purger != null && i < size; ++i)
                    states[i] |= GIVEN_TO_MERGER;
            }

            @Override
            public void contextInAlternateBranch(long[] contexts, int preferred, int offset)
            {
                contextBelow(contexts, preferred, offset);
                contexts[offset + CONTEXT_PARTITION_TIMESTAMP] = deletions.partitionTimestamp(contexts[preferred + CONTEXT_PARTITION_TIMESTAMP]);
                for (int i = 0; i < size; ++i)
                    states[i] |= GIVEN_TO_MERGER;
            }

            @Override
            public Object contextContent(long[] context, int offset)
            {
                return new Context(context[offset + CONTEXT_TIMESTAMP], (int) context[offset + CONTEXT_TTL]);
            }

            @Override
            public void dropped(Object content)
            {
                if (!(content instanceof LivenessInfo) && !TrieBackedPartition.isPartitionBoundary(content) && !(content instanceof Context))
                    return;
                int state = states[--size];
                // What is dropped has nothing below it in the live branch. If a deletion was encoded against it, the
                // readers would have nothing to read that deletion with.
                if ((state & USED_BY_DELETIONS) != 0)
                    throw new IllegalStateException("The marker of a partition with deletions is left out: " + content);
                assert (state & (TIMESTAMP_FROM_BELOW | TIMESTAMP_SET)) != (TIMESTAMP_FROM_BELOW | TIMESTAMP_SET)
                       && (state & (TTL_FROM_BELOW | TTL_SET)) != (TTL_FROM_BELOW | TTL_SET)
                       || (state & GIVEN_TO_MERGER) != 0
                    : "Something was written below a payload that is left out: " + content;
            }

            @Override
            public void serialize(DataOutputPlus out, Object content) throws IOException
            {
                if (content instanceof CellData)
                    serializeCell((CellData<?, ?>) content, out);
                else if (content instanceof LivenessInfo)
                    serializeLiveness((LivenessInfo) content, out);
                else if (content == TrieBackedRow.COMPLEX_COLUMN_MARKER)
                    out.writeByte(KIND_COMPLEX_COLUMN | STATE_NONE);
                else if (TrieBackedPartition.isPartitionBoundary(content))
                    serializeCarried(KIND_PARTITION, out);
                else if (content instanceof Context)
                    serializeCarried(CONTEXT_ONLY, out);
                else
                    throw new IllegalArgumentException("Unknown content type in trie: " + content.getClass().getName());
            }

            private <V> void serializeCell(CellData<V, ?> cell, DataOutputPlus out) throws IOException
            {
                int state = cell.isTombstone() ? STATE_DELETED : cell.isExpiring() ? STATE_EXPIRING : STATE_LIVE;
                serializeTimes(KIND_CELL | state, size - 1, cell.timestamp(), cell.ttl(), cell.localDeletionTime(), out);
                cell.accessor().write(cell.value(), out);
            }

            private void serializeLiveness(LivenessInfo info, DataOutputPlus out) throws IOException
            {
                // Any empty liveness is written as one, and read as LivenessInfo.EMPTY.
                if (info.isEmpty())
                {
                    serializeCarried(KIND_ROW, out);
                    return;
                }

                --size;
                serializeTimes(KIND_ROW | (info.isExpiring() ? STATE_EXPIRING : STATE_LIVE),
                               size - 1, info.timestamp(), info.ttl(), info.localExpirationTime(), out);
            }

            /// Writes the flags and the times of a payload that has times of its own, against what the payloads
            /// listed up to `above` give it.
            private void serializeTimes(int flags, int above, long timestamp, int ttl, long localDeletionTime, DataOutputPlus out) throws IOException
            {
                long timestampAbove = timestampAbove(above, timestamp);
                if (timestamp != timestampAbove)
                    flags |= HAS_TIMESTAMP;

                int state = flags & STATE_MASK;
                if (state == STATE_EXPIRING)
                {
                    if (ttl != ttlAbove(above, ttl))
                        flags |= HAS_TTL;
                }
                else
                    ttl = 0;

                long localTime = 0;
                if (state != STATE_LIVE)
                {
                    localTime = localDeletionTime - impliedLocalDeletionTime(timestamp, ttl);
                    if (localTime != 0)
                        flags |= HAS_LOCAL_TIME;
                }

                out.writeByte(flags);
                if ((flags & HAS_TIMESTAMP) != 0)
                    out.writeVInt(timestamp - timestampAbove);
                if ((flags & HAS_TTL) != 0)
                    out.writeUnsignedVInt32(ttl);
                if ((flags & HAS_LOCAL_TIME) != 0)
                    out.writeVInt(localTime);
            }

            /// Writes the last payload listed, which is one that has no times of its own, with what it has come to
            /// carry for the payloads below it. `kind` is its flags without the ones of what it carries.
            private void serializeCarried(int kind, DataOutputPlus out) throws IOException
            {
                int index = --size;
                int state = states[index];
                int flags = kind | STATE_NONE;
                long timestamp = 0;
                long timestampAbove = 0;
                if ((state & TIMESTAMP_SET) != 0)
                {
                    timestamp = timestamps[index];
                    timestampAbove = timestampAbove(index - 1, timestamp);
                    if (timestamp != timestampAbove)
                        flags |= HAS_TIMESTAMP;
                }
                int ttl = 0;
                if ((state & TTL_SET) != 0)
                {
                    ttl = ttls[index];
                    if (ttl != ttlAbove(index - 1, ttl))
                        flags |= HAS_TTL;
                }

                out.writeByte(flags);
                if ((flags & HAS_TIMESTAMP) != 0)
                    out.writeVInt(timestamp - timestampAbove);
                if ((flags & HAS_TTL) != 0)
                    out.writeUnsignedVInt32(ttl);
            }
        }

        private final class Deletions implements OnDiskTrieWriter.DataSerializer<TrieTombstoneMarker>
        {
            /// The index of the marker of the partition that the deletion branch being written belongs to, i.e. of
            /// the closest one at or above the root of the branch, -1 if there is none.
            private int partition = -1;

            @Override
            public void started()
            {
                partition = size - 1;
                while (partition >= 0 && (states[partition] & IS_PARTITION) == 0)
                    --partition;
            }

            /// Whether the deletions of a deletion branch that belongs to the position of the walk are read with the
            /// given timestamp of their partition.
            boolean hasPartitionTimestamp(long timestamp)
            {
                started();
                partitionTimestampUsed();
                return partitionTimestamp(timestamp) == timestamp;
            }

            /// The timestamp that the marker of the partition gives to a deletion that has the timestamp `needed`.
            private long partitionTimestamp(long needed)
            {
                return timestampAbove(partition, needed);
            }

            private void partitionTimestampUsed()
            {
                if (partition >= 0)
                    states[partition] |= USED_BY_DELETIONS;
            }

            @Override
            public void storedMerged(byte[] path, int pathLength, long length)
            {
                partitionTimestampUsed();
            }

            @Override
            public void serialize(DataOutputPlus out, TrieTombstoneMarker marker) throws IOException
            {
                TrieTombstoneMarker.Covering left = marker.leftDeletion();
                TrieTombstoneMarker.Covering right = marker.rightDeletion();
                TrieTombstoneMarker.Covering point = marker.pointDeletion();
                boolean rowLevel = marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.ROW);
                // A point deletion is read back without a level marker; one that had it would lose it unnoticed.
                assert point == null || !rowLevel : "Point deletion with a row level marker: " + marker;

                int flags = rowLevel ? MARKER_ROW_LEVEL : 0;
                if (right != null)
                    flags |= MARKER_HAS_RIGHT;
                if (left != null)
                    flags |= right != null && isSame(left, right) ? MARKER_LEFT_IS_RIGHT : MARKER_HAS_LEFT;
                if (point != null)
                    flags |= MARKER_HAS_POINT;
                out.writeByte(flags);

                if ((flags & MARKER_HAS_RIGHT) != 0)
                    serializeDeletion(right, out);
                if ((flags & MARKER_HAS_LEFT) != 0)
                    serializeDeletion(left, out);
                if ((flags & MARKER_HAS_POINT) != 0)
                    serializeDeletion(point, out);
            }

            private boolean isSame(TrieTombstoneMarker.Covering left, TrieTombstoneMarker.Covering right)
            {
                return left == right || left.equals(right) && left.deletionKind() == right.deletionKind();
            }

            private void serializeDeletion(TrieTombstoneMarker.Covering deletion, DataOutputPlus out) throws IOException
            {
                long timestamp = deletion.markedForDeleteAt();
                long timestampAbove = partitionTimestamp(timestamp);
                partitionTimestampUsed();
                long localTime = deletion.localDeletionTime() - impliedLocalDeletionTime(timestamp, 0);

                int flags = deletion.deletionKind().ordinal();
                if (timestamp != timestampAbove)
                    flags |= DELETION_HAS_TIMESTAMP;
                if (localTime != 0)
                    flags |= DELETION_HAS_LOCAL_TIME;
                out.writeByte(flags);
                if ((flags & DELETION_HAS_TIMESTAMP) != 0)
                    out.writeVInt(timestamp - timestampAbove);
                if ((flags & DELETION_HAS_LOCAL_TIME) != 0)
                    out.writeVInt(localTime);
            }
        }
    }

    /// The local deletion times that the writers can be given are the ones that a cell or a deletion can hold. Any
    /// other one is the result of bytes that the writer did not write, and would not be taken by either.
    private static void checkLocalDeletionTime(long localDeletionTime) throws IOException
    {
        if (localDeletionTime != CellData.NO_DELETION_TIME && (localDeletionTime < 0 || localDeletionTime > CassandraUInt.MAX_VALUE_LONG))
            throw new IOException("Invalid local deletion time: " + localDeletionTime);
    }

    /// A payload is read to the end of its slot and no further, so a read that stops anywhere else has been given bytes
    /// the writer did not write.
    private static void checkReadToEnd(DataInputPlus in, long start, int length) throws IOException
    {
        long read = OnDiskCursor.position(in) - start;
        if (read != length)
            throw new IOException("Read " + read + " bytes of a payload of " + length);
    }

    private abstract static class Deserializer<T> implements OnDiskCursor.DataDeserializer<T>
    {
        @Override
        public final int contextSize()
        {
            return CONTEXT_SIZE;
        }

        @Override
        public final void rootContext(long[] context, int offset)
        {
            context[offset + CONTEXT_TIMESTAMP] = TIMESTAMP_EPOCH;
            context[offset + CONTEXT_TTL] = CellData.NO_TTL;
            context[offset + CONTEXT_PARTITION_TIMESTAMP] = TIMESTAMP_EPOCH;
        }

        @Override
        public final T deserialize(DataInputPlus in, int length)
        {
            throw new IllegalStateException("The payloads of a trie of partitions are read with their context");
        }
    }

    private static final class LiveDeserializer extends Deserializer<Object>
    {
        private final DeserializationHelper helper;
        private final boolean isCounterTable;
        private final StoredFormat storedFormat;

        LiveDeserializer(DeserializationHelper helper, boolean isCounterTable, StoredFormat storedFormat)
        {
            this.helper = helper;
            this.isCounterTable = isCounterTable;
            this.storedFormat = storedFormat;
        }

        @Override
        public Object storedFormat()
        {
            return storedFormat;
        }

        @Override
        public Object deserialize(DataInputPlus in, int length, long[] context, int offset) throws IOException
        {
            long start = OnDiskCursor.position(in);
            int flags = in.readUnsignedByte();
            int kind = flags & KIND_MASK;
            int state = flags & STATE_MASK;

            long timestamp = context[offset + CONTEXT_TIMESTAMP];
            if ((flags & HAS_TIMESTAMP) != 0)
                timestamp += in.readVInt();
            long ttl = context[offset + CONTEXT_TTL];
            if ((flags & HAS_TTL) != 0)
            {
                ttl = in.readUnsignedVInt();
                if (ttl < 0 || ttl > Integer.MAX_VALUE)
                    throw new IOException("Invalid TTL: " + ttl);
            }
            long localDeletionTime = CellData.NO_DELETION_TIME;
            if (state == STATE_EXPIRING || state == STATE_DELETED)
            {
                if (state == STATE_DELETED)
                    ttl = CellData.NO_TTL;
                else if (ttl == CellData.NO_TTL)
                    throw new IOException("Expiring payload without a TTL");
                localDeletionTime = impliedLocalDeletionTime(timestamp, ttl);
                if ((flags & HAS_LOCAL_TIME) != 0)
                    localDeletionTime += in.readVInt();
            }
            else if ((flags & HAS_LOCAL_TIME) != 0)
                throw new IOException("Local deletion time in a payload that is neither expiring nor deleted");

            if ((flags & (KIND_MASK | STATE_MASK)) == CONTEXT_ONLY)
            {
                setContext(context, offset, flags, timestamp, ttl);
                checkReadToEnd(in, start, length);
                return null;
            }

            Object content;
            switch (kind)
            {
                case KIND_CELL:
                    content = deserializeCell(in, start + length, state, timestamp, (int) ttl, localDeletionTime);
                    // Nothing is encoded against a cell, which leaves the context as it is.
                    break;
                case KIND_ROW:
                    content = liveness(state, timestamp, (int) ttl, localDeletionTime);
                    setContext(context, offset, flags, timestamp, ttl);
                    break;
                case KIND_PARTITION:
                    if (state != STATE_NONE)
                        throw new IOException("The marker of a partition with times of its own");
                    content = TrieBackedPartition.PARTITION_MARKER;
                    setContext(context, offset, flags, timestamp, ttl);
                    context[offset + CONTEXT_PARTITION_TIMESTAMP] = timestamp;
                    break;
                default:
                    if (state != STATE_NONE || (flags & (HAS_TIMESTAMP | HAS_TTL)) != 0)
                        throw new IOException("The marker of a complex column with times");
                    content = TrieBackedRow.COMPLEX_COLUMN_MARKER;
                    break;
            }
            checkReadToEnd(in, start, length);
            return content;
        }

        private static void setContext(long[] context, int offset, int flags, long timestamp, long ttl)
        {
            if ((flags & HAS_TIMESTAMP) != 0)
                context[offset + CONTEXT_TIMESTAMP] = timestamp;
            if ((flags & HAS_TTL) != 0)
                context[offset + CONTEXT_TTL] = ttl;
        }

        private static LivenessInfo liveness(int state, long timestamp, int ttl, long localExpirationTime) throws IOException
        {
            switch (state)
            {
                case STATE_NONE:
                    // Readers compare against this instance.
                    return LivenessInfo.EMPTY;
                case STATE_LIVE:
                    if (timestamp == LivenessInfo.NO_TIMESTAMP)
                        throw new IOException("Liveness without a timestamp that is not written as empty");
                    return LivenessInfo.create(timestamp, 0);
                case STATE_EXPIRING:
                    if (timestamp == LivenessInfo.NO_TIMESTAMP)
                        throw new IOException("Liveness without a timestamp that is not written as empty");
                    return LivenessInfo.withExpirationTime(timestamp, ttl, localExpirationTime);
                default:
                    throw new IOException("Deleted liveness");
            }
        }

        /// `end` is the position that the payload ends at, which is where the value of the cell does.
        private CellData<?, ?> deserializeCell(DataInputPlus in, long end, int state, long timestamp, int ttl, long localDeletionTime) throws IOException
        {
            if (state != STATE_EXPIRING)
                ttl = CellData.NO_TTL;
            // Cell.Serializer asks the cell's column, which the payload does not have, but every column of a counter
            // table outside its primary key holds counters (AbstractType#validateForColumn), and a counter cannot
            // expire, so a cell of a counter table is a counter if it is not deleted.
            boolean isCounter = isCounterTable && state != STATE_DELETED;

            long valueLength = end - OnDiskCursor.position(in);
            if (valueLength < 0)
                throw new IOException("Cell read " + -valueLength + " bytes past the end of its payload");
            ByteBuffer value = ByteBufferUtil.read(in, (int) valueLength);
            // An empty value has no shards to clear, and Cell.Serializer does not clear one either.
            if (isCounter && valueLength > 0)
                value = helper.maybeClearCounterValue(value, ByteBufferAccessor.instance);

            if (state != STATE_LIVE)
            {
                checkLocalDeletionTime(localDeletionTime);
                localDeletionTime = Cell.decodeLocalDeletionTime(localDeletionTime, ttl, helper);
            }
            return new BufferCellData(value, timestamp, localDeletionTime, ttl, isCounter);
        }
    }

    private static final class DeletionDeserializer extends Deserializer<TrieTombstoneMarker>
    {
        static final DeletionDeserializer instance = new DeletionDeserializer();

        @Override
        public TrieTombstoneMarker deserialize(DataInputPlus in, int length, long[] context, int offset) throws IOException
        {
            long start = OnDiskCursor.position(in);
            long partitionTimestamp = context[offset + CONTEXT_PARTITION_TIMESTAMP];
            int flags = in.readUnsignedByte();
            if ((flags & MARKER_LEFT_IS_RIGHT) != 0 && (flags & (MARKER_HAS_RIGHT | MARKER_HAS_LEFT)) != MARKER_HAS_RIGHT)
                throw new IOException("Deletion marker that repeats a deletion which it does not have, or has another");

            TrieTombstoneMarker.Covering right = (flags & MARKER_HAS_RIGHT) != 0 ? deserializeDeletion(in, partitionTimestamp) : null;
            TrieTombstoneMarker.Covering left = (flags & MARKER_LEFT_IS_RIGHT) != 0 ? right
                                              : (flags & MARKER_HAS_LEFT) != 0 ? deserializeDeletion(in, partitionTimestamp) : null;
            TrieTombstoneMarker.Covering point = (flags & MARKER_HAS_POINT) != 0 ? deserializeDeletion(in, partitionTimestamp) : null;
            TrieTombstoneMarker.LevelMarker levelMarker = (flags & MARKER_ROW_LEVEL) != 0 ? TrieTombstoneMarker.LevelMarker.ROW : null;
            checkReadToEnd(in, start, length);

            if (point != null)
            {
                if (levelMarker != null)
                    throw new IOException("Point deletion with a level marker");
                // A point deletion with the same deletion on both sides is built with one instance for both.
                return left == right ? new TrieTombstoneMarker.Point(point, left) : new TrieTombstoneMarker.Point(point, left, right);
            }

            // Every marker the writer writes changes something; make would return a bare covering deletion, or nothing,
            // for one that does not.
            if (levelMarker == null && (left == right || left != null && left.equals(right)))
                throw new IOException("Deletion marker with the same deletion on both sides and nothing else: " + left);

            return TrieTombstoneMarker.make(left, right, levelMarker);
        }

        private static TrieTombstoneMarker.Covering deserializeDeletion(DataInputPlus in, long partitionTimestamp) throws IOException
        {
            int flags = in.readUnsignedByte();
            int kind = flags & DELETION_KIND_MASK;
            if (kind >= KINDS.length)
                throw new IOException("Invalid kind of deletion: " + kind);
            long timestamp = partitionTimestamp;
            if ((flags & DELETION_HAS_TIMESTAMP) != 0)
                timestamp += in.readVInt();
            long localDeletionTime = impliedLocalDeletionTime(timestamp, 0);
            if ((flags & DELETION_HAS_LOCAL_TIME) != 0)
                localDeletionTime += in.readVInt();
            if (timestamp == DeletionTime.LIVE.markedForDeleteAt() && localDeletionTime == DeletionTime.LIVE.localDeletionTime())
                throw new IOException("Live deletion time in a deletion marker");
            checkLocalDeletionTime(localDeletionTime);
            return TrieTombstoneMarker.covering(timestamp, localDeletionTime, KINDS[kind]);
        }
    }
}
