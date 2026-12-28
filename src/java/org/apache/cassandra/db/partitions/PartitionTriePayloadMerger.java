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

package org.apache.cassandra.db.partitions;

import java.util.Arrays;
import java.util.function.Supplier;

import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.StoredDeletionAwareBranchMerger;
import org.apache.cassandra.utils.CassandraUInt;
import org.apache.cassandra.utils.vint.VIntCoding;

import static org.apache.cassandra.db.partitions.PartitionTriePayloads.CONTEXT_ONLY;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.CONTEXT_PARTITION_TIMESTAMP;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.CONTEXT_SIZE;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.CONTEXT_TIMESTAMP;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.CONTEXT_TTL;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.DELETION_HAS_LOCAL_TIME;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.DELETION_HAS_TIMESTAMP;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.DELETION_KIND_MASK;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.HAS_LOCAL_TIME;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.HAS_TIMESTAMP;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.HAS_TTL;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.KIND_CELL;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.KIND_COMPLEX_COLUMN;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.KIND_MASK;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.KIND_PARTITION;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.KIND_ROW;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.MARKER_HAS_LEFT;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.MARKER_HAS_POINT;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.MARKER_HAS_RIGHT;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.MARKER_LEFT_IS_RIGHT;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.MARKER_ROW_LEVEL;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.STATE_DELETED;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.STATE_EXPIRING;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.STATE_LIVE;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.STATE_MASK;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.STATE_NONE;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.impliedLocalDeletionTime;

/// Merges the stored branches of tries of partitions without making anything of what is in them: chooses between the
/// versions that the tries have of a row's liveness and of a cell by the times at the start of their serialized form
/// ([PartitionTriePayloads]), and takes the bytes of the one that wins. The choice is the one that
/// [org.apache.cassandra.db.rows.Cells#reconcile] and [LivenessInfo#supersedes] make.
///
/// A payload that is read in the result with the context that it was written with is copied as it is; otherwise its
/// timestamp and TTL are written again. A row or a partition with no times of its own gets to carry what the version
/// with the greatest timestamp in it carries, as the result will have most of what is below that.
///
/// Of the deletions that several tries have for something the one that applies is chosen by its times too, as
/// [TrieTombstoneMarker] does, and deletes what [org.apache.cassandra.db.rows.TrieBackedRow#deleteData] does.
///
/// Different versions of a counter have to be added up, which this does not do: the branches of a counter table are
/// only merged if there are none, and no deletions.
///
/// If there is a [StoredPurger], all that is left of a source of which it says that something may have to be purged is
/// looked at, and what it says is left out or becomes a tombstone, by the rules of [CellData#purge],
/// [LivenessInfo#isLive] and [org.apache.cassandra.db.rows.TrieTombstonePurger].
final class PartitionTriePayloadMerger extends StoredDeletionAwareBranchMerger
{
    /// A deletion in the form that the markers have it in.
    private static final class Deletion
    {
        private static final int NO_DELETION = -1;

        /// The ordinal of its [TrieTombstoneMarker.Kind].
        int kind = NO_DELETION;
        long timestamp;
        /// The local deletion time less the second of the timestamp.
        long localTime;

        boolean isNone()
        {
            return kind == NO_DELETION;
        }

        long localDeletionTime()
        {
            return impliedLocalDeletionTime(timestamp, 0) + localTime;
        }

        void set(Deletion other)
        {
            kind = other.kind;
            timestamp = other.timestamp;
            localTime = other.localTime;
        }

        void set(TrieTombstoneMarker.Covering deletion)
        {
            if (deletion == null)
            {
                set(NOT_DELETED_AT_ALL);
                return;
            }
            kind = deletion.deletionKind().ordinal();
            timestamp = deletion.markedForDeleteAt();
            localTime = deletion.localDeletionTime() - impliedLocalDeletionTime(timestamp, 0);
        }

        /// Whether the times of the two are the same, or both are none.
        boolean hasTimesOf(Deletion other)
        {
            return isNone() || other.isNone() ? kind == other.kind : timestamp == other.timestamp && localTime == other.localTime;
        }

        /// See [TrieTombstoneMarker.Covering#combine].
        boolean supersedes(Deletion other)
        {
            if (isNone() || other.isNone())
                return !isNone();
            if (timestamp != other.timestamp)
                return timestamp > other.timestamp;
            if (localTime != other.localTime)
                return localTime > other.localTime;
            return kind < other.kind;
        }

        /// Reads what the given bytes have at the index and returns the index after it.
        int read(byte[] bytes, int index, long partitionTimestamp)
        {
            int flags = bytes[index++];
            kind = flags & DELETION_KIND_MASK;
            timestamp = partitionTimestamp;
            if ((flags & DELETION_HAS_TIMESTAMP) != 0)
            {
                timestamp += VIntCoding.decodeZigZag64(unsignedVInt(bytes, index));
                index += vintLength(bytes, index);
            }
            localTime = 0;
            if ((flags & DELETION_HAS_LOCAL_TIME) != 0)
            {
                localTime = VIntCoding.decodeZigZag64(unsignedVInt(bytes, index));
                index += vintLength(bytes, index);
            }
            return index;
        }

        /// Writes this at the given index and returns the index after it.
        int write(byte[] target, int index, long partitionTimestamp)
        {
            int start = index++;
            int flags = kind;
            if (timestamp != partitionTimestamp)
            {
                flags |= DELETION_HAS_TIMESTAMP;
                index += writeUnsignedVInt(target, index, VIntCoding.encodeZigZag64(timestamp - partitionTimestamp));
            }
            if (localTime != 0)
            {
                flags |= DELETION_HAS_LOCAL_TIME;
                index += writeUnsignedVInt(target, index, VIntCoding.encodeZigZag64(localTime));
            }
            target[start] = (byte) flags;
            return index;
        }
    }

    private static final Deletion NOT_DELETED_AT_ALL = new Deletion();
    private static final TrieTombstoneMarker.Kind[] KINDS = TrieTombstoneMarker.Kind.values();
    private static final int DELETION_KINDS = KINDS.length;

    private final boolean isCounterTable;
    /// Both null if nothing is purged.
    private final StoredPurger purger;
    private final PartitionTriePayloads.PurgeListener listener;
    private final long nowInSec;

    /// The deletion that applies in each source, and the strongest of the ones of all [#deletingSources].
    private Deletion[] deletions = new Deletion[0];
    private int deletingSources;
    private Deletion strongest = NOT_DELETED_AT_ALL;
    /// The deletions before and after a marker.
    private final Deletion left = new Deletion();
    private final Deletion right = new Deletion();
    private final Deletion mergedRight = new Deletion();
    /// What is left after the purge of the deletions that apply before the last marker, for each kind of the ones of that
    /// kind and all broader ones ([org.apache.cassandra.db.rows.TrieTombstonePurger] goes the other way).
    private final Deletion[] remaining = new Deletion[DELETION_KINDS];

    /// The number of partitions and rows that were merged from as many versions as the index says, and the same for
    /// the merge that is in progress. What there is one version of is only counted where it had to be looked at.
    private long[] mergedPartitions = new long[8];
    private long[] mergedRows = new long[8];
    private int[] mergingPartitions = new int[8];
    private int[] mergingRows = new int[8];
    private int mostVersions;

    /// What is left of the sources that have to be looked at in the merge that is in progress, for the listener.
    private final PartitionTriePayloads.Statistics statistics = new PartitionTriePayloads.Statistics();
    /// The beginnings of the paths below which nothing is left, one after the other.
    private byte[] leftOut = new byte[64];
    private int leftOutLength;
    /// The number of partitions of which nothing is left, and the same for the merge that is in progress.
    private long partitionsLeftOut;
    private int leavingOut;
    /// What was copied when the merge came to the last row, and how much was copied inside rows.
    private int copiedBeforeRow;
    private int copiedInsideRows;
    /// The number of the position of the last partition that the merge has come to, see [#positionNumber]. Negative if
    /// what is merged is inside one.
    private int partition;
    private final Supplier<byte[]> partitionPath = this::partitionPath;

    /// What the scan in progress has found that is live or a deletion, and the number of partitions.
    private final PartitionTriePayloads.Statistics scanned = new PartitionTriePayloads.Statistics();
    private int scannedPartitions;
    /// Whether something that the scan finds may have to be purged, and the timestamp of the deletion that applies to it.
    private boolean scansForPurge;
    private long scanDeletedUpTo;
    /// Whether it has found live content that is deleted, and some that is not.
    private boolean foundDeleted;
    private boolean foundLive;

    PartitionTriePayloadMerger(boolean isCounterTable, StoredPurger purger, PartitionTriePayloads.PurgeListener listener)
    {
        super(CONTEXT_SIZE);
        this.isCounterTable = isCounterTable;
        this.purger = purger;
        this.listener = listener;
        this.nowInSec = purger != null ? purger.nowInSec() : 0;
        for (int i = 0; i < DELETION_KINDS; ++i)
            remaining[i] = new Deletion();
    }

    /// The number of partitions that were merged, by the number of versions.
    long[] mergedPartitions()
    {
        return mergedPartitions;
    }

    /// The number of rows that were merged, by the number of versions.
    long[] mergedRows()
    {
        return mergedRows;
    }

    /// The number of partitions among the merged ones of which nothing was left.
    long partitionsLeftOut()
    {
        return partitionsLeftOut;
    }

    /// Counts a number of partitions or rows that have the given number of versions.
    private void count(int kind, int versions, long number)
    {
        if (versions < (isExamining() ? 1 : 2) || kind != KIND_ROW && kind != KIND_PARTITION)
            return;
        if (versions >= mergedRows.length)
        {
            mergedPartitions = Arrays.copyOf(mergedPartitions, versions * 2);
            mergedRows = Arrays.copyOf(mergedRows, versions * 2);
            mergingPartitions = Arrays.copyOf(mergingPartitions, versions * 2);
            mergingRows = Arrays.copyOf(mergingRows, versions * 2);
        }
        (kind == KIND_ROW ? mergingRows : mergingPartitions)[versions] += number;
        mostVersions = Math.max(mostVersions, versions);
    }

    @Override
    protected void ended(boolean successful, int lengthNotCopied)
    {
        for (int i = 1; i <= mostVersions; ++i)
        {
            if (successful)
            {
                mergedPartitions[i] += mergingPartitions[i];
                mergedRows[i] += mergingRows[i];
            }
            mergingPartitions[i] = 0;
            mergingRows[i] = 0;
        }
        mostVersions = 0;
        if (successful && isExamining())
        {
            partitionsLeftOut += leavingOut;
            listener.purged(statistics, lengthNotCopied, copiedInsideRows);
            for (int i = 0; i < leftOutLength; i += listener.prefixLength())
                listener.leftOut(leftOut, i);
        }
    }

    @Override
    protected void setSource(int source, Object storedFormat)
    {
        if (storedFormat == null)
        {
            // Its deletion may have to be purged.
            setExamined(source, purger != null);
            return;
        }
        PartitionTriePayloads.StoredFormat format = (PartitionTriePayloads.StoredFormat) storedFormat;
        setTimestamps(source, format.minTimestamp, format.maxTimestamp);
        setExamined(source, format.mustBeExamined(purger));
    }

    @Override
    protected void startExamining()
    {
        statistics.clear();
        leftOutLength = 0;
        leavingOut = 0;
        copiedInsideRows = 0;
        partition = -1;
        purger.startBranch();
    }

    private byte[] partitionPath()
    {
        byte[] path = new byte[pathLength(partition)];
        copyPath(partition, path, 0, path.length);
        return path;
    }

    @Override
    protected void nothingLeft(int position, int lengthAbove, int pathLength)
    {
        // Inside a partition this does not tell what is left of the partition.
        if (position > partition)
            return;
        // Partitions whose paths begin in the same way can also be in several of the units that are merged for the
        // children of one position. They are then told of more than once, if nothing is left of several units.
        int prefixLength = listener.prefixLength();
        if (pathLength < prefixLength || lengthAbove >= prefixLength && position > 0)
            return;
        if (leftOut.length < leftOutLength + prefixLength)
            leftOut = Arrays.copyOf(leftOut, 2 * (leftOutLength + prefixLength));
        copyPath(position, leftOut, leftOutLength, prefixLength);
        leftOutLength += prefixLength;
    }

    @Override
    protected void contentDone(byte[] content, int start, boolean isWritten)
    {
        int kind = content[start] & KIND_MASK;
        if (kind == KIND_ROW)
            copiedInsideRows += copiedLength() - copiedBeforeRow;
        if (!isWritten)
            leavingOut += kind == KIND_PARTITION ? 1 : 0;
        else if (kind == KIND_ROW)
            statistics.addRow();
        else if (kind == KIND_CELL && (content[start] & STATE_MASK) != STATE_NONE)
            statistics.addCell();
    }

    @Override
    protected boolean isSameContext(long[] contexts, int start1, int start2)
    {
        // Only deletions are read with the timestamp of the partition.
        return contexts[start1 + CONTEXT_TIMESTAMP] == contexts[start2 + CONTEXT_TIMESTAMP]
               && contexts[start1 + CONTEXT_TTL] == contexts[start2 + CONTEXT_TTL];
    }

    @Override
    protected int bestContext(long[] contexts, int count)
    {
        int best = 0;
        for (int i = 1; i < count; ++i)
            if (contexts[i * CONTEXT_SIZE + CONTEXT_TIMESTAMP] > contexts[best * CONTEXT_SIZE + CONTEXT_TIMESTAMP])
                best = i;
        return best;
    }

    @Override
    protected int writeContext(long[] contexts, int context, int resultContext, byte[] target, int targetStart)
    {
        return writeTimes(CONTEXT_ONLY,
                          contexts[context + CONTEXT_TIMESTAMP], contexts[resultContext + CONTEXT_TIMESTAMP],
                          contexts[context + CONTEXT_TTL], contexts[resultContext + CONTEXT_TTL],
                          target, targetStart);
    }

    /// Writes the flags, the timestamp and the TTL of a payload. Returns their length.
    private static int writeTimes(int flags, long timestamp, long timestampAbove, long ttl, long ttlAbove, byte[] target, int start)
    {
        int index = start + 1;
        flags &= ~(HAS_TIMESTAMP | HAS_TTL);
        if (timestamp != timestampAbove)
        {
            flags |= HAS_TIMESTAMP;
            index += writeUnsignedVInt(target, index, VIntCoding.encodeZigZag64(timestamp - timestampAbove));
        }
        if (ttl != ttlAbove)
        {
            flags |= HAS_TTL;
            index += writeUnsignedVInt(target, index, ttl);
        }
        target[start] = (byte) flags;
        return index - start;
    }

    @Override
    protected int mergeContents(Content[] contents, int count, boolean isAll,
                                long[] contexts, int resultContext, int contextsBelow,
                                byte[] target, int targetStart)
    {
        int kind = -1;
        int versions = 0;
        // The payload that wins, its flags, timestamp and TTL, and where what follows them starts.
        Content winner = null;
        int flags = CONTEXT_ONLY;
        long timestamp = 0;
        long ttl = 0;
        int rest = 0;
        // The context with the greatest timestamp that a payload gives to what is below it.
        long newestTimestamp = Long.MIN_VALUE;
        long newestTtl = 0;
        for (int i = 0; i < count; ++i)
        {
            Content content = contents[i];
            byte[] bytes = content.bytes;
            int index = content.start;
            if (index >= content.end)
                return CANNOT_MERGE;    // nothing that the readers would take, as everything below that returns this
            int thisFlags = bytes[index++];
            long thisTimestamp = contexts[content.context + CONTEXT_TIMESTAMP];
            long thisTtl = contexts[content.context + CONTEXT_TTL];
            if ((thisFlags & HAS_TIMESTAMP) != 0)
            {
                thisTimestamp += VIntCoding.decodeZigZag64(unsignedVInt(bytes, index));
                index += vintLength(bytes, index);
            }
            if ((thisFlags & HAS_TTL) != 0)
            {
                thisTtl = unsignedVInt(bytes, index);
                index += vintLength(bytes, index);
                if (thisTtl < 0 || thisTtl > Integer.MAX_VALUE)
                    return CANNOT_MERGE;
            }
            if (index > content.end)
                return CANNOT_MERGE;

            int thisKind = thisFlags & KIND_MASK;
            int state = thisFlags & STATE_MASK;
            boolean contextOnly = (thisKind | state) == CONTEXT_ONLY;
            // Cells and the markers of complex columns leave the context as it is.
            boolean givesContext = thisKind == KIND_ROW || thisKind == KIND_PARTITION || contextOnly;
            if (givesContext && (i == 0 || thisTimestamp > newestTimestamp))
            {
                newestTimestamp = thisTimestamp;
                newestTtl = thisTtl;
            }
            if (contextsBelow >= 0)
            {
                int below = contextsBelow + i * CONTEXT_SIZE;
                contexts[below + CONTEXT_TIMESTAMP] = givesContext ? thisTimestamp : contexts[content.context + CONTEXT_TIMESTAMP];
                contexts[below + CONTEXT_TTL] = givesContext ? thisTtl : contexts[content.context + CONTEXT_TTL];
                contexts[below + CONTEXT_PARTITION_TIMESTAMP] = thisKind == KIND_PARTITION ? thisTimestamp : contexts[content.context + CONTEXT_PARTITION_TIMESTAMP];
            }
            if (contextOnly)
                continue;

            ++versions;
            if (winner != null)
            {
                if (thisKind != kind || kind == KIND_CELL && isCounterTable)
                    return CANNOT_MERGE;
                if (kind != KIND_CELL && kind != KIND_ROW)
                    continue;
                // The liveness of a row that has none has no timestamp of its own.
                boolean isEmpty = (flags & STATE_MASK) == STATE_NONE;
                if (state == STATE_NONE || !isEmpty && thisTimestamp < timestamp)
                    continue;
                if (!isEmpty && thisTimestamp == timestamp && !winsTie(content, thisFlags, thisTtl, index, winner, flags, ttl, rest))
                    continue;
            }
            kind = thisKind;
            winner = content;
            flags = thisFlags;
            timestamp = thisTimestamp;
            ttl = thisTtl;
            rest = index;
        }
        count(kind, versions, 1);
        if (kind == KIND_PARTITION && isExamining())
        {
            partition = positionNumber();
            purger.startPartition(partitionPath);
        }
        else if (kind == KIND_ROW)
            copiedBeforeRow = copiedLength();

        long timestampAbove = contexts[resultContext + CONTEXT_TIMESTAMP];
        long ttlAbove = contexts[resultContext + CONTEXT_TTL];
        long partitionTimestamp = contexts[resultContext + CONTEXT_PARTITION_TIMESTAMP];
        int length;
        if (kind == KIND_CELL || kind == KIND_COMPLEX_COLUMN)
        {
            boolean isExpiring = (flags & STATE_MASK) == STATE_EXPIRING;
            if (contexts[winner.context + CONTEXT_TIMESTAMP] == timestampAbove && (!isExpiring || contexts[winner.context + CONTEXT_TTL] == ttlAbove)
                || kind == KIND_COMPLEX_COLUMN)
            {
                rest = winner.start;
                length = 0;
            }
            else
                length = writeTimes(flags, timestamp, timestampAbove, isExpiring ? ttl : ttlAbove, ttlAbove, target, targetStart);
        }
        else
        {
            // The timestamp of a payload that has one of its own is what it gives to what is below it. The others can
            // carry any.
            if ((flags & STATE_MASK) == STATE_NONE)
            {
                timestamp = newestTimestamp;
                ttl = newestTtl;
                // Where there are only contexts, what other branches have below this position is read with the one that
                // the result has as it is, unless that is older.
                if (winner == null && (timestamp == timestampAbove && ttl == ttlAbove || !isAll && timestamp <= timestampAbove))
                {
                    setContext(contexts, contextsBelow, count, timestampAbove, ttlAbove, partitionTimestamp);
                    return NO_CONTENT;
                }
            }
            length = writeTimes(flags, timestamp, timestampAbove, ttl, ttlAbove, target, targetStart);
            timestampAbove = timestamp;
            ttlAbove = ttl;
            if (kind == KIND_PARTITION)
                partitionTimestamp = timestamp;
        }
        setContext(contexts, contextsBelow, count, timestampAbove, ttlAbove, partitionTimestamp);
        if (winner == null)
            return length;
        copyFew(winner.bytes, rest, target, targetStart + length, winner.end - rest);
        return length + winner.end - rest;
    }

    /// Puts the context that applies below the merged content after the ones of the `count` contents.
    private static void setContext(long[] contexts, int contextsBelow, int count, long timestamp, long ttl, long partitionTimestamp)
    {
        if (contextsBelow < 0)
            return;
        int below = contextsBelow + count * CONTEXT_SIZE;
        contexts[below + CONTEXT_TIMESTAMP] = timestamp;
        contexts[below + CONTEXT_TTL] = ttl;
        contexts[below + CONTEXT_PARTITION_TIMESTAMP] = partitionTimestamp;
    }

    /// Whether the first of two cells, or of two rows' liveness, is to be taken in place of the second, where both have
    /// the same timestamp. Each is given with its flags and TTL, and where what follows its TTL starts.
    /// See [org.apache.cassandra.db.rows.Cells#reconcile] and [LivenessInfo#supersedes].
    private static boolean winsTie(Content content, int flags, long ttl, int rest, Content other, int otherFlags, long otherTtl, int otherRest)
    {
        // The numbers of the states are in the order of what takes precedence: live, expiring, deleted.
        int state = flags & STATE_MASK;
        int otherState = otherFlags & STATE_MASK;
        if (state != otherState)
            return state > otherState;

        boolean isRow = (flags & KIND_MASK) == KIND_ROW;
        if (state != STATE_LIVE)
        {
            boolean isExpiring = state == STATE_EXPIRING;
            boolean isExpired = ttl == LivenessInfo.EXPIRED_LIVENESS_TTL;
            if (isRow && isExpired != (otherTtl == LivenessInfo.EXPIRED_LIVENESS_TTL))
                return isExpired;

            // The time at which it was deleted or will expire, less the second of the timestamp.
            long time = isExpiring ? ttl : 0;
            if ((flags & HAS_LOCAL_TIME) != 0)
            {
                time += VIntCoding.decodeZigZag64(unsignedVInt(content.bytes, rest));
                rest += vintLength(content.bytes, rest);
            }
            long otherTime = isExpiring ? otherTtl : 0;
            if ((otherFlags & HAS_LOCAL_TIME) != 0)
            {
                otherTime += VIntCoding.decodeZigZag64(unsignedVInt(other.bytes, otherRest));
                otherRest += vintLength(other.bytes, otherRest);
            }
            if (time != otherTime)
                return time > otherTime;
            if (isExpiring && ttl != otherTtl)
                return ttl < otherTtl;
        }
        return !isRow && Arrays.compareUnsigned(content.bytes, rest, Math.max(rest, content.end),
                                                other.bytes, otherRest, Math.max(otherRest, other.end)) > 0;
    }

    // Deletions

    @Override
    protected boolean mergesDeletions()
    {
        // What is deleted of a counter can have to be added to what is not.
        return !isCounterTable;
    }

    @Override
    protected void startDeletions(int sources)
    {
        if (deletions.length < sources)
        {
            deletions = new Deletion[sources];
            for (int i = 0; i < sources; ++i)
                deletions[i] = new Deletion();
        }
        for (int i = 0; i < sources; ++i)
            deletions[i].set(NOT_DELETED_AT_ALL);
        for (int i = 0; i < DELETION_KINDS; ++i)
            remaining[i].set(NOT_DELETED_AT_ALL);
        deletingSources = sources;
        strongest = NOT_DELETED_AT_ALL;
    }

    @Override
    protected void setDeletion(int source, Object deletion)
    {
        deletions[source].set((TrieTombstoneMarker.Covering) deletion);
    }

    @Override
    protected void deletionsSet()
    {
        updateStrongest();
        // What the walk has left of the deletions that apply before the units is also what is left after them.
        if (isExamining())
            for (int i = 0; i < DELETION_KINDS; ++i)
                remaining[i].set(purger.remaining(KINDS[i]));
    }

    @Override
    protected boolean isSameDeletionAfter(Content marker, long[] contexts)
    {
        return readMarker(marker, contexts[marker.context + CONTEXT_PARTITION_TIMESTAMP]) && right.hasTimesOf(deletions[marker.source]);
    }

    private boolean readMarker(Content marker, long partitionTimestamp)
    {
        return readMarker(marker.bytes, marker.start, marker.end, partitionTimestamp);
    }

    /// Reads the deletions of a marker to [#left] and [#right]. Returns false if it is not one that this can merge.
    private boolean readMarker(byte[] bytes, int index, int end, long partitionTimestamp)
    {
        if (index >= end)
            return false;
        int flags = bytes[index++];
        if ((flags & MARKER_HAS_POINT) != 0)
            return false;
        right.set(NOT_DELETED_AT_ALL);
        left.set(NOT_DELETED_AT_ALL);
        if ((flags & MARKER_HAS_RIGHT) != 0)
            index = right.read(bytes, index, partitionTimestamp);
        if ((flags & MARKER_LEFT_IS_RIGHT) != 0)
            left.set(right);
        else if ((flags & MARKER_HAS_LEFT) != 0)
            index = left.read(bytes, index, partitionTimestamp);
        return index == end;
    }

    /// Writes a marker, if there is to be one between the two deletions (cf. [TrieTombstoneMarker#make]).
    private static int writeMarker(Deletion left, Deletion right, boolean isRowLevel, long partitionTimestamp, byte[] target)
    {
        boolean changesNothing = left.hasTimesOf(right);
        if (changesNothing && !isRowLevel)
            return NO_CONTENT;

        int flags = isRowLevel ? MARKER_ROW_LEVEL : 0;
        int index = 1;
        if (!right.isNone())
        {
            flags |= MARKER_HAS_RIGHT;
            index = right.write(target, index, partitionTimestamp);
        }
        if (!left.isNone())
        {
            if (changesNothing && left.kind == right.kind)
                flags |= MARKER_LEFT_IS_RIGHT;
            else
            {
                flags |= MARKER_HAS_LEFT;
                index = left.write(target, index, partitionTimestamp);
            }
        }
        target[0] = (byte) flags;
        return index;
    }

    @Override
    protected int mergeMarkers(Content[] markers, int count, long[] contexts, int resultContext, byte[] target)
    {
        mergedRight.set(strongest);
        boolean isRowLevel = false;
        for (int i = 0; i < count; ++i)
        {
            Content marker = markers[i];
            if (!readMarker(marker, contexts[marker.context + CONTEXT_PARTITION_TIMESTAMP]))
                return CANNOT_MERGE;
            // The deletion before a marker is also the one after the marker that precedes it.
            Deletion deletion = deletions[marker.source];
            if (!right.hasTimesOf(deletion))
                return CANNOT_MERGE;
            deletion.set(left);
            isRowLevel |= (marker.bytes[marker.start] & MARKER_ROW_LEVEL) != 0;
        }
        updateStrongest();
        Deletion mergedLeft = strongest;
        if (isExamining())
        {
            mergedLeft = remaining[DELETION_KINDS - 1];
            mergedRight.set(mergedLeft);
            setRemaining(strongest, strongest.isNone() || !purger.shouldPurge(strongest.timestamp, strongest.localDeletionTime()));
        }
        return writeMarker(mergedLeft, mergedRight, isRowLevel, contexts[resultContext + CONTEXT_PARTITION_TIMESTAMP], target);
    }

    /// Sets the deletion that applies before the last marker, and whether it is kept.
    private void setRemaining(Deletion deletion, boolean isKept)
    {
        int kind = deletion.isNone() ? 0 : deletion.kind;
        Deletion left = isKept ? deletion : kind > 0 ? remaining[kind - 1] : NOT_DELETED_AT_ALL;
        for (int i = kind; i < DELETION_KINDS; ++i)
            remaining[i].set(left);
    }

    @Override
    protected boolean passMarker(Content marker, long[] contexts)
    {
        if (!readMarker(marker, contexts[marker.context + CONTEXT_PARTITION_TIMESTAMP]))
            return false;
        deletions[marker.source].set(left);
        updateStrongest();
        // Only one source has a deletion here, and nothing of it is purged.
        if (isExamining())
            setRemaining(strongest, true);
        return true;
    }

    @Override
    protected void markerWritten(byte[] marker, long[] contexts, int context)
    {
        // Both sides are counted, as the walk does.
        long partitionTimestamp = contexts[context + CONTEXT_PARTITION_TIMESTAMP];
        int flags = marker[0];
        int index = 1;
        if ((flags & MARKER_HAS_RIGHT) != 0)
        {
            index = right.read(marker, index, partitionTimestamp);
            addDeletion(statistics, right);
            if ((flags & MARKER_LEFT_IS_RIGHT) != 0)
                addDeletion(statistics, right);
        }
        if ((flags & MARKER_HAS_LEFT) != 0)
        {
            left.read(marker, index, partitionTimestamp);
            addDeletion(statistics, left);
        }
    }

    private static void addDeletion(PartitionTriePayloads.Statistics statistics, Deletion deletion)
    {
        statistics.addDeletion(deletion.timestamp, deletion.localDeletionTime(), deletion.kind == TrieTombstoneMarker.Kind.PARTITION.ordinal());
    }

    private void updateStrongest()
    {
        strongest = strongestExcept(-1);
    }

    private Deletion strongestExcept(int source)
    {
        Deletion strongest = NOT_DELETED_AT_ALL;
        for (int i = 0; i < deletingSources; ++i)
            if (i != source && deletions[i].supersedes(strongest))
                strongest = deletions[i];
        return strongest;
    }

    private static long deletedUpTo(Deletion deletion)
    {
        return deletion.isNone() ? NOT_DELETED : deletion.timestamp;
    }

    @Override
    protected long deletedUpTo()
    {
        return deletedUpTo(strongest);
    }

    @Override
    protected long deletedUpToByOthers(int source)
    {
        return deletedUpTo(strongest == deletions[source] ? strongestExcept(source) : strongest);
    }

    @Override
    protected boolean isSameDeletionContext(long[] contexts, int start1, int start2)
    {
        return contexts[start1 + CONTEXT_PARTITION_TIMESTAMP] == contexts[start2 + CONTEXT_PARTITION_TIMESTAMP];
    }

    @Override
    protected int applyDeletions(byte[] content, int start, int length, long[] contexts, int context)
    {
        int flags = content[start];
        int state = flags & STATE_MASK;
        if (state == STATE_NONE || strongest.isNone() && !isExamining())
            return length;
        int index = start + 1;
        long timestamp = contexts[context + CONTEXT_TIMESTAMP];
        if ((flags & HAS_TIMESTAMP) != 0)
        {
            timestamp += VIntCoding.decodeZigZag64(unsignedVInt(content, index));
            index += vintLength(content, index);
        }
        int ttlStart = index;
        if ((flags & HAS_TTL) != 0)
            index += vintLength(content, index);

        boolean isCell = (flags & KIND_MASK) == KIND_CELL;
        boolean isGone = !strongest.isNone() && timestamp <= strongest.timestamp;
        if (!isGone)
        {
            if (!isExamining())
                return length;

            long ttl = LivenessInfo.NO_TTL;
            long localDeletionTime = CellData.NO_DELETION_TIME;
            if (state != STATE_LIVE)
            {
                if (state == STATE_EXPIRING)
                    ttl = (flags & HAS_TTL) != 0 ? unsignedVInt(content, ttlStart) : contexts[context + CONTEXT_TTL];
                localDeletionTime = impliedLocalDeletionTime(timestamp, ttl);
                int localTimeLength = 0;
                if ((flags & HAS_LOCAL_TIME) != 0)
                {
                    localDeletionTime += VIntCoding.decodeZigZag64(unsignedVInt(content, index));
                    localTimeLength = vintLength(content, index);
                }
                if (!isValidTime(state, isCell, ttl, localDeletionTime) || index + localTimeLength > start + length)
                    return CANNOT_MERGE;

                if (!isLive(state, isCell, ttl, localDeletionTime))
                {
                    isGone = purger.shouldPurge(timestamp, localDeletionTime);
                    if (!isGone && isCell && state == STATE_EXPIRING)
                    {
                        // It becomes a tombstone. The local time is the difference from what the local deletion time is
                        // by default, both of which are less by the TTL then.
                        localDeletionTime -= ttl;
                        ttl = LivenessInfo.NO_TTL;
                        isGone = purger.shouldPurge(timestamp, localDeletionTime);
                        content[start] = (byte) (flags & ~(STATE_MASK | HAS_TTL) | STATE_DELETED);
                        copyFew(content, index, content, ttlStart, localTimeLength);
                        length = ttlStart + localTimeLength - start;
                    }
                }
            }
            if (!isGone)
            {
                statistics.addTimes(timestamp, (int) ttl, localDeletionTime);
                return length;
            }
        }
        if (isCell)
            return NO_CONTENT;

        // The row is left without a liveness of its own, but still gives its times to what is below it.
        content[start] = (byte) (flags & ~(STATE_MASK | HAS_LOCAL_TIME));
        return index - start;
    }

    /// Whether something that is deleted or expires can have the given times. The readers do not take others either, and tell
    /// what is wrong if this is left to them.
    private static boolean isValidTime(int state, boolean isCell, long ttl, long localDeletionTime)
    {
        return (state == STATE_EXPIRING ? ttl != LivenessInfo.NO_TTL : isCell)
               && localDeletionTime >= 0 && localDeletionTime <= CassandraUInt.MAX_VALUE_LONG;
    }

    /// Whether something that is deleted or expires has not done so yet.
    private boolean isLive(int state, boolean isCell, long ttl, long localDeletionTime)
    {
        return state == STATE_EXPIRING && localDeletionTime > nowInSec && (isCell || ttl != LivenessInfo.EXPIRED_LIVENESS_TTL);
    }

    @Override
    protected void startScan(boolean isExamined, long deletedUpTo)
    {
        scanned.clear();
        scannedPartitions = 0;
        scansForPurge = isExamined;
        scanDeletedUpTo = deletedUpTo;
        foundDeleted = false;
        foundLive = false;
    }

    @Override
    protected int scanContent(byte[] bytes, int start, int end, long[] contexts, int context, int contextBelow)
    {
        if (start >= end)
            return CHANGES;
        int flags = bytes[start];
        int index = start + 1;
        long timestampAbove = contexts[context + CONTEXT_TIMESTAMP];
        long ttlAbove = contexts[context + CONTEXT_TTL];
        long timestamp = timestampAbove;
        long ttl = ttlAbove;
        if ((flags & HAS_TIMESTAMP) != 0)
        {
            timestamp += VIntCoding.decodeZigZag64(unsignedVInt(bytes, index));
            index += vintLength(bytes, index);
        }
        if ((flags & HAS_TTL) != 0)
        {
            ttl = unsignedVInt(bytes, index);
            index += vintLength(bytes, index);
            if (ttl < 0 || ttl > Integer.MAX_VALUE)
                return CHANGES;
        }

        int kind = flags & KIND_MASK;
        int state = flags & STATE_MASK;
        boolean isCell = kind == KIND_CELL;
        if (state != STATE_NONE)
        {
            if (scanDeletedUpTo != NOT_DELETED && timestamp <= scanDeletedUpTo)
                foundDeleted = true;
            else
            {
                foundLive = true;
                long localDeletionTime = CellData.NO_DELETION_TIME;
                if (state != STATE_LIVE)
                {
                    localDeletionTime = impliedLocalDeletionTime(timestamp, state == STATE_EXPIRING ? ttl : LivenessInfo.NO_TTL);
                    if ((flags & HAS_LOCAL_TIME) != 0)
                    {
                        localDeletionTime += VIntCoding.decodeZigZag64(unsignedVInt(bytes, index));
                        index += vintLength(bytes, index);
                    }
                    if (!isValidTime(state, isCell, ttl, localDeletionTime))
                        return CHANGES;
                    // An expired cell becomes a tombstone if it is not purged.
                    if (scansForPurge && !isLive(state, isCell, ttl, localDeletionTime)
                        && (isCell && state == STATE_EXPIRING || mayPurgeScanned(timestamp, localDeletionTime)))
                        return CHANGES;
                }
                scanned.addTimes(timestamp, state == STATE_EXPIRING ? (int) ttl : LivenessInfo.NO_TTL, localDeletionTime);
                if (isCell)
                    scanned.addCell();
            }
            if (foundDeleted && foundLive)
                return CHANGES;
        }
        if (index > end)
            return CHANGES;

        if (kind == KIND_ROW)
            scanned.addRow();
        else if (kind == KIND_PARTITION)
            ++scannedPartitions;
        else if (!isCell || state != STATE_NONE)
            return SAME_CONTEXT;
        // (Above a partition both timestamps of the context are the same.)
        if (timestamp == timestampAbove && ttl == ttlAbove)
            return SAME_CONTEXT;
        if (contextBelow >= 0)
        {
            contexts[contextBelow + CONTEXT_TIMESTAMP] = timestamp;
            contexts[contextBelow + CONTEXT_TTL] = ttl;
            contexts[contextBelow + CONTEXT_PARTITION_TIMESTAMP] = kind == KIND_PARTITION ? timestamp : contexts[context + CONTEXT_PARTITION_TIMESTAMP];
        }
        return OTHER_CONTEXT;
    }

    /// Whether something in the branch that is scanned may be purged. This is only known for sure inside a partition, which is
    /// then the last one that the merge has come to.
    private boolean mayPurgeScanned(long timestamp, long localDeletionTime)
    {
        return scannedPartitions > 0 ? purger.mayChange(localDeletionTime, LivenessInfo.NO_TTL) : purger.shouldPurge(timestamp, localDeletionTime);
    }

    @Override
    protected boolean scanMarker(byte[] bytes, int start, int end, long[] contexts, int context)
    {
        return readMarker(bytes, start, end, contexts[context + CONTEXT_PARTITION_TIMESTAMP]) && scanDeletion(right) && scanDeletion(left);
    }

    private boolean scanDeletion(Deletion deletion)
    {
        if (deletion.isNone())
            return true;
        if (scansForPurge && mayPurgeScanned(deletion.timestamp, deletion.localDeletionTime()))
            return false;
        addDeletion(scanned, deletion);
        return true;
    }

    @Override
    protected boolean endScan()
    {
        if (foundDeleted)
            return false;
        if (isExamining())
        {
            statistics.add(scanned);
            count(KIND_PARTITION, 1, scannedPartitions);
            count(KIND_ROW, 1, scanned.rows());
        }
        return true;
    }

    @Override
    protected boolean isKeptWithoutChildren(byte[] content, int start)
    {
        // See TrieBackedRow.shouldPreserveContentWithoutChildren.
        return (content[start] & STATE_MASK) != STATE_NONE;
    }

    @Override
    protected boolean isMarkerKeptWithoutChildren(byte[] marker, int start)
    {
        // One that changes nothing only marks the root of a row.
        int flags = marker[start];
        return (flags & MARKER_LEFT_IS_RIGHT) == 0 && (flags & (MARKER_HAS_LEFT | MARKER_HAS_RIGHT)) != 0;
    }
}
