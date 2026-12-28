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

import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.tries.StoredDeletionAwareBranchMerger;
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
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.STATE_EXPIRING;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.STATE_LIVE;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.STATE_MASK;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.STATE_NONE;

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
/// only merged if there are none, and no deletions. Nothing is purged.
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

        void set(Deletion other)
        {
            kind = other.kind;
            timestamp = other.timestamp;
            localTime = other.localTime;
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

    private final boolean isCounterTable;

    /// The deletion that applies in each source, and the strongest of the ones of all [#deletingSources].
    private Deletion[] deletions = new Deletion[0];
    private int deletingSources;
    private Deletion strongest = NOT_DELETED_AT_ALL;
    /// The deletions before and after a marker.
    private final Deletion left = new Deletion();
    private final Deletion right = new Deletion();
    private final Deletion mergedRight = new Deletion();

    /// The number of partitions and rows that were merged from as many versions as the index says, and the same for
    /// the merge that is in progress.
    private long[] mergedPartitions = new long[8];
    private long[] mergedRows = new long[8];
    private int[] mergingPartitions = new int[8];
    private int[] mergingRows = new int[8];
    private int mostVersions;

    PartitionTriePayloadMerger(boolean isCounterTable)
    {
        super(CONTEXT_SIZE);
        this.isCounterTable = isCounterTable;
    }

    /// The number of partitions that were merged from two or more versions, by the number of versions.
    long[] mergedPartitions()
    {
        return mergedPartitions;
    }

    /// The number of rows that were merged from two or more versions, by the number of versions.
    long[] mergedRows()
    {
        return mergedRows;
    }

    private void count(int kind, int versions)
    {
        if (versions < 2 || kind != KIND_ROW && kind != KIND_PARTITION)
            return;
        if (versions >= mergedRows.length)
        {
            mergedPartitions = Arrays.copyOf(mergedPartitions, versions * 2);
            mergedRows = Arrays.copyOf(mergedRows, versions * 2);
            mergingPartitions = Arrays.copyOf(mergingPartitions, versions * 2);
            mergingRows = Arrays.copyOf(mergingRows, versions * 2);
        }
        ++(kind == KIND_ROW ? mergingRows : mergingPartitions)[versions];
        mostVersions = Math.max(mostVersions, versions);
    }

    @Override
    protected void ended(boolean successful)
    {
        for (int i = 2; i <= mostVersions; ++i)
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
    }

    @Override
    protected void setSource(int source, Object storedFormat)
    {
        PartitionTriePayloads.StoredFormat format = (PartitionTriePayloads.StoredFormat) storedFormat;
        setTimestamps(source, format.minTimestamp, format.maxTimestamp);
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
        count(kind, versions);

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
        deletingSources = sources;
        strongest = NOT_DELETED_AT_ALL;
    }

    /// Reads the deletions of a marker to [#left] and [#right]. Returns false if it is not one that this can merge.
    private boolean readMarker(Content marker, long partitionTimestamp)
    {
        byte[] bytes = marker.bytes;
        int index = marker.start;
        if (index >= marker.end)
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
        return index == marker.end;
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
        return writeMarker(strongest, mergedRight, isRowLevel, contexts[resultContext + CONTEXT_PARTITION_TIMESTAMP], target);
    }

    @Override
    protected boolean passMarker(Content marker, long[] contexts)
    {
        if (!readMarker(marker, contexts[marker.context + CONTEXT_PARTITION_TIMESTAMP]))
            return false;
        deletions[marker.source].set(left);
        updateStrongest();
        return true;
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
        if (strongest.isNone() || (flags & STATE_MASK) == STATE_NONE)
            return length;
        int index = start + 1;
        long timestamp = contexts[context + CONTEXT_TIMESTAMP];
        if ((flags & HAS_TIMESTAMP) != 0)
        {
            timestamp += VIntCoding.decodeZigZag64(unsignedVInt(content, index));
            index += vintLength(content, index);
        }
        if (timestamp > strongest.timestamp)
            return length;
        if ((flags & KIND_MASK) == KIND_CELL)
            return NO_CONTENT;

        // The row is left without a liveness of its own, but still gives its times to what is below it.
        if ((flags & HAS_TTL) != 0)
            index += vintLength(content, index);
        content[start] = (byte) (flags & ~(STATE_MASK | HAS_LOCAL_TIME));
        return index - start;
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
