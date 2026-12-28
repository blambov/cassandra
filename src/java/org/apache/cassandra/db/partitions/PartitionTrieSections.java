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

import java.util.Collection;
import java.util.Collections;
import java.util.function.Predicate;

import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.BasicDeletionAwareTrie;
import org.apache.cassandra.db.tries.BasicTrieSections;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/// One walk of a trie of partitions (of the form the trie of a trie memtable has, with the partitions under their
/// keys and a [TrieBackedPartition.PartitionMarker] at the root of each), given as runs of consecutive partitions
/// that are each a trie (see [BasicTrieSections]). This is how the partitions are handed to writers that write a trie
/// as a whole, of which one walk can fill several, each with the partitions up to a key that is decided when the walk
/// gets to it.
///
/// The subclass is told of the partitions as the walk reaches and leaves them, and can change or drop their content
/// on the way ([#mapLive], [#mapMarker]).
///
/// What the sections present differs from the source in the markers at the roots of the partitions, which are
/// [Marker]s. A marker gives the key of its partition, and, once the walk has left the partition, whether anything
/// is left of it. A partition with nothing left still has its marker in the section, together with whatever markers
/// of rows and complex columns the subclass has not dropped: the consumer is expected to leave out the markers that
/// turn out to have nothing below them, which [#shouldPreserveLiveWithoutChildren] and
/// [#shouldPreserveDeletionWithoutChildren] recognize.
public abstract class PartitionTrieSections extends BasicTrieSections<Object, TrieTombstoneMarker>
{
    /// The marker at the root of a partition in a section.
    public static final class Marker implements TrieBackedPartition.PartitionMarker
    {
        private final DecoratedKey key;
        private boolean hasData;

        private Marker(DecoratedKey key)
        {
            this.key = key;
        }

        public DecoratedKey key()
        {
            return key;
        }

        /// Whether the partition has anything other than markers that mean nothing on their own, among what the walk
        /// has presented of it. This is final once the walk has left the partition.
        public boolean hasData()
        {
            return hasData;
        }

        @Override
        public String toString()
        {
            return "PARTITION_MARKER(" + key + ')';
        }
    }

    /// Tells where a section ends, i.e. where its consumer goes on to something else, e.g. the next sstable.
    public interface SectionEnd
    {
        /// Whether the section ends before the partition with the given key, which is then the first of the next
        /// section. Asked about every partition after the section's first, when the walk reaches it.
        boolean endsBefore(DecoratedKey key);

        /// Whether the consumer has to be shown the partitions whose keys, in their byte-comparable form, begin
        /// with the first `length` bytes of `keyPrefix` (which must not be changed or kept): because the section
        /// can end before one of them, or because it has a use for their keys. If not, the sections can present
        /// them in the form that they are stored in where their source has them in one
        /// ([#presentsStored]), and what the consumer takes in that form is not walked: it gets no markers for
        /// these partitions, and is not asked about them. (The writer of an on-disk trie tells its serializer what
        /// it takes, see [org.apache.cassandra.db.tries.OnDiskTrieWriter.DataSerializer#storedTaken].)
        default boolean needsPartitionsUnder(byte[] keyPrefix, int length)
        {
            return true;
        }
    }

    private final IPartitioner partitioner;
    private final RegularAndStaticColumns columns;
    private final ByteComparable.Version byteComparableVersion;
    /// The marker of the partition that the walk is in.
    private Marker current;
    /// Whether any of the partitions that precede the current one in its section has data.
    private boolean precedingHaveData;

    /// @param trie the partitions
    /// @param columns the columns by whose positions the trie numbers its columns
    protected PartitionTrieSections(BasicDeletionAwareTrie<Object, TrieTombstoneMarker> trie,
                                    IPartitioner partitioner,
                                    RegularAndStaticColumns columns,
                                    ByteComparable.Version byteComparableVersion)
    {
        super(trie);
        this.partitioner = partitioner;
        this.columns = columns;
        this.byteComparableVersion = byteComparableVersion;
    }

    /// Called when the walk reaches a partition, before any of its content is mapped.
    protected abstract void partitionStarted(DecoratedKey key);

    /// Called when the walk has left a partition, and everything of it has been mapped.
    ///
    /// @param hasData whether anything is left of the partition, see [Marker#hasData]
    protected abstract void partitionEnded(DecoratedKey key, boolean hasData);

    /// Called for the live content of a partition other than its marker: the liveness of a row, which also marks its
    /// root, the marker of a complex column, or a cell. Returns what the sections present in its place, null to leave
    /// it out.
    protected abstract Object mapLive(Object content);

    /// Called for each deletion boundary of a partition. Returns what the sections present in its place, null to
    /// leave it out.
    protected abstract TrieTombstoneMarker mapMarker(TrieTombstoneMarker marker);

    /// Whether the sections can present what the source has below a position in the form that it is stored in, if
    /// the source has it in one: i.e. whether everything of it would be presented as it is if it were walked, with
    /// [#mapLive] and [#mapMarker] changing nothing but what the [#storedPurger] tells the consumer to change. What a
    /// consumer takes in that form is not walked, and none of the methods above is called for it. False by default.
    ///
    /// @param insidePartition whether the position is at or below the root of a partition; if not, what is below
    ///                        it is whole partitions, which are then not started or ended
    protected boolean presentsStored(boolean insidePartition)
    {
        return false;
    }

    /// What a consumer must purge of what it takes in the form that it is stored in, null, the default, if nothing. A
    /// source that this is not about ([StoredPurger#mayChange]) has nothing that would be purged if it were walked.
    public StoredPurger storedPurger()
    {
        return null;
    }

    /// Called when the consumer has taken what is below the position of the walk, whose path is the first `length`
    /// bytes of `path`, in the form that it is stored in.
    protected void storedTaken(boolean insidePartition, byte[] path, int length)
    {
    }

    /// Called by a consumer that merges what several sources have in the form that they have it stored in, or purges what
    /// one of them has, when it is done with a section: the number of partitions and of rows that it has merged or looked
    /// at, by the number of versions that there were of them, and the number of these partitions of which nothing was left.
    /// The walk has not seen these. (See [PartitionTriePayloads.Serializers#mergedPartitions].)
    public void storedMerged(long[] partitionsByVersions, long[] rowsByVersions, long partitionsLeftOut)
    {
    }

    /// The sstables whose content the sections can present in the form that it is stored in. What a writer takes
    /// in that form does not pass through whatever it collects statistics with, which can go by the ones of these
    /// sstables instead.
    public Collection<SSTableReader> storedSources()
    {
        return Collections.emptyList();
    }

    /// The columns by whose positions the tries of the sections number their columns.
    public RegularAndStaticColumns columns()
    {
        return columns;
    }

    /// The key of the first partition of the next section.
    public DecoratedKey nextKey()
    {
        return ((Marker) nextBoundary()).key;
    }

    /// The next section, which ends before the first partition whose key the given predicate accepts, or with the
    /// source. The predicate is asked about the key of every partition after the section's first when the walk
    /// reaches it.
    public BasicDeletionAwareTrie<Object, TrieTombstoneMarker> nextSection(Predicate<DecoratedKey> endsBefore)
    {
        return nextSection((SectionEnd) endsBefore::test);
    }

    /// The next section, which ends where the given object says, or with the source.
    public BasicDeletionAwareTrie<Object, TrieTombstoneMarker> nextSection(SectionEnd end)
    {
        precedingHaveData = false;
        return next(new BasicTrieSections.SectionEnd<Object>()
        {
            @Override
            public boolean endsBefore(Object marker)
            {
                return end.endsBefore(((Marker) marker).key);
            }

            @Override
            public boolean canEndUnder(byte[] path, int length)
            {
                return end.needsPartitionsUnder(path, length);
            }
        });
    }

    /// Whether the section that is being walked has a partition with data (see [Marker#hasData]) among what has
    /// been presented of it. When the section's end is asked about, this covers all partitions that precede the
    /// one in question.
    public boolean sectionHasData()
    {
        Marker marker = current;
        return precedingHaveData || marker != null && marker.hasData;
    }

    /// Tells whether live content of a section has a meaning when nothing is below it in the live trie: false for
    /// the markers of the partitions that have no data, and for the other markers that mean nothing on their own.
    public static boolean shouldPreserveLiveWithoutChildren(Object content)
    {
        if (content instanceof Marker)
            return ((Marker) content).hasData;
        return TrieBackedRow.shouldPreserveContentWithoutChildren(content);
    }

    /// Tells whether a deletion of a section has a meaning when nothing is below it in its deletion branch.
    public static boolean shouldPreserveDeletionWithoutChildren(TrieTombstoneMarker marker)
    {
        return TrieBackedRow.shouldPreserveContentWithoutChildren(marker);
    }

    private void endCurrent()
    {
        Marker ended = current;
        if (ended == null)
            return;
        current = null;
        precedingHaveData |= ended.hasData;
        partitionEnded(ended.key, ended.hasData);
    }

    @Override
    protected final boolean isBoundary(Object content)
    {
        return TrieBackedPartition.isPartitionBoundary(content);
    }

    @Override
    protected final Object mapBoundary(Object content, byte[] path, int length)
    {
        endCurrent();
        DecoratedKey key = key(path, length);
        partitionStarted(key);
        return current = new Marker(key);
    }

    /// The key of the partition whose path is the first `length` bytes of `path`.
    protected final DecoratedKey key(byte[] path, int length)
    {
        return BufferDecoratedKey.fromByteComparable(ByteComparable.preencoded(byteComparableVersion, path, 0, length),
                                                     byteComparableVersion,
                                                     partitioner);
    }

    @Override
    protected final Object mapContent(Object content)
    {
        Object mapped = mapLive(content);
        // Whatever has a meaning on its own is written, and is the data of the partition.
        if (mapped != null && TrieBackedRow.shouldPreserveContentWithoutChildren(mapped))
            current.hasData = true;
        return mapped;
    }

    @Override
    protected final TrieTombstoneMarker mapDeletion(TrieTombstoneMarker deletion)
    {
        TrieTombstoneMarker mapped = mapMarker(deletion);
        if (mapped != null && TrieBackedRow.shouldPreserveContentWithoutChildren(mapped))
            current.hasData = true;
        return mapped;
    }

    @Override
    protected final void onExhausted()
    {
        endCurrent();
    }

    @Override
    protected final boolean canPresentStored(boolean insideBranch)
    {
        return presentsStored(insideBranch);
    }

    @Override
    protected final void onStoredTaken(boolean insideBranch, byte[] path, int length, boolean anyWritten)
    {
        // Only what has a meaning on its own is stored.
        if (insideBranch)
            current.hasData |= anyWritten;
        else
        {
            endCurrent();
            precedingHaveData |= anyWritten;
        }
        storedTaken(insideBranch, path, length);
    }
}
