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

package org.apache.cassandra.io.sstable.format;

import javax.annotation.Nullable;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;

/// What the reader of an sstable implements if it can give the partitions of the sstable as one trie, for the
/// operations that can work with tries, e.g. a trie compaction (see [SSTableFormat#supportsTrieCompaction]).
public interface PartitionTrieSource
{
    /// The partitions of the sstable in the given range of tokens, or all of them if the range is null, as a trie of
    /// the form the trie of a trie memtable has:
    /// - the partitions are under their keys, each with a
    ///   [org.apache.cassandra.db.partitions.TrieBackedPartition.PartitionMarker] at its root, which is also where
    ///   the deletion branch of the partition is;
    /// - the columns are numbered by their positions among the columns of the serialization header of the sstable
    ///   ([SSTableReader#header]);
    /// - nothing is left out for the columns that the table has dropped.
    ///
    /// Returns null if the sstable cannot have partitions in the range. The trie reads the sstable as it is walked,
    /// so it can only be used while the sstable is referenced, and its cursors must be closed.
    @Nullable
    DeletionAwareTrie<Object, TrieTombstoneMarker> partitionTrie(@Nullable Range<Token> range);

    /// As above, where `storedBranches` says whether the trie is to offer its branches in the form that the sstable
    /// stores them in, for a writer of the same form to copy or merge in place of walking them (see
    /// [SSTableWriter#append(org.apache.cassandra.db.partitions.PartitionTrieSections, org.apache.cassandra.db.partitions.PartitionTrieSections.SectionEnd)]).
    /// What it takes is not seen by whoever walks the trie, so if something can have to be purged of the sstable, the
    /// writer has to do this (see [org.apache.cassandra.db.partitions.StoredPurger]). A source that has no such form gives
    /// the trie as above.
    @Nullable
    default DeletionAwareTrie<Object, TrieTombstoneMarker> partitionTrie(@Nullable Range<Token> range, boolean storedBranches)
    {
        return partitionTrie(range);
    }

    /// An estimate of how much of the data of the sstable is in the partitions that precede the given position, in
    /// bytes of its uncompressed data file, for reporting how far a walk of the trie has got.
    long estimatedDataBefore(PartitionPosition position);
}
