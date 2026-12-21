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

import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.BasicDeletionAwareTrie;
import org.apache.cassandra.db.tries.EntryStreamTrie;

import static org.apache.cassandra.db.partitions.TrieBackedPartition.BYTE_COMPARABLE_VERSION;

/// Presents a partition update as a [BasicDeletionAwareTrie] with the same content as the trie representation of the
/// update, i.e. the trie [TriePartitionUpdate#asMergableTrie] would build (prefixed by the partition key), without
/// building that trie. This makes it possible to merge non-trie partition updates (e.g. b-tree-backed ones)
/// directly into trie memtables.
public abstract class PartitionUpdateTrieView
{
    /// Returns a trie presenting the content of the given update in trie form, prefixed by the partition key. Trie
    /// updates are presented directly; other updates are presented through a view.
    public static BasicDeletionAwareTrie<Object, TrieTombstoneMarker> mergableTrie(PartitionUpdate update)
    {
        if (update instanceof TriePartitionUpdate)
            return TriePartitionUpdate.asMergableTrie(update);
        return of(update);
    }

    /// Returns a view of the given update in trie form, prefixed by the partition key.
    public static BasicDeletionAwareTrie<Object, TrieTombstoneMarker> of(PartitionUpdate update)
    {
        // Treat all expiring data as a potential deletion.
        return of(update, CellData.MAX_DELETION_TIME - 1);
    }

    /// Returns a view of the given update in trie form, prefixed by the partition key.
    /// @param nowInSeconds The time to use to check if the data contains deletions.
    public static BasicDeletionAwareTrie<Object, TrieTombstoneMarker> of(PartitionUpdate update, long nowInSeconds)
    {
        return EntryStreamTrie.from(() -> new PartitionIteratorTrieStream(new SingletonUnfilteredPartitionIterator(update.unfilteredIterator()),
                                                                          nowInSeconds),
                                    BYTE_COMPARABLE_VERSION);
    }

    /// Returns a view of the given partitions in trie form, each prefixed by its partition key: the trie that a
    /// trie memtable holding them would have, but with the columns numbered by their position among the given static
    /// or regular columns rather than among the ones of the table (see
    /// [org.apache.cassandra.db.rows.TrieBackedRow#columnIdsMap]), which must include every column that the partitions
    /// have data for. This is the form in which an sstable holds its partitions, numbered by the columns of its
    /// serialization header.
    ///
    /// All expiring data is treated as a potential deletion, as [#of(PartitionUpdate)] does. Whether a partition can
    /// have deletions is taken from its statistics: they must not say that it has neither deletion nor expiration
    /// times when it has some, and a partition whose statistics are not known must report
    /// [org.apache.cassandra.db.rows.EncodingStats#NO_STATS], that very object.
    ///
    /// The partitions are consumed as the trie is walked, so it can only be walked once. Closing its cursor closes
    /// the iterator.
    public static BasicDeletionAwareTrie<Object, TrieTombstoneMarker> of(UnfilteredPartitionIterator partitions, RegularAndStaticColumns columns)
    {
        return EntryStreamTrie.from(() -> new PartitionIteratorTrieStream(partitions, columns, CellData.MAX_DELETION_TIME - 1),
                                    BYTE_COMPARABLE_VERSION);
    }
}
