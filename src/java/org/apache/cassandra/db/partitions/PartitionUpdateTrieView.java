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

import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.BasicDeletionAwareTrie;
import org.apache.cassandra.db.tries.EntryStreamTrie;

import static org.apache.cassandra.db.partitions.TrieBackedPartition.BYTE_COMPARABLE_VERSION;

/// Presents a partition update as a [BasicDeletionAwareTrie] with the same content as the trie representation of the
/// update, i.e. the trie [TriePartitionUpdate#asMergableTrie] would build (prefixed by the partition key), without
/// building that trie. This makes it possible to merge non-trie partition updates (e.g. b-tree-backed ones)
/// directly into trie memtables.
///
/// The view can also be asked to place the cells that are deleted at a given time (tombstones and expired cells) in
/// the deletion branch instead of the live one (see [#of(PartitionUpdate, long)]). This is the form in which
/// deleted cells should be stored when the content is written out.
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

    /// Returns a view of the given update in trie form, prefixed by the partition key. All cells of the update,
    /// including the deleted and expired ones, are presented in the live branch.
    public static BasicDeletionAwareTrie<Object, TrieTombstoneMarker> of(PartitionUpdate update)
    {
        // Treat all expiring data as a potential deletion.
        return of(update, CellData.MAX_DELETION_TIME - 1, false);
    }

    /// Returns a view of the given update in trie form, prefixed by the partition key, where the cells that are
    /// deleted at the given time are placed in the deletion branch (see [TrieTombstoneMarker#cellDeletion]) instead
    /// of the live branch. These are the cells that are tombstones, and the expiring cells whose expiration time has
    /// passed. Expired cells lose their value in the process, as they do when they are purged.
    ///
    /// @param nowInSeconds The current time, used to decide if a cell is deleted.
    public static BasicDeletionAwareTrie<Object, TrieTombstoneMarker> of(PartitionUpdate update, long nowInSeconds)
    {
        return of(update, nowInSeconds, true);
    }

    private static BasicDeletionAwareTrie<Object, TrieTombstoneMarker> of(PartitionUpdate update,
                                                                         long nowInSeconds,
                                                                         boolean deletedCellsAsDeletions)
    {
        return EntryStreamTrie.from(() -> new PartitionIteratorTrieStream(new SingletonUnfilteredPartitionIterator(update.unfilteredIterator()),
                                                                          nowInSeconds,
                                                                          deletedCellsAsDeletions),
                                    BYTE_COMPARABLE_VERSION);
    }
}
