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

import java.util.function.Supplier;

import org.apache.cassandra.db.DeletionPurger;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;

/// Tells what is to be removed or changed in the branches that a writer takes in the form that other tries have them
/// stored in (see [PartitionTriePayloads.Serializers]): tombstones and expired data that nothing needs any more are purged,
/// and an expired cell that cannot be purged yet becomes a tombstone.
///
/// What [#shouldPurge] says is about the partition that [#startPartition] was last called for, or that the walk is in if this
/// was not done since [#startBranch]. The partitions can come in any order. Until the next call of one of these two it has
/// to say the same every time that it is asked about a deletion, as what is written would otherwise have only one end of it.
public interface StoredPurger extends DeletionPurger
{
    /// The time that is taken for the current one, in seconds.
    long nowInSec();

    /// Whether anything of a trie may have to be removed or changed. If not, what only this trie has at some place is taken
    /// without being looked at.
    ///
    /// @param minLocalDeletionTime not greater than the time of any deletion in the trie or the expiration of anything in it
    /// @param maxTTL not less than the TTL of anything in the trie
    boolean mayChange(long minLocalDeletionTime, int maxTTL);

    /// Called before a branch is merged or looked at, which can be a part of the partition that the walk is in or have whole
    /// partitions.
    void startBranch();

    /// Called before [#shouldPurge] is asked about something of another partition than before.
    ///
    /// @param path gives the path that leads to the partition, i.e. the byte-comparable form of its key, if it is asked for
    ///             before the next call
    void startPartition(Supplier<byte[]> path);

    /// What the walk has left of the deletions of the given kind and all broader ones that apply where it is, i.e. after the
    /// last deletion that it has come to, null if that is nothing.
    TrieTombstoneMarker.Covering remaining(TrieTombstoneMarker.Kind kind);
}
