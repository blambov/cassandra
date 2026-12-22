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

package org.apache.cassandra.db.tries;

import javax.annotation.Nullable;

/// Selects the nodes of a trie below which the transitions are to be remapped (the "remapping roots", see
/// [Trie#remapTransitionsBelow]), and the map to apply below each of them.
///
/// A node is identified by its content and by its position. The latter makes it possible to apply different maps to
/// nodes that have the same content, e.g. to tell the static row of a partition, whose key ends with a byte that the
/// key of no other row ends with, from the other rows.
///
/// @param <T> The content type of the trie.
@FunctionalInterface
public interface TransitionMapSelector<T>
{
    /// Called for the content of the nodes of the trie, to decide if the transitions that lead to their children are
    /// to be replaced, and with what. It is not called for the nodes below a remapping root, which cannot be ones.
    ///
    /// @param content the content of a node, never null
    /// @param encodedPosition the position of the node, in the form in which cursors present it. This gives the
    ///                        transition that leads to the node, i.e. the last byte of its key, which
    ///                        [#incomingTransition] extracts. It is 0 for the root of the trie, which has no such
    ///                        transition, with one exception: for the root of a deletion branch of a deletion-aware
    ///                        trie this is the position of the node that the branch is attached to.
    /// @return the map to apply to the transitions that lead to the children of the node, or null if they are to be
    ///         presented as they are and the node is not a remapping root
    @Nullable
    TransitionMap select(T content, long encodedPosition);

    /// Returns the transition that leads to the given position, i.e. the last byte of the key of a node.
    static int incomingTransition(long encodedPosition)
    {
        return Cursor.incomingTransition(encodedPosition);
    }
}
