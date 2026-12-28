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

/// A deletion-aware cursor that can only walk the trie in order. See [BasicCursor].
///
/// [DeletionAwareCursor] keeps the deletions in separate branches so that a consumer can skip to the closest live
/// content or the closest deletion to a given point. A basic cursor cannot skip, and has no need for the separation:
/// it presents live content and deletions in one walk, where a position can have live content ([#content]), a deletion
/// boundary ([#deletion]) or both. As in [BasicRangeCursor], only the boundaries of the deletion ranges are presented,
/// and positions on the return path can only have deletions.
///
/// Consumers that have to recover the shape of the full cursor, e.g. to apply the trie to an in-memory trie or write
/// it to disk, need to know where the deletion branches are rooted. These positions are marked with the
/// [Cursor#MAY_HAVE_DELETION_BRANCH_BIT] flag: all deletions are at or below a marked position. A marked position can
/// be below another, e.g. a cursor made from a stream of entries can mark every position that has a deletion
/// (see [EntryStreamCursor]). The deletion branch is rooted at the highest marked position, and consumers must ignore
/// the mark on positions inside a deletion branch.
///
/// The requirements of [DeletionAwareCursor] apply: every deletion range opened under a deletion branch root must be
/// closed under it, and the live content must not be deleted by the deletions of the same cursor.
///
/// @param <T> The content type for live data in the trie
/// @param <D> The deletion marker type
interface BasicDeletionAwareCursor<T, D extends RangeState<D>> extends BasicCursor<T>
{
    /// Returns the deletion boundary at the current position, or null if there is none.
    ///
    /// It is preferable to call this via the static [#deletion(BasicDeletionAwareCursor, long)] to take advantage of
    /// the [Cursor#MAY_HAVE_DELETION_BIT] flag.
    @Nullable
    D deletion();

    /// Returns the deletion boundary at the cursor's current position, or null if the position does not have the
    /// [Cursor#MAY_HAVE_DELETION_BIT] flag set.
    static <T, D extends RangeState<D>> D deletion(BasicDeletionAwareCursor<T, D> cursor, long cursorPosition)
    {
        return (cursorPosition & Cursor.MAY_HAVE_DELETION_BIT) != 0 ? cursor.deletion() : null;
    }

    /// Returns true if the given position is marked as the root of a deletion branch.
    static boolean isDeletionBranchRoot(long encodedPosition)
    {
        return (encodedPosition & Cursor.MAY_HAVE_DELETION_BRANCH_BIT) != 0;
    }

    /// If the current position, which must not be on the return path, is inside a deletion branch, and what this cursor
    /// presents at it, on its return path and below it is what stored tries have there, merged if there are several, adds
    /// what each of these tries has to `units`. This includes the tries that only have a deletion that applies there, also
    /// ones of which nothing else is known. Returns false, which is the default, if this is not so; what was added to
    /// `units` then means nothing.
    ///
    /// This is for consumers that write the trie in the form that it is stored in, like [#storedSources], which is not
    /// available where there can be deletions. The consumer can make the stored form of the position, with everything
    /// below it, from the ones that the tries have, and move on with [#skipPosition].
    default boolean storedUnits(StoredUnits units)
    {
        return false;
    }

    /// Does what [#storedUnits(StoredUnits)] does for a cursor that is a source of a merge.
    ///
    /// @param isAtPosition whether this cursor is at the position of the merge; if not, it is after it, and has nothing
    ///                     there but the given deletion
    /// @param covering the deletion of this cursor that applies where the position begins, null if there is none
    default boolean storedUnits(StoredUnits units, boolean isAtPosition, D covering)
    {
        if (isAtPosition)
            return false;
        units.add(null, null, null, covering);
        return true;
    }

    /// Advance past the current position, for which [#storedUnits(StoredUnits)] has given what there is, and everything
    /// below it, including what is on its return path. The deletion of each source that applies after this must be the one
    /// that applied before the position.
    ///
    /// @param anyWritten whether the consumer has written anything for the position
    /// @return encoded position after the advance (see [#encodedPosition()]).
    default long skipPosition(boolean anyWritten)
    {
        throw new UnsupportedOperationException();
    }

    /// Process the trie using the given [BasicCursor.Walker].
    /// This method must only be called on a freshly constructed cursor.
    default <R> R process(BasicDeletionAwareTrie.DeletionAwareWalker<? super T, ? super D, R> walker)
    {
        long currentPosition = getPositionAndAssertFresh();
        while (true)
        {
            T content = BasicCursor.content(this, currentPosition);
            if (content != null)
                walker.content(content);
            D deletion = deletion(this, currentPosition);
            if (deletion != null)
                walker.deletion(deletion);

            long prevPosition = currentPosition;
            currentPosition = advanceMultiple(walker);
            if (Cursor.ascended(currentPosition, prevPosition))
            {
                if (Cursor.isExhausted(currentPosition))
                    break;

                int depth = Cursor.depth(currentPosition);
                if (depth > 0)
                {
                    walker.resetPathLength(depth - 1);
                    walker.addPathByte(Cursor.incomingTransition(currentPosition));
                }
                else
                {
                    walker.resetPathLength(0);
                }
            }
            else
                walker.addPathByte(Cursor.incomingTransition(currentPosition));

            if (Cursor.isOnReturnPath(currentPosition))
                walker.onReturnPath();
        }

        return walker.complete();
    }
}
