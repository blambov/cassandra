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

import java.util.Arrays;

import javax.annotation.Nullable;

import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/// A cursor that presents its source with some of the transitions replaced by others ("remapped"), used e.g. to
/// present rows whose columns are keyed by their position in one list of columns as rows that key them by their
/// position in a longer list.
///
/// The transitions to remap are identified by their parent node: a node for which the given [TransitionMapSelector]
/// returns a map, which it decides by the node's content and position, is a _remapping root_, and the transitions that
/// lead to its children are replaced as specified by that map, where `map[t]` is the transition to present in place of
/// `t`. Nothing else is changed: the root's own path and content and the branches under its children are presented as
/// they are in the source, the latter under the new transitions.
///
/// A [TransitionMap] is strictly ascending, which makes the remapping preserve the order of the children, so that the
/// cursor can present them in the order in which the source does and no reordering is needed. As it maps the
/// transitions `0..map.length - 1`, this also means that it is _growing_, i.e. that `map[t] >= t` for all `t`: the
/// remapping can make space between the children of a node (e.g. for columns added to a table), but cannot remove
/// any. A source with a transition that the map does not cover under a remapping root cannot be presented, and
/// walking it throws an [IllegalStateException].
///
/// Currently a remapping replaces one transition with one other, i.e. in the example above only column lists whose
/// positions are encoded in a single byte are supported. (A growing map never makes such an encoding shorter, thus
/// lifting this limit would only need the cursor to add levels to the paths it presents, never to remove them.)
///
/// The cursor finds the remapping roots as it walks, which is possible because a cursor can only reach the children
/// of a node from that node: `skipTo` cannot descend more than one level and `advanceMultiple` does not skip positions
/// with content. It places the following requirements on the source and selector:
/// - The content that identifies a remapping root must be presented before its children, i.e. on the descent path.
///   This is the case for plain tries, except for ordered tries walked in reverse (see
///   [InMemoryTrie#shortLivedOrdered]), which present the content of a node after its branch and cannot be remapped.
///   In range tries, where a node can have content on both sides of its branch and the two swap places when the
///   direction of the walk changes, a remapping root must have content that the selector gives the map for on both
///   sides.
/// - Remapping roots cannot be nested. To avoid retrieving the content of everything in the branch of a remapping
///   root, the selector is not applied to any of it.
///
/// The requests to skip to a position among the remapped children are given in terms of the remapped transitions and
/// are translated to the closest source transition: the first whose image is the requested one or beyond it. In the
/// forward direction this is never later than the requested transition itself because the map is growing.
///
/// A tail of this cursor needs to continue remapping only if it is rooted at or above a remapping root. Once we are
/// inside the branch of a child of a remapping root nothing below can change, and the tail cursors (and deletion
/// branches) that we return are the source's own. A tail that is rooted at a remapping root is given the map to use,
/// rather than left to apply the selector to its root: the root of the tail has no transition leading to it for the
/// selector to look at, and what it presents as content can differ from what this cursor saw to make its decision,
/// e.g. when the tail walks in the other direction.
abstract class GrowingRemappingCursor<T, C extends Cursor<T>> implements Cursor<T>
{
    /// Value of [#remappedDepth] when the cursor is not in the branch of a remapping root.
    private static final int NOT_REMAPPING = -1;

    final C source;
    final TransitionMapSelector<? super T> selector;

    /// The depth of the positions whose transitions are remapped, i.e. the depth of the children of the remapping
    /// root in whose branch the cursor is positioned (including when positioned on the root itself, but not when on
    /// its return path). [#NOT_REMAPPING] if the cursor is not in such a branch.
    private int remappedDepth;
    /// The map of the remapping root in whose branch the cursor is positioned (see [TransitionMap#map]). Only
    /// meaningful when there is one, i.e. when [#remappedDepth] is set.
    private int[] map;
    private long currentPosition;

    /// @param rootMap the map to apply to the children of the root of the source cursor, which must be freshly
    ///                created; null if the root is not a remapping root. See [#selectForRoot] for cursors that are not
    ///                created as tails of this one.
    GrowingRemappingCursor(C source, TransitionMapSelector<? super T> selector, @Nullable int[] rootMap)
    {
        this.source = source;
        this.selector = selector;
        this.currentPosition = source.encodedPosition();
        this.map = rootMap;
        this.remappedDepth = rootMap != null ? 1 : NOT_REMAPPING;
    }

    /// Applies the selector to the root of the given freshly created cursor, and returns the map to apply below it if
    /// it is a remapping root, null otherwise. Used for the cursors that are not made as tails of a remapping cursor,
    /// which are given their map (see the class description).
    ///
    /// If the selection fails, the cursor is closed: the cursor that was to take ownership of it will not be created.
    ///
    /// @param position the position to give to the selector. The root of a trie has no transition leading to it; when
    ///                 it is the root of a deletion branch, the selector is given the position of the node of the live
    ///                 trie that the branch is attached to.
    @Nullable
    static <T> int[] selectForRoot(Cursor<T> source, TransitionMapSelector<? super T> selector, long position)
    {
        try
        {
            return select(source, selector, source.getPositionAndAssertFresh(), position);
        }
        catch (Throwable t)
        {
            source.close();
            throw t;
        }
    }

    /// Returns the map to apply below the current position of the source cursor, or null if it is not a remapping
    /// root.
    ///
    /// @param sourcePosition the current position of the source
    /// @param position the position to give to the selector for it
    @Nullable
    private static <T> int[] select(Cursor<T> source, TransitionMapSelector<? super T> selector, long sourcePosition, long position)
    {
        // A remapping root must be identified before we descend into its children. Content presented on the return
        // path comes after them, and we have nothing left to do for the node when we see it.
        if ((sourcePosition & (MAY_HAVE_CONTENT_BIT | ON_RETURN_PATH_BIT)) != MAY_HAVE_CONTENT_BIT || Cursor.isExhausted(sourcePosition))
            return null;
        T content = source.content();
        if (content == null)
            return null;
        TransitionMap selected = selector.select(content, position);
        return selected != null ? selected.map : null;
    }

    /// Takes the position that the source has moved to and returns the one that this cursor presents for it, which
    /// has its transition remapped if it is a child of the remapping root we are in the branch of. If the position is
    /// outside of such a branch, checks if it starts a new one.
    private long present(long position)
    {
        if (remappedDepth != NOT_REMAPPING)
        {
            int depth = Cursor.depth(position);
            if (depth > remappedDepth)
                return currentPosition = position;  // inside the branch of a remapped child, nothing changes
            if (depth == remappedDepth)
                return currentPosition = remap(position);
            // We have left the branch of the remapping root, to its return path or beyond it.
            remappedDepth = NOT_REMAPPING;
        }

        int[] selected = select(source, selector, position, position);
        if (selected != null)
        {
            map = selected;
            remappedDepth = Cursor.depth(position) + 1;
        }
        return currentPosition = position;
    }

    private long remap(long position)
    {
        int transition = Cursor.incomingTransition(position);
        if (transition >= map.length)
            throw new IllegalStateException(String.format("Transition %02x below a remapping root is not covered by the transition map %s",
                                                          transition,
                                                          Arrays.toString(map)));
        // In the reverse direction the position holds the transition with its bits flipped. Applying the difference
        // between the two transitions by xor works for both directions, and leaves the flags and the return path bit
        // of the position in place.
        return position ^ ((long) (transition ^ map[transition]) << TRANSITION_SHIFT);
    }

    /// Converts a position to skip to among the children of a remapping root, which is given in terms of the remapped
    /// transitions, to the position that the source must skip to: the one for the source transition whose image is
    /// the requested transition, or, if there is no such transition, the descent position of the closest source
    /// transition with an image beyond the requested one.
    private long sourceSkipPosition(long position)
    {
        // This can also be one of the overflow values 256 (forward) and -1 (reverse), which are not in the map.
        int target = Cursor.incomingTransition(position);
        int found = Arrays.binarySearch(map, target);
        if (found >= 0)
            return position ^ ((long) (target ^ found) << TRANSITION_SHIFT);   // as in remap above

        // The requested transition is not one that we can present. Everything that follows it in iteration order
        // starts with the descent position of the closest transition on the far side of it, thus the request can no
        // longer be for a return path.
        boolean forward = Cursor.direction(position).isForward();
        // The search returned -1 - (the index of the first transition whose image is greater).
        int closest;
        if (forward)
        {
            // That transition is the one we need. If there is none, the index is the length of the map, which is
            // either the overflow value or the first of the transitions that a valid source cannot have here: a
            // source that does have one is stopped on it rather than taken past it.
            closest = -1 - found;
        }
        else
        {
            // In reverse we need the one before it. If there is none, we get -1, which is the overflow value.
            closest = -2 - found;
            // A request beyond the images of all transitions can only be made from the remapping root itself, as
            // any child that we have presented precedes it. Ask the source for its first child in that case, so
            // that, as above, a transition that the map does not cover is stopped on rather than skipped.
            if (closest == map.length - 1 && target >= 0)
                closest = 0xFF;
        }
        long difference = (long) (closest - target) << TRANSITION_SHIFT;
        // The reverse position holds 255 - transition.
        return (forward ? position + difference : position - difference) & ~ON_RETURN_PATH_BIT;
    }

    /// Returns the map that is being applied to the children of the current position if it is a remapping root, and
    /// null if it is not one.
    @Nullable
    int[] mapForChildren()
    {
        return remappedDepth == Cursor.depth(currentPosition) + 1 ? map : null;
    }

    /// Returns true if the current position is a child of a remapping root or below one. Nothing in the branch of
    /// such a position is remapped.
    boolean inRemappedBranch()
    {
        return remappedDepth != NOT_REMAPPING && Cursor.depth(currentPosition) >= remappedDepth;
    }

    @Override
    public long encodedPosition()
    {
        return currentPosition;
    }

    @Override
    public T content()
    {
        return source.content();
    }

    @Override
    public ByteComparable.Version byteComparableVersion()
    {
        return source.byteComparableVersion();
    }

    @Override
    public long advance()
    {
        return present(source.advance());
    }

    @Override
    public long advanceMultiple(TransitionsReceiver receiver)
    {
        // When we are positioned on a remapping root, the first transition taken is one we have to remap, and if the
        // source can take more than one it would give that transition to the receiver. Taking a single step is
        // simpler than intercepting the receiver's calls, and a remapping root is not followed by long chains in the
        // typical usage. No other transition that the receiver can get needs remapping, because the positions that
        // advanceMultiple skips over have no content and thus cannot be remapping roots.
        if (mapForChildren() != null)
            return present(source.advance());
        return present(source.advanceMultiple(receiver));
    }

    @Override
    public long skipTo(long encodedSkipPosition)
    {
        // Skipping can only descend from the current position, thus a request for a child of a remapping root can only
        // be made in the branch of that root. A request for any other depth is for a position whose transition is not
        // remapped (and if it takes us out of the root's branch, present will note that).
        if (remappedDepth != NOT_REMAPPING && Cursor.depth(encodedSkipPosition) == remappedDepth)
            encodedSkipPosition = sourceSkipPosition(encodedSkipPosition);
        return present(source.skipTo(encodedSkipPosition));
    }

    @Override
    public void close()
    {
        source.close();
    }

    static class Plain<T> extends GrowingRemappingCursor<T, Cursor<T>>
    {
        Plain(Cursor<T> source, TransitionMapSelector<? super T> selector)
        {
            this(source, selector, selectForRoot(source, selector, source.encodedPosition()));
        }

        private Plain(Cursor<T> source, TransitionMapSelector<? super T> selector, @Nullable int[] rootMap)
        {
            super(source, selector, rootMap);
        }

        @Override
        public Cursor<T> tailCursor(Direction direction)
        {
            Cursor<T> tail = source.tailCursor(direction);
            return inRemappedBranch() ? tail : new Plain<>(tail, selector, mapForChildren());
        }
    }

    /// Range version of the remapping cursor. The states of the source apply to the same positions after the
    /// remapping, thus they are presented unchanged.
    static class Range<S extends RangeState<S>> extends GrowingRemappingCursor<S, RangeCursor<S>> implements RangeCursor<S>
    {
        Range(RangeCursor<S> source, TransitionMapSelector<? super S> selector)
        {
            this(source, selector, selectForRoot(source, selector, source.encodedPosition()));
        }

        Range(RangeCursor<S> source, TransitionMapSelector<? super S> selector, @Nullable int[] rootMap)
        {
            super(source, selector, rootMap);
        }

        @Override
        public S state()
        {
            return source.state();
        }

        @Override
        public S precedingState()
        {
            return source.precedingState();
        }

        @Override
        public RangeCursor<S> precedingStateCursor(Direction direction)
        {
            // This is a cursor that covers everything with the preceding state and has no transitions to remap.
            return source.precedingStateCursor(direction);
        }

        @Override
        public RangeCursor<S> tailCursor(Direction direction)
        {
            RangeCursor<S> tail = source.tailCursor(direction);
            return inRemappedBranch() ? tail : new Range<>(tail, selector, mapForChildren());
        }
    }

    /// Deletion-aware version of the remapping cursor, which also remaps the deletion branches.
    ///
    /// A deletion branch is a range trie of its own, and its remapping roots are identified by a selector over its
    /// own content, i.e. the deletion markers. This is necessary because the two do not have the same nodes: e.g. the
    /// live trie has nothing to say about the children of a node that only has deletions, and the content of the live
    /// nodes inside a deletion branch is not seen when walking the branch. The two selectors must agree where both
    /// the live trie and the deletion branch have children for a node.
    ///
    /// The path to the root of a deletion branch is a part of the live trie. Thus a deletion branch that is rooted
    /// inside the branch of a remapped child needs no remapping, and one that is rooted at a remapping root of the
    /// live trie has that root as a remapping root with the same map, whatever content the branch has for it. In
    /// all other cases the content of the root of the branch is given to its selector together with the position of
    /// the node that the branch is attached to, which is where the transition that leads to that node is.
    static class DeletionAware<T, D extends RangeState<D>>
    extends GrowingRemappingCursor<T, DeletionAwareCursor<T, D>> implements DeletionAwareCursor<T, D>
    {
        final TransitionMapSelector<? super D> deletionSelector;
        /// The position of the root of this cursor in the trie that the remapping was applied to, which is the
        /// root's own unless this is a tail cursor. Given to the deletion selector for a deletion branch that is
        /// attached to the root, so that what a tail remaps does not depend on where it was taken.
        final long rootPosition;

        DeletionAware(DeletionAwareCursor<T, D> source,
                      TransitionMapSelector<? super T> selector,
                      TransitionMapSelector<? super D> deletionSelector)
        {
            this(source, selector, deletionSelector, selectForRoot(source, selector, source.encodedPosition()), source.encodedPosition());
        }

        private DeletionAware(DeletionAwareCursor<T, D> source,
                              TransitionMapSelector<? super T> selector,
                              TransitionMapSelector<? super D> deletionSelector,
                              @Nullable int[] rootMap,
                              long rootPosition)
        {
            super(source, selector, rootMap);
            this.deletionSelector = deletionSelector;
            this.rootPosition = rootPosition;
        }

        /// The position of the current node in the trie that the remapping was applied to.
        private long positionInRemappedTrie()
        {
            long position = encodedPosition();
            return Cursor.depth(position) == 0 ? rootPosition : position;
        }

        @Override
        public RangeCursor<D> deletionBranchCursor(Direction direction)
        {
            RangeCursor<D> deletionBranch = source.deletionBranchCursor(direction);
            if (deletionBranch == null || inRemappedBranch())
                return deletionBranch;
            int[] rootMap = mapForChildren();
            if (rootMap == null)
                rootMap = selectForRoot(deletionBranch, deletionSelector, positionInRemappedTrie());
            return new Range<>(deletionBranch, deletionSelector, rootMap);
        }

        @Override
        public DeletionAwareCursor<T, D> tailCursor(Direction direction)
        {
            DeletionAwareCursor<T, D> tail = source.tailCursor(direction);
            return inRemappedBranch() ? tail
                                      : new DeletionAware<>(tail, selector, deletionSelector, mapForChildren(), positionInRemappedTrie());
        }
    }
}
