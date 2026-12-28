/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.db.tries;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.IntFunction;

import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/// A merged view of multiple trie cursors that can only be walked in order.
///
/// This has the part of the collection merge that only needs to advance; [CollectionMergeCursor] adds skipping and
/// tail cursors. [DeletionAware] is the merge of basic deletion-aware cursors.
///
/// The merge is accomplished by walking the cursors in parallel; the merged cursor takes the position and features of
/// the smallest and advances with it; when multiple cursors are equal, all of them are advanced. The ordered view of
/// the cursors is maintained using a custom binary min-heap, built for efficiently reforming the heap when the top
/// elements are advanced.
///
/// Crucial for the efficiency of this is the fact that when they are advanced like this, we can compare cursors'
/// positions by their `depth` descending and then `incomingTransition` ascending.
/// See [Trie.md](./Trie.md) for further details.
///
/// The merge cursor is a variation of the idea of a merge iterator with one key observation: because we advance
/// the source iterators together, we can compare them just by depth and incoming transition.
///
/// The most straightforward way to implement merging of iterators is to use a `PriorityQueue`,
/// `poll` it to find the next item to consume, then `add` the iterator back after advancing.
/// This is not very efficient as `poll` and `add` in all cases require at least
/// `log(size)` comparisons and swaps (usually more than `2*log(size)`) per consumed item, even
/// if the input is suitable for fast iteration.
///
/// The implementation below makes use of the fact that replacing the top element in a binary heap can be
/// done much more efficiently than separately removing it and placing it back, especially in the cases where
/// the top iterator is to be used again very soon (e.g. when there are large sections of the output where
/// only a limited number of input iterators overlap, which is normally the case in many practically useful
/// situations, e.g. levelled compaction).
///
/// The implementation builds and maintains a binary heap of sources (stored in an array), where we do not
/// add items after the initial construction. Instead we advance the smallest element (which is at the top
/// of the heap) and push it down to find its place for its new position. Should this source be exhausted,
/// we swap it with the last source in the heap and proceed by pushing that down in the heap.
///
/// In the case where we have multiple sources with matching positions, the merging algorithm
/// must be able to merge all equal values. To achieve this `content` walks the heap to
/// find all equal cursors without advancing them, and separately `advance` advances
/// all equal sources and restores the heap structure.
///
/// The latter is done equivalently to the process of initial construction of a min-heap using back-to-front
/// heapification as done in the classic heapsort algorithm. It only needs to heapify subheaps whose top item
/// is advanced (i.e. one whose position matches the current), and we can do that recursively from
/// bottom to top. Should a source be exhausted when advancing, it can be thrown away by swapping in the last
/// source in the heap (note: we must be careful to advance that source too if required).
///
/// To make it easier to advance efficienty in single-sourced branches of tries, we extract the current smallest
/// cursor (the head) separately, and start any advance with comparing that to the heap's first. When the smallest
/// cursor remains the same (e.g. in branches coming from a single source) this makes it possible to advance with
/// just one comparison instead of two at the expense of increasing the number by one in the general case.
///
/// Note: This is a simplification of the MergeIterator code from CASSANDRA-8915, without the leading ordered
/// section and equalParent flag since comparisons of cursor positions are cheap.
abstract class BasicCollectionMergeCursor<T, C extends BasicCursor<T>> implements BasicCursor<T>
{
    final Trie.CollectionMergeResolver<T> resolver;

    /// The smallest cursor, tracked separately to improve performance in single-source sections of the trie.
    C head;

    /// Binary heap of the remaining cursors. The smallest element is at position 0.
    /// Every element `i` is smaller than or equal to its two children, i.e.
    /// ```heap[i] <= heap[i*2 + 1] && heap[i] <= heap[i*2 + 2]```
    final C[] heap;

    /// A list used to collect contents during [#content()] calls.
    final List<T> contents;
    /// Whether content has already been collected for this position.
    boolean contentCollected;
    /// The collected content.
    T collectedContent;

    long currentPosition;

    /// @param inputs the sources of the merge, of which there must be at least two
    /// @param extractor makes the cursor to merge from each of the inputs
    <I> BasicCollectionMergeCursor(Trie.CollectionMergeResolver<T> resolver,
                                   Collection<I> inputs,
                                   IntFunction<C[]> cursorArrayConstructor,
                                   Function<I, C> extractor)
    {
        this.resolver = resolver;
        int count = inputs.size();
        // Get cursors for all inputs. Put one of them in head and the rest in the heap.
        heap = cursorArrayConstructor.apply(count - 1);
        contents = new ArrayList<>(count);
        int i = -1;
        for (I src : inputs)
        {
            C cursor = extractor.apply(src);
            cursor.assertFresh();
            if (i >= 0)
                heap[i] = cursor;
            else
                head = cursor;
            ++i;
        }

        // Initialize currentPosition since encodedPosition() now returns it directly
        collectAndCachePositionFlags();
    }

    @Override
    public void close()
    {
        applyToAllSources(BasicCursor::close);
    }

    /// Interface for internal operations that can be applied to selected top elements of the heap.
    interface HeapOp<T, C extends BasicCursor<T>>
    {
        void apply(BasicCollectionMergeCursor<T, C> self, C cursor, int index);

        default boolean shouldContinueWithChild(BasicCollectionMergeCursor<T, C> self, C child, C head)
        {
            return equalCursor(child, head);
        }
    }

    /// Interface for non-interfering operations that can be applied to the source cursors.
    interface SourceOp<T, C extends BasicCursor<T>> extends HeapOp<T, C>
    {
        void apply(C cursor);

        default void apply(BasicCollectionMergeCursor<T, C> self, C cursor, int index)
        {
            apply(cursor);
        }
    }

    /// Apply a non-interfering operation, i.e. one that does not change the cursor state, to the head and all inputs
    /// in the heap that satisfy the [SourceOp#shouldContinueWithChild] condition (by default, being equal to the head).
    /// For interfering operations like advancing the cursors, use [#advanceSelectedAndRestoreHeap(AdvancingHeapOp)].
    void applyToSelectedSources(SourceOp<T, C> action)
    {
        action.apply(head);
        applyToSelectedElementsInHeap(action, 0);
    }

    /// Apply a non-interfering operation, i.e. one that does not change the cursor state, to the head and all inputs
    /// in the heap.
    void applyToAllSources(SourceOp<T, C> action)
    {
        action.apply(head);
        for (int i = 0; i < heap.length; i++)
            action.apply(heap[i]);
    }

    /// Interface for internal advancing operations that can be applied to the heap cursors. This interface provides
    /// the code to restore the heap structure after advancing the cursors.
    interface AdvancingHeapOp<T, C extends BasicCursor<T>> extends HeapOp<T, C>
    {
        void apply(C cursor);

        default void apply(BasicCollectionMergeCursor<T, C> self, C cursor, int index)
        {
            // Apply the operation, which should advance the position of the element.
            apply(cursor);

            // This method is called on the back path of the recursion. At this point the heaps at both children are
            // advanced and well-formed.
            // Place current node in its proper position.
            self.heapifyDown(cursor, index);
            // The heap rooted at index is now advanced and well-formed.
        }
    }


    /// Advance the state of all inputs in the heap that satisfy the [SourceOp#shouldContinueWithChild] condition
    /// (by default, being equal to the head) and restore the heap invariant.
    ///
    /// Note that this does not apply the operation to [#head].
    void advanceSelectedAndRestoreHeap(AdvancingHeapOp<T, C> action)
    {
        applyToSelectedElementsInHeap(action, 0);
    }

    /// Apply an operation to all elements on the heap that satisfy, recursively through the heap hierarchy, the
    /// `shouldContinueWithChild` condition (being equal to the head by default). Descends recursively in the
    /// heap structure to all selected children and applies the operation on the way back.
    ///
    /// This operation can be something that does not change the cursor state (see [#content]) or an operation
    /// that advances the cursor to a new state, wrapped in a [AdvancingHeapOp] ([#advance] or
    /// [CollectionMergeCursor#skipTo]). The latter interface takes care of pushing elements down in the heap after
    /// advancing and restores the subheap state on return from each level of the recursion.
    void applyToSelectedElementsInHeap(HeapOp<T, C> action, int index)
    {
        if (index >= heap.length)
            return;
        C item = heap[index];
        if (!action.shouldContinueWithChild(this, item, head))
            return;

        // If the children are at the same position, they also need advancing and their subheap
        // invariant to be restored.
        applyToSelectedElementsInHeap(action, index * 2 + 1);
        applyToSelectedElementsInHeap(action, index * 2 + 2);

        // Apply the action. This is done on the reverse direction to give the action a chance to form proper
        // subheaps and combine them on processing the parent.
        action.apply(this, item, index);
    }

    long collectFlagsMask()
    {
        return Cursor.MAY_HAVE_CONTENT_BIT;
    }

    /// Called after the current position flags have been collected and cached.
    /// Override in subclasses to adjust the cached flags.
    /// The base implementation does nothing.
    /// Returns the updated currentPosition.
    long adjustFlags()
    {
        return currentPosition;
    }

    /// Collects and caches the current position by unioning flags from all cursors at the same position.
    /// This is called after advancing to ensure the position is always up-to-date.
    private long collectAndCachePositionFlags()
    {
        long pos = head.encodedPosition();
        // The mask can depend on the position (e.g. on whether it is under a deletion branch), and must be the one
        // for the position that the cursors have moved to.
        currentPosition = pos;
        if (Cursor.isExhausted(pos) || !branchHasMultipleSources())
            return adjustFlags();

        long mask = collectFlagsMask();
        if ((pos & mask) == mask)
            return adjustFlags();

        // Walk the heap to collect flags from all equal cursors, stopping early if all flags are collected
        applyToSelectedElementsInHeap(FLAG_COLLECTOR, 0);

        // Position bits must match for all selected cursors, so we don't need unionFlags
        return adjustFlags();
    }

    /// HeapOp to collect flags from heap cursors, with early termination when all flags are collected
    private static class FlagCollector<T, C extends BasicCursor<T>> implements HeapOp<T, C>
    {
        @Override
        public void apply(BasicCollectionMergeCursor<T, C> self, C cursor, int index)
        {
            self.currentPosition |= cursor.encodedPosition();
        }

        @Override
        public boolean shouldContinueWithChild(BasicCollectionMergeCursor<T, C> self, C child, C head)
        {
            long mask = self.collectFlagsMask();
            // Continue only if equal AND at least one flag in the mask is not yet collected in self.currentPosition.
            return equalCursor(child, head) && (self.currentPosition & mask) != mask;
        }
    }

    @SuppressWarnings("rawtypes")
    private static final HeapOp FLAG_COLLECTOR = new FlagCollector();

    /// Push the given state down in the heap from the given index until it finds its proper place among
    /// the subheap rooted at that position.
    private void heapifyDown(C item, int index)
    {
        while (true)
        {
            int next = index * 2 + 1;
            if (next >= heap.length)
                break;
            // Select the smaller of the two children to push down to.
            if (next + 1 < heap.length && greaterCursor(heap[next], heap[next + 1]))
                ++next;
            // If the child is greater or equal, the invariant has been restored.
            if (!greaterCursor(item, heap[next]))
                break;
            heap[index] = heap[next];
            index = next;
        }
        heap[index] = item;
    }

    /// Check if the head is greater than the top element in the heap, and if so, swap them and push down the new
    /// top until its proper place.
    ///
    /// @param headPosition the position of the head cursor (as returned by e.g. advance).
    /// @return the new head element's position
    long maybeSwapHead(long headPosition)
    {
        long heap0Position = heap[0].encodedPosition();
        long cmp = Cursor.compare(headPosition, heap0Position);
        if (cmp < 0)
        {
            currentPosition = headPosition;
            return adjustFlags();   // head is still smallest
        }

        if (cmp > 0)
        {
            // otherwise we need to swap heap and heap[0]
            C newHeap0 = head;
            head = heap[0];
            heapifyDown(newHeap0, 0);
        }
        return collectAndCachePositionFlags();
    }

    boolean branchHasMultipleSources()
    {
        return equalCursor(heap[0], head);
    }

    boolean isExhausted()
    {
        return Cursor.isExhausted(head.encodedPosition());
    }

    @Override
    public long advance()
    {
        contentCollected = false;
        return doAdvance();
    }

    private long doAdvance()
    {
        advanceSelectedAndRestoreHeap(BasicCursor::advance);
        return maybeSwapHead(head.advance());
    }

    @Override
    public long advanceMultiple(TransitionsReceiver receiver)
    {
        contentCollected = false;
        // If the current position is present in just one cursor, we can safely descend multiple levels within
        // its branch as no one of the other tries has content for it.
        if (branchHasMultipleSources())
            return doAdvance();   // More than one source at current position, do single-step advance.

        // If there are no children, i.e. the cursor ascends, we have to check if it's become larger than some
        // other candidate.
        return maybeSwapHead(head.advanceMultiple(receiver));
    }

    @Override
    public OnDiskCursor<?> storedBranch()
    {
        // The other sources are at later positions if they are not at this one, and then have nothing below it.
        return branchHasMultipleSources() ? null : head.storedBranch();
    }

    @Override
    public long skipBranch()
    {
        if (branchHasMultipleSources())
            throw new UnsupportedOperationException();
        contentCollected = false;
        return maybeSwapHead(head.skipBranch());
    }

    /// Where [#storedSources] collects what the sources give, and how many they have given, -1 once one of them
    /// has given nothing.
    private OnDiskCursor<?>[] storedCollected;
    private int storedCount;

    private final SourceOp<T, C> collectStored = cursor ->
    {
        if (storedCount < 0)
            return;
        int given = cursor.storedSources(storedCollected, storedCount);
        storedCount = given < 0 ? -1 : storedCount + given;
    };

    @Override
    public int storedSources(OnDiskCursor<?>[] sources, int offset)
    {
        // What is below the position is the union of what the sources that are at it have there: the others are at
        // later positions. The content of what only one of them has is that source's.
        storedCollected = sources;
        storedCount = offset;
        applyToSelectedSources(collectStored);
        storedCollected = null;
        return storedCount < 0 ? -1 : storedCount - offset;
    }

    // What the consumer has kept of the children of the current position, for the sources that are told so.
    private long kept0, kept1, kept2, kept3;
    private boolean anyWritten;
    private final SourceOp<T, C> tellTaken = cursor -> cursor.storedChildrenTaken(kept0, kept1, kept2, kept3, anyWritten);

    @Override
    public void storedChildrenTaken(long kept0, long kept1, long kept2, long kept3, boolean anyWritten)
    {
        // The sources that are at the position are the stored tries that the children were taken from, and each of
        // them leaves out what was taken of its own children: this cursor is not shown them.
        this.kept0 = kept0;
        this.kept1 = kept1;
        this.kept2 = kept2;
        this.kept3 = kept3;
        this.anyWritten = anyWritten;
        applyToSelectedSources(tellTaken);
    }

    @Override
    public long encodedPosition()
    {
        return currentPosition;
    }

    @Override
    public ByteComparable.Version byteComparableVersion()
    {
        return head.byteComparableVersion();
    }

    T maybeCollectContent()
    {
        if (!contentCollected)
        {
            collectedContent = isExhausted() ? null : collectContent();
            contentCollected = true;
        }
        return collectedContent;
    }

    T collectContent()
    {
        applyToSelectedSources(this::collectContent);
        return resolveContent();
    }

    T resolveContent()
    {
        T toReturn;
        switch (contents.size())
        {
            case 0:
                toReturn = null;
                break;
            case 1:
                toReturn = contents.get(0);
                break;
            default:
                toReturn = resolver.resolve(contents);
                break;
        }
        contents.clear();
        return toReturn;
    }

    void collectContent(C item)
    {
        T itemContent = getContent(item);
        if (itemContent != null)
            contents.add(itemContent);
    }

    abstract T getContent(C item);

    /// Compare the positions of two cursors. One is before the other when
    /// - its depth is greater, or
    /// - its depth is equal, and the incoming transition is smaller.
    static <T> boolean greaterCursor(BasicCursor<T> c1, BasicCursor<T> c2)
    {
        return Cursor.compare(c1.encodedPosition(), c2.encodedPosition()) > 0;
    }

    static <T> boolean equalCursor(BasicCursor<T> c1, BasicCursor<T> c2)
    {
        return Cursor.compare(c1.encodedPosition(), c2.encodedPosition()) == 0;
    }

    /// Collection merge of basic deletion-aware cursors.
    ///
    /// The merge of full deletion-aware cursors ([CollectionMergeCursor.DeletionAware]) has to combine the deletion
    /// branches of its sources into one that it walks in step with the live data, to apply the deletions of each
    /// source to the data of the others, and which a consumer of the merge that wants the deletions then walks
    /// again. Basic cursors present the deletions together with the live data, which lets this merge do all of it in
    /// one walk of each source: it tracks the deletion of each source that covers the current position, and combines
    /// them when it needs the deletion that applies there.
    ///
    /// The merged cursor has a deletion boundary where at least one of the sources has one and the combination of the
    /// states of all sources (the boundary of a source that has one, the covering deletion of the others) is still a
    /// boundary. Live content is given to the deleter with that combination whenever a source other than its own can
    /// have a say in it. Deletion branch roots are marked where the sources mark them; such a position can thus be
    /// below another, which consumers are prepared for (see [BasicDeletionAwareCursor]).
    static class DeletionAware<T, D extends RangeState<D>>
    extends BasicCollectionMergeCursor<T, DeletionAware.Source<T, D>>
    implements BasicDeletionAwareCursor<T, D>
    {
        private static final long FLAGS = Cursor.MAY_HAVE_CONTENT_BIT | Cursor.MAY_HAVE_DELETION_BIT | Cursor.MAY_HAVE_DELETION_BRANCH_BIT;

        /// A source of the merge, with what the merge tracks for it.
        static final class Source<T, D extends RangeState<D>> implements BasicDeletionAwareCursor<T, D>
        {
            final BasicDeletionAwareCursor<T, D> cursor;
            /// The position of the cursor, kept here to compare the sources without asking them.
            long position;
            /// The deletion of this source that applies to the positions that follow the last boundary it has
            /// presented before the current position, i.e. to the current position if the source is not there or has
            /// no boundary there. Null if there is none.
            D covering;
            /// The boundary of this source at its current position. Only meaningful if [#boundaryFetched].
            private D boundary;
            private boolean boundaryFetched;

            Source(BasicDeletionAwareCursor<T, D> cursor)
            {
                this.cursor = cursor;
                this.position = cursor.getPositionAndAssertFresh();
            }

            @Override
            public long encodedPosition()
            {
                return position;
            }

            @Override
            public T content()
            {
                return BasicCursor.content(cursor, position);
            }

            @Override
            public D deletion()
            {
                if (!boundaryFetched)
                {
                    boundary = BasicDeletionAwareCursor.deletion(cursor, position);
                    boundaryFetched = true;
                }
                return boundary;
            }

            @Override
            public ByteComparable.Version byteComparableVersion()
            {
                return cursor.byteComparableVersion();
            }

            @Override
            public long advance()
            {
                boundaryFetched = false;
                return position = cursor.advance();
            }

            @Override
            public long advanceMultiple(TransitionsReceiver receiver)
            {
                boundaryFetched = false;
                return position = cursor.advanceMultiple(receiver);
            }

            @Override
            public OnDiskCursor<?> storedBranch()
            {
                return cursor.storedBranch();
            }

            @Override
            public long skipBranch()
            {
                boundaryFetched = false;
                return position = cursor.skipBranch();
            }

            @Override
            public int storedSources(OnDiskCursor<?>[] sources, int offset)
            {
                return cursor.storedSources(sources, offset);
            }

            @Override
            public void storedChildrenTaken(long kept0, long kept1, long kept2, long kept3, boolean anyWritten)
            {
                cursor.storedChildrenTaken(kept0, kept1, kept2, kept3, anyWritten);
            }

            @Override
            public long skipPosition(boolean anyWritten)
            {
                boundaryFetched = false;
                return position = cursor.skipPosition(anyWritten);
            }

            @Override
            public void close()
            {
                cursor.close();
            }
        }

        final Trie.CollectionMergeResolver<D> deletionResolver;
        final BiFunction<D, T, T> deleter;

        /// A list used to collect the states of the sources to combine.
        private final List<D> states;
        /// The number of sources that have a covering deletion.
        private int coveringCount;
        /// The combination of the covering deletions of all sources. Only meaningful if [#mergedCoveringValid].
        private D mergedCovering;
        private boolean mergedCoveringValid;
        /// The combination of the states of all sources at the current position, which is a boundary, a covering
        /// deletion or null. Only meaningful if [#stateCollected].
        private D state;
        private boolean stateCollected;

        // The operations on the sources, made once.
        private final SourceOp<T, Source<T, D>> leaveBoundary = this::leaveBoundary;
        private final SourceOp<T, Source<T, D>> collectBoundary = this::collectBoundary;
        private final SourceOp<T, Source<T, D>> collectBoundaryOrCovering = this::collectBoundaryOrCovering;
        private final SourceOp<T, Source<T, D>> collectCovering = this::collectCovering;

        /// @param liveResolver resolver for the live content that more than one source has for a position
        /// @param deletionResolver resolver for the deletion states of the sources that apply to a position, of
        ///                         which at least one is a boundary unless all are covering deletions
        /// @param deleter function that applies a deletion state to live content
        /// @param inputs the sources of the merge, of which there must be at least two
        /// @param extractor makes the cursor to merge from each of the inputs
        @SuppressWarnings("unchecked")
        <I> DeletionAware(Trie.CollectionMergeResolver<T> liveResolver,
                          Trie.CollectionMergeResolver<D> deletionResolver,
                          BiFunction<D, T, T> deleter,
                          Collection<I> inputs,
                          Function<I, BasicDeletionAwareCursor<T, D>> extractor)
        {
            super(liveResolver, inputs, Source[]::new, input -> new Source<>(extractor.apply(input)));
            this.deletionResolver = deletionResolver;
            this.deleter = deleter;
            this.states = new ArrayList<>(inputs.size());
        }

        @Override
        long collectFlagsMask()
        {
            return FLAGS;
        }

        @Override
        public long advance()
        {
            leavePosition();
            return super.advance();
        }

        @Override
        public long advanceMultiple(TransitionsReceiver receiver)
        {
            leavePosition();
            return super.advanceMultiple(receiver);
        }

        @Override
        public OnDiskCursor<?> storedBranch()
        {
            // A deletion of another source that covers the position applies to what its branch has. One of the same source
            // does not, and is not changed by the branch: a source only has one to give where the deletions in it, and one at
            // the position itself, are the whole deletion branch of the position.
            return coveringCount == 0 || coveringCount == 1 && head.covering != null ? super.storedBranch() : null;
        }

        @Override
        public long skipBranch()
        {
            // A deletion at the position is part of the branch, see storedBranch, and applies to nothing after it. The one
            // that covers the position also covers what follows.
            stateCollected = false;
            state = null;
            return super.skipBranch();
        }

        @Override
        public int storedSources(OnDiskCursor<?>[] sources, int offset)
        {
            // As for a branch that one source has: nothing of another source may cover what is below the position,
            // and a deletion at the position makes what follows it something that only a walk can tell.
            return coveringCount == 0 && (currentPosition & Cursor.MAY_HAVE_DELETION_BIT) == 0 ? super.storedSources(sources, offset) : -1;
        }

        /// Where [#storedUnits] collects what the sources have, null once one of them has nothing that could be added.
        private StoredUnits collectedUnits;
        private final SourceOp<T, Source<T, D>> collectUnits = new SourceOp<>()
        {
            @Override
            public void apply(Source<T, D> source)
            {
                if (collectedUnits == null)
                    return;
                boolean isAtPosition = isAtCurrentPosition(source);
                if (!isAtPosition && source.covering == null && !hasOnlyReturnPath(source))
                    return;
                // A deletion that a source only has on the return path of the position is not in anything that it could add.
                if (!isAtPosition && hasOnlyReturnPath(source)
                    || !source.cursor.storedUnits(collectedUnits, isAtPosition, source.covering))
                    collectedUnits = null;
            }

            private boolean hasOnlyReturnPath(Source<T, D> source)
            {
                return Cursor.compare(source.position, Cursor.returnPathOf(currentPosition)) == 0;
            }

            @Override
            public boolean shouldContinueWithChild(BasicCollectionMergeCursor<T, Source<T, D>> self, Source<T, D> child, Source<T, D> head)
            {
                return Cursor.compare(child.position, Cursor.returnPathOf(head.position)) <= 0;
            }
        };

        @Override
        public boolean storedUnits(StoredUnits units)
        {
            collectedUnits = units;
            if (coveringCount == 0)
                applyToSelectedSources(collectUnits);
            else
                applyToAllSources(collectUnits);
            boolean collected = collectedUnits != null;
            collectedUnits = null;
            return collected;
        }

        /// Whether the consumer has written anything for the position that is skipped, for the sources that are told so.
        private boolean skippedWritten;
        private final AdvancingHeapOp<T, Source<T, D>> skipPosition = source -> source.skipPosition(skippedWritten);

        @Override
        public long skipPosition(boolean anyWritten)
        {
            // The deletions that cover the position also cover what follows.
            stateCollected = false;
            state = null;
            contentCollected = false;
            skippedWritten = anyWritten;
            advanceSelectedAndRestoreHeap(skipPosition);
            return maybeSwapHead(head.skipPosition(anyWritten));
        }

        /// The boundaries at the position that the walk is leaving determine the deletions that cover what follows.
        private void leavePosition()
        {
            stateCollected = false;
            state = null;
            if ((currentPosition & Cursor.MAY_HAVE_DELETION_BIT) != 0)
                applyToSelectedSources(leaveBoundary);
        }

        private void leaveBoundary(Source<T, D> source)
        {
            D boundary = source.deletion();
            if (boundary == null)
                return;

            D covering = boundary.succedingState(Direction.FORWARD);
            // Compared by identity: states that are equal can still differ in something that matters to the resolver.
            if (covering == source.covering)
                return;

            if (source.covering == null)
                ++coveringCount;
            else if (covering == null)
                --coveringCount;
            source.covering = covering;
            mergedCoveringValid = false;
        }

        private boolean isAtCurrentPosition(Source<T, D> source)
        {
            return Cursor.compare(source.position, head.position) == 0;
        }

        /// Returns the combination of the states of all sources at the current position.
        private D state()
        {
            if (!stateCollected)
            {
                state = collectState();
                stateCollected = true;
            }
            return state;
        }

        private D collectState()
        {
            // Without a boundary, the position is in the middle of whatever covers it.
            if ((currentPosition & Cursor.MAY_HAVE_DELETION_BIT) == 0)
                return mergedCovering();

            if (coveringCount > 0)
                applyToAllSources(collectBoundaryOrCovering);
            else if (branchHasMultipleSources())
                applyToSelectedSources(collectBoundary);
            else
                return head.deletion();     // nothing to combine it with
            return resolveStates();
        }

        private D mergedCovering()
        {
            if (coveringCount == 0)
                return null;
            if (!mergedCoveringValid)
            {
                applyToAllSources(collectCovering);
                mergedCovering = resolveStates();
                mergedCoveringValid = true;
            }
            return mergedCovering;
        }

        private void collectBoundary(Source<T, D> source)
        {
            D boundary = source.deletion();
            if (boundary != null)
                states.add(boundary);
        }

        private void collectBoundaryOrCovering(Source<T, D> source)
        {
            D sourceState = isAtCurrentPosition(source) ? source.deletion() : null;
            if (sourceState == null)
                sourceState = source.covering;
            if (sourceState != null)
                states.add(sourceState);
        }

        private void collectCovering(Source<T, D> source)
        {
            if (source.covering != null)
                states.add(source.covering);
        }

        private D resolveStates()
        {
            D resolved;
            switch (states.size())
            {
                case 0:
                    resolved = null;
                    break;
                case 1:
                    resolved = states.get(0);
                    break;
                default:
                    resolved = deletionResolver.resolve(states);
                    break;
            }
            states.clear();
            return resolved;
        }

        @Override
        public D deletion()
        {
            if ((currentPosition & Cursor.MAY_HAVE_DELETION_BIT) == 0)
                return null;
            D resolved = state();
            // The boundaries of a source can be inside a range that another one deletes with something stronger.
            return resolved != null && resolved.isBoundary() ? resolved : null;
        }

        @Override
        public T content()
        {
            return (currentPosition & Cursor.MAY_HAVE_CONTENT_BIT) != 0 ? maybeCollectContent() : null;
        }

        @Override
        T getContent(Source<T, D> item)
        {
            return item.content();
        }

        @Override
        T resolveContent()
        {
            T content = super.resolveContent();
            if (content == null)
                return null;

            // The deletions of a source do not apply to its own content, thus there is nothing to do for a position
            // that only one source has unless another one covers it.
            if (coveringCount == 0 && !branchHasMultipleSources())
                return content;

            D deletion = state();
            return deletion != null ? deleter.apply(deletion, content) : content;
        }
    }
}
