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

import java.io.IOException;
import java.util.Arrays;
import java.util.Comparator;
import java.util.TreeSet;

import org.apache.commons.lang3.ArrayUtils;

import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.utils.Hex;

/// Lays the nodes of a trie out so that they make good use of the pages of the output: a reader that descends through
/// the trie should have to fetch as few pages as possible, so a node and the branch below it should share a page
/// whenever they can.
///
/// To do this, completed nodes are not written but kept in memory as [Buffered] nodes hanging from their parents, for
/// as long as the branch they form is no bigger than a page. When a node completes and the branch below it has
/// outgrown a page, its children are laid out ([#layout]): each child, with all of its branch, is written to the page
/// the output is currently in if it fits in what is left of it, largest first, and the output is padded to the next
/// page when none does. A branch that is written this way is never split across pages. The parent stays in memory with
/// its children's positions, to be packed in turn with its own siblings.
///
/// A node written after its children have been laid out no longer has its first child immediately before it, where
/// the chain, sparse and bitmap node types expect to find it. Such a node is preceded by a relay node (see
/// [OnDiskWriteNodeType.WithRelay]) that gives the position of the first child.
///
/// As the children of a node are in memory when the node is completed, they are always listed and, when written with
/// their node, placed with the first child closest to it ([OnDiskCursor.ChildOrder#FIRST_CLOSEST]), whichever
/// direction the trie is walked in.
///
/// ### Nested tries
///
/// The alternate branch of a node, i.e. the deletion branch of a node of a deletion-aware trie, is treated as one more
/// child of the node: it stays in memory with it, counts towards the size of its branch, is written before the node's
/// other children when the branch is written as a whole, and takes part in the layout when it is not. A deletion
/// branch thus shares a page with the node it belongs to whenever the node's branch fits in one.
///
/// For this the node writer of the nested tries ([#nested]) does not write a trie out when its walk completes, but
/// holds on to its root until [#attachBranch] moves it into a node of the main trie. The nodes of the nested tries
/// are [Buffered] nodes like all others, and everything that sizes, lays out and writes nodes treats them alike: the
/// only thing that differs between the two tries is the type of their content, which a buffered node holds in
/// serialized form. Like any other, a nested trie is laid out while it is being walked if it outgrows a page.
///
/// ### Sizes
///
/// The pointers of a node are stored as distances and take as many bytes as the furthest one needs, so the size of a
/// node that has children or an alternate branch already on disk depends on where the node itself is going to be
/// written. The size of a buffered branch is therefore a function of the position it would start at. This class
/// computes it exactly, by following the steps the write will take, and caches it in each node together with the
/// range of start positions the value holds for ([#sizeAt]); the decisions that determine the encoding of a node are
/// made by the same method ([OnDiskWriteNodeType#selectChildrenType]) for sizing and for writing.
///
/// To know the size of a node's content, it is serialized when the node is completed, and it is the serialized form
/// that is kept in memory until the node is written.
///
/// ### Stored branches
///
/// What a branch is written as depends only on the branch: every pointer in it is a distance to something that was
/// written before, and for a branch that is written as a whole all of that is inside it. Such a branch can thus be
/// taken from another trie in the form that it has there, without being walked: the trie writer hands over its bytes
/// for the node that it is below ([#attachStoredBranch]), which are kept and placed like the children that are
/// buffered, as one piece that is never changed.
///
/// For a reader to know such a branch without reading all of it, every node of which this does not hold is written
/// with something that says so: a relay in the place of its closest child, a span node, or else a scattered marker
/// (see [OnDiskWriteNodeType#SCATTERED_BITS]). These are the nodes that have something below them that is not where
/// one piece would have it, or an alternate branch, or a node with a span node. Where the pieces are is followed
/// together with the sizes of the nodes ([Buffered#pieceStart]): what is written at once is one, and so is what
/// happens to be written in several goes with nothing in between.
///
/// ### Spans
///
/// The branch of a node whose children were laid out is not in one piece: the node is written later than they are,
/// with the siblings that it is packed with, and whatever its siblings wrote in the meantime lies in between. The
/// children themselves are in one place, however: everything that is written from the first time something is
/// written below a node to the end of the node's layout is the branch of one of its children, whatever the order in
/// which their parts were written, and nothing of them is written later. If the writer is made to record spans
/// ([OnDiskNodeWriter.Type#PAGE_AWARE_WITH_SPANS]), it writes the start of this _span_ with such a node, as a span
/// node (see [OnDiskWriteNodeType#writeSpan]); the span ends where the last of the children does.
///
/// A trie writer can then take all that is below a node of another trie by copying its span and listing the
/// children where the copy has them ([#attachStoredSpan]), however large the span is. Only the node itself is made
/// anew: its pointers are distances from where it is written, which is elsewhere here. What is taken this way is a
/// span in this trie too, and is recorded as one.
///
/// A span is only recorded where the above is certain to hold: for a layout that is done when the node is completed
/// and writes all its children (one that is done later, for a node that has outgrown a page, follows what its
/// siblings wrote), and if no nested trie that belongs to a node above was written to the output in between. The
/// writers of nested tries record none. A node without a recorded span, and all that is not below a node with one,
/// can still be taken piece by piece.
///
/// The pieces inside a span were placed to fit the pages of the trie that they were written in. A long span is
/// copied to the same place in a page that it started at, so that this still holds; a short one is not, as that can
/// cost more padding than the span is long, and some of its pieces then cross pages.
///
/// ### Units
///
/// A node that several stored tries have a node for is made of theirs: the children that one of them has are taken
/// as that trie has them, each as the piece that ends with the node of the child ([#attachStoredUnits]). Where
/// these take more than half a page together, the small ones are copied to the output as soon as they are taken, in
/// the order that their source has them in, so that the ones which are next to each other there go in one write;
/// none is made to cross a page. Nothing is kept of such children but where they are, and the node is written when
/// it is completed, after the rest of its children, which are laid out then: with a span node where one can be
/// recorded, by which what was made of the nodes of several tries is taken whole the next time, unless it ends one
/// piece. The others are kept as their bytes and placed like the children that are buffered.
///
/// ### Across pages
///
/// A writer can be made to place nothing to fit a page ([OnDiskNodeWriter.Type#PAGE_STRADDLING_WITH_SPANS]). It
/// keeps and writes the same branches, each as one piece, and holds the nodes above them back in the same way, so
/// what a reader finds close together is the same: the branches that are no bigger than a page, and above them the
/// nodes of every level that their children were written away from. But when the children of a node are laid out
/// they are written one after the other in the order that they are written in with their node, the descending one of
/// their transitions, wherever the pages of the output end, and nothing is padded. What is taken from a stored trie
/// is written where the output is as well.
///
/// The writer then leaves no bytes that are not nodes (a span that it takes from a trie that has some keeps the ones
/// that are inside it), and the children of a node that are written together are next
/// to each other in their order, so that the ones that a later writer takes from between others are few pieces. The
/// price is that a branch which is no bigger than a page can be in two of them: the read of something in its first
/// part then takes both, where it takes one from a writer that keeps branches within pages. The two are always
/// next to each other.
///
/// ### Limits
///
/// A node that is by itself larger than a page (a large payload, or a wide node when pages are small) cannot be kept
/// within one and is written across page boundaries, starting on a new page if that saves crossing one. This is only
/// possible if the positions of the output are continuous across page boundaries: a node is read by stepping
/// backwards from its position, which cannot work over a gap. Plain files satisfy this; an output that does not,
/// like [org.apache.cassandra.io.compress.EncryptedSequentialWriter], cannot hold such a node, and writing one to it
/// fails.
///
/// The choice of what to place in a page is greedy and can waste space when the children of a node are of very
/// different sizes: a child that takes nearly a whole page has to start a new one, and everything that remains of
/// the page it was to follow is padding. A long branch with one small child at each level is the worst case.
///
/// The amount of data held in memory is bounded by the page size: each node on the trie writer's path can hold up to 256
/// completed children and an alternate branch, each forming a branch no bigger than a page.
///
/// Writing and sizing a buffered branch are recursive; to keep the stack they need bounded regardless of the page
/// size and the shape of the trie, a branch whose depth of buffered nodes exceeds [#MAX_BUFFERED_DEPTH] is laid out
/// in the same way as one that has outgrown a page.
public final class OnDiskNodeWriterPageAware<T> extends OnDiskNodeWriter<T>
{
    /// The maximum number of levels of buffered nodes in a branch.
    static final int MAX_BUFFERED_DEPTH = 128;

    private final int maxBytesPerPage;
    /// Whether nothing is placed to fit a page, see "Across pages" in the class documentation.
    private final boolean straddlesPages;
    private final boolean foldChains;
    /// True if this writes tries nested in another, which are not written out when finished, see [#finish].
    private final boolean isNested;
    /// Whether the spans of the nodes whose children are laid out are recorded, see "Spans" in the class
    /// documentation. Nested writers record none.
    private final boolean recordSpans;
    /// The writer that this one is nested in, if it is one and that writer records spans, which the nodes that this
    /// one writes get in the way of.
    private final OnDiskNodeWriterPageAware<?> spanRecorder;
    /// The position that the output was left at when a writer nested in this one last wrote to it.
    private long lastNestedWriteEnd;
    /// Whether the nodes are given the position of the first byte written of their branch, which is what the spans
    /// are made of. The writers of nested tries do too: a nested trie is a part of the branch of its node.
    private final boolean tracksEarliest;

    /// The node last given to [#complete], waiting to be attached to its parent or to be finished as the root. For a
    /// nested writer, this is also where the root of a finished trie waits for [#attachBranch].
    private Buffered lastCompleted;

    /// True if the trie is walked forward, i.e. if the children of a node are attached in ascending order of their
    /// transitions.
    private boolean forwardWalk = false;

    /// Scratch space for putting the children of a node in order, see [PathNode#takeChildren].
    private final Buffered[] childrenByTransition = new Buffered[256];

    // Scratch space for passing the children of a node to the encoders.
    private long[] scratchPositions = new long[4];
    private byte[] scratchTransitions = new byte[4];

    /// A prepared reused TreeSet for ordering nodes in a layout.
    private final TreeSet<Buffered> reusableLayoutSet = new TreeSet<>(LARGEST_LAST);
    /// A node the size of the remaining space in the page, to search the children that fit in it.
    private final Buffered spaceLeft = new Buffered();

    /// Where the content of a completed node is serialized.
    private final DataOutputBuffer scratch = new DataOutputBuffer();

    /// Writes content that is already serialized.
    private static final OnDiskTrieWriter.DataSerializer<byte[]> SERIALIZED = (out, bytes) -> out.write(bytes);

    public OnDiskNodeWriterPageAware(DataOutputPlus out, OnDiskTrieWriter.DataSerializer<T> serializer)
    {
        this(out, serializer, true);
    }

    /// @param foldChains whether to apply the chain folding described in [#complete]. Disabling it makes the node
    ///                   writer produce exactly the nodes [OnDiskNodeWriterImmediate] writes, which the tests use to
    ///                   compare the two.
    OnDiskNodeWriterPageAware(DataOutputPlus out, OnDiskTrieWriter.DataSerializer<T> serializer, boolean foldChains)
    {
        this(out, serializer, foldChains, false, null);
    }

    /// @param recordSpans whether to record the spans of the nodes whose children are laid out
    /// @param nestedIn the writer that this one writes nested tries for, null if it is not a nested one
    OnDiskNodeWriterPageAware(DataOutputPlus out,
                              OnDiskTrieWriter.DataSerializer<T> serializer,
                              boolean foldChains,
                              boolean recordSpans,
                              OnDiskNodeWriterPageAware<?> nestedIn)
    {
        this(out, serializer, foldChains, recordSpans, nestedIn, false);
    }

    /// @param straddlesPages whether nothing is to be placed to fit a page
    OnDiskNodeWriterPageAware(DataOutputPlus out,
                              OnDiskTrieWriter.DataSerializer<T> serializer,
                              boolean foldChains,
                              boolean recordSpans,
                              OnDiskNodeWriterPageAware<?> nestedIn,
                              boolean straddlesPages)
    {
        super(out, serializer);
        this.maxBytesPerPage = out.maxBytesInPage();
        this.straddlesPages = straddlesPages;
        this.foldChains = foldChains;
        this.isNested = nestedIn != null;
        this.recordSpans = recordSpans && nestedIn == null;
        this.spanRecorder = nestedIn != null && nestedIn.recordSpans ? nestedIn : null;
        this.tracksEarliest = this.recordSpans || this.spanRecorder != null;
        spaceLeft.transition = Integer.MAX_VALUE;   // goes after all nodes of the same size in LARGEST_LAST
    }

    /// A node on the trie writer's path, with the children completed below it so far.
    static final class PathNode<T> extends Node<T>
    {
        private static final Buffered[] NO_CHILDREN = new Buffered[0];
        private static final byte[] NO_TRANSITIONS = new byte[0];
        private static final long[] NO_POSITIONS = new long[0];

        /// Grown on demand; a node can have up to 256 children, but the vast majority have very few.
        Buffered[] children = NO_CHILDREN;
        int childCount = 0;
        /// The stored form of the node's children, if they were taken as a stored branch (see
        /// [#attachStoredBranch]); such a node is given no children.
        byte[] storedChildren;
        /// Where the span of the node's children starts in the output, if they were taken as a stored span (see
        /// [#attachStoredSpan]); -1 if not.
        long spanStart = -1;
        /// The children that were written to the output when they were attached, as stored units (see
        /// [#attachStoredUnits]): their transitions, where their branches begin and where they end, in no
        /// particular order. These are not among `children`.
        byte[] writtenTransitions = NO_TRANSITIONS;
        long[] writtenStarts = NO_POSITIONS;
        long[] writtenPositions = NO_POSITIONS;
        int writtenCount;

        void addWritten(int transition, long start, long position)
        {
            if (writtenCount == writtenPositions.length)
            {
                int length = Math.max(16, writtenCount * 2);
                writtenTransitions = Arrays.copyOf(writtenTransitions, length);
                writtenStarts = Arrays.copyOf(writtenStarts, length);
                writtenPositions = Arrays.copyOf(writtenPositions, length);
            }
            writtenTransitions[writtenCount] = (byte) transition;
            writtenStarts[writtenCount] = start;
            writtenPositions[writtenCount++] = position;
        }
        /// The root of the node's alternate branch, null if it has none.
        Buffered alternateBranch;

        /// Whether the children were added in the order of their transitions. The ones that a walk completes
        /// come in that order; the ones taken as stored units can be attached ahead of the ones that precede them.
        boolean inOrder = true;

        void addChild(Buffered child, boolean ascending)
        {
            if (childCount == children.length)
                children = Arrays.copyOf(children, Math.max(4, childCount * 2));
            if (childCount > 0 && (ascending ? children[childCount - 1].transition > child.transition
                                             : children[childCount - 1].transition < child.transition))
                inOrder = false;
            children[childCount++] = child;
        }

        /// Returns the children collected so far in descending order of their transitions, or null if there are none,
        /// and leaves the node without children. `ascending` tells which order they were collected in, if they were
        /// collected in order; `byTransition` has a place for each transition, all empty, for the case that they
        /// were not.
        Buffered[] takeChildren(boolean ascending, Buffered[] byTransition)
        {
            if (childCount == 0)
                return null;
            Buffered[] taken = Arrays.copyOf(children, childCount);
            if (!inOrder)
            {
                for (Buffered child : taken)
                    byTransition[child.transition] = child;
                int index = 0;
                for (int transition = 255; index < childCount; --transition)
                    if (byTransition[transition] != null)
                    {
                        taken[index++] = byTransition[transition];
                        byTransition[transition] = null;
                    }
                inOrder = true;
            }
            else if (ascending)
                ArrayUtils.reverse(taken);
            // clear the used part of the array to avoid retaining the completed branches
            Arrays.fill(children, 0, childCount, null);
            childCount = 0;
            return taken;
        }
    }

    /// A completed node. It is either buffered, in which case it holds everything needed to write it and any of its
    /// children may themselves be buffered or written, or written, in which case only its position remains.
    ///
    /// The nodes of a trie and of the tries nested in it are linked together and handled alike, so this is not tied to
    /// a type of content; a node holds its content as the bytes it is to be written as.
    static final class Buffered
    {
        /// The transition that leads to this node from its parent. Children of a node have distinct transitions; an
        /// alternate branch is given one above them all.
        int transition;
        /// True if the transition from the parent is to be moved to the start of `chain`, see [#complete].
        boolean folded;
        /// The transitions after the parent's that lead to this node, written as chain nodes after it. Null if none.
        byte[] chain;
        /// The children of this node in descending order of their transitions, or null if it has none.
        Buffered[] children;
        /// The children of this node with everything below them in the form that they are to be written in, ending
        /// with the node that lists them, if they were taken as a stored branch. A node has this or `children`.
        byte[] storedChildren;
        /// The root of the alternate branch of this node, or null if it has none.
        Buffered alternateBranch;
        /// The serialized content for the node's two content slots, null where there is none.
        byte[] descentContent;
        byte[] ascentContent;
        /// The size of the payload node the content will be written as, 0 if there is none. This does not include the
        /// pointer to the alternate branch.
        int payloadSize;

        /// The position of the node, i.e. where its serialization ends, or 0 if it has not been written yet.
        long position = 0;

        /// The position of the first byte that was written of the branch rooted at this node, -1 if none was.
        long earliest = -1;
        /// Where the span of the children of this node starts, if they are all written and are known to be in one:
        /// what the output has from there to the end of the last of them is then their branches and nothing else.
        /// -1 if not.
        long spanStart = -1;

        /// The size of what is yet to be written of the branch rooted at this node, i.e. this node and all unwritten
        /// nodes below it, when the first of its bytes is written at any position in `[sizeValidFrom, sizeValidUntil)`.
        /// `sizeValidFrom` appears unnecessary, but we size children in their write order, while layout may move some
        /// ahead, which can result in them becoming smaller.
        long size;
        long sizeValidFrom = 0;
        long sizeValidUntil = Long.MIN_VALUE;
        /// The number of levels of unwritten nodes in the branch. Set together with `size`.
        int depth;
        /// Where the piece of the output begins that has the branch rooted at this node and nothing else, if the
        /// branch is one: i.e. if every node of it is directly preceded by its children, in the order that it lists
        /// them, and none has an alternate branch or a span node. [#NOT_ONE_PIECE] if it is not. For a node that is
        /// not written yet this is set together with `size`, for the position that the size was calculated for, and
        /// is [#OWN_START] if the piece begins with the first byte that is still to be written of the branch.
        long pieceStart = NOT_ONE_PIECE;
        static final long NOT_ONE_PIECE = -1;
        static final long OWN_START = -2;
        /// Whether the node is to be written with a scattered marker, see [#computeSize]. Set together with `size`.
        boolean scattered;

        /// Whether the children of this node are all written. What its size depends on is then the same at every
        /// position, and kept: the positions of the closest child and of the furthest of the others, where the
        /// piece of the children begins if they are one (as `pieceStart`, without regard to where the node is), and
        /// whether any of their branches has an alternate branch.
        boolean childrenWritten;
        long closestChild;
        long furthestChild;
        long childrenPieceStart;
        boolean childrenHaveAlternate;
        /// Whether the branch rooted at this node has an alternate branch in it. Set together with `size`, and kept
        /// when the node is written.
        boolean hasAlternate;

        boolean isWritten()
        {
            return position > 0;
        }

        @Override
        public String toString()
        {
            if (isWritten())
                return String.format("Written at: %x", position);
            String res = String.format("%02x%s ", transition, folded ? "(folded)" : "");
            if (chain != null)
                res += Hex.bytesToHex(chain) + " ";
            if (descentContent != null)
                res += "D[" + Hex.bytesToHex(descentContent) + "] ";
            if (ascentContent != null)
                res += "A[" + Hex.bytesToHex(ascentContent) + "] ";
            if (alternateBranch != null)
                res += String.format("alt: %x ", alternateBranch.position);
            if (children != null)
                for (Buffered child : children)
                    res += String.format("%02x: %x ", child.transition, child.position);
            return res;
        }
    }

    /// The transition given to the alternate branch of a node to place it among the node's children.
    private static final int ALTERNATE_BRANCH_TRANSITION = 256;

    /// Orders the nodes to lay out by size. (Note: we never modify a node or its size while it is in the layout set.)
    /// Siblings of the same size are told apart by their transitions, with the
    /// highest placed last so that it is the first one taken: this is the order in which children are written when
    /// they are not laid out, which puts the earlier children of a node closer to it.
    private static final Comparator<Buffered> LARGEST_LAST = (l, r) ->
    {
        int c = Long.compare(l.size, r.size);
        return c != 0 ? c : Integer.compare(l.transition, r.transition);
    };

    @Override
    Node<T> newNode()
    {
        return new PathNode<>();
    }

    /// Turns the completed path node into a buffered one, and lays its branch out if it has grown too big to be
    /// buffered.
    ///
    /// If the node has a single child that is still buffered and starts with a chain, the transition to that child is
    /// folded into the child's chain. This saves the single-transition chain node that the node would otherwise be
    /// written with, as well as a step for the readers. (See [OnDiskNodeWriterImmediate] for why it does not do the
    /// same.)
    ///
    /// A node that has nothing of its own, i.e. no content and no alternate branch, and a single child that is still
    /// buffered is not a node at all, only a stretch of the path to that child. The trie writer makes one when a
    /// branch that leads to no content is walked after the child (e.g. in an intersection, or a view that drops
    /// content). Such a node is not buffered: the child takes its place, with the transitions that lead to the node
    /// and the one from the node to the child added to the front of its chain. Besides the bytes this saves, it is
    /// what guarantees that a relay never leads to another relay, which readers reject: if the folding above were
    /// applied here and the child then written away from the node, a relay would be all there is to the node, and
    /// thus what a relay in front of the node's parent would lead to.
    @Override
    boolean hasChildren(Node<T> node)
    {
        PathNode<T> pathNode = (PathNode<T>) node;
        return pathNode.childCount > 0 || pathNode.storedChildren != null || pathNode.writtenCount > 0;
    }

    @Override
    int maxStoredBranchLength(OnDiskCursor.ChildOrder childOrder)
    {
        // What is taken is kept in memory and placed like any other branch that fits a page.
        return childOrder == OnDiskCursor.ChildOrder.FIRST_CLOSEST ? maxBytesPerPage : 0;
    }

    @Override
    void attachStoredBranch(Node<T> node, OnDiskCursor<?> source, long start)
    {
        PathNode<T> pathNode = (PathNode<T>) node;
        assert pathNode.childCount == 0 && pathNode.storedChildren == null;
        byte[] stored = new byte[source.storedBranchLength(start)];
        source.copyStoredBranch(start, stored, 0);
        pathNode.storedChildren = stored;
    }

    @Override
    boolean hasBranch(Node<T> node)
    {
        return ((PathNode<T>) node).alternateBranch != null;
    }

    @Override
    boolean takesStoredSpans(OnDiskCursor.ChildOrder childOrder)
    {
        return recordSpans && childOrder == OnDiskCursor.ChildOrder.FIRST_CLOSEST;
    }

    /// The number of pages from which a stored span is placed at the offset in the page that it has in its source,
    /// so that the pieces in it, which were placed to fit the pages there, do not cross pages here. A span that is
    /// shorter is placed where the output is: the pieces in it then cross a page where one happens to end, which
    /// costs a reader of such a piece another page, while what it would take to place the span as it was can be as
    /// much as the span.
    private static final int ALIGNED_SPAN_PAGES = 16;

    private static final byte[] ZEROS = new byte[256];

    @Override
    long attachStoredSpan(Node<T> node, OnDiskCursor<?> source, long[] positions, byte[] transitions, int count) throws IOException
    {
        PathNode<T> pathNode = (PathNode<T>) node;
        assert pathNode.childCount == 0 && pathNode.storedChildren == null && pathNode.spanStart < 0;
        long sourceStart = source.storedSpanStart();
        long sourceEnd = 0;
        for (int i = 0; i < count; ++i)
            sourceEnd = Math.max(sourceEnd, positions[i]);
        long length = sourceEnd - sourceStart;

        if (!straddlesPages && length >= (long) ALIGNED_SPAN_PAGES * maxBytesPerPage)
        {
            int offsetInPage = maxBytesPerPage - out.bytesLeftInPage();
            int padding = Math.floorMod((int) (sourceStart % maxBytesPerPage) - offsetInPage, maxBytesPerPage);
            for (; padding > 0; padding -= Math.min(padding, ZEROS.length))
                out.write(ZEROS, 0, Math.min(padding, ZEROS.length));
        }

        long start = out.position();
        source.copyStored(sourceStart, sourceEnd, out);
        // What is inside the span refers to other parts of it by distances that cross pages.
        if (out.position() - start != length)
            throw new IOException(String.format("A span of %d bytes took %d at position %x. Spans can only be copied to " +
                                                "an output whose positions are continuous across page boundaries.",
                                                length, out.position() - start, start));

        long shift = start - sourceStart;
        // The children are listed starting with the first, and are attached in the order of the walk.
        for (int i = 0; i < count; ++i)
        {
            int index = forwardWalk ? i : count - 1 - i;
            Buffered child = new Buffered();
            child.transition = transitions[index] & 0xFF;
            child.position = positions[index] + shift;
            child.earliest = start;
            pathNode.addChild(child, forwardWalk);
        }
        pathNode.spanStart = start;
        return length;
    }

    @Override
    boolean takesStoredUnits(OnDiskCursor.ChildOrder childOrder)
    {
        return recordSpans && childOrder == OnDiskCursor.ChildOrder.FIRST_CLOSEST;
    }

    /// The largest part of a page that a stored unit can be to be copied to the output as soon as it is taken,
    /// together with the units that follow it in its source. A page takes these in the order that they have there,
    /// and what is left of it when the next one does not fit is padding, which is thus less than this. A larger unit
    /// is kept and placed like the branches that are buffered, among which the page-aware layout finds one that
    /// fits.
    private static final int UNITS_IN_ORDER_PER_PAGE = 8;

    // Scratch space for the units of one call: their order, where they were written, and their copies.
    private int[] unitOrder = new int[16];
    private long[] unitPositions = new long[16];
    private byte[] unitBytes;

    @Override
    boolean storedUnitsGoInPlace(long bytes)
    {
        // Children that take less are, with their node, likely to fit a page, in which the layout keeps them
        // together: what is written here at once is away from its node, which then has to say where it is.
        return bytes > maxBytesPerPage / 2;
    }

    @Override
    byte[] serialized(T content) throws IOException
    {
        return serialize(content);
    }

    /// {@inheritDoc}
    ///
    /// A unit that is held is a node with the unit's bytes in the place of its children. In place, the units that
    /// are small are written in the order that the source has them in, so that the ones that are next to each other
    /// there go in one write, and none of them is made to cross a page: the output is padded when the next one does
    /// not fit what remains of the page. The large ones are held: the layout places them better. (If nothing is
    /// placed to fit pages, all are written, and nothing is padded.) A node that has children written this way gets
    /// the rest of its children written out when it is completed, and a span node.
    @Override
    void attachStoredUnits(Node<T> node, OnDiskCursor<?> source, byte[] transitions, long[] starts, long[] ends, int count, boolean inPlace, byte[] content) throws IOException
    {
        PathNode<T> pathNode = (PathNode<T>) node;
        assert pathNode.storedChildren == null && pathNode.spanStart < 0;
        if (unitOrder.length < count)
        {
            unitOrder = new int[256];
            unitPositions = new long[256];
        }
        long[] positions = unitPositions;
        Arrays.fill(positions, 0, count, 0);
        if (inPlace)
            writeStoredUnits(source, starts, ends, count, content, positions);

        int contentSize = content != null ? OnDiskWriteNodeType.sizePayload(content.length, -1, false, true) : 0;
        for (int i = 0; i < count; ++i)
        {
            int unit = forwardWalk ? i : count - 1 - i;
            int length = (int) (ends[unit] - starts[unit]);
            int transition = transitions[unit] & 0xFF;
            if (positions[unit] > 0)
            {
                pathNode.addWritten(transition, positions[unit] - length - contentSize, positions[unit]);
                continue;
            }

            // The node of the child with all that is below it, in the place of the children of a node that has
            // nothing else, or only the content that the child is given.
            Buffered child = new Buffered();
            child.transition = transition;
            byte[] stored = new byte[length];
            source.copyStoredBytes(starts[unit], ends[unit], stored, 0);
            child.storedChildren = stored;
            child.descentContent = content;
            child.payloadSize = contentSize;
            pathNode.addChild(child, forwardWalk);
        }
    }

    /// {@inheritDoc}
    ///
    /// In place, what follows the first transitions is written in the order of these transitions with the node
    /// that lists them directly after it, all within a page unless nothing is placed to fit pages: the child is then
    /// one piece, and is listed where it is.
    @Override
    void attachStoredChains(Node<T> node, int transition, OnDiskCursor<?>[] sources, long[] starts, long[] ends, int[] heads, int count, boolean inPlace) throws IOException
    {
        PathNode<T> pathNode = (PathNode<T>) node;
        // in descending order of the transitions, which is the order of writing
        if (unitOrder.length < count)
        {
            unitOrder = new int[Math.max(256, count)];
            unitPositions = new long[Math.max(256, count)];
        }
        int[] order = unitOrder;
        for (int i = 0; i < count; ++i)
        {
            int index = i;
            while (index > 0 && (heads[order[index - 1]] & 0xFF) < (heads[i] & 0xFF))
            {
                order[index] = order[index - 1];
                --index;
            }
            order[index] = i;
        }

        // What follows the first transition of each chain is its stored form without that transition and the code
        // of the chain, with the code of the rest of the chain if there is more of it.
        long total = 0;
        for (int i = 0; i < count; ++i)
            total += ends[i] - 2 - starts[i] + (heads[i] >> 8 > 1 ? 1 : 0);
        long afterFirst = total - (ends[order[0]] - 2 - starts[order[0]] + (heads[order[0]] >> 8 > 1 ? 1 : 0));
        OnDiskWriteNodeType listType = OnDiskWriteNodeType.selectChildrenType(afterFirst, count);
        long size = total + listType.sizeChildren(count);

        if (inPlace && (straddlesPages || size <= maxBytesPerPage))
        {
            if (!straddlesPages && size > out.bytesLeftInPage())
                out.padToPageBoundary();
            if (scratchPositions.length < count)
            {
                scratchPositions = new long[Math.max(256, count)];
                scratchTransitions = new byte[Math.max(256, count)];
            }
            long start = out.position();
            for (int i = 0; i < count; ++i)
            {
                int part = order[i];
                int length = heads[part] >> 8;
                sources[part].copyStored(starts[part], ends[part] - 2, out);
                if (length > 1)
                    out.writeByte(OnDiskWriteNodeType.CHAIN_BITS | (length - 2));
                scratchPositions[i] = out.position();
                scratchTransitions[i] = (byte) heads[part];
            }
            listType.writeChildren(out, scratchPositions, scratchTransitions, count, out.position());
            if (out.position() - start != size)
                throw new IOException(String.format("Stored units of %d bytes with their node took %d at position %x", size, out.position() - start, start));
            pathNode.addWritten(transition, start, out.position());
            return;
        }

        Buffered parted = new Buffered();
        parted.transition = transition;
        Buffered[] children = new Buffered[count];
        for (int i = 0; i < count; ++i)
        {
            int part = order[i];
            int length = heads[part] >> 8;
            int bytes = (int) (ends[part] - 2 - starts[part]);
            byte[] stored = new byte[bytes + (length > 1 ? 1 : 0)];
            sources[part].copyStoredBytes(starts[part], ends[part] - 2, stored, 0);
            if (length > 1)
                stored[bytes] = (byte) (OnDiskWriteNodeType.CHAIN_BITS | (length - 2));
            Buffered child = new Buffered();
            child.transition = heads[part] & 0xFF;
            child.storedChildren = stored;
            children[i] = child;
        }
        parted.children = children;
        pathNode.addChild(parted, forwardWalk);
    }

    /// Writes the stored forms of the given units that are small to the output, each followed by a node with the
    /// given content if there is some, and gives the positions where they end up in `positions`, which is left as
    /// it is for the others.
    private void writeStoredUnits(OnDiskCursor<?> source, long[] starts, long[] ends, int count, byte[] content, long[] positions) throws IOException
    {
        int[] order = unitOrder;
        sortByStart(starts, order, count);

        byte[] contentNode = null;
        if (content != null)
        {
            scratch.clear();
            OnDiskWriteNodeType.writePayload(scratch, SERIALIZED, content, null, 0, true);
            contentNode = scratch.toByteArray();
            if (unitBytes == null)
                unitBytes = new byte[maxBytesPerPage];
        }
        int contentSize = contentNode != null ? contentNode.length : 0;
        if (straddlesPages)
        {
            writeStoredUnitsAcrossPages(source, starts, ends, count, contentNode, positions);
            return;
        }
        int inOrderLimit = maxBytesPerPage / UNITS_IN_ORDER_PER_PAGE;
        for (int i = 0; i < count; )
        {
            int unit = order[i];
            long start = starts[unit];
            long end = ends[unit];
            if (end - start + contentSize > inOrderLimit)
            {
                ++i;
                continue;
            }

            int bytesLeft = out.bytesLeftInPage();
            if (end - start + contentSize > bytesLeft)
            {
                out.padToPageBoundary();
                bytesLeft = maxBytesPerPage;
            }
            long destination = out.position();
            if (contentNode == null)
            {
                // The units that follow this one directly in the source and fit the page with it.
                int next = i + 1;
                while (next < count && starts[order[next]] == end && ends[order[next]] - start <= bytesLeft && ends[order[next]] - end <= inOrderLimit)
                    end = ends[order[next++]];
                source.copyStored(start, end, out);
                for (; i < next; ++i)
                    positions[order[i]] = ends[order[i]] + destination - start;
            }
            else
            {
                // The same, with the node of the content after each of them.
                int length = 0;
                while (true)
                {
                    int unitLength = (int) (ends[unit] - starts[unit]);
                    source.copyStoredBytes(starts[unit], ends[unit], unitBytes, length);
                    System.arraycopy(contentNode, 0, unitBytes, length + unitLength, contentSize);
                    length += unitLength + contentSize;
                    positions[unit] = destination + length;
                    if (++i == count)
                        break;
                    unit = order[i];
                    int nextLength = (int) (ends[unit] - starts[unit]) + contentSize;
                    if (nextLength > inOrderLimit || length + nextLength > bytesLeft)
                        break;
                }
                out.write(unitBytes, 0, length);
                end = start + length;
            }
            if (out.position() - destination != end - start)
                throw new IOException(String.format("Stored units of %d bytes took %d at position %x", end - start, out.position() - destination, destination));
        }
    }

    /// Writes the stored forms of the given units to the output in the order given by `unitOrder`, which is the one
    /// that their source has them in, each followed by the given node if there is one: one after the other,
    /// wherever the pages of the output end. The ones that are next to each other in the source go in one write.
    private void writeStoredUnitsAcrossPages(OnDiskCursor<?> source, long[] starts, long[] ends, int count, byte[] contentNode, long[] positions) throws IOException
    {
        int[] order = unitOrder;
        int contentSize = contentNode != null ? contentNode.length : 0;
        for (int i = 0; i < count; )
        {
            int unit = order[i];
            long start = starts[unit];
            long end = ends[unit];
            long destination = out.position();
            long expected;
            if (contentNode == null)
            {
                int next = i + 1;
                while (next < count && starts[order[next]] == end)
                    end = ends[order[next++]];
                source.copyStored(start, end, out);
                for (; i < next; ++i)
                    positions[order[i]] = ends[order[i]] + destination - start;
                expected = end - start;
            }
            else if (end - start + contentSize > unitBytes.length)
            {
                source.copyStored(start, end, out);
                out.write(contentNode);
                positions[unit] = out.position();
                ++i;
                expected = end - start + contentSize;
            }
            else
            {
                // As many as fit the buffer, each with the node of the content after it.
                int length = 0;
                do
                {
                    unit = order[i];
                    int unitLength = (int) (ends[unit] - starts[unit]);
                    if (length + unitLength + contentSize > unitBytes.length)
                        break;
                    source.copyStoredBytes(starts[unit], ends[unit], unitBytes, length);
                    System.arraycopy(contentNode, 0, unitBytes, length + unitLength, contentSize);
                    length += unitLength + contentSize;
                    positions[unit] = destination + length;
                }
                while (++i < count);
                out.write(unitBytes, 0, length);
                expected = length;
            }
            if (out.position() - destination != expected)
                throw new IOException(String.format("Stored units of %d bytes took %d at position %x", expected, out.position() - destination, destination));
        }
    }

    /// Fills `order` with the indexes of the first `count` values in ascending order of the values. The values are
    /// in descending order when they are the units of a node that is stored in one piece, and in no particular
    /// order otherwise.
    private static void sortByStart(long[] values, int[] order, int count)
    {
        boolean descending = true;
        for (int i = 1; i < count && descending; ++i)
            descending = values[i] < values[i - 1];
        if (descending)
        {
            for (int i = 0; i < count; ++i)
                order[i] = count - 1 - i;
            return;
        }
        for (int i = 0; i < count; ++i)
        {
            int index = i;
            long value = values[i];
            while (index > 0 && values[order[index - 1]] > value)
            {
                order[index] = order[index - 1];
                --index;
            }
            order[index] = i;
        }
    }

    @Override
    void complete(Node<T> pathNode, byte[] path, int chainStart, int chainEnd) throws IOException
    {
        PathNode<T> source = (PathNode<T>) pathNode;
        Buffered node = new Buffered();
        node.children = source.takeChildren(forwardWalk, childrenByTransition);
        node.storedChildren = source.storedChildren;
        node.alternateBranch = source.alternateBranch;
        node.descentContent = serialize(source.descentContent);
        node.ascentContent = serialize(source.ascentContent);
        boolean hasChildren = node.children != null || node.storedChildren != null || source.writtenCount > 0;
        node.payloadSize = OnDiskWriteNodeType.sizePayload(node.descentContent != null ? node.descentContent.length : -1,
                                                           node.ascentContent != null ? node.ascentContent.length : -1,
                                                           node.alternateBranch != null,
                                                           hasChildren);
        assert hasChildren || node.payloadSize > 0;
        if (tracksEarliest)
        {
            node.earliest = earliestOfChildren(node);
            // The children of a node that took a stored span are that span.
            node.spanStart = source.spanStart;
            source.spanStart = -1;
        }
        source.storedChildren = null;
        source.alternateBranch = null;
        source.descentContent = null;
        source.ascentContent = null;
        if (source.writtenCount > 0)
        {
            writeWithWrittenChildren(source, node, path, chainStart, chainEnd);
            lastCompleted = node;
            return;
        }

        Buffered onlyBufferedChild = null;
        if (foldChains && node.children != null && node.children.length == 1 && !node.children[0].isWritten())
            onlyBufferedChild = node.children[0];

        if (onlyBufferedChild != null && node.payloadSize == 0)
        {
            // Nothing but a part of the path to the child, which takes the place of the node.
            node = onlyBufferedChild;
            node.chain = joinChains(path, chainStart, chainEnd, node.transition, node.chain);
            invalidateSize(node);
        }
        else
        {
            if (chainEnd > chainStart)
                node.chain = Arrays.copyOfRange(path, chainStart, chainEnd);

            if (onlyBufferedChild != null && OnDiskWriteNodeType.isExpandableChain(onlyBufferedChild.chain))
            {
                onlyBufferedChild.folded = true;
                invalidateSize(onlyBufferedChild);
            }
        }

        sizeAt(node, out.position());
        if (needsLayout(node))
        {
            layout(node, reusableLayoutSet);
            if (recordSpans)
                recordSpan(node);
        }
        else if (recordSpans && node.childrenWritten && node.pieceStart == Buffered.NOT_ONE_PIECE)
        {
            // The children are in the output also where it took no layout to get them there, e.g. below a node whose
            // children were written with it (see writeWithWrittenChildren).
            recordSpan(node);
        }

        lastCompleted = node;
    }

    // Scratch space for the children of a node that is written when it is completed: where the branch of the child
    // with each transition ends and where it begins, and the set of the transitions that it has children for.
    private final long[] positionsByTransition = new long[256];
    private final long[] startsByTransition = new long[256];
    private final long[] presentTransitions = new long[4];

    /// Completes a node some of whose children were written to the output when they were attached, as stored units
    /// ([#attachStoredUnits]): the rest of its children are written out too, and the node itself after them, in
    /// the same page if it fits what is left of it. Nothing is kept of such a node but where it is: its children
    /// are not objects, and there is nothing of it for a layout to place. All of them are in a span, which is
    /// recorded for the node unless it turns out to directly follow them as the end of one piece, or a nested trie
    /// was written to the output among them (see [#recordSpan]); it then has a relay or a scattered marker.
    private void writeWithWrittenChildren(PathNode<T> source, Buffered node, byte[] path, int chainStart, int chainEnd) throws IOException
    {
        assert node.alternateBranch == null && node.storedChildren == null : "Stored units taken for a node with an alternate branch";
        Buffered[] children = node.children;
        layoutChildren(reusableLayoutSet, null, children);

        long[] ends = positionsByTransition;
        long[] starts = startsByTransition;
        long[] present = presentTransitions;
        present[0] = present[1] = present[2] = present[3] = 0;
        int count = source.writtenCount;
        long earliest = Long.MAX_VALUE;
        boolean alternate = false;
        for (int i = 0; i < count; ++i)
        {
            int transition = source.writtenTransitions[i] & 0xFF;
            ends[transition] = source.writtenPositions[i];
            starts[transition] = source.writtenStarts[i];
            present[transition >> 6] |= 1L << transition;
            earliest = Math.min(earliest, source.writtenStarts[i]);
        }
        source.writtenCount = 0;
        if (children != null)
            for (Buffered child : children)
            {
                ends[child.transition] = child.position;
                starts[child.transition] = child.pieceStart;
                present[child.transition >> 6] |= 1L << child.transition;
                if (child.earliest >= 0)
                    earliest = Math.min(earliest, child.earliest);
                alternate |= child.hasAlternate;
                ++count;
            }

        // The children in descending order of their transitions. They are one piece if each of them is one that
        // begins where the one before it in this order ends.
        if (scratchPositions.length < count)
        {
            scratchPositions = new long[256];
            scratchTransitions = new byte[256];
        }
        long[] positions = scratchPositions;
        byte[] transitions = scratchTransitions;
        long furthest = Long.MAX_VALUE;
        long pieceStart = Buffered.NOT_ONE_PIECE;
        boolean onePiece = true;
        int index = 0;
        for (int word = 3; word >= 0; --word)
            for (long left = present[word]; left != 0; )
            {
                int bit = 63 - Long.numberOfLeadingZeros(left);
                left &= ~(1L << bit);
                int transition = word * 64 + bit;
                long start = starts[transition];
                if (start < 0 || index > 0 && start != positions[index - 1])
                    onePiece = false;
                else if (index == 0)
                    pieceStart = start;
                if (index > 0)
                    furthest = Math.min(furthest, positions[index - 1]);
                positions[index] = ends[transition];
                transitions[index++] = (byte) transition;
            }
        if (index != count)
            throw new IllegalStateException("Two children of a node with one transition, at position " + out.position());
        long closest = positions[count - 1];
        int chainSize = chainEnd > chainStart ? OnDiskWriteNodeType.sizeChain(chainEnd - chainStart) : 0;

        boolean padded = false;
        while (true)
        {
            long base = out.position();
            boolean piece = onePiece && closest == base;
            OnDiskWriteNodeType nodeType = OnDiskWriteNodeType.selectChildrenType(base - furthest, base - closest, count, false);
            // What a nested writer wrote in between is not the children's, see recordSpan.
            boolean span = !piece && recordSpans && lastNestedWriteEnd <= earliest;
            boolean marker = !piece && !span && !(nodeType instanceof OnDiskWriteNodeType.WithRelay);
            long size = nodeType.sizeChildren(count) + (span ? OnDiskWriteNodeType.SPAN_SIZE : marker ? 1 : 0) + node.payloadSize + chainSize;
            // The node is kept within a page if it can be, and crosses no more boundaries than it has to if not.
            if (!padded && !straddlesPages && out.bytesLeftInPage() < (size - 1) % maxBytesPerPage + 1)
            {
                out.padToPageBoundary();
                padded = true;
                continue;
            }

            nodeType.writeChildren(out, positions, transitions, count, base);
            if (span)
                OnDiskWriteNodeType.writeSpan(out, earliest, alternate);
            else if (marker)
                out.writeByte(OnDiskWriteNodeType.SCATTERED_BITS);
            if (node.payloadSize > 0)
                OnDiskWriteNodeType.writePayload(out, SERIALIZED, node.descentContent, node.ascentContent, 0, true);
            OnDiskWriteNodeType.writeChain(out, path, chainStart, chainEnd);
            if (out.position() - base != size)
                throw new IOException(String.format("A node expected to take %d bytes at position %x took %d", size, base, out.position() - base));

            node.position = out.position();
            node.pieceStart = piece ? pieceStart : Buffered.NOT_ONE_PIECE;
            node.earliest = earliest;
            node.hasAlternate = alternate;
            node.children = null;
            node.descentContent = null;
            node.ascentContent = null;
            return;
        }
    }

    /// Records the span of a node that has just been completed and laid out, if all its children are now written:
    /// everything that was written while the walk was below the node, the last of which is the last of its
    /// children, is theirs. This only holds for a layout that is done when the node is completed: one that is done
    /// later, for a node that has outgrown a page, comes after what was written for the nodes that followed it.
    ///
    /// What a nested writer wrote since the first byte of the children can be a part of the nested trie of a node
    /// above this one, which is not the children's; no span is recorded then. (What it wrote of a nested trie that
    /// belongs to a node below this one is counted among what was written of the children, like the rest of the
    /// branch of that node.)
    private void recordSpan(Buffered node)
    {
        if (node.isWritten() || node.children == null || node.spanStart >= 0)
            return;
        if (node.alternateBranch != null && !node.alternateBranch.isWritten())
            return;
        for (Buffered child : node.children)
            if (!child.isWritten())
                return;

        long earliest = node.earliest;
        if (earliest < 0 || lastNestedWriteEnd > earliest)
            return;
        node.spanStart = earliest;
        invalidateSize(node);
    }

    /// The position of the first byte written of the branches of the children and the alternate branch of the given
    /// node, -1 if none was.
    private static long earliestOfChildren(Buffered node)
    {
        long earliest = Long.MAX_VALUE;
        Buffered alternateBranch = node.alternateBranch;
        if (alternateBranch != null && alternateBranch.earliest >= 0)
            earliest = alternateBranch.earliest;
        Buffered[] children = node.children;
        if (children != null)
            for (Buffered child : children)
                if (child.earliest >= 0 && child.earliest < earliest)
                    earliest = child.earliest;
        return earliest == Long.MAX_VALUE ? -1 : earliest;
    }

    /// The chain of a child that takes the place of its parent: the transitions `path[chainStart, chainEnd)` that
    /// lead to the parent, the transition from the parent to the child, and the child's own chain, if it has one.
    private static byte[] joinChains(byte[] path, int chainStart, int chainEnd, int transition, byte[] childChain)
    {
        int parentLength = chainEnd - chainStart;
        int childLength = childChain != null ? childChain.length : 0;
        byte[] chain = new byte[parentLength + 1 + childLength];
        System.arraycopy(path, chainStart, chain, 0, parentLength);
        chain[parentLength] = (byte) transition;
        if (childLength > 0)
            System.arraycopy(childChain, 0, chain, parentLength + 1, childLength);
        return chain;
    }

    /// The serialized form of the given content, null if there is none.
    private byte[] serialize(T content) throws IOException
    {
        if (content == null)
            return null;
        scratch.clear();
        serializer.serialize(scratch, content);
        return scratch.toByteArray();
    }

    @Override
    void attachCompleted(Node<T> parent, int transition)
    {
        lastCompleted.transition = transition;
        ((PathNode<T>) parent).addChild(lastCompleted, forwardWalk);
        lastCompleted = null;
    }

    /// Writes what remains of the trie, unless this is a nested writer.
    ///
    /// The root may already have been written when it was completed, if it is larger than a page by itself. Otherwise
    /// what remains of the trie is no bigger than a page, and is kept in one by moving to a new page if it does not fit
    /// the current one, unless nothing is placed to fit pages.
    ///
    /// A nested writer leaves the trie for the node it is going to be attached to, which will place it together with
    /// the rest of its branch.
    @Override
    long finish() throws IOException
    {
        Buffered root = lastCompleted;
        if (isNested)
            return root.position; // 0 if not yet written, a valid position otherwise

        lastCompleted = null;
        int bytesLeft = out.bytesLeftInPage();
        while (!root.isWritten())
        {
            long size = sizeAt(root, out.position());
            if (size <= (straddlesPages ? maxBytesPerPage : bytesLeft))
                writeBranch(root, size, bytesLeft);
            else if (size <= maxBytesPerPage)
            {
                out.padToPageBoundary();
                bytesLeft = maxBytesPerPage;
            }
            else
            {
                // the distances to written nodes have grown with the padding, and with them the root
                layout(root, reusableLayoutSet);
                bytesLeft = out.bytesLeftInPage();
            }
        }
        assert root.position == out.position();
        return root.position;
    }

    @Override
    <B> OnDiskNodeWriter<B> nested(OnDiskTrieWriter.DataSerializer<B> serializer)
    {
        return new OnDiskNodeWriterPageAware<>(out, serializer, foldChains, false, this, straddlesPages);
    }

    @Override
    void attachBranch(Node<T> node, OnDiskNodeWriter<?> nested)
    {
        OnDiskNodeWriterPageAware<?> nestedWriter = (OnDiskNodeWriterPageAware<?>) nested;
        assert nestedWriter.isNested;
        Buffered root = nestedWriter.lastCompleted;
        assert root != null : "No trie to attach";
        nestedWriter.lastCompleted = null;

        PathNode<T> pathNode = (PathNode<T>) node;
        assert pathNode.alternateBranch == null;
        root.transition = ALTERNATE_BRANCH_TRANSITION;
        pathNode.alternateBranch = root;
    }

    @Override
    void reset(Direction walkDirection)
    {
        lastCompleted = null;
        forwardWalk = walkDirection.isForward();
    }

    @Override
    OnDiskCursor.ChildOrder childOrder()
    {
        return OnDiskCursor.ChildOrder.FIRST_CLOSEST;
    }

    // Sizing

    /// The number of bytes that writing the branch rooted at `node` will take if the first of them is written at the
    /// position `start`, where a branch is a node with all of the nodes below it that are still unwritten. This is
    /// what [#writeBranch] writes; it does not include any padding.
    ///
    /// The value is cached in the node for as long as the question is about the same range of positions and nothing
    /// in the branch has been written; code that writes part of a branch must call [#invalidateSize].
    private long sizeAt(Buffered node, long start)
    {
        if (start >= node.sizeValidFrom && start < node.sizeValidUntil)
            return node.size;
        return computeSize(node, start);
    }

    private static void invalidateSize(Buffered node)
    {
        node.sizeValidUntil = Long.MIN_VALUE;
    }

    private boolean needsLayout(Buffered node)
    {
        return node.size > maxBytesPerPage || node.depth > MAX_BUFFERED_DEPTH;
    }

    /// Calculates [#sizeAt] by following what [#writeBranch] does.
    ///
    /// The result holds for the given start position, and remains the same for later start positions for as long as
    /// no pointer in the branch needs a different number of bytes. The distances that grow with the start position
    /// are the ones to nodes that are already written, so a branch that has none and no alternate branches, which is
    /// the case for the vast majority, has a size that is valid everywhere.
    private long computeSize(Buffered node, long start)
    {
        node.size = 0;
        node.sizeValidUntil = Long.MAX_VALUE;
        node.depth = 1;
        node.scattered = false;
        node.hasAlternate = node.alternateBranch != null;
        // Note: this size is probably also valid for earlier positions; in particular, setting `start` here under the
        // sizing call of a node that ends up being larger that the page limit means that the node will likely be
        // re-sized again during the `layout` call.
        // However, the above only happens if there was no previous sizing that would cover the write position, i.e.
        // if the pointer sizes do change, which is not likely to happen that often, especially for a large trie.
        node.sizeValidFrom = start;

        // The alternate branch is written first if it has not been written yet.
        long alternatePos = sizeAlternateBranch(node, start);

        // Unwritten children are written next, in order, with the node that addresses them. The ones taken as a
        // stored branch are the same bytes wherever they are written, and are one piece.
        long childrenStart = Buffered.OWN_START;
        if (node.storedChildren != null)
            node.size += node.storedChildren.length;
        else
        {
            // The children are sized from here, so that a level of nodes takes one call, with little to keep for
            // it: the depth of this recursion is the depth of the branch. What follows finds their sizes in place.
            Buffered[] children = node.children;
            if (children != null && !node.childrenWritten)
            {
                long childStart = start + node.size;
                for (Buffered child : children)
                    if (!child.isWritten())
                        childStart += sizeAt(child, childStart);
            }
            childrenStart = sizeChildren(node, start);
        }

        // A span node comes directly after the node that lists the children. A node that has none is given a
        // scattered marker in its place if its children are not one piece that it ends, unless it has a relay,
        // which says the same (see sizeChildren).
        if (node.spanStart >= 0)
            node.size += OnDiskWriteNodeType.SPAN_SIZE;
        else if (node.scattered)
            node.size += 1;
        // A node that has a span node is not treated as the end of a piece by what is above it, even where its
        // children directly precede it: the readers do not look past a span node to tell.
        node.pieceStart = node.alternateBranch == null && node.spanStart < 0 ? childrenStart : Buffered.NOT_ONE_PIECE;

        // The payload, with the pointer to the alternate branch follows.
        node.size += node.payloadSize + sizeAlternateBranchPointer(node, start, alternatePos);

        // And finally the leading chain.
        if (node.chain != null)
            node.size += OnDiskWriteNodeType.sizeChain(node.chain.length) + (node.folded ? 1 : 0);

        return node.size;
    }

    /// Adds the unwritten children of the node and the node that lists them to its size. Returns where the piece
    /// that has the branches of the children and nothing else begins, as [Buffered#pieceStart] gives it for a
    /// branch, if they are one that the node directly follows: i.e. if each of them is one piece
    /// ([Buffered#pieceStart]) that begins where the child before it in the order of writing ends, and the last of
    /// them ends where the node begins. This is the case when they are all still to be written, and can also be
    /// when some were written earlier. If it is not, and the node will have neither a span node nor a relay to say
    /// so, it is to be given a scattered marker ([OnDiskWriteNodeType#SCATTERED_BITS]), which is noted in the node;
    /// the size of the marker is added by the caller.
    private long sizeChildren(Buffered node, long start)
    {
        Buffered[] children = node.children;
        long piecesStart = Buffered.OWN_START;
        if (node.childrenWritten)
        {
            // What a walk of the children finds is known.
            int count = children.length;
            long base = start + node.size;
            long furthestDelta = base - node.furthestChild;
            long firstDelta = base - node.closestChild;
            OnDiskWriteNodeType nodeType = OnDiskWriteNodeType.selectChildrenType(furthestDelta, firstDelta, count, children[0].folded);
            node.size += nodeType.sizeChildren(count);
            node.sizeValidUntil = Math.min(node.sizeValidUntil, addValidFor(start, nodeType.sizeValidFor(furthestDelta, firstDelta, true)));
            node.hasAlternate |= node.childrenHaveAlternate;
            boolean onePiece = node.childrenPieceStart >= 0 && firstDelta == 0;
            node.scattered = !onePiece && node.spanStart < 0 && !(nodeType instanceof OnDiskWriteNodeType.WithRelay);
            if (!onePiece)
                return Buffered.NOT_ONE_PIECE;
            node.sizeValidUntil = Math.min(node.sizeValidUntil, start + 1);
            return node.childrenPieceStart;
        }
        if (children != null)
        {
            int count = children.length;
            long furthest = Long.MAX_VALUE;
            long first = 0;
            boolean anyWritten = false;
            boolean anyUnwritten = false;
            boolean anyAlternate = false;
            boolean onePiece = true;
            long previousEnd = 0;
            for (int i = 0; i < count; ++i)
            {
                Buffered child = children[i];
                long childPos = child.position;
                long childPiece = child.pieceStart;
                if (childPos <= 0)
                {
                    // The size is one that computeSize has made sure of.
                    long childStart = start + node.size;
                    long childSize = sizeAt(child, childStart);
                    // The child's size holds while the child starts before its limit; it starts `size` bytes after us.
                    node.sizeValidUntil = Math.min(node.sizeValidUntil, child.sizeValidUntil - node.size);
                    node.size += childSize;
                    childPos = start + node.size;
                    node.depth = Math.max(node.depth, child.depth + 1);
                    childPiece = child.pieceStart;
                    if (childPiece == Buffered.OWN_START)
                        childPiece = childStart;
                    anyUnwritten = true;
                }
                else
                    anyWritten = true;

                if (childPiece < 0 || i > 0 && childPiece != previousEnd)
                    onePiece = false;
                else if (i == 0)
                    piecesStart = childPiece;
                previousEnd = childPos;
                anyAlternate |= child.hasAlternate;

                if (i < count - 1)
                    furthest = Math.min(furthest, childPos);
                else
                    first = childPos;
            }

            // Size the node that lists the children.
            long base = start + node.size;
            long furthestDelta = base - furthest;
            long firstDelta = base - first;
            OnDiskWriteNodeType nodeType = OnDiskWriteNodeType.selectChildrenType(furthestDelta, firstDelta, count, children[0].folded);
            node.size += nodeType.sizeChildren(count);
            if (anyWritten)
                node.sizeValidUntil = Math.min(node.sizeValidUntil, addValidFor(start, nodeType.sizeValidFor(furthestDelta, firstDelta, children[count - 1].isWritten())));
            node.hasAlternate |= anyAlternate;
            if (!anyUnwritten)
            {
                node.childrenWritten = true;
                node.closestChild = first;
                node.furthestChild = furthest;
                node.childrenPieceStart = onePiece ? piecesStart : Buffered.NOT_ONE_PIECE;
                node.childrenHaveAlternate = anyAlternate;
            }
            onePiece &= previousEnd == base;
            node.scattered = !onePiece && node.spanStart < 0 && !(nodeType instanceof OnDiskWriteNodeType.WithRelay);
            if (!onePiece)
                return Buffered.NOT_ONE_PIECE;
            // Where children that are already written are, a piece with them is one at this position only.
            if (anyWritten)
                node.sizeValidUntil = Math.min(node.sizeValidUntil, start + 1);
            // Nothing is written of a branch before the first of its children that is not written yet.
            if (piecesStart == start)
                piecesStart = Buffered.OWN_START;
        }
        return piecesStart;
    }

    private long sizeAlternateBranch(Buffered node, long start)
    {
        Buffered alternateBranch = node.alternateBranch;
        if (alternateBranch == null)
            return 0;

        long alternatePos = alternateBranch.position;
        if (alternatePos > 0)
            return alternatePos;

        node.size += sizeAt(alternateBranch, start);
        node.sizeValidUntil = Math.min(node.sizeValidUntil, alternateBranch.sizeValidUntil);
        node.depth = Math.max(node.depth, alternateBranch.depth + 1);
        return start + node.size;
    }

    private static long sizeAlternateBranchPointer(Buffered node, long start, long alternatePos)
    {
        if (alternatePos <= 0)
            return 0;

        // The branch is referenced by its distance from the payload, which is what comes next.
        long delta = start + node.size - alternatePos;
        // If the branch is to be written with us, the distance is the size of what is written between the two and
        // does not change with our position.
        if (node.alternateBranch.isWritten())
            node.sizeValidUntil = Math.min(node.sizeValidUntil, addValidFor(start, delta == 0 ? 1 : positionsWithSameBytes(delta)));
        return OnDiskWriteNodeType.sizeAlternateBranchPointer(delta);
    }

    /// The number of consecutive values, starting with the given one, that need the same number of bytes.
    static long positionsWithSameBytes(long value)
    {
        int bytes = OnDiskBaseTrieWriter.bytesFor(value);
        return bytes == 8 ? Long.MAX_VALUE : (1L << (bytes * 8)) - value;
    }

    /// The end of a range of `sizeValidFor` positions that begins at `start`.
    private static long addValidFor(long start, long validFor)
    {
        return validFor == Long.MAX_VALUE ? Long.MAX_VALUE : start + validFor;
    }

    // Layout

    /// Called for a node whose branch cannot remain buffered as it is. Writes enough of the branch for what remains
    /// of it to be suitable for buffering again: on return the node is either written, or forms with what is still
    /// unwritten below it a branch that is no larger than a page when placed at the current position.
    ///
    /// The alternate branch of the node is laid out together with its children.
    private void layout(Buffered node, TreeSet<Buffered> layoutSetToReuse) throws IOException
    {
        Buffered[] children = node.children;
        Buffered alternateBranch = node.alternateBranch;
        if (children != null || alternateBranch != null)
        {
            // The branch may be too big only because some of the children have themselves outgrown a page, which
            // can happen when the distance to their written descendants has grown since they were buffered. If so,
            // lay those out and see if this is sufficient, to keep as much as possible of the branch together.
            boolean laidOutChild = layoutIfOutgrown(alternateBranch, layoutSetToReuse);
            if (children != null)
                for (Buffered child : children)
                    laidOutChild |= layoutIfOutgrown(child, layoutSetToReuse);

            if (laidOutChild)
            {
                invalidateSize(node);
                if (tracksEarliest)
                    node.earliest = earliestOfChildren(node);
                sizeAt(node, out.position());
                if (!needsLayout(node))
                    return;
            }

            // Write all the children, each with all of its branch as one piece.
            layoutChildren(layoutSetToReuse, alternateBranch, children);
            invalidateSize(node);
        }
        if (tracksEarliest)
            node.earliest = earliestOfChildren(node);

        // With all children placed the node can normally wait to be laid out with its own siblings. If it is larger
        // than a page by itself, there is no point in holding on to it.
        long nodeSize = sizeAt(node, out.position());
        if (nodeSize > maxBytesPerPage)
            writeStartingNewPageIfBetter(node, nodeSize);
    }

    /// Writes the given alternate branch and children of a node, the ones that are still unwritten, each with all of
    /// its branch: into the pages of the output, the largest that fits first, or if nothing is placed to fit pages
    /// one after the other in the order that they are written in with their node, which is the one they are given in.
    private void layoutChildren(TreeSet<Buffered> pending, Buffered alternateBranch, Buffered[] children) throws IOException
    {
        if (straddlesPages)
        {
            // In the order in which they are written when they are written with their node.
            writeAcrossPages(alternateBranch);
            if (children != null)
                for (Buffered child : children)
                    writeAcrossPages(child);
            return;
        }

        if (pending == null)
            pending = new TreeSet<>(LARGEST_LAST);

        queue(pending, alternateBranch);
        if (children != null)
            for (Buffered child : children)
                queue(pending, child);

        while (!pending.isEmpty())
        {
            // Take the largest child that fits what remains of the page. If none does, move to a new page
            // and take the largest of all.
            int bytesLeft = out.bytesLeftInPage();
            spaceLeft.size = bytesLeft;
            Buffered child = pending.floor(spaceLeft);
            if (child == null)
            {
                out.padToPageBoundary();
                bytesLeft = maxBytesPerPage;
                child = pending.last();
            }
            pending.remove(child);

            // The child was sized when it was queued, and that size may no longer hold where we are now.
            long size = sizeAt(child, out.position());
            if (size <= bytesLeft)
                writeBranch(child, size, bytesLeft);
            else
            {
                // If the child has now outgrown a page, lay it out and let what remains of it, if anything,
                // wait its turn with the rest. Otherwise it will have to be tried again in a page with more room.
                if (size > maxBytesPerPage)
                    layout(child, null); // pending is already in use, make a new set
                queue(pending, child);
            }
        }
    }

    /// Writes the branch of the given child at the current position, if it is still unwritten.
    private void writeAcrossPages(Buffered child) throws IOException
    {
        while (child != null && !child.isWritten())
        {
            // A child that has outgrown the size of a branch since it was buffered is laid out first.
            long size = sizeAt(child, out.position());
            if (size > maxBytesPerPage)
                layout(child, null);
            else
                writeBranch(child, size, out.bytesLeftInPage());
        }
    }

    /// Adds the given child to the set of nodes to lay out, if it is still unwritten.
    private void queue(TreeSet<Buffered> pending, Buffered child)
    {
        if (child == null || child.isWritten())
            return;
        sizeAt(child, out.position());
        boolean added = pending.add(child);
        assert added;
    }

    /// Lays out the given child if its branch is larger than a page when placed at the current position.
    private boolean layoutIfOutgrown(Buffered child, TreeSet<Buffered> layoutSetToReuse) throws IOException
    {
        if (child == null || child.isWritten() || sizeAt(child, out.position()) <= maxBytesPerPage)
            return false;
        layout(child, layoutSetToReuse);
        return true;
    }

    /// Writes a node that is larger than a page, with whatever is still unwritten below it. It will have to cross
    /// page boundaries; it is started on a new page if using up the rest of the current one would make it cross one
    /// more boundary than necessary.
    private void writeStartingNewPageIfBetter(Buffered node, long size) throws IOException
    {
        int bytesLeft = out.bytesLeftInPage();
        long inLastPage = (size - 1) % maxBytesPerPage + 1;
        if (!straddlesPages && bytesLeft < inLastPage)
        {
            out.padToPageBoundary();
            bytesLeft = maxBytesPerPage;
            size = sizeAt(node, out.position());
        }
        writeBranch(node, size, bytesLeft);
    }

    // Writing

    /// Writes the branch rooted at the given node at the current position, where `size` is its [#sizeAt] for that
    /// position and `bytesLeft` the space that remains in the page.
    private void writeBranch(Buffered node, long size, int bytesLeft) throws IOException
    {
        long start = out.position();
        writeBranch(node);
        long written = out.position() - start;
        if (node.earliest < 0 || node.earliest > start)
            node.earliest = start;
        if (spanRecorder != null)
            spanRecorder.lastNestedWriteEnd = out.position();
        // What is written within a page must take exactly the size that was calculated for it. What crosses page
        // boundaries, i.e. a node that is larger than a page or anything if nothing is placed to fit pages, can
        // also be off if the output's positions are not continuous there. It cannot be read back then, so do not
        // let it pass.
        if (written != size && size > bytesLeft)
            throw new IOException(String.format("A branch expected to take %d bytes at position %x took %d. " +
                                                "What crosses a page boundary (pages have %d bytes) can only be written " +
                                                "to an output whose positions are continuous across page boundaries.",
                                                size, start, written, maxBytesPerPage));
        assert written == size
            : String.format("Branch expected to take %d bytes at %x took %d", size, start, written);
    }

    /// Writes the alternate branch and all children of the node that are not written yet, recursively and in order,
    /// and then the node itself.
    private void writeBranch(Buffered node) throws IOException
    {
        long start = out.position();
        Buffered alternateBranch = node.alternateBranch;
        if (alternateBranch != null && !alternateBranch.isWritten())
            writeBranch(alternateBranch);

        Buffered[] children = node.children;
        if (children != null)
            for (Buffered child : children)
                if (!child.isWritten())
                    writeBranch(child);

        writeNode(node);
        if (node.pieceStart == Buffered.OWN_START)
            node.pieceStart = start;
    }

    /// Writes a node whose children and alternate branch are all written, and releases everything but its position.
    private void writeNode(Buffered node) throws IOException
    {
        Buffered[] children = node.children;
        boolean hasChildren = children != null || node.storedChildren != null;
        if (node.storedChildren != null)
            out.write(node.storedChildren);
        else if (hasChildren)
        {
            int count = children.length;
            if (scratchPositions.length < count)
            {
                scratchPositions = new long[256];
                scratchTransitions = new byte[256];
            }
            long[] positions = scratchPositions;
            byte[] transitions = scratchTransitions;

            long base = out.position();
            long furthest = Long.MAX_VALUE;
            for (int i = 0; i < count; ++i)
            {
                Buffered child = children[i];
                assert child.isWritten() && child.position <= base;
                positions[i] = child.position;
                transitions[i] = (byte) child.transition;
                if (i < count - 1)
                    furthest = Math.min(furthest, child.position);
            }

            boolean folded = children[0].folded;
            // Nothing is written to list a folded child, so a relay to it must have the payload after it (see complete).
            assert !folded || node.payloadSize > 0 : "Folded the only child of a node without payload";
            OnDiskWriteNodeType nodeType = OnDiskWriteNodeType.selectChildrenType(base - furthest, base - positions[count - 1], count, folded);
            nodeType.writeChildren(out, positions, transitions, count, base);
        }

        if (node.spanStart >= 0)
            OnDiskWriteNodeType.writeSpan(out, node.spanStart, node.hasAlternate);
        else if (node.scattered)
            out.writeByte(OnDiskWriteNodeType.SCATTERED_BITS);

        Buffered alternateBranch = node.alternateBranch;
        assert alternateBranch == null || alternateBranch.isWritten();
        if (node.payloadSize > 0)
            OnDiskWriteNodeType.writePayload(out,
                                             SERIALIZED,
                                             node.descentContent,
                                             node.ascentContent,
                                             alternateBranch != null ? alternateBranch.position : 0,
                                             hasChildren);

        if (node.chain != null)
        {
            if (node.folded)
                OnDiskWriteNodeType.writeChainFolded(out, node.chain, 0, node.chain.length, node.transition);
            else
                OnDiskWriteNodeType.writeChain(out, node.chain, 0, node.chain.length);
        }

        node.position = out.position();
        node.children = null;
        node.storedChildren = null;
        node.alternateBranch = null;
        node.chain = null;
        node.descentContent = null;
        node.ascentContent = null;
    }
}
