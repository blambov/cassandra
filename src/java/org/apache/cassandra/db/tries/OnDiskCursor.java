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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.Arrays;

import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.Rebufferer;
import org.apache.cassandra.io.util.RebuffererFactory;
import org.apache.cassandra.io.util.RebufferingInputStream;
import org.apache.cassandra.utils.FastByteOperations;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.vint.VIntCoding;

public class OnDiskCursor<T> implements Cursor<T>
{
    /// Value returned by node implementations when they don't have further children when
    /// asked to advance or skip. Must compare smaller than valid encoded positions.
    static final long NO_CHILD = Long.MIN_VALUE;

    /// What the two content slots of the nodes of an on-disk trie hold, and on which path of a walk their content is
    /// presented. The readers and the writers are both given it. See [OnDiskTrie.md](./OnDiskTrie.md) for the slots,
    /// and "Stopping on the ascent path" in [Trie.md](./Trie.md) for why only range tries can use both.
    public enum ContentStyle
    {
        /// A plain unordered trie: content in the descent-side slot only, presented on the descent path in both
        /// directions.
        UNORDERED,
        /// A plain ordered trie: content in the descent-side slot only, presented on the descent path in forward walks
        /// and on the return path in reverse ones.
        ORDERED,
        /// A range trie: content in both slots, presented on the path of the slot's name in forward walks and on the
        /// other path in reverse ones.
        RANGE,
        /// The live trie of a deletion-aware trie: unordered content in the descent-side slot, and the pointer to the
        /// node's deletion branch in the ascent-side slot.
        ALTERNATE_BRANCH
    }

    /// Which of a node's children its serialized form places closest to it. That child has the implicit pointer in
    /// chain, sparse and bitmap nodes, and every node lists its children in order going away from it, the pointers of
    /// a dense node included. Like the content style, this is not recorded in the trie: it follows from how the trie
    /// is written (see [OnDiskNodeWriter#childOrder]), and whatever stores the trie must give it to the readers. See
    /// [OnDiskTrie.md](./OnDiskTrie.md).
    public enum ChildOrder
    {
        /// The first child, i.e. the one with the smallest transition, is closest to the node. This is the order
        /// that writing from a reverse walk gives, and the one that the page-aware writer always produces.
        FIRST_CLOSEST,
        /// The last child is closest to the node. This is what the immediate writer produces from a forward walk.
        LAST_CLOSEST;

        /// The direction in which the stored list of a node's children is to be taken to give them in the order of a
        /// walk in the given direction.
        Direction indexDirection(Direction walkDirection)
        {
            return this == FIRST_CLOSEST ? walkDirection : walkDirection.opposite();
        }
    }

    public OnDiskCursor(DataDeserializer<T> deserializer,
                        RebuffererFactory rebuffererFactory,
                        ByteComparable.Version byteComparableVersion,
                        Direction direction,
                        ContentStyle contentStyle,
                        long root)
    {
        this(deserializer, rebuffererFactory, byteComparableVersion, direction, contentStyle, ChildOrder.FIRST_CLOSEST, root);
    }

    public OnDiskCursor(DataDeserializer<T> deserializer,
                        RebuffererFactory rebuffererFactory,
                        ByteComparable.Version byteComparableVersion,
                        Direction direction,
                        ContentStyle contentStyle,
                        ChildOrder childOrder,
                        long root)
    {
        this(deserializer, rebuffererFactory, byteComparableVersion, direction, contentStyle, childOrder, root, null, 0);
    }

    /// A cursor positioned at `root`, which is not the root of everything that its content depends on: `context`
    /// holds, from `contextOffset`, the context that applies to the content at the root (see
    /// [DataDeserializer#contextSize]). A null `context` stands for the root context of the deserializer.
    OnDiskCursor(DataDeserializer<T> deserializer,
                 RebuffererFactory rebuffererFactory,
                 ByteComparable.Version byteComparableVersion,
                 Direction direction,
                 ContentStyle contentStyle,
                 ChildOrder childOrder,
                 long root,
                 long[] context,
                 int contextOffset)
    {
        this(deserializer, rebuffererFactory, byteComparableVersion, direction, contentStyle, childOrder);
        try
        {
            setBaseContext(context, contextOffset);
            descendInto(Cursor.rootPosition(direction), root);
        }
        catch (Throwable t)
        {
            releaseBuffers();
            throw t;
        }
    }

    /// Start at a node given as the pair that identifies it, as [#currentFullNodePostCodePos] and
    /// [#currentFullNodeCode] hold it. Used for tails, whose root can be a position inside a chain node, which has
    /// no code byte of its own in the file.
    public OnDiskCursor(OnDiskCursor<T> source, Direction direction)
    {
        this(source.rdr.deserializer,
             source.rebuffererFactory,
             source.byteComparableVersion,
             direction,
             source.contentStyle,
             source.childOrder);
        // TODO: Think about passing buffers between source and tail.
        try
        {
            // The content at the root of the tail is read again, with the context that the source read it with.
            if (contexts != null)
                setBaseContext(source.contexts, source.contextOffset(source.contextAbovePosition()));
            descendInto(Cursor.rootPosition(direction), source.currentFullNodePostCodePos, source.currentFullNodeCode);
            takeMarkersOf(source);
        }
        catch (Throwable t)
        {
            releaseBuffers();
            throw t;
        }
    }

    /// A cursor that is not yet positioned: for a subclass that descends into its root itself, once the fields its
    /// overrides use are set, or to read nodes that are given to it, as a closed range cursor does in
    /// [OnDiskBaseRangeCursor#getNearestContent]. A subclass must release the buffers with [#releaseBuffers] if the
    /// descent fails, as the constructors above do.
    OnDiskCursor(DataDeserializer<T> deserializer,
                 RebuffererFactory rebuffererFactory,
                 ByteComparable.Version byteComparableVersion,
                 Direction direction,
                 ContentStyle contentStyle,
                 ChildOrder childOrder)
    {
        this.rebuffererFactory = rebuffererFactory;
        this.rebufferer = rebuffererFactory.instantiateRebufferer(false);
        this.currentBH = Rebufferer.EMPTY;
        this.currentBuffer = currentBH.buffer();
        this.currentBufferOffset = 0;
        this.rdr = new SharedStream(deserializer);
        this.byteComparableVersion = byteComparableVersion;
        this.contentStyle = contentStyle;
        this.swapContentSides = (contentStyle == ContentStyle.ORDERED || contentStyle == ContentStyle.RANGE) && !direction.isForward();
        this.childOrder = childOrder;
        this.childIndexDirection = childOrder.indexDirection(direction);
        this.contextSize = deserializer.contextSize();
        this.flatContext = contentStyle == ContentStyle.RANGE;
        this.storedFormat = contentStyle == ContentStyle.UNORDERED || contentStyle == ContentStyle.ALTERNATE_BRANCH
                            ? deserializer.storedFormat()
                            : null;
        if (contextSize > 0)
        {
            // An ordered trie presents the content of a node after its branch when it is walked in reverse, which
            // is too late for the content of the branch.
            if (contentStyle == ContentStyle.ORDERED)
                throw new IllegalArgumentException("Content that depends on the content above it is not supported in ordered tries");
            contexts = new long[(contextSize + 1) * INITIAL_CONTEXT_CAPACITY];
            contexts[0] = -1;
            deserializer.rootContext(contexts, contextOffset(0));
        }
    }

    class SharedStream extends RebufferingInputStream
    {
        final DataDeserializer<T> deserializer;

        protected SharedStream(DataDeserializer<T> deserializer)
        {
            super(currentBuffer);
            this.deserializer = deserializer;
        }

        @Override
        protected void reBuffer() throws IOException
        {
            seekTo(currentBufferOffset + buffer.position());
        }

        private void seekTo(long pos)
        {
            OnDiskCursor.this.seekTo(pos + 1);
            buffer = currentBuffer;
            buffer.position((int) (pos - currentBufferOffset));
        }

        long position()
        {
            return currentBufferOffset + buffer.position();
        }

        /// Drop the reference to the cursor's buffer when the cursor gives it back.
        void releaseBuffer()
        {
            buffer = Rebufferer.EMPTY.buffer();
        }

        public T deserialize(long startPos, int len)
        {
            return deserialize(startPos, len, null, 0);
        }

        /// As above, giving the deserializer the context at `contextOffset` of `context`, unless that is null.
        T deserialize(long startPos, int len, long[] context, int contextOffset)
        {
            seekTo(startPos);
            try
            {
                return context == null ? deserializer.deserialize(this, len)
                                       : deserializer.deserialize(this, len, context, contextOffset);
            }
            catch (IOException e)
            {
                // A rebuffering failure arrives already wrapped, so this is the deserializer rejecting the
                // bytes it was given -- which, for a commit-log record or a message payload, can be corrupt.
                // Present it the way the corruption checks in this class do, as an unchecked wrapper the
                // callers can unwrap back into the IOException it is.
                throw new UncheckedIOException(e);
            }
        }
    }

    public interface DataDeserializer<T> extends OnDiskContentForm
    {
        T deserialize(DataInputPlus rdr, int length) throws IOException;

        /// The size of the context that the content of a trie is read with, in `long`s, if its serialized form
        /// depends on the content above it in the trie, e.g. because values are written as differences from the
        /// ones above. 0, the default, says that it does not, and the methods below are then not used.
        ///
        /// The context is what the closest content above gives to the content below it, and the meaning of its
        /// values is the deserializer's. The cursors keep it for the path that they are on, so that a deserializer
        /// has no state, and pass it on to the cursors of tails. All content of a range trie, a deletion branch
        /// included, is read with the context of the trie's root, which for a deletion branch is the context that
        /// the node it belongs to gives to what is below it; the context of a deserializer of deletions must thus
        /// be of the same size as the one of the live content it is used with, if both have one. (If only the
        /// deletions do, every branch is read with their root context.) Ordered plain tries cannot have such
        /// content. See "Content that depends on the content above it" in [OnDiskTrie.md](./OnDiskTrie.md).
        default int contextSize()
        {
            return 0;
        }

        /// Sets the context for content that has no other content above it: the [#contextSize] values of `context`
        /// from `offset`.
        default void rootContext(long[] context, int offset)
        {
        }

        /// Reads content whose form depends on the content above it. On entry, the [#contextSize] values of `context`
        /// from `offset` are the context that the closest content above gives; on return they must be the context
        /// that this content gives to the content below it, i.e. they are left as they are if it changes nothing.
        /// What is left there is not used when the content is one of a range trie.
        default T deserialize(DataInputPlus rdr, int length, long[] context, int offset) throws IOException
        {
            return deserialize(rdr, length);
        }
    }

    /// The position in the trie of the next byte the reader handed to a [DataDeserializer] reads, for a deserializer
    /// that checks how much of its payload it has read.
    ///
    /// Valid only for the stream this cursor hands a [DataDeserializer], which it casts to the cursor's shared
    /// stream; it exists so that a deserializer can check it consumed exactly the payload length it was given. Any
    /// other stream throws a `ClassCastException`.
    public static long position(DataInputPlus rdr)
    {
        return ((OnDiskCursor<?>.SharedStream) rdr).position();
    }

    final SharedStream rdr;
    /// The trie's buffer source, shared by all its cursors and needed to make further cursors over the same trie.
    final RebuffererFactory rebuffererFactory;
    /// This cursor's own rebufferer, taken from [#rebuffererFactory] on construction and given back on [#close].
    ///
    /// A cursor holds on to the data it was given until it has to move off it, and more than one cursor is live at a
    /// time in normal use: a deletion branch cursor is taken while its parent is still walking, and merges and slices
    /// hold several. The rebufferer a [org.apache.cassandra.io.util.ChunkReader] instantiates owns a single buffer and
    /// hands out duplicates of it, so cursors sharing one would overwrite each other's data as soon as the trie is
    /// longer than a chunk; hence one per cursor.
    ///
    /// A factory that hands itself out -- [org.apache.cassandra.io.util.ByteBufferRebufferer] over a commit-log record
    /// or a message payload -- is shared between readers by design and owns no per-cursor buffer; its `closeReader` is
    /// a no-op, so the same take-and-give-back works for it.
    ///
    /// Null once the cursor has been closed, which is what makes [#close] idempotent.
    Rebufferer rebufferer;
    /// Another one, taken when the first stored span is copied (see [#copyStored]), which reads the file in sequence
    /// and is not to disturb what the walk holds of it. Given back on [#close].
    private Rebufferer copyRebufferer;
    /// A view of the buffer `copyViewOf`, which is one that the walk has held, to give its bytes to an output.
    private ByteBuffer copyView;
    private ByteBuffer copyViewOf;
    final ByteComparable.Version byteComparableVersion;
    final ContentStyle contentStyle;
    final boolean swapContentSides;
    final ChildOrder childOrder;
    /// The direction in which the stored list of a node's children is taken to give them in the order of this
    /// cursor's walk: the child order combined with the direction of the walk (see [ChildOrder#indexDirection]).
    final Direction childIndexDirection;


    Rebufferer.BufferHolder currentBH;
    ByteBuffer currentBuffer;
    long currentBufferOffset;
    /// The buffer that was the current one before the current one, which is kept because walks come back to it: a
    /// node whose children are in other pages is read again after each of them, and so is the page of one child
    /// when the next is in it too.
    private Rebufferer.BufferHolder previousBH = Rebufferer.EMPTY;
    private ByteBuffer previousBuffer = previousBH.buffer();
    private long previousBufferOffset;

    long[] stack = new long[3 * 16];
    int stackLength;

    /// Room for the context at the root, for the one of a node with content below it, and for the scratch entry,
    /// which is all that a cursor over a row takes.
    private static final int INITIAL_CONTEXT_CAPACITY = 3;

    /// The size of the context that content is read with, 0 if it does not depend on the content above it, see
    /// [DataDeserializer#contextSize].
    final int contextSize;
    /// Whether all content is read with the context of the cursor's root, which is the case in range tries.
    final boolean flatContext;
    /// The form in which the content is stored, if the stored branches of the trie can be copied (see
    /// [OnDiskContentForm#storedFormat]). Null if not, which is always the case for the styles in which a position
    /// has content after its branch.
    final Object storedFormat;
    /// The contexts given by the content on the path to the current position, null if there is no context. Each
    /// entry is the depth of the node that gave the context followed by its [#contextSize] values (see
    /// [#contextOffset]). The first one is the context that applies at the root of the cursor, with the depth -1,
    /// and the others are the ones of the nodes with content that the cursor is at or below, in the order of their
    /// depths. One further entry is used as scratch space.
    ///
    /// A cursor that has been closed can still be asked for tails, possibly by several threads, so nothing is
    /// modified to give a tail its context.
    long[] contexts;
    /// The index of the last context.
    int contextTop;

    T content = null;
    OnDiskReadNodeType currentImpl;
    long currentEncodedPosition;
    long postCodePos;
    long nodeImplData;
    int nodeCode;

    /// The node the cursor is positioned on, as the pair that identifies it: the position just after its code byte,
    /// and that code. A chain node steps through its bytes without moving to a new node in the file, so the position
    /// alone does not identify where a tail taken here must start -- the code carries how much of the chain is left.
    /// Both are left alone by [#descendPostPrefix], which moves the implementation on to the node a prefix points to
    /// while the cursor stays on the prefix.
    ///
    /// This is never a relay: relays adjust the full node pos (see [#descendPostRelay]), so that the code
    /// here is always the one that describes the node's content and children.
    long currentFullNodePostCodePos;   // for tails
    int currentFullNodeCode;

    /// Where the span of the children of the node that the cursor is positioned on starts, if the node has a span
    /// node (see [OnDiskWriteNodeType#writeSpan]); -1 if not.
    long spanStart = -1;
    /// Whether that span has an alternate branch in it. Only meaningful if there is a span.
    boolean spanHasAlternate;
    /// Whether the node that the cursor is positioned on has a scattered marker
    /// ([OnDiskWriteNodeType#SCATTERED_BITS]), i.e. whether what is below it is known not to be one piece.
    boolean scattered;

    long descendInto(long encodedPosition, long nodePos)
    {
        return descendInto(encodedPosition, nodePos - 1, readByteBefore(nodePos));
    }

    long descendInto(long encodedPosition, long postCodePos, int nodeCode)
    {
        this.currentFullNodePostCodePos = postCodePos;
        this.currentFullNodeCode = nodeCode;
        this.spanStart = -1;
        this.scattered = false;
        this.content = null;
        // Both flags are set by the node implementation below; until they are, this node is known to have neither
        // content nor a deletion branch.
        this.currentEncodedPosition = encodedPosition & ~(MAY_HAVE_CONTENT_BIT | MAY_HAVE_DELETION_BRANCH_BIT);
        this.postCodePos = postCodePos;
        this.nodeCode = nodeCode;
        this.currentImpl = OnDiskReadNodeType.selectNodeImpl(nodeCode);
        this.currentImpl.load(this); // may modify currentEncodedPosition
        return currentEncodedPosition;
    }

    void descendPostPrefix(long nodePos)
    {
        // leave content, encodedPosition and full node pos and code unchanged
        this.nodeCode = readByteBefore(nodePos);
        this.postCodePos = nodePos - 1;
        this.currentImpl = OnDiskReadNodeType.selectNodeImpl(nodeCode);
        this.currentImpl.load(this); // may modify currentEncodedPosition
    }

    void descendPostRelay(long nodePos)
    {
        // Like the above, but if we are at the full node position, move that one too.
        // Note that we shouldn't adjust content and encodedPosition as this relay
        // may be after the prefix.
        boolean adjustFullPos = postCodePos == currentFullNodePostCodePos;

        this.nodeCode = readByteBefore(nodePos);
        this.postCodePos = nodePos - 1;

        this.currentImpl = OnDiskReadNodeType.selectNodeImpl(nodeCode);
        if (currentImpl == OnDiskReadNodeType.RELAY)
            throw corrupt("relay chain detected from " + (currentFullNodePostCodePos + 1));

        if (adjustFullPos)
        {
            currentFullNodePostCodePos = postCodePos;
            currentFullNodeCode = nodeCode;
        }
        this.currentImpl.load(this); // may modify currentEncodedPosition
    }

    void descendPostPrefixToEmpty()
    {
        this.currentImpl = OnDiskReadNodeType.LEAF;
    }

    /// Takes over what the given cursor, whose position this one has just been placed on as its root, has noted of
    /// the span node or the scattered marker of the node there. If the node has no content, these are where it
    /// starts, and the pair that identifies the node, by which this cursor was placed, is past them.
    private void takeMarkersOf(OnDiskCursor<T> source)
    {
        spanStart = source.spanStart;
        spanHasAlternate = source.spanHasAlternate;
        scattered = source.scattered;
    }

    /// Moves on from a span node or a scattered marker to the node that it precedes, which ends at `nodePos`. Like
    /// a relay, one that is where the full node starts is not what describes the node.
    void descendPostMarker(long nodePos)
    {
        boolean adjustFullPos = postCodePos == currentFullNodePostCodePos;

        this.nodeCode = readByteBefore(nodePos);
        this.postCodePos = nodePos - 1;
        if (nodeCode == OnDiskWriteNodeType.SPAN_BITS || nodeCode == OnDiskWriteNodeType.SCATTERED_BITS)
            throw corrupt("span node or scattered marker after another at " + nodePos);

        if (adjustFullPos)
        {
            currentFullNodePostCodePos = postCodePos;
            currentFullNodeCode = nodeCode;
        }
        this.currentImpl = OnDiskReadNodeType.selectNodeImpl(nodeCode);
        this.currentImpl.load(this); // may modify currentEncodedPosition
    }

    public T content()
    {
        return content;
    }

    @Override
    public long encodedPosition()
    {
        return currentEncodedPosition;
    }

    @Override
    public ByteComparable.Version byteComparableVersion()
    {
        return byteComparableVersion;
    }

    @Override
    public long advance()
    {
        if (keptCount == 0)
            return returnOrAscend(currentImpl.advance(this));
        return skipTaken(atKept() ? toFirstKept() : returnOrAscend(currentImpl.advance(this)));
    }

    private long returnOrAscend(long descend)
    {
        if (descend != NO_CHILD)
            return descend;
        else
            return ascend();
    }

    private long ascend()
    {
        if (stackLength <= 0)
            return exhausted();

        --stackLength;
        currentImpl = loadStackImpl(stackLength);
        return currentImpl.advance(this);
    }

    /// Move to the exhausted position, which [#encodedPosition] must then report like any other position the cursor
    /// returns: the walks that drive several cursors at once read it from there rather than from the return value.
    private long exhausted()
    {
        stackLength = 0;
        content = null;
        return currentEncodedPosition = Cursor.exhaustedPosition(currentEncodedPosition);
    }

    /// Follows the in-memory cursor's `skipTo` (see [InMemoryReadTrie]).
    ///
    /// A node is given only the target's transition, and moves to its first child at or after it. That is the target
    /// or a position after it, except when the target is the return path of the child with that transition: the
    /// return path of a node comes after the node and everything below it, so the descent stops short of the target.
    /// The target is then on the stack if it has return-path content: a node that presents content on its return path
    /// records it, as it is loaded, in a backtrack entry at the depth of its parent (see
    /// [OnDiskReadNodeType#addReturnPathBacktrack]), which is therefore the entry on top of the stack after the
    /// descent, and presents the target. If the node has no such content, the entry on top leads to the first position
    /// after the target.
    @Override
    public long skipTo(long encodedSkipPosition)
    {
        long position = skipToAny(encodedSkipPosition);
        return keptCount == 0 ? position : skipTaken(position);
    }

    /// [#skipTo], without regard to what is not to be presented (see [#storedChildrenTaken]).
    private long skipToAny(long encodedSkipPosition)
    {
        int skipTransition = Cursor.incomingTransition(encodedSkipPosition);
        if (!Cursor.ascended(encodedSkipPosition, currentEncodedPosition))
        {
            // Descent requested. Jump to the given child transition or greater, and backtrack if there's no such.
            long position = currentImpl.skipTo(this, skipTransition);
            if (Cursor.compare(position, encodedSkipPosition) >= 0)
                return position;
            // Either there is no such child (NO_CHILD compares smaller than any valid position), or the target is the
            // return path of the child we descended into, and the entry on top of the stack is the target or the first
            // position after it.
            return ascend();
        }

        // Backtrack until we reach the requested depth. A node can leave more than one entry at the depth of its
        // parent (the parent's remaining children, and the node's own return-path content, whose only child is that
        // return path, at the node's transition), so check each in turn.
        int skipDepth = Cursor.depth(encodedSkipPosition);
        while (--stackLength >= 0)
        {
            int depth = getStackDepth(stackLength);
            if (depth < skipDepth - 1)
            {
                // We ascended above the target depth, we only need to advance.
                currentImpl = loadStackImpl(stackLength);
                return currentImpl.advance(this);
            }

            if (depth == skipDepth - 1)
            {
                currentImpl = loadStackImpl(stackLength);
                long position = currentImpl.skipTo(this, skipTransition);
                if (Cursor.compare(position, encodedSkipPosition) >= 0)
                    return position;
                // We found nothing here, or descended into the child whose return path is the target and which may
                // just have added a backtrack entry for it. The next iteration of the loop will find it.
            }
        }
        return exhausted();
    }

    @Override
    public long advanceMultiple(TransitionsReceiver receiver)
    {
        if (keptCount == 0)
            return returnOrAscend(currentImpl.advanceMultiple(this, receiver));
        return skipTaken(atKept() ? toFirstKept() : returnOrAscend(currentImpl.advanceMultiple(this, receiver)));
    }

    @Override
    public Cursor<T> tailCursor(Direction direction)
    {
        return new OnDiskCursor<>(this, direction);
    }

    // Stored branches

    @Override
    public OnDiskCursor<?> storedBranch()
    {
        return storedFormat != null && currentImpl != OnDiskReadNodeType.LEAF && !Cursor.isExhausted(currentEncodedPosition)
               ? this
               : null;
    }

    @Override
    public long skipBranch()
    {
        // No entry is made for the children of a node until the walk descends into one of them.
        long position = ascend();
        return keptCount == 0 ? position : skipTaken(position);
    }

    /// The depths of the positions on the path of the walk of whose children only some are presented, because the
    /// rest were taken as they are stored ([#storedChildrenTaken]), and for each of them the set of the transitions
    /// of the children that are: four words, with a bit for each transition.
    private int[] keptDepths;
    private long[] keptSets;
    private int keptCount;

    @Override
    public void storedChildrenTaken(long kept0, long kept1, long kept2, long kept3)
    {
        if (keptDepths == null)
        {
            keptDepths = new int[4];
            keptSets = new long[16];
        }
        else if (keptCount == keptDepths.length)
        {
            keptDepths = Arrays.copyOf(keptDepths, keptCount * 2);
            keptSets = Arrays.copyOf(keptSets, keptCount * 8);
        }
        keptDepths[keptCount] = Cursor.depth(currentEncodedPosition);
        int set = keptCount++ * 4;
        keptSets[set] = kept0;
        keptSets[set + 1] = kept1;
        keptSets[set + 2] = kept2;
        keptSets[set + 3] = kept3;
    }

    /// Whether the walk is at the position that the last set of children to present is for, i.e. has not moved
    /// since it was given. (A set is dropped when the walk leaves its position, see [#skipTaken].)
    private boolean atKept()
    {
        return keptDepths[keptCount - 1] == Cursor.depth(currentEncodedPosition);
    }

    /// Moves from the position that the last set is for to the first of its children that is in the set, or past
    /// them all if this trie has none of them.
    private long toFirstKept()
    {
        int first = nextKept(keptCount - 1, 0);
        return first < 256 ? returnOrAscend(currentImpl.skipTo(this, first)) : ascend();
    }

    /// The first transition at or after the given one that is in the set with the given index, 256 if there is
    /// none.
    private int nextKept(int index, int transition)
    {
        int set = index * 4;
        int next = transition;
        long word = keptSets[set + (next >> 6)] & (-1L << next);
        while (word == 0 && (next = (next | 63) + 1) < 256)
            word = keptSets[set + (next >> 6)];
        return word != 0 ? (next & ~63) + Long.numberOfTrailingZeros(word) : 256;
    }

    /// The walk has moved to the given position. If that is a child which is not to be presented, moves on to the
    /// first of its siblings that is, or past them all.
    private long skipTaken(long position)
    {
        while (keptCount > 0)
        {
            int depth = Cursor.depth(position);
            int keptDepth = keptDepths[keptCount - 1];
            if (depth <= keptDepth)
            {
                // the walk has left the position that the set is for
                --keptCount;
                continue;
            }
            if (depth > keptDepth + 1)
                break;

            int transition = Cursor.incomingTransition(position);
            int next = nextKept(keptCount - 1, transition);
            if (next == transition)
                break;
            position = skipToAny(Cursor.positionForSibling(position, next));
        }
        return position;
    }

    @Override
    public int storedSources(OnDiskCursor<?>[] sources, int offset)
    {
        // Children are only left out of a forward walk, see storedChildrenTaken.
        if (storedFormat == null || Cursor.isExhausted(currentEncodedPosition) || Cursor.direction(currentEncodedPosition) != Direction.FORWARD)
            return -1;
        if (currentImpl == OnDiskReadNodeType.LEAF)
            return 0;
        if (offset >= sources.length)
            return -1;
        sources[offset] = this;
        return 1;
    }

    /// The position where the stored form of everything below the current position begins, if that is one piece of
    /// at most `maxLength` bytes that depends on nothing but the context below the position; -1 if not. The piece is
    /// the node that lists the children of the position, with everything below it, without the content at the
    /// position: see [#storedBranchLength] and [#copyStoredBranch]. Only to be called when [#storedBranch] gives
    /// this cursor.
    ///
    /// Whether a node is preceded by all that is below it, as one piece that holds nothing else and no alternate
    /// branch, is something that the node writers record: a node of which this is not the case has a scattered
    /// marker, a span node, or a relay in the place of its closest child (see
    /// [OnDiskWriteNodeType#SCATTERED_BITS]). The piece is thus not read to find where it begins, only the nodes on
    /// the way to the first that was written of it ([OnDiskReadNodeType#pieceStart]).
    ///
    /// A piece is only found if all of it is in the buffer that has its end, which is the case for what a node
    /// writer has placed as a whole: [OnDiskNodeWriterPageAware] does not let it cross pages.
    long storedBranchStart(int maxLength)
    {
        if (scattered || spanStart >= 0)
            return -1;

        // The bytes of the node are the ones before its code, which is not in the file for a position inside a
        // chain node.
        seekTo(postCodePos);
        int postCode = (int) (postCodePos - currentBufferOffset);
        int lowest = Math.max(postCode + 1 - maxLength, 0);
        int start = OnDiskReadNodeType.pieceStart(currentBuffer, nodeCode, postCode, lowest);
        assert start < 0 || currentBufferOffset + start == storedBranchStartByScan(maxLength)
            : "A node at " + (postCodePos + 1) + " that is not marked has a branch that is not one piece";
        return start >= 0 ? currentBufferOffset + start : -1;
    }

    /// What [#storedBranchStart] gives, as found by reading the whole branch and going by nothing but where its nodes
    /// are ([OnDiskReadNodeType#branchStart]), also for a node that has a scattered marker. This is what the markers
    /// are checked against.
    long storedBranchStartByScan(int maxLength)
    {
        if (spanStart >= 0)
            return -1;

        seekTo(postCodePos);
        int postCode = (int) (postCodePos - currentBufferOffset);
        int lowest = Math.max(postCode + 1 - maxLength, 0);
        int length = postCode - lowest;
        byte[] bytes = new byte[length];
        FastByteOperations.copy(currentBuffer, lowest, bytes, 0, length);
        int start = OnDiskReadNodeType.branchStart(bytes, nodeCode, length, 0, Integer.MAX_VALUE);
        return start >= 0 ? currentBufferOffset + lowest + start : -1;
    }

    /// The length of the stored form of the branch below the current position, where `start` is what
    /// [#storedBranchStart] gave.
    int storedBranchLength(long start)
    {
        return (int) (postCodePos + 1 - start);
    }

    /// Copies the stored form of the branch below the current position, where `start` is what [#storedBranchStart]
    /// has just given, to `target` from `offset`. What is copied is a node that a pointer, or a node that expects one
    /// directly before it, can lead to.
    void copyStoredBranch(long start, byte[] target, int offset)
    {
        int length = (int) (postCodePos - start);
        seekTo(postCodePos);
        FastByteOperations.copy(currentBuffer, (int) (start - currentBufferOffset), target, offset, length);
        // The code of the node, which is not in the file if the position is inside a chain node.
        target[offset + length] = (byte) nodeCode;
    }

    /// Where the span of the children of the current position starts, if the node at the position has one: the
    /// children were then all written before the node and away from it, and everything from this position to the
    /// end of the last of them (see [#storedSpanChildren]) is their branches and nothing else. A writer can thus copy
    /// that range as it is and make a node that lists the children where the copy has them, which is how it takes
    /// what is too large to be stored in one piece (see [#storedBranchStart]). -1 if the node has no span. Only to
    /// be called when [#storedBranch] gives this cursor.
    long storedSpanStart()
    {
        // A span with an alternate branch in it has content of another kind, whose form and context are not what
        // the takers of spans check.
        return spanHasAlternate ? -1 : spanStart;
    }

    /// Lists the children of the current position, for a node that has a span ([#storedSpanStart]): gives their
    /// transitions and their positions in the order that the node lists them in, i.e. starting with the one closest
    /// to the node, and returns their number, which is at most 256. Returns -1 if the node does not list its
    /// children by their transitions, or if any of them is not inside the span, whose end is then not known.
    int storedSpanChildren(long[] positions, byte[] transitions)
    {
        int count = OnDiskReadNodeType.listChildren(this, nodeCode, postCodePos, positions, transitions);
        for (int i = 0; i < count; ++i)
            if (positions[i] <= spanStart || positions[i] > postCodePos)
                return -1;
        return count;
    }

    /// Lists the children of the current position: gives their transitions and the positions where their stored
    /// nodes end, in the order that the node lists them in, i.e. starting with the one closest to the node, and
    /// returns their number, which is 0 for a position that has none. A child that is not a node of its own in the
    /// file, which is the case for one inside a chain node, is given the position -1. Only to be called when
    /// [#storedBranch] could give this cursor, or the position has nothing below it.
    ///
    /// This is for a writer that makes the node of the position anew and takes the children that it can as they
    /// are stored, see [#storedUnitStart].
    int storedChildren(long[] positions, byte[] transitions)
    {
        if (currentImpl == OnDiskReadNodeType.LEAF)
            return 0;
        int count = OnDiskReadNodeType.listChildren(this, nodeCode, postCodePos, positions, transitions);
        if (count >= 0)
            return count;
        if (currentImpl != OnDiskReadNodeType.CHAIN)
            throw corrupt("node with no children before position " + (postCodePos + 1));
        // The rest of a chain of several transitions.
        transitions[0] = (byte) readByteBefore(postCodePos);
        positions[0] = -1;
        return 1;
    }

    /// Whether the children that [#storedChildren] has just listed are stored directly before the node, as one
    /// piece that holds nothing else and no alternate branch: each of them then begins where the one listed after
    /// it ends, and the last one where [#storedBranchStart] says. `first` is the position that was given for the
    /// first of them.
    boolean storedChildrenAreOnePiece(long first)
    {
        // A relay in the place of the closest child is followed when the children are listed. A dense node says
        // where its closest child is, and that is directly before it if the node is not marked.
        return !scattered && spanStart < 0 && (currentImpl == OnDiskReadNodeType.DENSE || first == OnDiskReadNodeType.listStart(nodeCode, postCodePos, this));
    }

    /// The position where the stored form of a child that [#storedChildren] gave the position `child` for begins,
    /// if that is one piece of at most `maxLength` bytes that has the node of the child and everything below it,
    /// nothing else, and no alternate branch (see [#storedBranchStart]); -1 if not, or if not all of it is in one
    /// buffer of the file. Unlike what is taken below a position, this has the content of the child.
    long storedUnitStart(long child, int maxLength)
    {
        seekTo(child);
        int end = (int) (child - currentBufferOffset);
        int lowest = Math.max(end - maxLength, 0);
        if (end - 1 < lowest)
            return -1;
        int start = OnDiskReadNodeType.pieceStart(currentBuffer, currentBuffer.get(end - 1) & 0xFF, end - 1, lowest);
        assert start < 0 || start == unitStartByScan(end, lowest) : "A node at " + child + " that is not marked has a branch that is not one piece";
        return start >= 0 ? currentBufferOffset + start : -1;
    }

    /// [#storedUnitStart] as found by reading the whole branch, which is what it is checked against.
    private int unitStartByScan(int end, int lowest)
    {
        byte[] bytes = new byte[end - lowest];
        FastByteOperations.copy(currentBuffer, lowest, bytes, 0, bytes.length);
        int start = OnDiskReadNodeType.branchStart(bytes, bytes[bytes.length - 1] & 0xFF, bytes.length - 1, 0, Integer.MAX_VALUE);
        return start >= 0 ? lowest + start : -1;
    }

    /// If the stored form of a child that [#storedChildren] gave the position `child` for begins, in the order that
    /// a node is read in, with a chain node, i.e. if the child has no content and one child of its own, returns the
    /// number of transitions of that chain node, times 256, plus the first of them. Returns -1 if not.
    ///
    /// Without the last two bytes of such a form, and with the code of a chain that is one shorter in their place
    /// if there is more than one transition, it is the stored form of what follows that first transition.
    int storedChainHead(long child)
    {
        int code = readByteBefore(child);
        if (code >> 6 != 1)
            return -1;
        return (((code & 63) + 1) << 8) | readByteBefore(child - 1);
    }

    /// Whether the stored form of a child that [#storedChildren] gave the position `child` for can be followed
    /// directly by content of its node, i.e. whether it does not itself begin with such content, in the order that
    /// a node is read in.
    boolean storedUnitTakesContent(long child)
    {
        int type = readByteBefore(child) >> 3;
        return type >= 8 && type != 30;
    }

    /// Copies the bytes of the file from `start` to `end` to `target` from `offset`.
    void copyStoredBytes(long start, long end, byte[] target, int offset)
    {
        seekTo(end);
        if (start >= currentBufferOffset)
        {
            FastByteOperations.copy(currentBuffer, (int) (start - currentBufferOffset), target, offset, (int) (end - start));
            return;
        }

        if (copyRebufferer == null)
            copyRebufferer = rebuffererFactory.instantiateRebufferer(true);
        long pos = start;
        while (pos < end)
        {
            Rebufferer.BufferHolder holder = copyRebufferer.rebuffer(pos);
            try
            {
                ByteBuffer buffer = holder.buffer();
                int inBuffer = (int) (pos - holder.offset());
                int count = (int) Math.min(end - pos, buffer.limit() - inBuffer);
                if (count <= 0)
                    throw corrupt("read past the end of the data, at position " + pos);
                FastByteOperations.copy(buffer, inBuffer, target, offset + (int) (pos - start), count);
                pos += count;
            }
            finally
            {
                holder.release();
            }
        }
    }

    /// Gives the `count` transitions that follow a position if they are a single path that is stored as a chain,
    /// i.e. if the position has one child, that child has one, and so on: they are placed in `path` from `offset`.
    /// The position is the child of the current one whose stored node ends at `node` (see [#storedChildren]), or
    /// the current one if that is negative. Returns false if they are not such a path, in which case the bytes of
    /// `path` from `offset` can have been changed; [#forEachPathBelow] gives the paths below any position.
    public boolean storedPathBelow(long node, int count, byte[] path, int offset)
    {
        long pos;
        int code;
        if (node >= 0)
        {
            pos = node - 1;
            code = readByteBefore(node);
        }
        else
        {
            pos = postCodePos;
            code = nodeCode;
        }
        // The usual case is one chain node that has all of them, which are read at once where they can be.
        if (code >> 6 == 1 && (code & 63) + 1 >= count && count <= 8)
        {
            seekTo(pos);
            int end = (int) (pos - currentBufferOffset);
            if (end >= 8)
            {
                long transitions = currentBuffer.getLong(end - 8);
                if (currentBuffer.order() != java.nio.ByteOrder.BIG_ENDIAN)
                    transitions = Long.reverseBytes(transitions);
                for (int i = 0; i < count; ++i, transitions >>>= 8)
                    path[offset + i] = (byte) transitions;
                return true;
            }
        }
        while (true)
        {
            // only chain nodes, which have the transitions before their code, the first one last
            if (code >> 6 != 1)
                return false;
            int length = (code & 63) + 1;
            for (int i = 0; i < length; ++i)
            {
                path[offset++] = (byte) readByteBefore(pos - i);
                if (--count == 0)
                    return true;
            }
            pos -= length;
            if (pos <= 0)
                return false;
            code = readByteBefore(pos);
            --pos;
        }
    }

    /// Copies the bytes of the file from `start` to `end` to the given output, without moving this cursor or
    /// replacing what it holds of the file.
    void copyStored(long start, long end, DataOutputPlus out) throws IOException
    {
        // What the walk holds of the file serves for what is in it, which is the case for what is close to the
        // position of the walk.
        if (start >= currentBufferOffset && end - currentBufferOffset <= currentBuffer.limit())
        {
            if (copyView == null || copyViewOf != currentBuffer)
            {
                copyViewOf = currentBuffer;
                copyView = currentBuffer.duplicate();
            }
            copyView.limit((int) (end - currentBufferOffset)).position((int) (start - currentBufferOffset));
            out.write(copyView);
            return;
        }

        if (copyRebufferer == null)
            copyRebufferer = rebuffererFactory.instantiateRebufferer(true);
        long pos = start;
        while (pos < end)
        {
            Rebufferer.BufferHolder holder = copyRebufferer.rebuffer(pos);
            try
            {
                ByteBuffer buffer = holder.buffer().duplicate();
                int inBuffer = (int) (pos - holder.offset());
                int count = (int) Math.min(end - pos, buffer.limit() - inBuffer);
                if (count <= 0)
                    throw corrupt("read past the end of the data, at position " + pos);
                buffer.limit(inBuffer + count).position(inBuffer);
                out.write(buffer);
                pos += count;
            }
            finally
            {
                holder.release();
            }
        }
    }

    /// The offset in [#contexts] of the context that applies below the current position, i.e. the one that the
    /// stored branch below it was written with. Only to be called if there are contexts.
    int storedBranchContext()
    {
        return contextOffset(contextBelowPosition());
    }

    /// Receives the paths that [#forEachPathBelow] finds.
    public interface PathReceiver
    {
        /// @param path   the bytes of the path, which must not be changed or kept
        /// @param length the length of the path
        void accept(byte[] path, int length);
    }

    /// The children of the nodes that [#forEachPathBelow] is in, for each number of transitions that are left.
    private long[][] pathPositions;
    private byte[][] pathTransitions;

    /// Gives the receiver, in the order of a forward walk, every path of `levels` transitions that the trie has
    /// below the current position. A path is given as the bytes of `path` up to `offset + levels`, of which the
    /// first `offset` are left as they are: the caller can have the path of the current position there. What is
    /// below these paths is not walked, and neither is any alternate branch.
    ///
    /// This is for the consumers of a stored branch (see [#storedBranch]) that need to know the beginnings of the
    /// keys in it, which they do not see when they take the branch as it is stored. The cursor does not move: the
    /// nodes are read where they are, and no content is.
    public void forEachPathBelow(int levels, byte[] path, int offset, PathReceiver receiver)
    {
        forEachPathBelow(-1, levels, path, offset, receiver);
    }

    /// As above, for the paths below a child of the current position: `node` is where the stored node of the child
    /// ends (see [#storedChildren]), and the first `offset` bytes of `path` are for the path of the child. With a
    /// negative `node` this is for the current position itself.
    public void forEachPathBelow(long node, int levels, byte[] path, int offset, PathReceiver receiver)
    {
        if (levels <= 0)
            receiver.accept(path, offset);
        else if (node >= 0)
            pathsBelow(readByteBefore(node), node - 1, levels, path, offset, receiver);
        else if (!Cursor.isExhausted(currentEncodedPosition))
            pathsBelow(nodeCode, postCodePos, levels, path, offset, receiver);
    }

    /// [#forEachPathBelow] for the node with the given code, whose bytes are the ones before `postCodePos`.
    private void pathsBelow(int code, long postCodePos, int levels, byte[] path, int offset, PathReceiver receiver)
    {
        while (true)
        {
            switch (code >> 3)
            {
                case 0: case 1: case 2: case 3: case 4: case 5: case 6: case 7:
                    // a leaf, which has nothing below it
                    return;
                case 8: case 9: case 10: case 11: case 12: case 13: case 14: case 15:
                {
                    // A chain: the transitions, the first one last, directly preceded by the node they lead to.
                    int length = (code & 63) + 1;
                    int taken = Math.min(length, levels);
                    for (int i = 0; i < taken; ++i)
                        path[offset + i] = (byte) readByteBefore(postCodePos - i);
                    offset += taken;
                    levels -= taken;
                    if (levels == 0)
                    {
                        receiver.accept(path, offset);
                        return;
                    }
                    postCodePos -= length;
                    break;
                }
                case 30: case 31:
                {
                    // Content, a span node, a scattered marker or a relay: on to the node that it is for or leads
                    // to, if there is one.
                    long child = OnDiskReadNodeType.selectNodeImpl(code).getFirstChild(this, Direction.FORWARD, code, postCodePos);
                    if (child == NO_CHILD)
                        return;
                    postCodePos = child;
                    break;
                }
                default:
                {
                    if (pathPositions == null || pathPositions.length <= levels)
                    {
                        pathPositions = pathPositions == null ? new long[levels + 1][] : Arrays.copyOf(pathPositions, levels + 1);
                        pathTransitions = pathTransitions == null ? new byte[levels + 1][] : Arrays.copyOf(pathTransitions, levels + 1);
                    }
                    if (pathPositions[levels] == null)
                    {
                        pathPositions[levels] = new long[256];
                        pathTransitions[levels] = new byte[256];
                    }
                    long[] positions = pathPositions[levels];
                    byte[] transitions = pathTransitions[levels];
                    int count = OnDiskReadNodeType.listChildren(this, code, postCodePos, positions, transitions);
                    if (count < 0)
                        throw corrupt("node with no children before position " + (postCodePos + 1));
                    // The children are listed starting with the closest one.
                    boolean ascending = childOrder == ChildOrder.FIRST_CLOSEST;
                    for (int i = 0; i < count; ++i)
                    {
                        int index = ascending ? i : count - 1 - i;
                        path[offset] = transitions[index];
                        if (levels == 1)
                            receiver.accept(path, offset + 1);
                        else
                        {
                            long child = positions[index];
                            pathsBelow(readByteBefore(child), child - 1, levels - 1, path, offset + 1, receiver);
                        }
                    }
                    return;
                }
            }

            // On to the node that ends at `postCodePos`.
            if (postCodePos <= 0)
                throw corrupt("node without a child before position " + (postCodePos + 1));
            code = readByteBefore(postCodePos);
            --postCodePos;
        }
    }

    /// The position of the alternate branch the current node carries in its ascent-side content slot, or [#NO_CHILD]
    /// if it has none. Only meaningful when [#contentStyle] is `ALTERNATE_BRANCH`.
    long alternateBranch()
    {
        assert contentStyle == ContentStyle.ALTERNATE_BRANCH;
        return OnDiskReadNodeType.selectNodeImpl(currentFullNodeCode)
                                 .getAlternateBranch(this, currentFullNodeCode, currentFullNodePostCodePos);
    }

    long getContentAtPos(long currentPos)
    {
        int vintlen = readVIntLength(currentPos);
        int len = readContentLength(currentPos, vintlen);
        currentPos -= vintlen + len;
        content = contexts == null ? rdr.deserialize(currentPos, len) : deserializeWithContext(currentPos, len);
        if (content != null)
            currentEncodedPosition |= MAY_HAVE_CONTENT_BIT;
        return currentPos;
    }

    /// Reads content away from the walk, e.g. the nearest content below the current position of a range cursor: the
    /// content is read with the context that applies to the current node, and does not change it.
    final T readContentAtPos(long currentPos)
    {
        int vintlen = readVIntLength(currentPos);
        int len = readContentLength(currentPos, vintlen);
        currentPos -= vintlen + len;
        if (contexts == null)
            return rdr.deserialize(currentPos, len);
        // The scratch entry is made first: making it can replace the array.
        int offset = scratchContext(contextAbovePosition());
        return rdr.deserialize(currentPos, len, contexts, offset);
    }

    /// Reads the content that the walk has reached, with the context that the content above it gives, and keeps the
    /// context that it gives in turn for what the walk finds below it.
    private T deserializeWithContext(long pos, int len)
    {
        if (flatContext)
        {
            int offset = scratchContext(0);
            return rdr.deserialize(pos, len, contexts, offset);
        }

        int depth = Cursor.depth(currentEncodedPosition);
        int above = contextTop;
        while (above > 0 && contextDepth(above) >= depth)
            --above;
        contextTop = above;
        // The scratch entry becomes the context of this node.
        int offset = scratchContext(above);
        T read = rdr.deserialize(pos, len, contexts, offset);
        contexts[offset - 1] = depth;
        contextTop = above + 1;
        return read;
    }

    /// Where the values of the context with the given index start in [#contexts].
    final int contextOffset(int index)
    {
        return index * (contextSize + 1) + 1;
    }

    private long contextDepth(int index)
    {
        return contexts[index * (contextSize + 1)];
    }

    /// Makes the entry after the last context a copy of the one with the given index, and returns the offset of
    /// its values. This can replace [#contexts] with a longer array.
    private int scratchContext(int index)
    {
        int offset = contextOffset(contextTop + 1);
        if (offset + contextSize > contexts.length)
            contexts = Arrays.copyOf(contexts, contexts.length * 2);
        System.arraycopy(contexts, contextOffset(index), contexts, offset, contextSize);
        return offset;
    }

    /// The index of the context that applies to the content of the node that the cursor is positioned on, i.e. the
    /// one given by the closest content above the node. Must only be called if there are contexts.
    final int contextAbovePosition()
    {
        if (flatContext)
            return 0;
        int depth = Cursor.depth(currentEncodedPosition);
        int index = contextTop;
        while (index > 0 && contextDepth(index) >= depth)
            --index;
        return index;
    }

    /// The index of the context that applies below the node that the cursor is positioned on, i.e. the one given by
    /// the node's content, if it has any, or else by the closest content above it. Must only be called if there are
    /// contexts.
    final int contextBelowPosition()
    {
        int depth = Cursor.depth(currentEncodedPosition);
        int index = contextTop;
        while (index > 0 && contextDepth(index) > depth)
            --index;
        return index;
    }

    /// Sets the context that applies at the root of this cursor, which must not have moved yet, to the values at
    /// `offset` of `context`. Nothing is done if this cursor's content has no context, or `context` is null.
    final void setBaseContext(long[] context, int offset)
    {
        if (contexts != null && context != null)
            System.arraycopy(context, offset, contexts, contextOffset(0), contextSize);
    }

    int getStackDepth(int stackIndex)
    {
        return (int) stack[stackIndex * 3 + 0];
    }
    int getStackNodeCode(int stackIndex)
    {
        return (int) (stack[stackIndex * 3 + 0] >> 32);
    }
    long getStackPostCodePos(int stackIndex)
    {
        return stack[stackIndex * 3 + 1];
    }
    long getStackNodeImplData(int stackIndex)
    {
        return stack[stackIndex * 3 + 2];
    }

    /// Record a node to come back to for its remaining children.
    void addBacktrack(long nodeBasePos, int nodeCode, long nodeImplData)
    {
        addBacktrack(Cursor.depth(currentEncodedPosition), nodeBasePos, nodeCode, nodeImplData);
    }

    /// Record an entry to come back to when the walk returns to the given depth. Return-path content is recorded at the
    /// depth of the parent of the position that presents it; see [OnDiskReadNodeType#addReturnPathBacktrack].
    void addBacktrack(int depth, long nodeBasePos, int nodeCode, long nodeImplData)
    {
        // store depth & nodeCode in one long, nodeBasePos, nodeImplData
        if (stack.length <= stackLength * 3)
            stack = Arrays.copyOf(stack, stack.length * 2);
        stack[stackLength * 3 + 0] = (depth & 0xFFFFFFFFL) | (((long) nodeCode) << 32);
        stack[stackLength * 3 + 1] = nodeBasePos;
        stack[stackLength * 3 + 2] = nodeImplData;
        ++stackLength;
    }

    OnDiskReadNodeType loadStackImpl(int stackIndex)
    {
        nodeCode = getStackNodeCode(stackIndex);
        nodeImplData = getStackNodeImplData(stackIndex);
        postCodePos = getStackPostCodePos(stackIndex);
        int depth = getStackDepth(stackIndex);
        currentEncodedPosition = Cursor.encode(depth, 0, Cursor.direction(currentEncodedPosition));
        // The walk continues with another child of the node at this depth, and has left everything deeper.
        while (contextTop > 0 && contextDepth(contextTop) > depth)
            --contextTop;
        return OnDiskReadNodeType.selectNodeImpl(nodeCode);
    }

    /// Read the first byte of a variable-length-encoded unsigned integer, positioned immediately before position `pos`
    /// in the file, and return the length of the encoded int.
    int readVIntLength(long pos)
    {
        seekTo(pos);
        return VIntCoding.computeUnsignedVIntSizeUnchecked(currentBuffer, (int) (pos - 1 - currentBufferOffset));
    }

    /// Read a variable-length-encoded unsigned integer with the given length (obtained using [#readVIntLength]),
    /// positioned immediately before position `pos` in the file.
    long readVInt(long pos, int vintLength)
    {
        // The longest encoding spends its whole leading byte on the length, and the remaining eight bytes carry all
        // 64 bits of the value; the shorter ones leave 8 - vintLength value bits in the leading byte.
        if (vintLength == 9)
            return readSizedInt(pos - 1, 8);
        long withMask = readSizedInt(pos, vintLength);
        return withMask & ((1L << vintLength * 7) - 1);
    }

    /// Read the length of a content item that ends immediately before `pos`, where `vintLength` is the size of the
    /// length's own encoding as given by [#readVIntLength].
    ///
    /// The bytes being read are a commit-log record or a message payload, i.e. they can be corrupt. A length that does
    /// not fit in the space before its encoding would place the item's start outside the data, so reject it here rather
    /// than let it turn into an arbitrary position to seek to.
    int readContentLength(long pos, int vintLength)
    {
        long length = readVInt(pos, vintLength);
        if (length < 0 || length > pos - vintLength || length > Integer.MAX_VALUE)
            throw corrupt("content length " + length + " before position " + pos);
        return (int) length;
    }

    static UncheckedIOException corrupt(String message)
    {
        return new UncheckedIOException(new IOException("Corrupt serialized trie: " + message));
    }

    /// Check a child pointer read from the file. Children are written before their parent, so a child must end at or
    /// before `nodeDataStart`, where the parent's own bytes begin, and after the start of the data. Every descent thus
    /// moves strictly towards the start of the data, which is what guarantees that a walk over corrupt bytes
    /// terminates: a pointer that does not would let a node be its own descendant.
    static long checkChild(long child, long nodeDataStart)
    {
        if (child <= 0 || child > nodeDataStart)
            throw corrupt("child position " + child + " outside of (0, " + nodeDataStart + "]");
        return child;
    }

    /// Reads a long int from an int array with the given number of bytes per item, where the first element of the
    /// array is an implicit 0.
    /// The parameter `pos` must point to the end of the array, where the int with index 1 ends.
    long readSizedIntImplicit0(long pos, int index, int bytes)
    {
        return index > 0 ? readSizedInt(pos - (index - 1) * bytes, bytes) : 0;
    }

    /// Read `bytes` many bytes preceding position `pos` in the file into a long unsigned integer. `bytes` is at most 8:
    /// the callers take it from a node's pointer-size bits or a vint's length, or check it, as the prefix node's
    /// [OnDiskReadNodeType#getAlternateBranch] does.
    long readSizedInt(long pos, int bytes)
    {
        seekTo(pos);
        if (pos - currentBufferOffset >= 8)
        {
            long l = currentBuffer.getLong((int) (pos - 8 -  currentBufferOffset));
            return (Long.reverseBytes(l) >>> (64 - bytes * 8));
        }
        else
            return readSizedIntByBytes(pos, bytes);
    }

    /// [#readSizedInt] for an int that is within 8 bytes of the start of the buffer, where it cannot be read as a long.
    private long readSizedIntByBytes(long pos, int bytes)
    {
        long l = 0;
        while (bytes-- > 0)
            l = (l << 8) | readByteBefore(pos--);
        return l;
    }

    /// Read one byte positioned immediately before `filePos`.
    int readByteBefore(long filePos)
    {
        seekTo(filePos);
        return currentBuffer.get((int) (filePos - 1 - currentBufferOffset)) & 0xFF;
    }

    /// Seek in the file to make the data preceding `pos` available in `currentBuffer`.
    ///
    /// The positions asked for come from the bytes being read, which can be a corrupt commit-log record or message
    /// payload, so one outside the data is rejected as corruption. The check is made again after rebuffering, because
    /// a rebufferer does not necessarily refuse such a position: [org.apache.cassandra.io.util.ByteBufferRebufferer]
    /// returns the same buffer whatever position it is asked for.
    ///
    /// A buffer can also hold data past the file's length: chunks are read in full, and cached chunks and mapped
    /// regions are shared by the readers of a file, which can have different lengths. The buffer's limit is therefore
    /// brought down to the length, so that neither the check above nor the deserializer's stream reads past it.
    void seekTo(long filePos)
    {
        // Compare with the limit, not what remains: the buffer is shared with the deserializer's stream, which moves
        // its position as it reads, and the reads here are absolute.
        long ofs = filePos - currentBufferOffset;
        if (ofs <= 0 || ofs > currentBuffer.limit())
            rebufferTo(filePos);
    }

    /// The part of [#seekTo] that runs when the data is not in the current buffer, kept apart so that the check above
    /// is small enough to be inlined into every read.
    private void rebufferTo(long filePos)
    {
        if (filePos <= 0)
            throw corrupt("read before the start of the data, at position " + filePos);

        long inPrevious = filePos - previousBufferOffset;
        if (inPrevious > 0 && inPrevious <= previousBuffer.limit())
        {
            Rebufferer.BufferHolder holder = currentBH;
            ByteBuffer buffer = currentBuffer;
            long offset = currentBufferOffset;
            currentBH = previousBH;
            currentBuffer = previousBuffer;
            currentBufferOffset = previousBufferOffset;
            previousBH = holder;
            previousBuffer = buffer;
            previousBufferOffset = offset;
            return;
        }

        long fileLength = rebufferer.fileLength();
        if (filePos > fileLength)
            throw corrupt("read past the end of the data, at position " + filePos + ", length " + fileLength);

        if (currentBH instanceof Rebufferer)
        {
            // A source of buffers that gives itself as the holder has one buffer, which it fills again: what it
            // gave before cannot be kept.
            currentBH.release();
        }
        else
        {
            previousBH.release();
            previousBH = currentBH;
            previousBuffer = currentBuffer;
            previousBufferOffset = currentBufferOffset;
        }
        currentBH = Rebufferer.EMPTY;
        currentBuffer = currentBH.buffer();
        currentBufferOffset = 0;
        currentBH = rebufferer.rebuffer(filePos - 1);
        currentBuffer = currentBH.buffer();
        currentBufferOffset = currentBH.offset();
        long ofs = filePos - currentBufferOffset;
        if (ofs <= 0 || ofs > currentBuffer.limit())
            throw corrupt("read past the end of the data, at position " + filePos);
        if (currentBufferOffset + currentBuffer.limit() > fileLength)
            currentBuffer.limit((int) (fileLength - currentBufferOffset));
    }

    /// Give this cursor's buffer back to the factory it came from. A cursor over a file holds a buffer for as long as
    /// it lives, so it must be closed or the buffer is never returned to the pool.
    ///
    /// That is all closing does. [#tailCursor] remains usable afterwards, as [Cursor#close] requires: the tail is
    /// rooted at [#currentFullNodePostCodePos] and [#currentFullNodeCode], which are plain fields, and it reads the
    /// file with a rebufferer of its own, which it takes from [#rebuffererFactory] -- never with this cursor's.
    @Override
    public void close()
    {
        releaseBuffers();
    }

    /// The part of [#close] that gives up the buffers, separated out so the constructors, here and in subclasses, can
    /// call it on a failed descent without dispatching to a subclass override on a half-built object.
    ///
    /// Idempotent, as [Cursor#close] requires: a cursor can be reached by two wrappers that each close it.
    final void releaseBuffers()
    {
        if (rebufferer == null)
            return;     // already closed
        currentBH.release();
        currentBH = Rebufferer.EMPTY;
        currentBuffer = currentBH.buffer();
        currentBufferOffset = 0;
        previousBH.release();
        previousBH = Rebufferer.EMPTY;
        previousBuffer = previousBH.buffer();
        previousBufferOffset = 0;
        rdr.releaseBuffer();
        Rebufferer toRelease = rebufferer;
        rebufferer = null;
        toRelease.closeReader();
        copyView = null;
        copyViewOf = null;
        if (copyRebufferer != null)
        {
            toRelease = copyRebufferer;
            copyRebufferer = null;
            toRelease.closeReader();
        }
    }

    /// Used for debugging.
    String dumpNode()
    {
        return currentImpl.dump(this);
    }

    /// Used for debugging.
    String dumpNode(long node)
    {
        try (OnDiskCursor<T> cursor = new OnDiskCursor<>(rdr.deserializer, rebuffererFactory, byteComparableVersion, direction(), contentStyle, childOrder, node))
        {
            return cursor.dumpNode();
        }
    }
}
