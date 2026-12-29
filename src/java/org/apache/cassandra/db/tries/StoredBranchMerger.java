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
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;

import org.apache.cassandra.io.util.DataOutputBufferFixed;
import org.apache.cassandra.utils.vint.VIntCoding;

/// Merges branches of several stored tries into one in the form that they are stored in: what it is given and what it
/// makes are units, i.e. pieces that have a node with its content and everything below it, and nothing else (see
/// [OnDiskCursor#storedUnitStart] and "Merging stored branches" in [OnDiskTrie.md](./OnDiskTrie.md)). No cursors walk
/// the branches and no objects are made of what is in them. What only one of the tries has is copied as it is, together
/// with everything next to it that is also only in that trie.
///
/// The structure of the branches is dealt with here. What they have as content is merged by the subclass, which knows
/// its serialized form ([#mergeContents]), and is given by the serializer of the trie that the result is for (see
/// [OnDiskTrieWriter.DataSerializer#storedBranchMerger]). All of the tries must have their content stored in the form
/// that this serializer writes ([OnDiskContentForm#storedFormat]), and list the children of their nodes
/// [starting with the closest][OnDiskCursor.ChildOrder#FIRST_CLOSEST].
///
/// Alternate branches can only be copied together with the branch that they are in. The ones of a deletion-aware trie
/// are merged by [StoredDeletionAwareBranchMerger].
///
/// If the content depends on the content above it, each trie has its own context for the branches that are merged, and
/// the result another. A content is written for the context that the result has at its place, and where a branch that
/// is copied needs a context that the result does not have, the content closest to its root is made to give it, or
/// content is added that does ([#writeContext]).
///
/// The merger is used for the children of one position at a time: the merged units are put one after the other in
/// [#mergedBytes] until the next [#start].
public abstract class StoredBranchMerger
{
    /// Returned by [#mergeContents] if the result has no content at the position.
    protected static final int NO_CONTENT = -1;
    /// Returned if the content cannot be merged in its serialized form. The branches that have it are then not merged.
    protected static final int CANNOT_MERGE = -2;

    /// The number of bytes that can be read before and after any content that is given to the subclass, and written
    /// after what it writes, whatever they are. This lets numbers of any size be read and written as a `long`.
    protected static final int SLACK = Long.BYTES;
    /// What a content can take in the result in addition to the length of the longest that it is made of.
    protected static final int MAX_CONTENT_GROWTH = 32;

    private static final VarHandle BIG_ENDIAN = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);
    private static final VarHandle LITTLE_ENDIAN = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

    /// Branches with more nodes than this that branch or have content on one path are not merged. This limits the depth
    /// of the recursion.
    static final int MAX_DEPTH = 64;

    /// The number of `long` values of a context, see [OnDiskCursor.DataDeserializer#contextSize].
    final int contextSize;

    /// The contexts of the sources, in their order, followed by the one of the result, and then by the ones that apply
    /// below the content that has been passed on the way to the nodes that are being merged.
    long[] contexts;
    int contextsEnd;

    /// For each source, the bytes of the unit that it has, starting at [#SLACK].
    private byte[][] unitBytes = new byte[0][];
    int sourceCount;

    /// The merged units.
    byte[] out = new byte[1 << 13];
    Output output = new Output(out);
    int outEnd;
    /// How long the unit that is being made can be, where it thus has to end, and whether it was found not to.
    int maxUnitLength;
    int outLimit;
    private boolean outOfRoom;
    /// The number of bytes of the result of the merge in progress that were copied without a look at what they are.
    int copied;
    /// The path of the root of the units that are merged, see [#merge(int, byte[], int)].
    byte[] unitPath;
    int unitPathLength;
    /// The length of the last result that was made of several units as a part of their total length. If something was
    /// found to be too long after that, this is at least what would have made that known.
    private double lengthRatio;

    /// The nodes on the path to the one that is being merged.
    final Level[] levels = new Level[MAX_DEPTH];
    /// The contents that the branches have at a position.
    Content[] contents = new Content[0];

    protected StoredBranchMerger(int contextSize)
    {
        this.contextSize = contextSize;
        this.contexts = new long[contextSize * 16];
    }

    // What subclasses provide

    /// The content that a branch has at a position.
    protected static final class Content
    {
        /// The content is what these bytes have from `start` to `end`, exclusive. They must not be changed.
        public byte[] bytes;
        public int start;
        public int end;
        /// The index in the array of contexts where the one that the content was written with starts.
        public int context;
        /// The number of the source that it is of.
        public int source;
        /// The index of the branch that it is of.
        int branch;

        void set(Branch branch, int start, int end)
        {
            this.bytes = branch.bytes;
            this.start = start;
            this.end = end;
            this.context = branch.context;
            this.source = branch.source;
        }
    }

    /// Called for every source at the start of the merges of the children of a position, with the object that its trie
    /// gives for the form that it is stored in (see [OnDiskContentForm#storedFormat]). This is equal for all of them,
    /// but can have more that is only about the one trie. It is null for a source that is known to have nothing but a
    /// deletion that applies to what the others have (see [StoredUnits]).
    protected void setSource(int source, Object storedFormat)
    {
    }

    /// Merges the contents that several branches have at one position, or makes the content that one has fit the
    /// context of the result: writes the content that the result is to have there to `target` from the index
    /// `targetStart`, and returns its length, which can be 0. Returns [#NO_CONTENT] if the result is to have none, and
    /// [#CANNOT_MERGE] if this cannot tell what it is to have. See [#SLACK] and [#MAX_CONTENT_GROWTH] for what can be
    /// read and written.
    ///
    /// The result is read with the context that starts at the index `resultContext` of `contexts`. If `contextsBelow` is
    /// not negative, there is something below the position, and this must put the contexts that apply there in `contexts`:
    /// the one of the content with index `i` from the index `contextsBelow + i * contextSize` on, and the one of the
    /// result after them. Where the result can have the context that one of the sources has there, it should: what
    /// only that source has below the position is then copied as it is.
    ///
    /// @param contents the first `count` elements are the contents
    /// @param isAll whether all branches that have something at or below the position have content at it
    protected abstract int mergeContents(Content[] contents, int count, boolean isAll,
                                         long[] contexts, int resultContext, int contextsBelow,
                                         byte[] target, int targetStart);

    /// Whether everything that was written with one of the given contexts means the same when it is read with the
    /// other.
    protected boolean isSameContext(long[] contexts, int start1, int start2)
    {
        for (int i = 0; i < contextSize; ++i)
            if (contexts[start1 + i] != contexts[start2 + i])
                return false;
        return true;
    }

    /// Writes content that gives what is below it the context at `context` when it is read with the one at
    /// `resultContext`, and is nothing else, to `target` from the index `targetStart` (cf.
    /// [OnDiskTrieWriter.DataSerializer#contextContent]). Returns its length, or [#CANNOT_MERGE] if there is no such
    /// content.
    protected int writeContext(long[] contexts, int context, int resultContext, byte[] target, int targetStart)
    {
        return CANNOT_MERGE;
    }

    /// Which of the first `count` contexts it is best for the result to have, if it can still be given one.
    protected int bestContext(long[] contexts, int count)
    {
        return 0;
    }

    /// Called at the end of every merge: tells whether it was successful, i.e. whether the result has what was made of
    /// the contents that [#mergeContents] was given since the last time that this was called, and the length of the result
    /// without what was copied to it without a look at what it is.
    protected void ended(boolean successful, int lengthNotCopied)
    {
    }

    /// The length of what was copied in this way to the result of the merge that is in progress so far.
    protected final int copiedLength()
    {
        return copied;
    }

    /// The unsigned vint that starts at the given index. (See [#SLACK] for what this reads.)
    protected static long unsignedVInt(byte[] bytes, int index)
    {
        int first = bytes[index];
        if (first >= 0)
            return first;
        int extraBytes = VIntCoding.numberOfExtraBytesToRead(first);
        if (extraBytes == Long.BYTES)
            return (long) BIG_ENDIAN.get(bytes, index + 1);
        // Every extra byte has a bit in the first one, which also has a 0 after them.
        long value = (long) BIG_ENDIAN.get(bytes, index) >>> (Long.BYTES - 1 - extraBytes) * Byte.SIZE;
        return value & ((1L << (extraBytes + 1) * (Byte.SIZE - 1)) - 1);
    }

    /// The length of the vint that starts at the given index.
    protected static int vintLength(byte[] bytes, int index)
    {
        int first = bytes[index];
        return first >= 0 ? 1 : 1 + VIntCoding.numberOfExtraBytesToRead(first);
    }

    /// Writes an unsigned vint at the given index, and returns its length. (See [#SLACK] for what this writes.)
    protected static int writeUnsignedVInt(byte[] target, int index, long value)
    {
        int length = VIntCoding.computeUnsignedVIntSize(value);
        if (length <= Long.BYTES)
        {
            long lengthBits = (long) VIntCoding.encodeExtraBytesToRead(length - 1) << Long.SIZE - Byte.SIZE;
            BIG_ENDIAN.set(target, index, value << (Long.BYTES - length) * Byte.SIZE | lengthBits);
        }
        else
        {
            target[index] = (byte) 0xFF;
            BIG_ENDIAN.set(target, index + 1, value);
        }
        return length;
    }

    /// Copies bytes, most often a few, between arrays which can be read and written up to [#SLACK] after them.
    protected static void copyFew(byte[] from, int start, byte[] to, int toStart, int length)
    {
        if (length > 2 * Long.BYTES)
        {
            System.arraycopy(from, start, to, toStart, length);
            return;
        }
        BIG_ENDIAN.set(to, toStart, (long) BIG_ENDIAN.get(from, start));
        if (length > Long.BYTES)
            BIG_ENDIAN.set(to, toStart + Long.BYTES, (long) BIG_ENDIAN.get(from, start + Long.BYTES));
    }

    // What the trie writer uses

    /// Prepares for merging children of one position of the given number of sources, whose contexts must then be put in
    /// [#contexts], followed by the one of the result (see [#contextStart]).
    void start(int sources)
    {
        sourceCount = sources;
        outEnd = 0;
        if (contents.length < sources)
            ensureSources(sources);
        contextsEnd = (sources + 1) * contextSize;
        ensureContexts();
        level(0).count = 0;
    }

    /// Called with a number of sources that is greater than all before it.
    void ensureSources(int sources)
    {
        unitBytes = Arrays.copyOf(unitBytes, sources);
        contents = newContents(sources);
        Arrays.fill(levels, null);
    }

    static Content[] newContents(int count)
    {
        Content[] contents = new Content[count];
        for (int i = 0; i < count; ++i)
            contents[i] = new Content();
        return contents;
    }

    /// The index in [#contexts] where the context of the source with the given number is to be, or, with the number of
    /// the sources, the one of the result.
    final int contextStart(int source)
    {
        return source * contextSize;
    }

    /// Adds a unit to the ones to be merged next, which must be from different sources: returns an array for its bytes,
    /// which are to be put there from the index [#SLACK].
    final byte[] add(int source, int length)
    {
        byte[] bytes = unitBytes[source];
        if (bytes == null || bytes.length < length + 2 * SLACK)
            unitBytes[source] = bytes = new byte[Math.max(length + 2 * SLACK, 1 << 10)];
        Level top = levels[0];
        Branch branch = top.branches[top.count++];
        branch.bytes = bytes;
        branch.start = SLACK;
        branch.node = SLACK + length;   // where the node ends until its code is there to be read
        branch.context = contextStart(source);
        branch.source = source;
        return bytes;
    }

    /// Whether the result of merging the given number of units with the given total length is likely to be longer than
    /// `maxLength`, going by the results of the merges before it. (How much the units have in common does not differ much
    /// between the parts of a trie, but it does between tries that are merged for one having new versions of what the others
    /// have and ones that have different things.) Such a merge is not done, as it takes most of it to find out. One unit
    /// fits as it is, and seldom gets much longer.
    final boolean isExpectedToExceed(int maxLength, int units, long totalLength)
    {
        return units > 1 && Math.round(totalLength * lengthRatio) > maxLength;
    }

    /// Merges the units that were added since the last merge, and puts the result after the ones of the merges that
    /// were done since [#start]. Returns false, with nothing added to the results, if the units cannot be merged or if
    /// the result would be, or [is expected to be][#isExpectedToExceed], longer than `maxLength`. Nothing is added either
    /// if this returns true but nothing is left of the units.
    ///
    /// The first `pathLength` bytes of `path`, which are not changed or kept, are the path of the units.
    final boolean merge(int maxLength, byte[] path, int pathLength) throws IOException
    {
        return merge(maxLength, path, pathLength, 0, 0);
    }

    /// The same if there are also units that were not added to the first level, whose number and total length are given. What
    /// is made of them does not go to the end of the output (see [#otherLength]), and must not be longer than `maxLength`
    /// either.
    final boolean merge(int maxLength, byte[] path, int pathLength, int otherUnits, int otherTotal) throws IOException
    {
        unitPath = path;
        unitPathLength = pathLength;
        copied = 0;
        Level top = levels[0];
        int units = top.count;
        int resultStart = outEnd;
        int longest = 0;
        int total = 0;
        for (int i = 0; i < units; ++i)
        {
            Branch branch = top.branches[i];
            int length = branch.node - branch.start;
            longest = Math.max(longest, length);
            total += length;
            branch.node = nodeEndingAt(branch.bytes, branch.node);
        }
        if (isExpectedToExceed(maxLength, Math.max(units, otherUnits), total))
        {
            top.count = 0;
            return false;
        }

        outLimit = resultStart + maxLength;
        maxUnitLength = maxLength;
        outOfRoom = false;
        // A content is written before it is known whether there is room for it.
        int needed = outLimit + longest + MAX_CONTENT_GROWTH + SLACK;
        if (out.length < needed)
        {
            out = Arrays.copyOf(out, Math.max(needed, out.length * 2));
            output = new Output(out);
        }

        boolean successful = false;
        try
        {
            successful = mergeUnits(contextStart(sourceCount));
        }
        catch (IndexOutOfBoundsException e)
        {
            RuntimeException corrupt = OnDiskCursor.corrupt("branch with a node that is not inside it");
            corrupt.addSuppressed(e);
            throw corrupt;
        }
        finally
        {
            top.count = 0;
            contextsEnd = (sourceCount + 1) * contextSize;
            unitPath = null;
            if (!successful)
                outEnd = resultStart;
            int length = outEnd - resultStart + otherLength();
            // One unit that is only made to fit another context does not tell what several have in common.
            if (Math.max(units, otherUnits) > 1)
            {
                if (successful)
                    lengthRatio = (double) length / (total + otherTotal);
                else if (outOfRoom)
                    lengthRatio = Math.max(lengthRatio, (double) (maxLength + 1) / Math.max(total, otherTotal));
            }
            ended(successful, length - copied);
        }
        return successful;
    }

    /// The length of what was made of the units that were not added to the first level.
    int otherLength()
    {
        return 0;
    }

    /// Merges the units of the first level, and writes the result, if anything is left, at the end of the output. Returns
    /// false if this cannot be done.
    boolean mergeUnits(int resultContext) throws IOException
    {
        return merge(0, resultContext);
    }

    /// The results of the merges done since [#start], one after the other.
    final byte[] mergedBytes()
    {
        return out;
    }

    /// Where the last result ends.
    final int mergedLength()
    {
        return outEnd;
    }

    // The merge. A node is given as the index of its code, times 256, plus its code: for the rest of a chain node, the
    // code that it would have is not among the bytes.
    //
    // Nodes always lead to ones before them, so it is enough to check at the end of a branch, where it has content with
    // nothing below it, that this begins where the branch does: no damaged node on the way to it leads out of the branch
    // or leaves out a part of it. What is copied is not followed to its end, which would take much longer than the copy.

    /// Stands for the node of a position that has nothing below it.
    static final int NONE = 0;

    /// What one source has of what is being merged at one level of the recursion.
    static final class Branch
    {
        /// The number of the source.
        int source;
        /// The branch begins at `start` in these bytes. What is before that is not a part of it, and can be anything.
        byte[] bytes;
        int start;
        /// The node that the merge is at, whose end is the end of what is left of the branch; [#NONE] if nothing is.
        int node;
        /// Where the context starts that applies at the node.
        int context;

        /// The children of the node, when they have been listed: where the first and the last of them are in the lists
        /// of the level, and the last one that has not been dealt with.
        int firstChild;
        int lastChild;
        int nextChild;

        void set(int source, byte[] bytes, int start, int node, int context)
        {
            this.source = source;
            this.bytes = bytes;
            this.start = start;
            this.node = node;
            this.context = context;
        }
    }

    /// A level of the recursion: the branches that are merged there, all of which have the same path, and the node that
    /// they are made into.
    static class Level
    {
        /// Returned by [#addChains] if the branches do not all have chains with the same first transition.
        static final int NO_COMMON_TRANSITION = -2;

        final Branch[] branches;
        int count;

        /// The children of the nodes of all branches, for each of them in ascending order of the transitions.
        byte[] childTransitions = new byte[32];
        int[] childNodes = new int[32];

        /// The children of the merged node, in descending order of their transitions.
        long[] positions = new long[32];
        byte[] transitions = new byte[32];
        int merged;

        /// The content of the merged node, if it is to be written after its children.
        byte[] content = new byte[MAX_CONTENT_GROWTH + SLACK];

        Level(int sources)
        {
            branches = new Branch[sources];
            for (int i = 0; i < sources; ++i)
                branches[i] = new Branch();
        }

        /// Moves the branches from the one with the given index on, which are all at chain nodes with at least as many
        /// transitions, on by the given number of these.
        void passTransitions(int from, int transitions)
        {
            for (int i = from; i < count; ++i)
                branches[i].node = afterTransitions(branches[i].bytes, branches[i].node, transitions);
        }

        /// Makes this level have the branches of the one above it that have anything below the position that they are at,
        /// if all of these are at chain nodes that begin with the same transition. `transition` is the one that they have
        /// to begin with, -1 if it can be any. Returns the one that they do, `transition` if there are no branches, or
        /// [#NO_COMMON_TRANSITION].
        int addChains(Level above, int transition)
        {
            count = 0;
            for (int i = 0; i < above.count; ++i)
            {
                Branch branch = above.branches[i];
                int node = branch.node;
                if (node == NONE)
                    continue;
                if (!isChain(node))
                    return NO_COMMON_TRANSITION;
                int first = branch.bytes[(node >> 8) - 1] & 0xFF;
                if (transition >= 0 && first != transition)
                    return NO_COMMON_TRANSITION;
                transition = first;
                branches[count++].set(branch.source, branch.bytes, branch.start, node, branch.context);
            }
            return transition;
        }

        /// Lists the children of the nodes that the branches are at, to be made into one node. Returns whether all of
        /// them have children with the same transitions.
        boolean listAllChildren()
        {
            boolean same = true;
            int listed = 0;
            for (int i = 0; i < count; ++i)
            {
                Branch branch = branches[i];
                int from = listed;
                if (branch.node != NONE)
                    listed = listChildren(this, branch, from);
                branch.firstChild = from;
                branch.nextChild = branch.lastChild = listed - 1;
                same = same && Arrays.equals(childTransitions, from, listed, childTransitions, 0, branches[0].lastChild + 1);
            }
            merged = 0;
            return same;
        }

        /// The transition of the last child of the given branch that has not been dealt with, -1 if none is left.
        int nextTransition(Branch branch)
        {
            return branch.nextChild < branch.firstChild ? -1 : childTransitions[branch.nextChild] & 0xFF;
        }

        /// The last transition that any of the branches, other than the one of the given source, has a child left for, -1
        /// if there is none.
        int lastTransitionLeft(int exceptSource)
        {
            int last = -1;
            for (int i = 0; i < count; ++i)
                if (branches[i].source != exceptSource)
                    last = Math.max(last, nextTransition(branches[i]));
            return last;
        }

        /// The branch of the given source, null if there is none.
        Branch of(int source)
        {
            for (int i = 0; i < count; ++i)
                if (branches[i].source == source)
                    return branches[i];
            return null;
        }

        /// Takes the children of the given branch that have transitions after `before` for dealt with.
        void passChildrenAfter(Branch branch, int before)
        {
            while (nextTransition(branch) > before)
                --branch.nextChild;
        }

        /// Moves the children with the given transition, which must be the last ones left, to the level below, in
        /// addition to what it has.
        void moveChildren(int transition, Level below)
        {
            for (int i = 0; i < count; ++i)
            {
                Branch branch = branches[i];
                if (nextTransition(branch) == transition)
                    below.add(this, branch, branch.nextChild--);
            }
        }

        /// Makes room for the children of a node in addition to the given number of ones that are listed.
        void ensureChildren(int listed, int count)
        {
            if (childNodes.length >= listed + count)
                return;
            childTransitions = Arrays.copyOf(childTransitions, 2 * (listed + count));
            childNodes = Arrays.copyOf(childNodes, 2 * (listed + count));
        }

        /// Adds a child to the merged node. The transitions come in order unless the node of one of the branches lists
        /// them in another one. What the other branches have could not be found if the node was made of such a list.
        void addMerged(int transition, int position)
        {
            if (merged > 0 && (transition & 0xFF) >= (transitions[merged - 1] & 0xFF))
                throw OnDiskCursor.corrupt("node of one piece whose children are not in order");
            if (merged == positions.length)
            {
                positions = Arrays.copyOf(positions, 256);
                transitions = Arrays.copyOf(transitions, 256);
            }
            transitions[merged] = (byte) transition;
            positions[merged++] = position;
        }

        /// Where the branch of the given child of one of the branches begins, which is where the child after it ends.
        int childStart(Branch branch, int child)
        {
            return child < branch.lastChild ? endOf(childNodes[child + 1]) : branch.start;
        }

        /// Adds the given child of a branch of another level to the ones that are merged here.
        void add(Level above, Branch branch, int child)
        {
            branches[count++].set(branch.source, branch.bytes, above.childStart(branch, child), above.childNodes[child], branch.context);
        }
    }

    final Level level(int depth)
    {
        Level level = levels[depth];
        if (level == null)
            levels[depth] = level = new Level(contents.length);
        return level;
    }

    /// Merges the branches of the given level, and writes the result at the end of the output. Returns false if this
    /// cannot be done.
    final boolean merge(int depth, int resultContext) throws IOException
    {
        Level level = levels[depth];
        Branch[] branches = level.branches;
        int count = level.count;

        // The transitions that all of them begin with. They are written after everything that is below them.
        int chainLength = commonTransitions(branches, count);
        byte[] chainBytes = branches[0].bytes;
        int chainEnd = branches[0].node >> 8;

        // The contents, and the number of branches that have something below them.
        int contentCount = 0;
        int left = 0;
        int longest = 0;
        for (int i = 0; i < count; ++i)
        {
            Branch branch = branches[i];
            if (chainLength > 0)
                branch.node = afterTransitions(branch.bytes, branch.node, chainLength);
            if (hasContent(branch.node))
            {
                if (hasAlternateBranch(branch.node))
                {
                    if (chainLength > 0)
                        level.passTransitions(i + 1, chainLength);
                    return mergeWithAlternateBranches(depth, resultContext, i, contentCount, left, longest)
                           && (chainLength == 0 || writeTransitions(chainBytes, chainEnd, chainLength));
                }
                Content content = contents[contentCount++];
                content.branch = i;
                takeContent(branch, content);
                longest = Math.max(longest, content.end - content.start);
            }
            if (branch.node != NONE)
                ++left;
        }

        int contextsBefore = contextsEnd;
        int contentLength = NO_CONTENT;
        if (contentCount > 0)
        {
            if (left == 0)
            {
                // It can be written to its place.
                contentLength = mergeContents(contents, contentCount, contentCount == count, contexts, resultContext, -1, out, outEnd);
            }
            else
            {
                if (level.content.length < longest + MAX_CONTENT_GROWTH + SLACK)
                    level.content = new byte[longest + MAX_CONTENT_GROWTH + SLACK];
                int contextsBelow = contextsEnd;
                contextsEnd += (contentCount + 1) * contextSize;
                ensureContexts();
                contentLength = mergeContents(contents, contentCount, contentCount == count, contexts, resultContext, contextsBelow, level.content, 0);
                for (int i = 0; i < contentCount; ++i)
                    branches[contents[i].branch].context = contextsBelow + i * contextSize;
                resultContext = contextsBelow + contentCount * contextSize;
            }
            if (contentLength == CANNOT_MERGE)
                return false;
        }

        if (left == 0)
        {
            if (contentLength == NO_CONTENT || !completeContent(contentLength, false))
                return false;
        }
        else
        {
            // What only one of the branches has is copied if the result has the context that it was written with.
            Branch only = left == 1 ? firstWithNode(branches) : null;
            boolean copied = only != null && isSameContext(contexts, only.context, resultContext);
            if (only != null && !copied && contentCount == 0 && !isChain(only.node))
            {
                // There is no content that could give all of it this context, so some is added.
                int length = writeContext(contexts, only.context, resultContext, level.content, 0);
                if (length != CANNOT_MERGE)
                {
                    contentLength = length;
                    copied = true;
                }
            }
            if (copied ? !copyBranch(level, only) : depth + 1 == MAX_DEPTH || !mergeBelow(level, depth + 1, resultContext))
                return false;

            if (contentLength != NO_CONTENT)
            {
                if (!hasRoom(contentLength))
                    return false;
                copyFew(level.content, 0, out, outEnd, contentLength);
                if (!completeContent(contentLength, true))
                    return false;
            }
        }
        contextsEnd = contextsBefore;

        return chainLength == 0 || writeTransitions(chainBytes, chainEnd, chainLength);
    }

    /// Merges the branches of the given level where one of them is found to have an alternate branch at the position that
    /// they are at, and writes the result up to and including the node of this position at the end of the output. Returns
    /// false if this is not done, which it is not here.
    ///
    /// The contents of the first `from` branches have been taken already: `contentCount` of them had some, the longest of
    /// which has the length `longest`, and `left` have something below the position.
    boolean mergeWithAlternateBranches(int depth, int resultContext, int from, int contentCount, int left, int longest) throws IOException
    {
        return false;
    }

    final boolean hasRoom(int length)
    {
        outOfRoom = length > outLimit - outEnd;
        return !outOfRoom;
    }

    final void ensureContexts()
    {
        if (contexts.length < contextsEnd)
            contexts = Arrays.copyOf(contexts, contextsEnd * 2);
    }

    private static Branch firstWithNode(Branch[] branches)
    {
        int i = 0;
        while (branches[i].node == NONE)
            ++i;
        return branches[i];
    }

    /// The node that ends at the given index.
    static int nodeEndingAt(byte[] bytes, int end)
    {
        return (end - 1) << 8 | bytes[end - 1] & 0xFF;
    }

    static int endOf(int node)
    {
        return (node >> 8) + 1;
    }

    static boolean isChain(int node)
    {
        return (node & 0xC0) == OnDiskWriteNodeType.CHAIN_BITS;
    }

    /// Whether the node is a leaf or a prefix node, or a code that a piece cannot have. The others list children.
    static boolean hasContent(int node)
    {
        int code = node & 0xFF;
        return code < OnDiskWriteNodeType.CHAIN_BITS || code >= OnDiskWriteNodeType.PREFIX_BITS;
    }

    /// Whether the node, which has content, also has the pointer to an alternate branch.
    static boolean hasAlternateBranch(int node)
    {
        return (node & 0xFF) >= OnDiskWriteNodeType.PREFIX_BITS && (node & OnDiskWriteNodeType.PREFIX_HAS_ASCENT_CONTENT) != 0;
    }

    /// The node that the given number of transitions from the given chain node, which has at least as many, lead to.
    static int afterTransitions(byte[] bytes, int node, int count)
    {
        // The first transition is the one next to the code, and the node that the last one leads to ends before it.
        int length = (node & 63) + 1;
        return count < length ? node - (count << 8) - count : nodeEndingAt(bytes, (node >> 8) - length);
    }

    /// The number of transitions that all branches begin with, as far as it can be told from the chain nodes that they
    /// are at: 0 if one of them is at another node.
    static int commonTransitions(Branch[] branches, int count)
    {
        int common = OnDiskWriteNodeType.MAX_CHAIN_LENGTH_INCLUSIVE;
        for (int i = 0; i < count; ++i)
        {
            int node = branches[i].node;
            if (!isChain(node))
                return 0;
            common = Math.min(common, (node & 63) + 1);
        }
        byte[] first = branches[0].bytes;
        int firstEnd = branches[0].node >> 8;
        for (int i = 1; i < count && common > 0; ++i)
            common = commonBefore(first, firstEnd, branches[i].bytes, branches[i].node >> 8, common);
        return common;
    }

    /// The number of bytes before the two given indexes that are the same, up to `max`.
    static int commonBefore(byte[] bytes1, int end1, byte[] bytes2, int end2, int max)
    {
        int common = 0;
        do
        {
            long difference = (long) LITTLE_ENDIAN.get(bytes1, end1 - common - Long.BYTES)
                              ^ (long) LITTLE_ENDIAN.get(bytes2, end2 - common - Long.BYTES);
            if (difference != 0)
                return Math.min(common + Long.numberOfLeadingZeros(difference) / Byte.SIZE, max);
            common += Long.BYTES;
        }
        while (common < max);
        return max;
    }

    /// Finds the content of the node that the branch is at, and moves the branch on to what is below it.
    static void takeContent(Branch branch, Content content)
    {
        byte[] bytes = branch.bytes;
        int node = branch.node;
        int code = node & 0xFF;
        int end = node >> 8;
        int length;
        if (code < OnDiskWriteNodeType.CHAIN_BITS)
        {
            // a leaf, whose code is the length of its content
            length = code;
            branch.node = NONE;
        }
        else
        {
            // A piece has no spans, scattered markers and relays in it.
            if ((code & ~OnDiskWriteNodeType.PREFIX_HAS_CHILD) != (OnDiskWriteNodeType.PREFIX_BITS | OnDiskWriteNodeType.PREFIX_HAS_DESCENT_CONTENT))
                throw OnDiskCursor.corrupt("node with code " + code + " inside one piece");
            length = lengthEndingAt(bytes, end);
            end -= vintLength(bytes, end - 1);
            branch.node = (code & OnDiskWriteNodeType.PREFIX_HAS_CHILD) != 0 ? nodeEndingAt(bytes, end - length) : NONE;
        }
        // Content with nothing below it is all that its piece has, and what is below content has none of its own there.
        if (branch.node == NONE ? end - length != branch.start : hasContent(branch.node))
            throw OnDiskCursor.corrupt("content that does not fit the piece that it is in");
        content.set(branch, end - length, end);
    }

    /// The length of a content, which is a vint that is stored reversed and ends at the given index. (Its own length is
    /// the one of the vint that starts with its last byte.)
    static int lengthEndingAt(byte[] bytes, int end)
    {
        int length = bytes[--end];
        if (length < 0)
        {
            int extraBytes = VIntCoding.numberOfExtraBytesToRead(length);
            // No piece has content with a length of more than three bytes.
            if (extraBytes > 2)
                throw OnDiskCursor.corrupt("content that is longer than the piece that it is in");
            length &= VIntCoding.firstByteValueMask(extraBytes);
            while (--extraBytes >= 0)
                length = length << Byte.SIZE | bytes[--end] & 0xFF;
        }
        return length;
    }

    /// Merges everything that the branches of the given level have below the nodes that they are at, and writes it to
    /// the output, ending with the node that leads to it. `depth` is the one of the level below.
    final boolean mergeBelow(Level level, int depth, int resultContext) throws IOException
    {
        // If these are chains that begin with the same transition, they are what is to be merged below.
        if (level(depth).addChains(level, -1) == Level.NO_COMMON_TRANSITION)
            return mergeChildren(level, depth, resultContext);
        return merge(depth, resultContext);
    }

    /// Merges the children of the nodes that the branches of the given level are at, and writes them and the node that
    /// lists them to the output. `depth` is the one of the level below.
    private boolean mergeChildren(Level level, int depth, int resultContext) throws IOException
    {
        Branch[] branches = level.branches;
        int count = level.count;
        // The children are written starting with the last.
        boolean same = level.listAllChildren();
        Level below = level(depth);
        if (same)
        {
            for (int child = branches[0].lastChild; child >= 0; --child)
            {
                below.count = 0;
                for (int i = 0; i < count; ++i)
                    below.add(level, branches[i], branches[i].firstChild + child);
                if (!merge(depth, resultContext))
                    return false;
                level.addMerged(level.childTransitions[child], outEnd);
            }
            return writeNode(level);
        }

        while (true)
        {
            // The last transition that is left, how many branches have it and the first of them, and the last transition
            // that is before it.
            int transition = -1;
            int before = -1;
            int having = 0;
            int first = -1;
            for (int i = 0; i < count; ++i)
            {
                int candidate = level.nextTransition(branches[i]);
                if (candidate < 0)
                    continue;
                if (candidate > transition)
                {
                    before = transition;
                    transition = candidate;
                    having = 1;
                    first = i;
                }
                else if (candidate == transition)
                    ++having;
                else if (candidate > before)
                    before = candidate;
            }
            if (having == 0)
                return writeNode(level);

            if (having == 1 && isSameContext(contexts, branches[first].context, resultContext))
            {
                if (!copyChildrenAfter(level, branches[first], before))
                    return false;
                continue;
            }

            below.count = 0;
            level.moveChildren(transition, below);
            if (!merge(depth, resultContext))
                return false;
            level.addMerged(transition, outEnd);
        }
    }

    /// Copies the children that are left of the given branch and have transitions after `before`, which the other
    /// branches have nothing for, as they are.
    final boolean copyChildrenAfter(Level level, Branch branch, int before)
    {
        int last = branch.nextChild;
        level.passChildrenAfter(branch, before);
        return copyChildren(level, branch, branch.nextChild + 1, last);
    }

    /// Copies the children of the given branch from the one with the index `first` to the one with the index `last` as they
    /// are, and adds them to the merged node.
    final boolean copyChildren(Level level, Branch branch, int first, int last)
    {
        // They are next to each other.
        int start = level.childStart(branch, last);
        checkInside(level.childNodes[last], start);
        int length = endOf(level.childNodes[first]) - start;
        if (!hasRoom(length))
            return false;
        System.arraycopy(branch.bytes, start, out, outEnd, length);
        int shift = outEnd - start;
        outEnd += length;
        copied += length;
        // If the child is the rest of a chain node, its code is not what was copied.
        out[outEnd - 1] = (byte) level.childNodes[first];
        for (int i = last; i >= first; --i)
            level.addMerged(level.childTransitions[i], endOf(level.childNodes[i]) + shift);
        return true;
    }

    /// Copies what the given branch of the level has below the position that it is at as it is.
    final boolean copyBranch(Level level, Branch branch)
    {
        // Readers load the node with the content above it, which would not be readable either if this is not a node.
        if (isChain(branch.node))
            checkInside(branch.node, branch.start);
        else
            listChildren(level, branch, 0);
        int length = endOf(branch.node) - branch.start;
        if (!hasRoom(length))
            return false;
        System.arraycopy(branch.bytes, branch.start, out, outEnd, length);
        outEnd += length;
        copied += length;
        // as in copyChildrenAfter
        out[outEnd - 1] = (byte) branch.node;
        return true;
    }

    /// Checks that a node that is copied, and the one that it leads to if it is a chain, are after `start`.
    private static void checkInside(int node, int start)
    {
        if (endOf(node) <= start || isChain(node) && (node >> 8) - (node & 63) - 1 <= start)
            throw OnDiskCursor.corrupt("node that leads out of the piece that it is in");
    }

    /// Writes the node that lists the children that were merged and written.
    final boolean writeNode(Level level) throws IOException
    {
        int children = level.merged;
        if (children == 1)
            return writeTransitions(level.transitions, 1, 1);

        OnDiskWriteNodeType type = OnDiskWriteNodeType.selectChildrenType(outEnd - level.positions[0], children);
        int size = type.sizeChildren(children);
        if (!hasRoom(size))
            return false;
        if (type instanceof OnDiskWriteNodeType.Sparse)
        {
            // Nearly all nodes are of this type, and the calls to write their few bytes to the output take longer than
            // everything else that is done for them.
            outEnd = ((OnDiskWriteNodeType.Sparse) type).writeChildren(out, outEnd, level.positions, level.transitions, children);
            return true;
        }
        output.moveTo(outEnd);
        type.writeChildren(output, level.positions, level.transitions, children, outEnd);
        outEnd += size;
        assert output.position() == outEnd;
        return true;
    }

    /// Writes what follows the content of a node, which has been put at the end of the output without checking that
    /// there is room for it.
    final boolean completeContent(int length, boolean hasChildren) throws IOException
    {
        if (!hasRoom(length + 1))
            return false;
        outEnd += length;
        if (!hasChildren && length <= OnDiskWriteNodeType.MAX_LEAF_LENGTH_INCLUSIVE)
        {
            out[outEnd++] = (byte) (OnDiskWriteNodeType.LEAF_BITS | length);
            return true;
        }
        return completeNode(length, hasChildren ? OnDiskWriteNodeType.PREFIX_HAS_CHILD : 0);
    }

    /// Writes what follows the content of a node, which is at the end of the output, if it is not a leaf. `flags` is what
    /// the code of the node is to have in addition to saying that there is content.
    final boolean completeNode(int length, int flags) throws IOException
    {
        int lengthSize = VIntCoding.computeUnsignedVIntSize(length);
        if (!hasRoom(lengthSize + 1))
            return false;
        if (lengthSize == 1)
            out[outEnd] = (byte) length;
        else
        {
            output.moveTo(outEnd);
            OnDiskBaseTrieWriter.writeReversedVint(output, length);
        }
        outEnd += lengthSize;
        out[outEnd++] = (byte) (OnDiskWriteNodeType.PREFIX_BITS | OnDiskWriteNodeType.PREFIX_HAS_DESCENT_CONTENT | flags);
        return true;
    }

    /// Writes chain nodes for the `count` transitions that are before the index `end` in `bytes`, the first of them
    /// last, which lead to the node at the end of the output. If that is a chain node, it is extended first.
    final boolean writeTransitions(byte[] bytes, int end, int count)
    {
        int max = OnDiskWriteNodeType.MAX_CHAIN_LENGTH_INCLUSIVE;
        int length = 0;
        int code = out[outEnd - 1] & 0xFF;
        if (isChain(code))
        {
            length = (code & 63) + 1;
            if (length < max)
                --outEnd;
            else
                length = 0;
        }
        if (!hasRoom(count + (length + count + max - 1) / max))
            return false;

        int next = end - count;
        while (next < end)
        {
            int inNode = Math.min(end - next, max - length);
            copyFew(bytes, next, out, outEnd, inNode);
            outEnd += inNode;
            out[outEnd++] = (byte) (OnDiskWriteNodeType.CHAIN_BITS | (length + inNode - 1));
            next += inNode;
            length = 0;
        }
        return true;
    }

    /// Lists the children of the node that the given branch of the level is at after the `listed` ones that the level
    /// has, and returns the number that it has then. As this is about one piece, each child must begin where the next
    /// one ends, and the last one where the piece does.
    static int listChildren(Level level, Branch branch, int listed)
    {
        byte[] bytes = branch.bytes;
        int node = branch.node;
        int code = node & 0xFF;
        int postCode = node >> 8;
        if (isChain(node))
        {
            level.ensureChildren(listed, 1);
            level.childTransitions[listed] = bytes[postCode - 1];
            level.childNodes[listed] = afterTransitions(bytes, node, 1);
            return listed + 1;
        }

        int next = listed;
        int pointerBytes;
        int pointersEnd;
        switch (code >> 3)
        {
            case 28:
                // bitmap
                level.ensureChildren(listed, 256);
                pointerBytes = (code & 0b111) + 1;
                pointersEnd = postCode - 32;
                for (int word = 0; word < 4; ++word)
                    for (long left = (long) BIG_ENDIAN.get(bytes, postCode - 8 * (word + 1)); left != 0; left &= left - 1)
                        level.childTransitions[next++] = (byte) (word * 64 + Long.numberOfTrailingZeros(left));
                break;
            case 29:
            {
                // dense, which has a pointer for every transition
                level.ensureChildren(listed, 256);
                pointerBytes = (code & 0b111) + 1;
                int base = postCode - 256 * pointerBytes;
                int notPresent = pointerBytes < 4 ? (1 << pointerBytes * 8) - 1 : -1;
                int end = base + 1;
                for (int transition = 0; transition < 256; ++transition)
                {
                    int delta = pointer(bytes, postCode - transition * pointerBytes, pointerBytes);
                    if (delta == notPresent)
                        continue;
                    if (next == listed && delta != 0)
                        throw OnDiskCursor.corrupt("node of one piece that is not next to its first child");
                    end = checkChild(base - delta, end);
                    level.childTransitions[next] = (byte) transition;
                    level.childNodes[next++] = nodeEndingAt(bytes, end);
                }
                return checkListed(branch, listed, next, end);
            }
            default:
            {
                // sparse
                int count = (code >> 2 & 0b11111) + 2;
                level.ensureChildren(listed, count);
                pointerBytes = (code & 0b11) + 1;
                pointersEnd = postCode - count;
                for (int i = 1; i <= count; ++i)
                    level.childTransitions[next++] = bytes[postCode - i];
                break;
            }
        }

        // The first child ends where the node begins, the others have pointers.
        int[] nodes = level.childNodes;
        int base = pointersEnd - (next - listed - 1) * pointerBytes;
        int end = base;
        nodes[listed] = nodeEndingAt(bytes, end);
        for (int i = listed + 1; i < next; ++i)
        {
            end = checkChild(base - pointer(bytes, pointersEnd, pointerBytes), end);
            nodes[i] = nodeEndingAt(bytes, end);
            pointersEnd -= pointerBytes;
        }
        return checkListed(branch, listed, next, end);
    }

    /// The number of children that a node lists, other than a chain node, given its code and the index of this.
    static int countChildren(byte[] bytes, int code, int postCode)
    {
        switch (code >> 3)
        {
            case 28:
            {
                int count = 0;
                for (int word = 1; word <= 4; ++word)
                    count += Long.bitCount((long) BIG_ENDIAN.get(bytes, postCode - 8 * word));
                return count;
            }
            case 29:
            {
                int pointerBytes = (code & 0b111) + 1;
                int notPresent = pointerBytes < 4 ? (1 << pointerBytes * 8) - 1 : -1;
                int count = 0;
                for (int transition = 0; transition < 256; ++transition)
                    count += pointer(bytes, postCode - transition * pointerBytes, pointerBytes) != notPresent ? 1 : 0;
                return count;
            }
            default:
                return (code >> 2 & 0b11111) + 2;
        }
    }

    /// The size of such a node without its code.
    static int sizeOfList(int code, int children)
    {
        switch (code >> 3)
        {
            case 28:
                return 32 + (children - 1) * ((code & 0b111) + 1);
            case 29:
                return 256 * ((code & 0b111) + 1);
            default:
                return children + (children - 1) * ((code & 0b11) + 1);
        }
    }

    /// The number in the given number of bytes, up to 4, before the given index, of which the last is the highest.
    static int pointer(byte[] bytes, int end, int count)
    {
        return (int) ((long) LITTLE_ENDIAN.get(bytes, end - Long.BYTES) >>> (Long.BYTES - count) * Byte.SIZE);
    }

    /// Returns the end of a child after checking that it is before the one of the child that precedes it.
    private static int checkChild(int end, int previous)
    {
        if (end >= previous)
            throw OnDiskCursor.corrupt("node of one piece whose children are not in order");
        return end;
    }

    private static int checkListed(Branch branch, int from, int to, int lastEnd)
    {
        if (from == to || lastEnd <= branch.start)
            throw OnDiskCursor.corrupt("node of one piece without children or with one outside it");
        return to;
    }

    /// The merged units as an output that the types of nodes can write to.
    static final class Output extends DataOutputBufferFixed
    {
        Output(byte[] bytes)
        {
            super(ByteBuffer.wrap(bytes));
        }

        void moveTo(int position)
        {
            buffer.position(position);
        }
    }
}
