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
import java.util.function.Predicate;

import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.utils.vint.VIntCoding;

/// Written bottom-to-top, i.e. children first, with negative deltas for every pointer. The trie is normally walked in
/// reverse order to have the first child of a node completed last, closest to the node, but it can also be walked
/// forward: this, together with the node writer, determines the order in which the nodes list their children
/// ([#childOrder]). See [OnDiskTrie.md](./OnDiskTrie.md) for details.
///
/// This is what the on-disk trie writers have in common, the walking half of the construction: the path, the nodes on
/// it with the content seen so far, and [#step], one step of the walk. When the walk leaves a node it is handed over,
/// together with the chain of transitions that leads to it, to an [OnDiskNodeWriter], which decides when and where
/// the node is written. Which node writer is plugged in determines the layout of the file:
/// [OnDiskNodeWriter.Type#IMMEDIATE] writes each node at once, [OnDiskNodeWriter.Type#PAGE_AWARE] packs them into the
/// pages of the output.
///
/// [OnDiskTrieWriter] writes plain and range tries, and [OnDiskDeletionAwareTrieWriter] deletion-aware ones; each
/// drives its own walk, and decides which of a node's two content slots each item it is given goes in.
abstract class OnDiskBaseTrieWriter<T> extends TriePathReconstructor
{
    final OnDiskNodeWriter<T> nodeWriter;
    /// What the nodes' content slots hold; see [OnDiskCursor.ContentStyle].
    final OnDiskCursor.ContentStyle contentStyle;
    /// True for the ordered styles when the walk is in reverse: what they present before a branch in forward walks
    /// then arrives on the return path and goes in the descent-side slot, and the other way round.
    boolean swapAscentAndDescentSides;

    OnDiskNodeWriter.Node<T>[] nodesOnPath = new OnDiskNodeWriter.Node[32];
    int lastNodeOnPath = -1;

    /// The forms of the tries that stored branches have been offered from, and what can be done with each, see
    /// [#useOf].
    private final Object[] knownFormats = new Object[16];
    private final byte[] knownFormatUses = new byte[16];
    private int knownFormatCount;
    /// What can be done with the stored branches of a trie: nothing, or they can only be given to the serializer's merger,
    /// or they can also be taken as they are.
    private static final byte NOT_USABLE = 0;
    private static final byte ONLY_MERGED = 1;
    private static final byte TAKEN_OR_MERGED = 2;

    /// True if the walk has completed and the trie was not empty. An empty trie writes nothing and has no root.
    boolean hasRoot = false;
    /// The position of the root of the trie whose walk has completed, 0 if there is none or it is not known yet. The
    /// latter is the case for a trie written through a nested node writer, which is placed by the node writer of the
    /// trie it is attached to, possibly some time after its walk completes.
    long rootPosition = 0;

    /// If not null, tells which content is still to be written when its node turns out to have no children. Content
    /// that it rejects is dropped from such a node, and a node that is left with nothing, i.e. has no other content
    /// and no alternate branch either, is not written, nor is the path that leads only to it. A node's alternate
    /// branch does not count as a child, and each of the two content slots of a node is decided on its own.
    ///
    /// This is the on-disk counterpart of what the in-memory tries do when they are mutated (see
    /// [ContentManager#shouldPreserveWithoutChildren]), for sources that present markers which only have a meaning
    /// if something follows below them, without knowing in advance whether anything will.
    private final Predicate<? super T> shouldPreserveWithoutChildren;

    /// @param shouldPreserveWithoutChildren tells which content is to be kept when its node has no children (see
    ///                                      [#shouldPreserveWithoutChildren]); null to keep all content
    OnDiskBaseTrieWriter(OnDiskNodeWriter<T> nodeWriter,
                         OnDiskCursor.ContentStyle contentStyle,
                         Predicate<? super T> shouldPreserveWithoutChildren)
    {
        this.nodeWriter = nodeWriter;
        this.contentStyle = contentStyle;
        this.shouldPreserveWithoutChildren = shouldPreserveWithoutChildren;
    }

    // On the way down we only collect the path, in TriePathReconstructor. A node is created when content or an
    // alternate branch is found, or when a child completes, so a path that leads to nothing leaves nothing behind.

    /// Prepare for the walk of a trie in the given direction. A writer can write several tries, one after the other.
    void start(Direction walkDirection)
    {
        // A finished walk has given every node on its path to the node writer, but leaves the path's length as it
        // ended.
        assert lastNodeOnPath == -1 : "Previous walk did not finish";
        resetPathLength(0);
        hasRoot = false;
        rootPosition = 0;
        swapAscentAndDescentSides = !walkDirection.isForward()
                                    && (contentStyle == OnDiskCursor.ContentStyle.ORDERED
                                        || contentStyle == OnDiskCursor.ContentStyle.RANGE);
        nodeWriter.reset(walkDirection);
        nodeWriter.serializer.started();
    }

    /// The order in which the nodes of the trie being written, or last written, list their children. The readers of
    /// the trie must be given it.
    OnDiskCursor.ChildOrder childOrder()
    {
        return nodeWriter.childOrder();
    }

    /// Attach a payload presented on the descent path to the node at the current position. It goes in the node's
    /// descent-side content slot, unless this writer swaps the sides.
    void descentContent(T content)
    {
        nodeWriter.serializer.reached(content);
        OnDiskNodeWriter.Node<T> node = nodeAtCurrentPosition();
        if (swapAscentAndDescentSides)
        {
            assert node.ascentContent == null;
            node.ascentContent = content;
        }
        else
        {
            assert node.descentContent == null;
            node.descentContent = content;
        }
    }

    /// Attach a payload presented on the return path to the node at the current position. It goes in the node's
    /// ascent-side content slot, unless this writer swaps the sides.
    void ascentContent(T content)
    {
        nodeWriter.serializer.reached(content);
        OnDiskNodeWriter.Node<T> node = nodeAtCurrentPosition();
        if (swapAscentAndDescentSides)
        {
            assert node.descentContent == null;
            node.descentContent = content;
        }
        else
        {
            assert node.ascentContent == null;
            node.ascentContent = content;
        }
    }

    /// Make the trie that `branchWriter` has just completed the alternate branch of the node at the current position.
    /// `branchWriter` must be writing through a node writer [nested][OnDiskNodeWriter#nested] in this writer's, and
    /// the trie it wrote must not be empty (see [#hasRoot]).
    ///
    /// The pointer to the branch takes the ascent-side content slot of the node: the slot a range trie fills with
    /// return-path content is free in a trie whose content is descent-side only, which is the same reuse
    /// [InMemoryTrie] makes of a prefix node's alternate branch pointer. [OnDiskDeletionAwareTrieWriter] uses this for
    /// the deletion branches.
    ///
    /// The node must thus not have, or later be given, content for its ascent-side slot. The branch must be walked
    /// and attached when the walk first reaches the node, before any of the node's children is completed, unless it
    /// is written [interleaved][#startInterleavedBranch] with them.
    void alternateBranch(OnDiskBaseTrieWriter<?> branchWriter)
    {
        assert branchWriter.hasRoot;
        OnDiskNodeWriter.Node<T> node = nodeAtCurrentPosition();
        assert node.ascentContent == null;
        nodeWriter.attachBranch(node, branchWriter.nodeWriter);
    }

    /// The walk is at a node whose alternate branch will be written while the walk is at or below the node, i.e.
    /// interleaved with the node's descendants. When the walk leaves the node, the branch is attached with
    /// [#interleavedAlternateBranch] if it is not empty and, after the step that leaves the node is complete,
    /// [#endInterleavedBranch] must be called.
    void startInterleavedBranch()
    {
        nodeWriter.startInterleavedBranch(keyPos);
    }

    /// Make the trie that `branchWriter` has just completed the alternate branch of the node at the given depth of the
    /// current path, for which [#startInterleavedBranch] was called. The walk has left the node, whose descendants
    /// are completed first. Otherwise as [#alternateBranch].
    void interleavedAlternateBranch(OnDiskBaseTrieWriter<?> branchWriter, int depth) throws IOException
    {
        completeNodesBelow(depth);
        resetPathLength(depth);
        alternateBranch(branchWriter);
    }

    /// The step that left the node for which [#startInterleavedBranch] was called is complete.
    void endInterleavedBranch()
    {
        nodeWriter.endInterleavedBranch();
    }

    /// Takes everything below the position of the given cursor of a stored trie as what is below the position that
    /// the walk is at, in its stored form, if that form is one that can be written as it is: the content must be
    /// stored in the form that the serializer writes, the branch must be in one piece, or the children of the
    /// position in one span, that the node writer can take, and the readers of the result must have the context
    /// that the branch was written with when they reach it, for which content may be added at the position (see
    /// [OnDiskTrieWriter.DataSerializer#hasContext]). If the stored trie has an alternate branch at the position, it is
    /// taken with what is below the position, and the same holds for it.
    ///
    /// Returns false if the branch is not taken, in which case it has to be walked. If it is taken, the walk must
    /// not be given anything below the position. All content of the position must have been given beforehand.
    boolean takeStoredBranch(OnDiskCursor<?> source) throws IOException
    {
        OnDiskTrieWriter.DataSerializer<T> serializer = nodeWriter.serializer;
        if (useOf(source) != TAKEN_OR_MERGED)
            return false;

        long alternateBranch = source.contentStyle == OnDiskCursor.ContentStyle.ALTERNATE_BRANCH ? source.alternateBranch() : OnDiskCursor.NO_CHILD;
        boolean hasAlternateBranch = alternateBranch != OnDiskCursor.NO_CHILD;
        long alternateBranchStart = 0;
        // A node with a span has its children elsewhere, and is not in one piece with them.
        boolean span = source.storedSpanStart() >= 0;
        long start = -1;
        int count = 0;
        if (span)
        {
            if (!nodeWriter.takesStoredSpans(source.childOrder))
                return false;
            if (storedPositions == null)
            {
                storedPositions = new long[256];
                storedTransitions = new byte[256];
            }
            count = source.storedSpanChildren(storedPositions, storedTransitions);
            if (count <= 0 || hasAlternateBranch && alternateBranch <= source.storedSpanStart())
                return false;
        }
        else
        {
            int maxLength = nodeWriter.maxStoredBranchLength(source.childOrder);
            if (maxLength <= 0)
                return false;
            start = source.storedBranchStart(maxLength);
            if (start < 0)
                return false;
            if (hasAlternateBranch)
            {
                alternateBranchStart = source.storedAlternateBranchStart(alternateBranch, maxLength);
                if (alternateBranchStart < 0)
                    return false;
            }
        }

        if (source.contexts != null)
        {
            int context = source.storedBranchContext();
            if (hasAlternateBranch && !serializer.hasAlternateBranchContext(source.contexts, context))
                return false;
            if (!serializer.hasContext(source.contexts, context))
            {
                if (hasContentAtCurrentPosition())
                    return false;
                T contextContent = serializer.contextContent(source.contexts, context);
                if (contextContent == null)
                    return false;
                descentContent(contextContent);
            }
        }

        OnDiskNodeWriter.Node<T> node = nodeAtCurrentPosition();
        long length;
        if (span)
            length = nodeWriter.attachStoredSpan(node, source, storedPositions, storedTransitions, count, alternateBranch);
        else
        {
            nodeWriter.attachStoredBranch(node, source, start);
            length = source.storedBranchLength(start);
            if (hasAlternateBranch)
            {
                nodeWriter.attachStoredAlternateBranch(node, source, alternateBranchStart, alternateBranch);
                length += alternateBranch - alternateBranchStart;
            }
        }
        serializer.storedTaken(source, -1, keyBytes, keyPos, length);
        return true;
    }

    /// Where the children of a node whose span is taken are listed.
    private long[] storedPositions;
    private byte[] storedTransitions;

    // What is known of the sources of a node that is made from the nodes of stored tries, see takeStoredNode: the
    // children of each, where their stored forms end and, for the ones that can be taken, where they begin.
    private long[][] sourceEnds = new long[0][];
    private long[][] sourceStarts = new long[0][];
    private byte[][] sourceTransitions = new byte[0][];
    /// For each source, where the child with each transition is in its list; only meaningful for the transitions
    /// that it has.
    private byte[][] sourceIndexes = new byte[0][];
    private int[] sourceCounts = new int[0];
    private long[] sourceBytes = new long[0];
    /// The units that are taken of one source.
    private final long[] unitStarts = new long[256];
    private final long[] unitEnds = new long[256];
    private final byte[] unitTransitions = new byte[256];

    /// The transitions of the children that the last call of [#takeStoredNode] has left to the walk, as a set of
    /// four words, which is what the cursor is to be told ([BasicCursor#storedChildrenTaken]).
    final long[] storedNodeKept = new long[4];
    /// Whether anything is left of what that call has taken.
    boolean storedNodeWritten;
    /// The transitions of the children that more than one source has, in the same form, and of the ones that any
    /// source has.
    private final long[] storedNodeShared = new long[4];
    private final long[] storedNodeSeen = new long[4];
    /// The transitions of the children that are to be made by the serializer's merger, in the same form.
    private final long[] storedNodeMerged = new long[4];
    /// Where each of the units that it has made ends.
    private final int[] mergedEnds = new int[256];

    /// Decides where something is tried that costs more than the walk of a position does if it is in vain. Whether it is goes
    /// by the depth of the positions more than by anything else, so after every attempt that was in vain twice as many
    /// positions of that depth are left alone as after the one before, up to 63.
    static final class Attempts
    {
        /// For each depth, the number of positions that are left alone after the last attempt, and how many of them are left.
        private byte[] skips = new byte[32];
        private byte[] skipsLeft = new byte[32];

        /// Whether to make an attempt at a position with the given depth.
        boolean tries(int depth)
        {
            if (depth >= skips.length)
            {
                skips = Arrays.copyOf(skips, depth * 2);
                skipsLeft = Arrays.copyOf(skipsLeft, depth * 2);
            }
            if (skipsLeft[depth] == 0)
                return true;
            --skipsLeft[depth];
            return false;
        }

        /// Notes what came of an attempt that [#tries] allowed.
        void tried(int depth, boolean successful)
        {
            skipsLeft[depth] = skips[depth] = (byte) (successful ? 0 : Math.min(skips[depth] * 2 + 1, 63));
        }
    }

    /// The attempts to make a node from the nodes of stored tries, see [#triesStoredNode].
    private final Attempts storedNodeAttempts = new Attempts();
    /// Of the last position that all stored tries were found to be inside chains at, its depth, and the one below it
    /// where the first of these chains leads to something that can be taken.
    private int storedChainsStart;
    private int storedChainsEnd;
    /// Whether nothing could be made of the last node that had something to be taken or merged.
    private boolean storedNodeRefused;

    /// Whether to try to make the node of the position that the walk is at from the nodes of stored tries. An attempt
    /// costs more than the walk of a position does, so nothing is tried where nothing can come of it:
    /// - inside the chains of the tries, and
    /// - where it was in vain before, because the sources of the walk are not stored tries or because what they have
    ///   cannot be merged (see [Attempts]). If what the last node had could not be merged, finding chains, which may lead to
    ///   something like it, is in vain as well.
    ///
    /// What is not tried is walked, and the branches that one of the tries has are still taken one by one.
    boolean triesStoredNode()
    {
        if (keyPos > storedChainsStart && keyPos < storedChainsEnd)
            return false;
        // The walk has reached the end of the chains, or left them.
        storedChainsEnd = 0;
        return storedNodeAttempts.tries(keyPos);
    }

    /// Notes what came of an attempt that [#triesStoredNode] allowed: whether something was taken. Not to be called where
    /// what there is could be merged but for being too long, or not a piece: that says nothing about other positions.
    void triedStoredNode(boolean taken)
    {
        storedNodeAttempts.tried(keyPos, taken);
    }

    /// Makes the node of the position that the walk is at from the nodes that the given cursors of stored tries
    /// have for it, where everything below the position is the union of what these tries have there (see
    /// [BasicCursor#storedSources]): the children that only one of the tries has are taken in the form that they
    /// are stored in, each with its content and everything below it, where that is one piece which the node writer
    /// can take (see [OnDiskCursor#storedUnitStart]) and the readers of the result can be given the context that it
    /// was written with. The ones that several have are merged from what each of them has stored, if that is also
    /// one piece and the serializer has a way to do this ([OnDiskTrieWriter.DataSerializer#storedBranchMerger]).
    /// The other children are left to the walk: their transitions are in [#storedNodeKept], which the cursor of the
    /// walk must be told before it moves.
    ///
    /// If the content depends on the content above it, the children of a source were written with the context
    /// that the source has below the position. Where the result has another one there, they are given to the merger as
    /// well, which writes their content for that one, or else are walked. The sources are asked about in the order of how
    /// much there is to take from them, as the first can be what decides the context of the result (see
    /// [OnDiskTrieWriter.DataSerializer#hasContext]). The children of a source for which the serializer
    /// [asks for it][OnDiskTrieWriter.DataSerializer#needsMerger] are always given to the merger.
    ///
    /// Returns whether something was taken; if not, the walk goes on as if this had not been called. If the merger has
    /// left out all that was taken, nothing is written ([#storedNodeWritten]). All content of the position must have been
    /// given beforehand.
    boolean takeStoredNode(OnDiskCursor<?>[] sources, int count) throws IOException
    {
        OnDiskTrieWriter.DataSerializer<T> serializer = nodeWriter.serializer;
        storedNodeWritten = false;
        if (sourceCounts.length < count)
        {
            sourceEnds = Arrays.copyOf(sourceEnds, count);
            sourceStarts = Arrays.copyOf(sourceStarts, count);
            sourceTransitions = Arrays.copyOf(sourceTransitions, count);
            sourceIndexes = Arrays.copyOf(sourceIndexes, count);
            sourceCounts = new int[count];
            sourceBytes = new long[count];
        }

        // The transitions that any of the sources has, and the ones that more than one has.
        long[] seen = storedNodeSeen;
        long[] shared = storedNodeShared;
        seen[0] = seen[1] = seen[2] = seen[3] = 0;
        shared[0] = shared[1] = shared[2] = shared[3] = 0;
        boolean insideChains = true;
        int chainsLeft = Integer.MAX_VALUE;
        for (int s = 0; s < count; ++s)
        {
            if (sourceEnds[s] == null)
            {
                sourceEnds[s] = new long[256];
                sourceStarts[s] = new long[256];
                sourceTransitions[s] = new byte[256];
                sourceIndexes[s] = new byte[256];
            }
            byte[] transitions = sourceTransitions[s];
            byte[] indexes = sourceIndexes[s];
            int children = sourceCounts[s] = sources[s].storedChildren(sourceEnds[s], transitions);
            boolean ascending = sources[s].childOrder == OnDiskCursor.ChildOrder.FIRST_CLOSEST;
            // A child that is inside a chain is not something that can be taken.
            if (children == 1 && sourceEnds[s][0] < 0)
                chainsLeft = Math.min(chainsLeft, (int) -sourceEnds[s][0]);
            else
                insideChains = false;
            for (int i = 0; i < children; ++i)
            {
                int transition = transitions[i] & 0xFF;
                // What the other sources have is lost if it is merged by what a damaged one lists.
                if (i > 0 && (transition > (transitions[i - 1] & 0xFF)) != ascending)
                    throw OnDiskCursor.corrupt("node whose children are not in order");
                indexes[transition] = (byte) i;
                long bit = 1L << transition;
                int word = transition >> 6;
                long seenBefore = seen[word];
                shared[word] |= seenBefore & bit;
                seen[word] = seenBefore | bit;
            }
        }
        if (insideChains)
        {
            storedChainsStart = keyPos;
            storedChainsEnd = keyPos + chainsLeft;
            if (storedNodeRefused)
                triedStoredNode(false);
            return false;
        }

        // What is to be walked: the children that more than one source has, until they are merged, and the ones that
        // cannot be taken.
        long[] kept = storedNodeKept;
        kept[0] = shared[0];
        kept[1] = shared[1];
        kept[2] = shared[2];
        kept[3] = shared[3];

        // Where the children begin, if they are pieces that can be taken. For the ones that more than one source has,
        // this only matters if there is something that can merge them.
        StoredBranchMerger merger = serializer.storedBranchMerger();
        boolean anyTakeable = false;
        long total = 0;
        for (int s = 0; s < count; ++s)
        {
            OnDiskCursor<?> source = sources[s];
            long[] ends = sourceEnds[s];
            long[] starts = sourceStarts[s];
            byte[] transitions = sourceTransitions[s];
            int children = sourceCounts[s];
            int maxLength = useOf(source) != NOT_USABLE && nodeWriter.takesStoredUnits(source.childOrder)
                            ? nodeWriter.maxStoredBranchLength(source.childOrder)
                            : 0;
            anyTakeable |= maxLength > 0;
            // In a node that is stored in one piece every child begins where the one listed after it ends.
            boolean onePiece = maxLength > 0 && children > 0 && source.storedChildrenAreOnePiece(ends[0]);
            long bytes = 0;
            for (int i = 0; i < children; ++i)
            {
                int transition = transitions[i] & 0xFF;
                long start = -1;
                long end = ends[i];
                boolean own = (shared[transition >> 6] & (1L << transition)) == 0;
                if (end > 0 && maxLength > 0 && (own || merger != null))
                {
                    start = source.storedUnitStart(end, maxLength);
                    if (start >= 0 && onePiece && i < children - 1 && start != ends[i + 1])
                        throw OnDiskCursor.corrupt("node of one piece whose children are not next to each other");
                }
                if (own)
                {
                    if (start >= 0)
                        bytes += end - start;
                    else
                        kept[transition >> 6] |= 1L << transition;
                }
                starts[i] = start;
            }
            sourceBytes[s] = bytes;
            total += bytes;
        }
        if (merger != null)
            total += selectMerged(merger, count);
        if (total == 0)
        {
            if (merger == null || !anyTakeable)
                triedStoredNode(false);
            return false;
        }

        boolean inPlace = nodeWriter.storedUnitsGoInPlace(total);
        boolean taken = false;
        for (int round = 0; round < count; ++round)
        {
            // the source that has the most to take of the ones that are left
            int s = -1;
            for (int i = 0; i < count; ++i)
                if (sourceBytes[i] > 0 && (s < 0 || sourceBytes[i] > sourceBytes[s]))
                    s = i;
            if (s < 0)
                break;
            sourceBytes[s] = 0;

            OnDiskCursor<?> source = sources[s];
            long[] ends = sourceEnds[s];
            long[] starts = sourceStarts[s];
            byte[] transitions = sourceTransitions[s];
            int children = sourceCounts[s];

            boolean isMerged = useOf(source) == ONLY_MERGED
                               || source.contexts != null && !serializer.hasContext(source.contexts, source.storedBranchContext());
            int units = 0;
            for (int i = 0; i < children; ++i)
            {
                int transition = transitions[i] & 0xFF;
                // the children that this source has alone
                if ((shared[transition >> 6] & (1L << transition)) != 0)
                    continue;
                if (starts[i] < 0)
                    continue;
                if (isMerged)
                {
                    kept[transition >> 6] |= 1L << transition;
                    storedNodeMerged[transition >> 6] |= 1L << transition;
                    continue;
                }
                unitTransitions[units] = (byte) transition;
                unitStarts[units] = starts[i];
                unitEnds[units++] = ends[i];
            }
            if (units == 0)
                continue;

            nodeWriter.attachStoredUnits(nodeAtCurrentPosition(), source, unitTransitions, unitStarts, unitEnds, units, inPlace);
            for (int i = 0; i < units; ++i)
            {
                addPathByte(unitTransitions[i] & 0xFF);
                serializer.storedTaken(source, unitEnds[i], keyBytes, keyPos, unitEnds[i] - unitStarts[i]);
                resetPathLength(keyPos - 1);
            }
            taken = true;
            storedNodeWritten = true;
        }

        if (merger != null)
            taken |= mergeUnits(merger, sources, count, inPlace);
        triedStoredNode(taken);
        storedNodeRefused = !taken;
        return taken;
    }

    /// Where the given source has the child with the given transition in its list, -1 if it does not have it.
    private int indexOfChild(int source, int transition)
    {
        int index = sourceIndexes[source][transition] & 0xFF;
        return index < sourceCounts[source] && (sourceTransitions[source][index] & 0xFF) == transition ? index : -1;
    }

    /// Puts the transitions of the children that are to be merged from what several sources have stored for them in
    /// [#storedNodeMerged]: the ones that all of these sources have as a piece that can be taken, unless the result is
    /// expected to be longer than one can be. Returns how many bytes the results are likely to take at least, which is
    /// what the longest of the pieces for each child does.
    private long selectMerged(StoredBranchMerger merger, int count)
    {
        int maxLength = nodeWriter.maxStoredBranchLength(OnDiskCursor.ChildOrder.FIRST_CLOSEST);
        long bytes = 0;
        for (int word = 0; word < 4; ++word)
        {
            long selected = 0;
            for (long left = storedNodeShared[word]; left != 0; left &= left - 1)
            {
                int transition = word * 64 + Long.numberOfTrailingZeros(left);
                int units = 0;
                long total = 0;
                long longest = 0;
                for (int s = 0; s < count; ++s)
                {
                    int index = indexOfChild(s, transition);
                    if (index < 0)
                        continue;
                    long start = sourceStarts[s][index];
                    if (start < 0)
                    {
                        longest = 0;
                        break;
                    }
                    long length = sourceEnds[s][index] - start;
                    ++units;
                    total += length;
                    longest = Math.max(longest, length);
                }
                if (longest == 0 || merger.isExpectedToExceed(maxLength, units, total))
                    continue;
                selected |= 1L << transition;
                bytes += longest;
            }
            storedNodeMerged[word] = selected;
        }
        return bytes;
    }

    /// Merges the children of the position that have the transitions in [#storedNodeMerged] from what the sources have
    /// stored for them, and makes the results children of the node, unless nothing is left of them. The ones for which
    /// this can be done are taken out of [#storedNodeKept]. Returns whether there are any.
    private boolean mergeUnits(StoredBranchMerger merger, OnDiskCursor<?>[] sources, int count, boolean inPlace) throws IOException
    {
        int maxLength = nodeWriter.maxStoredBranchLength(OnDiskCursor.ChildOrder.FIRST_CLOSEST);
        int units = 0;
        boolean started = false;
        boolean anyMerged = false;
        for (int word = 3; word >= 0; --word)
            for (long left = storedNodeMerged[word]; left != 0; )
            {
                int bit = 63 - Long.numberOfLeadingZeros(left);
                left ^= 1L << bit;
                int transition = word * 64 + bit;
                if (!started)
                {
                    startMerger(merger, sources, count);
                    started = true;
                }

                for (int s = 0; s < count; ++s)
                {
                    int index = indexOfChild(s, transition);
                    if (index < 0)
                        continue;
                    long start = sourceStarts[s][index];
                    long end = sourceEnds[s][index];
                    byte[] target = merger.add(s, (int) (end - start));
                    sources[s].copyStoredBytes(start, end, target, StoredBranchMerger.SLACK);
                }
                int lengthBefore = merger.mergedLength();
                addPathByte(transition);
                boolean merged = merger.merge(maxLength, keyBytes, keyPos);
                resetPathLength(keyPos - 1);
                if (!merged)
                    continue;
                anyMerged = true;
                storedNodeKept[word] &= ~(1L << bit);
                if (merger.mergedLength() == lengthBefore)
                    continue;
                unitTransitions[units] = (byte) transition;
                mergedEnds[units++] = merger.mergedLength();
            }
        if (units == 0)
            return anyMerged;

        // Less can be left than what the sources have.
        if (!storedNodeWritten)
            inPlace = nodeWriter.storedUnitsGoInPlace(merger.mergedLength());
        storedNodeWritten = true;
        nodeWriter.attachUnits(nodeAtCurrentPosition(), merger.mergedBytes(), unitTransitions, mergedEnds, units, inPlace);
        for (int i = 0; i < units; ++i)
        {
            addPathByte(unitTransitions[i] & 0xFF);
            nodeWriter.serializer.storedMerged(keyBytes, keyPos, mergedEnds[i] - (i > 0 ? mergedEnds[i - 1] : 0));
            resetPathLength(keyPos - 1);
        }
        return true;
    }

    /// Prepares for merging children of the current position: gives the merger the contexts that the sources have there,
    /// and the one of the result.
    private void startMerger(StoredBranchMerger merger, OnDiskCursor<?>[] sources, int count)
    {
        merger.start(count);
        for (int s = 0; s < count; ++s)
            if (useOf(sources[s]) != NOT_USABLE)
                merger.setSource(s, sources[s].storedFormat);
        int contextSize = merger.contextSize;
        if (contextSize == 0)
            return;
        // Nothing is merged of a source that is stored in another form, whose context can be something else. It gets
        // the one of a source that is not.
        int known = 0;
        while (useOf(sources[known]) == NOT_USABLE)
            ++known;
        for (int s = 0; s < count; ++s)
        {
            OnDiskCursor<?> source = sources[useOf(sources[s]) != NOT_USABLE ? s : known];
            System.arraycopy(source.contexts, source.storedBranchContext(), merger.contexts, merger.contextStart(s), contextSize);
        }
        nodeWriter.serializer.contextBelow(merger.contexts, merger.contextStart(merger.bestContext(merger.contexts, count)), merger.contextStart(count));
    }

    /// What can be done with the stored branches of the trie that the given cursor reads: something if its content is
    /// stored in the form that the serializer writes. The objects that the tries give for their form are compared once: a
    /// walk takes branches from the same few tries over and over.
    private byte useOf(OnDiskCursor<?> source)
    {
        return source.contentStyle == contentStyle ? useOf(source.storedFormat) : NOT_USABLE;
    }

    private byte useOf(Object sourceFormat)
    {
        for (int i = 0; i < knownFormatCount; ++i)
            if (knownFormats[i] == sourceFormat)
                return knownFormatUses[i];

        Object format = nodeWriter.serializer.storedFormat();
        byte use = format == null || !format.equals(sourceFormat) ? NOT_USABLE
                   : nodeWriter.serializer.needsMerger(sourceFormat) ? ONLY_MERGED
                   : TAKEN_OR_MERGED;
        if (knownFormatCount < knownFormats.length)
        {
            knownFormats[knownFormatCount] = sourceFormat;
            knownFormatUses[knownFormatCount++] = use;
        }
        return use;
    }

    /// Whether what a trie has whose live content is stored in the given form can be given to the serializer's merger.
    final boolean canBeMerged(Object sourceFormat)
    {
        return useOf(sourceFormat) != NOT_USABLE;
    }

    /// Takes the first `length` of the given bytes, which are a unit (see [OnDiskNodeWriter#attachUnits]), as what the trie has
    /// at the position that the walk is at, and below it. The walk must not have given anything for the position, nor give
    /// anything at or below it afterwards.
    final void attachUnit(byte[] bytes, int length) throws IOException
    {
        int transition = keyBytes[keyPos - 1] & 0xFF;
        unitTransitions[0] = (byte) transition;
        mergedEnds[0] = length;
        resetPathLength(keyPos - 1);
        nodeWriter.attachUnits(nodeAtCurrentPosition(), bytes, unitTransitions, mergedEnds, 1, false);
        addPathByte(transition);
        nodeWriter.serializer.storedMerged(keyBytes, keyPos, length);
    }

    private boolean hasContentAtCurrentPosition()
    {
        if (lastNodeOnPath < 0)
            return false;
        OnDiskNodeWriter.Node<T> lastNode = nodesOnPath[lastNodeOnPath];
        return lastNode.depth == keyPos && (lastNode.descentContent != null || lastNode.ascentContent != null);
    }

    private OnDiskNodeWriter.Node<T> nodeAtCurrentPosition()
    {
        if (lastNodeOnPath >= 0)
        {
            OnDiskNodeWriter.Node<T> lastNode = nodesOnPath[lastNodeOnPath];
            if (lastNode.depth == keyPos)
                return lastNode;
            assert lastNode.depth < keyPos;
        }
        return addNewNode(keyPos);
    }

    private OnDiskNodeWriter.Node<T> addNewNode(int depth)
    {
        if (++lastNodeOnPath >= nodesOnPath.length)
            nodesOnPath = Arrays.copyOf(nodesOnPath, lastNodeOnPath * 2);

        OnDiskNodeWriter.Node<T> node = nodesOnPath[lastNodeOnPath];
        if (node == null)
            nodesOnPath[lastNodeOnPath] = node = nodeWriter.newNode();

        node.depth = depth;
        return node;
    }

    /// Complete the nodes the walk has finished with when the cursor ascends to the given position.
    private void ascendTo(long newEncodedPosition) throws IOException
    {
        int newLength = Math.max(Cursor.depth(newEncodedPosition) - 1, -1);
        // If we are returning to an ascent-path position that doesn't advance, prepare to add content to the node at
        // this depth rather than add a new child to parent.
        if (Cursor.isOnReturnPath(newEncodedPosition)
            && (newLength == -1 ||
                (keyBytes[newLength] & 0xFF) == Cursor.incomingTransition(newEncodedPosition)))
            ++newLength;
        completeNodesBelow(newLength);
    }

    /// Complete every node on the path that is deeper than the given depth, deepest first. Each node is given to the
    /// node writer together with the chain of transitions between it and the next shallower node on the path (or the
    /// given depth, whichever is deeper), and is then attached as a child of that parent, which is created if the
    /// path had no node at that depth.
    private void completeNodesBelow(int newLength) throws IOException
    {
        if (lastNodeOnPath < 0)
        {
            // fully empty trie; nothing is written and there is no root
            return;
        }

        // throw away any path that did not result in content
        OnDiskNodeWriter.Node<T> node = nodesOnPath[lastNodeOnPath];
        assert node.depth <= keyPos;
        keyPos = node.depth;

        while (newLength < node.depth)
        {
            --lastNodeOnPath;
            OnDiskNodeWriter.Node<T> next = lastNodeOnPath >= 0 ? nodesOnPath[lastNodeOnPath] : null;
            // The path to reach this node includes the key bytes until there's a node on path or we reach ascent
            // depth - 1: the transition out of that parent, followed by a chain of single-child transitions.
            int stopDepth = (next != null ? Math.max(next.depth, newLength) : newLength);
            if (dropContentWithoutChildren(node))
            {
                // Nothing is left of the node, and thus of the path between it and the next node up, which gets no
                // child from this. If there is no node at the stop depth, none is made.
                keyPos = stopDepth;
                if (next == null || next.depth < keyPos)
                    return;
                node = next;
                continue;
            }
            nodeWriter.complete(node, keyBytes, stopDepth + 1, keyPos);
            keyPos = stopDepth;

            // if reached exhausted, the node just completed is the root
            if (keyPos < 0)
            {
                rootPosition = nodeWriter.finish();
                hasRoot = true;
                return;
            }

            // if reached ascend depth, add node on path. Note that this reuses the node that was just completed.
            if (next == null || next.depth < keyPos)
                next = addNewNode(keyPos);

            // add child with last byte and pointer to child
            nodeWriter.attachCompleted(next, keyBytes[keyPos] & 0xFF);

            node = next;
        }
    }

    /// If the given node, which the walk has left, has no children, drops the content that is not to be kept without
    /// them (see [#shouldPreserveWithoutChildren]). Returns true if this leaves nothing of the node, which must then
    /// not be given to the node writer.
    private boolean dropContentWithoutChildren(OnDiskNodeWriter.Node<T> node)
    {
        if (shouldPreserveWithoutChildren == null || nodeWriter.hasChildren(node))
            return false;

        if (node.descentContent != null && !shouldPreserveWithoutChildren.test(node.descentContent))
        {
            nodeWriter.serializer.dropped(node.descentContent);
            node.descentContent = null;
        }
        if (node.ascentContent != null && !shouldPreserveWithoutChildren.test(node.ascentContent))
        {
            nodeWriter.serializer.dropped(node.ascentContent);
            node.ascentContent = null;
        }
        return node.descentContent == null && node.ascentContent == null && !nodeWriter.hasBranch(node);
    }

    /// Advance the cursor from `prevPosition` with this as the receiver of the transitions it takes, complete the
    /// nodes it ascended out of, and bring the path up to the new position. Returns the new position.
    ///
    /// [BasicCursor#process] cannot drive a writer: it never reports ascents, and nodes are only completed on ascent.
    long step(BasicCursor<?> c, long prevPosition) throws IOException
    {
        return moveTo(c.advanceMultiple(this), prevPosition);
    }

    /// The cursor has advanced from `prevPosition` to `currPosition`, having given the transitions it took on the way
    /// (see [BasicCursor#advanceMultiple]) to this object. Complete the nodes it ascended out of, and bring the path
    /// up to the new position. Returns the new position.
    long moveTo(long currPosition, long prevPosition) throws IOException
    {
        if (Cursor.ascended(currPosition, prevPosition))
        {
            // hand over the nodes that have been completed
            ascendTo(currPosition);

            if (Cursor.isExhausted(currPosition))
                return currPosition;

            // update key tracker
            int depth = Cursor.depth(currPosition);
            if (depth > 0)
            {
                resetPathLength(depth - 1);
                addPathByte(Cursor.incomingTransition(currPosition));
            }
            else
                resetPathLength(0);
        }
        else
            addPathByte(Cursor.incomingTransition(currPosition));

        return currPosition;
    }

    static void writeReversedSized(DataOutputPlus out, long value, int bytes) throws IOException
    {
        // since data is read back-to-front, big endian means writing the top byte last
        out.writeMostSignificantBytes(Long.reverseBytes(value), bytes);
    }

    static void writeReversedVint(DataOutputPlus out, long value) throws IOException
    {
        assert value >= 0;
        if (value < 128)
            out.writeByte((int) value);
        else
        {
            int size = VIntCoding.computeUnsignedVIntSize(value);
            if (size < 9)
            {
                int extraBytes = size - 1;
                long mask = (long) VIntCoding.encodeExtraBytesToRead(extraBytes) << (extraBytes << 3);
                writeReversedSized(out, value | mask, size);
            }
            else
            {
                // The leading byte goes last, like the one writeReversedSized puts in the top byte
                // of the shorter encodings: the reader takes the byte immediately before the value
                // as the leading one.
                out.writeLong(Long.reverseBytes(value));
                out.write((byte) 0xFF);
            }
        }
    }

    static int bytesFor(long delta)
    {
        return 8 - Integer.divideUnsigned(Long.numberOfLeadingZeros(delta | 1L) , 8); // at least 1
    }
}
