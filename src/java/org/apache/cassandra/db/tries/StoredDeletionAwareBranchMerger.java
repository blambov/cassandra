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

/// Merges stored branches of deletion-aware tries: where the units have positions with deletion branches, merges these
/// too, as the range tries that they are, and applies the deletions of each source to the live content of the others.
/// See "Merging stored branches" in [OnDiskTrie.md](./OnDiskTrie.md).
///
/// The live content and the deletions below such a position are followed together, like all that is merged starting with
/// the last child of every node. What has been passed when the merge comes to something is thus all that is after it, and
/// the deletion that applies there in a source is the one that applies before the last marker of that source that was
/// passed (as a range trie has a marker wherever this changes). The strongest of the ones of all sources is what is
/// deleted in the result.
///
/// The subclass knows what the markers and the content are, and keeps the deletions that apply. All that this class needs
/// to know of them is their timestamps: what is deleted is the content whose timestamp is not greater than the one of the
/// deletion. With the least and the greatest timestamp of everything that a source has ([#setTimestamps]), much of what
/// is inside a range that another source has deleted need not be looked at: it is copied if all of it is newer, and
/// skipped if all of it is older.
///
/// Something of a source may also have to be changed or left out for what it is, whatever the others have, e.g. because
/// it has expired. If this can be so, nothing of the source is copied ([#setExamined]), and the subclass deals with all
/// that it has like with the content that deletions can apply to. This can leave nothing of a merge.
///
/// A partition that takes more than a unit can has its deletion branch and the live data below the same position in
/// several. What the sources have for one position inside the deletion branch can still be merged like this
/// ([#mergeInside]): there is then a unit of the live branch and one of the deletion branch, and the merge begins with the
/// deletions that apply where the units do. This is only done if these are also the ones that apply after the units, i.e.
/// if every range that has one of its ends in a unit also has the other there, so that the walk can go on as if there had
/// been no deletions.
public abstract class StoredDeletionAwareBranchMerger extends StoredBranchMerger
{
    /// The timestamp that stands for no deletion, see [#deletedUpTo].
    protected static final long NOT_DELETED = Long.MIN_VALUE;
    /// The length that no marker in the result may exceed.
    protected static final int MAX_MARKER_LENGTH = 64;

    /// What the parts of the merge return: that it cannot be done, or what is left of what was merged, which is nothing
    /// or one or both of the others.
    private static final int FAILED = -1;
    private static final int NOTHING = 0;
    private static final int LIVE = 1;
    private static final int DELETIONS = 2;

    /// The branches of the deletion branches of the sources that are merged at each level, next to the live ones in
    /// [#levels].
    private final DeletionLevel[] deletionLevels = new DeletionLevel[MAX_DEPTH];
    /// The markers that the branches have on the ascent path of a position.
    private Content[] ascentMarkers = new Content[0];

    /// Whether a deletion branch is being merged, and the index in [#contexts] of the context that the result is read with.
    private boolean mergesDeletionBranch;
    private int deletionContext;
    /// The sources that have to be examined, and whether what is being merged has something of one of them.
    private boolean[] examined = new boolean[0];
    private boolean examines;
    /// For [#passDeletions].
    private final Branch passed = new Branch();
    private final Level passedChildren = new Level(0);

    /// The deletion branch that is being made, in the output that is not in use: [#out] is the one of the live branch
    /// unless [#switchOutput] was called.
    private byte[] otherOut = new byte[1 << 10];
    private Output otherOutput = new Output(otherOut);
    private int otherOutEnd;
    private int otherOutLimit;

    /// For each source, the bytes of its unit of the deletion branch, as the ones of the live units.
    private byte[][] deletionUnitBytes = new byte[0][];
    /// What the units are of that are merged, if they are inside a deletion branch, null otherwise.
    private StoredUnits unitsInside;
    /// For [#mergeUnitsInside].
    private final Content lastMarker = new Content();

    /// The depth of the level of the position whose content is given to [#mergeContents].
    private int positionDepth;

    private long[] minTimestamps = new long[0];
    private long[] maxTimestamps = new long[0];

    protected StoredDeletionAwareBranchMerger(int contextSize)
    {
        super(contextSize);
    }

    // What subclasses provide. The markers are given with the number of the source that they are of, and with its
    // context at the position that has the deletion branch.

    /// Whether deletions can be merged. If not, neither is anything else that is in the same unit as one.
    protected abstract boolean mergesDeletions();

    /// Prepares for the deletion branches of a position: no deletion applies after what they have, in any of the given
    /// number of sources.
    protected abstract void startDeletions(int sources);

    /// Merges the markers that several sources have at one position, on one side of what is below it: makes the deletion
    /// that each of these has before the position the one that applies in the source, and writes the marker that the result
    /// is to have to `target`, starting with index 0. Returns its length, [#NO_CONTENT] if the result is to have none, or
    /// [#CANNOT_MERGE].
    ///
    /// @param markers the first `count` elements are the markers
    /// @param resultContext the index in `contexts` of the context that the result is read with
    protected abstract int mergeMarkers(Content[] markers, int count, long[] contexts, int resultContext, byte[] target);

    /// Makes the deletion that a source has before the given marker the one that applies in the source. What the source
    /// has from this marker on is in the result as it is. Returns false if the marker cannot be read.
    protected abstract boolean passMarker(Content marker, long[] contexts);

    /// Called after [#startDeletions] if what is merged is inside a deletion branch: makes the given deletion, which is what
    /// the cursor of the trie presents, null for none, the one that applies in the given source.
    protected abstract void setDeletion(int source, Object deletion);

    /// Called when this was done for all sources.
    protected abstract void deletionsSet();

    /// Whether the deletion that a source has after the given marker is the one that applies in the source.
    protected abstract boolean isSameDeletionAfter(Content marker, long[] contexts);

    /// The timestamp of the strongest of the deletions that apply in any of the sources, [#NOT_DELETED] if there is none.
    protected abstract long deletedUpTo();

    /// The same without the given source.
    protected abstract long deletedUpToByOthers(int source);

    /// Whether the deletions that were written with one of the given contexts mean the same with the other.
    protected abstract boolean isSameDeletionContext(long[] contexts, int start1, int start2);

    /// Applies the deletions to content that [#mergeContents] has put at the given place in the array, and does what else
    /// has to be done to it where a source is examined ([#isExamining]): changes it to what is left of it, which must give
    /// the same context to what is below it. Returns the length of that, [#NO_CONTENT] if it is nothing, or
    /// [#CANNOT_MERGE].
    ///
    /// @param context the index in `contexts` of the context that the content is read with
    protected abstract int applyDeletions(byte[] content, int start, int length, long[] contexts, int context);

    /// Whether the content that starts at the given index is to be in the result if there is nothing below it.
    protected abstract boolean isKeptWithoutChildren(byte[] content, int start);

    /// Whether the marker that starts at the given index is to be in the result if its deletion branch has nothing below
    /// it.
    protected abstract boolean isMarkerKeptWithoutChildren(byte[] marker, int start);

    /// Sets the least and the greatest timestamp that any live content of the given source can have.
    protected final void setTimestamps(int source, long minTimestamp, long maxTimestamp)
    {
        minTimestamps[source] = minTimestamp;
        // Without a deletion nothing is deleted, whatever its timestamp is.
        maxTimestamps[source] = Math.max(maxTimestamp, NOT_DELETED + 1);
    }

    /// Sets whether [#applyDeletions] and [#mergeMarkers] have to be given everything of the given source, because they may
    /// change or leave out something of it even where no other source has anything.
    protected final void setExamined(int source, boolean isExamined)
    {
        examined[source] = isExamined;
    }

    /// Whether what is being merged has something of a source that has to be examined. If not, content and markers are only
    /// to be merged and deleted. The methods below are only called if it has.
    protected final boolean isExamining()
    {
        return examines;
    }

    /// Called at the start of a merge that has something of a source that has to be examined, before [#startDeletions].
    protected void startExamining()
    {
    }

    /// Called for the content of a position, when what is below it has been dealt with, and what [#applyDeletions] has left
    /// of it is written, or is left out because nothing is below it ([#isKeptWithoutChildren]).
    protected void contentDone(byte[] content, int start, boolean isWritten)
    {
    }

    /// Called for every marker that is written.
    protected void markerWritten(byte[] marker, long[] contexts, int context)
    {
    }

    /// Called where nothing is left of all that the units have at and below the path with the given length that leads to the
    /// position with the given number (see [#positionNumber]). All paths that begin with the first `lengthAbove` + 1 bytes
    /// of it begin with all of it in all units.
    protected void nothingLeft(int position, int lengthAbove, int pathLength)
    {
    }

    /// A number for the position whose content is being merged, to ask for its path with while the merge is at or below it.
    protected final int positionNumber()
    {
        return positionDepth;
    }

    /// The length of the path of the position with the given number.
    protected final int pathLength(int position)
    {
        return deletionLevels[position].pathLength;
    }

    /// Puts the first `length` bytes of the path of the position with the given number in `target`, starting at the given
    /// index.
    protected final void copyPath(int position, byte[] target, int targetStart, int length)
    {
        int count = Math.min(length, unitPathLength);
        System.arraycopy(unitPath, 0, target, targetStart, count);
        for (int depth = 0; depth <= position && count < length; ++depth)
        {
            DeletionLevel level = deletionLevels[depth];
            if (level.transition >= 0)
                target[targetStart + count++] = (byte) level.transition;
            // The first transition of a chain is the last of its bytes.
            for (int i = 1; i <= level.chainLength && count < length; ++i)
                target[targetStart + count++] = level.chainBytes[level.chainEnd - i];
        }
        assert count == length;
    }

    // The merge

    /// The branches that are merged of the deletion branches, and what is written of them.
    private static final class DeletionLevel extends Level
    {
        /// The markers that the branches have on the descent path of the position.
        final Content[] descentMarkers;
        int descentCount;

        /// The merged marker of the ascent path. The one of the descent path is in [#content].
        final byte[] ascentMarker = new byte[MAX_MARKER_LENGTH + SLACK];

        /// How the path of the position goes on from the one of the level above, if something is examined: with the
        /// transition to a child, unless this is negative as it always is for the first level, and the `chainLength` ones
        /// before `chainEnd` in `chainBytes`, starting with the last.
        int transition = -1;
        byte[] chainBytes;
        int chainEnd;
        int chainLength;
        int pathLength;

        DeletionLevel(int sources)
        {
            super(sources);
            descentMarkers = newContents(sources);
            content = new byte[MAX_MARKER_LENGTH + SLACK];
        }
    }

    @Override
    void start(int sources)
    {
        super.start(sources);
        deletionLevel(0).count = 0;
    }

    @Override
    void ensureSources(int sources)
    {
        super.ensureSources(sources);
        ascentMarkers = newContents(sources);
        minTimestamps = new long[sources];
        maxTimestamps = new long[sources];
        examined = new boolean[sources];
        deletionUnitBytes = Arrays.copyOf(deletionUnitBytes, sources);
        Arrays.fill(deletionLevels, null);
    }

    private DeletionLevel deletionLevel(int depth)
    {
        DeletionLevel level = deletionLevels[depth];
        if (level == null)
            deletionLevels[depth] = level = new DeletionLevel(ascentMarkers.length);
        return level;
    }

    /// Exchanges the output of the live branch and the one of the deletion branch.
    private void switchOutput()
    {
        byte[] bytes = out;
        out = otherOut;
        otherOut = bytes;
        Output output = this.output;
        this.output = otherOutput;
        otherOutput = output;
        int end = outEnd;
        outEnd = otherOutEnd;
        otherOutEnd = end;
        int limit = outLimit;
        outLimit = otherOutLimit;
        otherOutLimit = limit;
    }

    // Units inside a deletion branch

    /// Adds the unit that a source has of its deletion branch to the ones to be merged next by [#mergeInside], as [#add] does
    /// for live ones.
    final byte[] addDeletions(int source, int length)
    {
        byte[] bytes = deletionUnitBytes[source];
        if (bytes == null || bytes.length < length + 2 * SLACK)
            deletionUnitBytes[source] = bytes = new byte[Math.max(length + 2 * SLACK, 1 << 10)];
        DeletionLevel top = deletionLevel(0);
        top.branches[top.count++].set(source, bytes, SLACK, SLACK + length, contextStart(source));
        return bytes;
    }

    /// Merges the units that were added since [#start] for one position inside a deletion branch, as [#merge(int, byte[], int)]
    /// does. `units` has a source for every one that this was started with. There can be two results: the one of the live
    /// units is in [#mergedBytes], and the one of the deletions in [#mergedDeletions]. Returns false if the units cannot be
    /// merged, or if one of the results would be longer than `maxLength`.
    final boolean mergeInside(StoredUnits units, int maxLength, byte[] path, int pathLength) throws IOException
    {
        unitsInside = units;
        DeletionLevel deletions = deletionLevel(0);
        int total = 0;
        for (int i = 0; i < deletions.count; ++i)
            total += deletions.branches[i].node - deletions.branches[i].start;
        try
        {
            return merge(maxLength, path, pathLength, deletions.count, total);
        }
        finally
        {
            unitsInside = null;
        }
    }

    /// What the last [#mergeInside] has made of the deletions.
    final byte[] mergedDeletions()
    {
        return otherOut;
    }

    final int mergedDeletionsLength()
    {
        return otherOutEnd;
    }

    @Override
    int otherLength()
    {
        return unitsInside != null ? otherOutEnd : 0;
    }

    private boolean mergeUnitsInside(int resultContext) throws IOException
    {
        mergesDeletionBranch = true;
        deletionContext = resultContext;
        // What is purged of a deletion that only covers the units also matters for what is written of them.
        examines = false;
        for (int i = 0; i < sourceCount; ++i)
            examines |= examined[i];
        if (examines)
            startExamining();
        startDeletions(sourceCount);
        for (int i = 0; i < sourceCount; ++i)
            setDeletion(i, unitsInside.get(i).covering);
        deletionsSet();

        DeletionLevel deletions = deletionLevel(0);
        for (int i = 0; i < deletions.count; ++i)
        {
            Branch branch = deletions.branches[i];
            branch.node = nodeEndingAt(branch.bytes, branch.node);
            // The one that applies before the unit has to apply after it too.
            findMarker(branch, branch.node, false, lastMarker);
            if (!isSameDeletionAfter(lastMarker, contexts))
                return false;
        }
        startOtherOutput(maxUnitLength);
        return mergeSelected(0, resultContext) != FAILED;
    }

    private void startOtherOutput(int maxLength)
    {
        otherOutEnd = 0;
        otherOutLimit = maxLength;
        if (otherOut.length < maxLength + SLACK)
        {
            otherOut = new byte[Math.max(maxLength + SLACK, otherOut.length * 2)];
            otherOutput = new Output(otherOut);
        }
    }

    @Override
    boolean mergeUnits(int resultContext) throws IOException
    {
        if (unitsInside != null)
            return mergeUnitsInside(resultContext);

        mergesDeletionBranch = false;
        examines = false;
        for (int i = 0; i < levels[0].count; ++i)
            examines |= examined[levels[0].branches[i].source];
        if (!examines)
            return super.mergeUnits(resultContext);

        startExamining();
        startDeletions(sourceCount);
        DeletionLevel deletions = deletionLevel(0);
        deletions.count = 0;
        return mergeAll(0, resultContext) != FAILED;
    }

    @Override
    boolean mergeWithAlternateBranches(int depth, int resultContext, int from, int contentCount, int left, int longest) throws IOException
    {
        deletionLevel(depth).count = 0;
        // The deletion branch is a part of the node that is written, and all that it has if nothing is left live.
        return mergePosition(depth, resultContext, from, contentCount, left, longest) == LIVE;
    }

    /// Merges the branches of the level with the given depth, or what the ones of `above`, the level above it, have below
    /// their nodes if it is given, as [StoredBranchMerger] does: no deletion applies to them, and none has to be examined.
    private int mergeUnaffected(Level above, int depth, int resultContext) throws IOException
    {
        boolean wasExamining = examines;
        int copiedBefore = copied;
        int start = outEnd;
        examines = false;
        boolean merged = above != null ? mergeBelow(above, depth, resultContext) : merge(depth, resultContext);
        examines = wasExamining;
        copied = copiedBefore + outEnd - start;
        return merged ? LIVE : FAILED;
    }

    /// Merges the branches of the given level, of which there are ones of deletion branches or ones that have content
    /// that can be deleted or has to be examined, and writes what is left of them at the end of the two outputs.
    private int mergeAll(int depth, int resultContext) throws IOException
    {
        Level level = levels[depth];
        DeletionLevel deletions = deletionLevels[depth];

        Branch first = level.count > 0 ? level.branches[0] : deletions.branches[0];
        byte[] chainBytes = first.bytes;
        int chainEnd = first.node >> 8;
        int chainLength = commonTransitions(level, deletions);
        if (chainLength > 0)
        {
            level.passTransitions(0, chainLength);
            deletions.passTransitions(0, chainLength);
        }
        int lengthAbove = 0;
        if (examines)
        {
            deletions.chainBytes = chainBytes;
            deletions.chainEnd = chainEnd;
            deletions.chainLength = chainLength;
            // The path of the units ends with the transition to them.
            lengthAbove = depth > 0 ? deletionLevels[depth - 1].pathLength : unitPathLength - 1;
            deletions.pathLength = lengthAbove + (depth == 0 || deletions.transition >= 0 ? 1 : 0) + chainLength;
        }

        int result = mergePosition(depth, resultContext, 0, 0, 0, 0);
        if (result == NOTHING && examines)
            nothingLeft(depth, lengthAbove, deletions.pathLength);
        if (result <= NOTHING || chainLength == 0)
            return result;
        if ((result & LIVE) != 0 && !writeTransitions(chainBytes, chainEnd, chainLength))
            return FAILED;
        if ((result & DELETIONS) != 0)
        {
            switchOutput();
            boolean written = writeTransitions(chainBytes, chainEnd, chainLength);
            switchOutput();
            if (!written)
                return FAILED;
        }
        return result;
    }

    /// The number of transitions that all branches of the two levels begin with, as [#commonTransitions] finds it.
    private static int commonTransitions(Level level, Level deletions)
    {
        if (deletions.count == 0)
            return commonTransitions(level.branches, level.count);
        int common = commonTransitions(deletions.branches, deletions.count);
        if (level.count == 0 || common == 0)
            return common;
        common = Math.min(common, commonTransitions(level.branches, level.count));
        if (common == 0)
            return 0;
        Branch live = level.branches[0];
        Branch deletion = deletions.branches[0];
        return commonBefore(live.bytes, live.node >> 8, deletion.bytes, deletion.node >> 8, common);
    }

    /// Merges what the branches of the given level have at the position that they are at, which is not inside a chain that
    /// all of them have, and below it.
    ///
    /// The contents of the first `from` of the live branches have been taken already: `contentCount` of them had some, the
    /// longest of which has the length `longest`, and `left` have something below the position.
    private int mergePosition(int depth, int resultContext, int from, int contentCount, int left, int longest) throws IOException
    {
        Level level = levels[depth];
        DeletionLevel deletions = deletionLevels[depth];
        Branch[] branches = level.branches;
        int count = level.count;
        // Whether this is the position that has the deletion branches.
        boolean startsDeletions = false;
        for (int i = from; i < count; ++i)
        {
            Branch branch = branches[i];
            if (hasContent(branch.node))
            {
                Content content = contents[contentCount];
                content.branch = i;
                if (hasAlternateBranch(branch.node))
                {
                    if (mergesDeletionBranch && !startsDeletions)
                        throw OnDiskCursor.corrupt("deletion branch inside another");
                    // Without content above it, it is read with another context.
                    if (!mergesDeletions() || (branch.node & OnDiskWriteNodeType.PREFIX_HAS_DESCENT_CONTENT) == 0)
                        return FAILED;
                    startsDeletions = true;
                    mergesDeletionBranch = true;
                    takeContentAndDeletions(branch, content, deletions, contentCount);
                }
                else
                    takeContent(branch, content);
                longest = Math.max(longest, content.end - content.start);
                ++contentCount;
            }
            if (branch.node != NONE)
                ++left;
        }

        // The live content. What it gives to what is below it does not depend on whether it is deleted.
        int contextsBefore = contextsEnd;
        int contextAbove = resultContext;
        int contentLength = NO_CONTENT;
        // With nothing below it, it can be written to its place.
        boolean inPlace = left == 0 && !startsDeletions;
        if (contentCount > 0)
        {
            int contextsBelow = -1;
            if (!inPlace)
            {
                if (level.content.length < longest + MAX_CONTENT_GROWTH + SLACK)
                    level.content = new byte[longest + MAX_CONTENT_GROWTH + SLACK];
                contextsBelow = contextsEnd;
                contextsEnd += (contentCount + 1) * contextSize;
                ensureContexts();
            }
            positionDepth = depth;
            contentLength = mergeContents(contents, contentCount, contentCount == count, contexts, resultContext, contextsBelow,
                                          inPlace ? out : level.content, inPlace ? outEnd : 0);
            if (contentLength == CANNOT_MERGE)
                return FAILED;
            if (!inPlace)
            {
                for (int i = 0; i < contentCount; ++i)
                    branches[contents[i].branch].context = contextsBelow + i * contextSize;
                resultContext = contextsBelow + contentCount * contextSize;
            }
        }

        int start = outEnd;
        if (startsDeletions)
        {
            startDeletions(sourceCount);
            // The deletions are read with the context that the content of the position gives.
            for (int i = 0; i < deletions.count; ++i)
                deletions.branches[i].context = contextsBefore + deletions.branches[i].context * contextSize;
            deletionContext = resultContext;
            startOtherOutput(outLimit - outEnd);
        }

        // The deletions that apply before the end of what is below the position.
        int ascentLength = NO_CONTENT;
        int deletionsLeft = 0;
        if (deletions.count > 0)
        {
            int ascentCount = 0;
            deletions.descentCount = 0;
            for (int i = 0; i < deletions.count; ++i)
            {
                Branch branch = deletions.branches[i];
                if (hasContent(branch.node))
                    ascentCount = takeMarkers(branch, deletions, ascentCount);
                if (branch.node != NONE)
                    ++deletionsLeft;
            }
            if (ascentCount > 0)
            {
                ascentLength = mergeMarkers(ascentMarkers, ascentCount, contexts, deletionContext, deletions.ascentMarker);
                if (ascentLength == CANNOT_MERGE)
                    return FAILED;
            }
        }

        int below = NOTHING;
        if (deletionsLeft > 0)
            below = mergeBelow(level, deletions, depth + 1, resultContext);
        else if (left > 0)
            below = mergeLiveBelow(level, depth + 1, resultContext);
        if (below == FAILED)
            return FAILED;
        boolean hasLive = (below & LIVE) != 0;
        boolean hasDeletions = (below & DELETIONS) != 0;

        // What applies now is what applies after the position on the descent path, i.e. to its content.
        byte[] content = inPlace ? out : level.content;
        int contentStart = inPlace ? outEnd : 0;
        if (contentLength != NO_CONTENT)
        {
            contentLength = applyDeletions(content, contentStart, contentLength, contexts, contextAbove);
            if (contentLength == CANNOT_MERGE)
                return FAILED;
        }
        contextsEnd = contextsBefore;

        if (deletions.count > 0)
        {
            int descentLength = NO_CONTENT;
            if (deletions.descentCount > 0)
            {
                descentLength = mergeMarkers(deletions.descentMarkers, deletions.descentCount, contexts, deletionContext, deletions.content);
                if (descentLength == CANNOT_MERGE)
                    return FAILED;
            }
            if (!hasDeletions)
            {
                if (descentLength != NO_CONTENT && !isMarkerKeptWithoutChildren(deletions.content, 0))
                    descentLength = NO_CONTENT;
                if (ascentLength != NO_CONTENT && !isMarkerKeptWithoutChildren(deletions.ascentMarker, 0))
                    ascentLength = NO_CONTENT;
            }
            if (descentLength != NO_CONTENT || ascentLength != NO_CONTENT)
            {
                switchOutput();
                boolean written = writeMarkers(deletions.content, descentLength, deletions.ascentMarker, ascentLength, hasDeletions);
                switchOutput();
                if (!written)
                    return FAILED;
                hasDeletions = true;
                if (examines && descentLength != NO_CONTENT)
                    markerWritten(deletions.content, contexts, deletionContext);
                if (examines && ascentLength != NO_CONTENT)
                    markerWritten(deletions.ascentMarker, contexts, deletionContext);
            }
        }

        if (startsDeletions)
        {
            deletions.count = 0;
            mergesDeletionBranch = false;
            // Every deletion ends where its branch does. If this is not so the walk will say what it makes of it.
            if (deletedUpTo() != NOT_DELETED || contentLength == NO_CONTENT)
                return FAILED;
            if (hasDeletions)
            {
                if (examines)
                    contentDone(content, contentStart, true);
                return writeWithDeletions(content, contentLength, start, hasLive) ? LIVE : FAILED;
            }
        }

        if (contentLength != NO_CONTENT)
        {
            boolean isWritten = hasLive || isKeptWithoutChildren(content, contentStart);
            if (examines)
                contentDone(content, contentStart, isWritten);
            if (isWritten)
            {
                if (!inPlace)
                {
                    if (!hasRoom(contentLength))
                        return FAILED;
                    copyFew(content, 0, out, outEnd, contentLength);
                }
                if (!completeContent(contentLength, hasLive))
                    return FAILED;
                hasLive = true;
            }
        }
        return (hasLive ? LIVE : NOTHING) | (hasDeletions ? DELETIONS : NOTHING);
    }

    /// As [#takeContent] for the node of a position that has a deletion branch, which is added to the given level, with
    /// `index` in the place of its context, and taken out of the live branch.
    private static void takeContentAndDeletions(Branch branch, Content content, Level deletions, int index)
    {
        byte[] bytes = branch.bytes;
        int code = branch.node & 0xFF;
        int end = branch.node >> 8;
        boolean hasChildren = (code & OnDiskWriteNodeType.PREFIX_HAS_CHILD) != 0;
        if ((code & ~OnDiskWriteNodeType.PREFIX_HAS_CHILD) != (OnDiskWriteNodeType.PREFIX_BITS | OnDiskWriteNodeType.PREFIX_HAS_DESCENT_CONTENT | OnDiskWriteNodeType.PREFIX_HAS_ASCENT_CONTENT))
            throw OnDiskCursor.corrupt("node with code " + code + " inside one piece");
        int length = lengthEndingAt(bytes, end);
        end -= vintLength(bytes, end - 1);
        content.set(branch, end - length, end);
        end -= length;

        // The deletion branch, whose distance is given if there is something in between, ends where the children begin.
        int pointerBytes = bytes[--end];
        if (pointerBytes < 0 || pointerBytes > Integer.BYTES)
            throw OnDiskCursor.corrupt("alternate branch that is outside the piece of its node");
        int childrenEnd = end - pointerBytes;
        int childrenStart = pointerBytes > 0 ? childrenEnd - pointer(bytes, end, pointerBytes) : childrenEnd;
        if (childrenStart <= branch.start || childrenStart > childrenEnd || hasChildren != childrenStart < childrenEnd)
            throw OnDiskCursor.corrupt("alternate branch that is not next to the children of its node");
        deletions.branches[deletions.count++].set(branch.source, bytes, branch.start, nodeEndingAt(bytes, childrenStart), index);
        branch.start = childrenStart;
        branch.node = hasChildren ? nodeEndingAt(bytes, childrenEnd) : NONE;
        if (hasChildren && hasContent(branch.node))
            throw OnDiskCursor.corrupt("content that does not fit the piece that it is in");
    }

    /// Finds the markers of the node that the given branch of a deletion branch is at, and moves the branch on to what is
    /// below it. The one of the ascent path is put at the index `ascentCount` of [#ascentMarkers]. Returns the number of
    /// markers that these have then.
    private int takeMarkers(Branch branch, DeletionLevel deletions, int ascentCount)
    {
        byte[] bytes = branch.bytes;
        int code = branch.node & 0xFF;
        int end = branch.node >> 8;
        if (code < OnDiskWriteNodeType.CHAIN_BITS)
        {
            // a leaf, whose code is the length of its marker
            deletions.descentMarkers[deletions.descentCount++].set(branch, end - code, end);
            end -= code;
            branch.node = NONE;
        }
        else
        {
            checkMarkerNode(code);
            if ((code & OnDiskWriteNodeType.PREFIX_HAS_DESCENT_CONTENT) != 0)
            {
                int length = lengthEndingAt(bytes, end);
                end -= vintLength(bytes, end - 1);
                deletions.descentMarkers[deletions.descentCount++].set(branch, end - length, end);
                end -= length;
            }
            if ((code & OnDiskWriteNodeType.PREFIX_HAS_ASCENT_CONTENT) != 0)
            {
                int length = lengthEndingAt(bytes, end);
                end -= vintLength(bytes, end - 1);
                ascentMarkers[ascentCount++].set(branch, end - length, end);
                end -= length;
            }
            branch.node = (code & OnDiskWriteNodeType.PREFIX_HAS_CHILD) != 0 ? nodeEndingAt(bytes, end) : NONE;
        }
        if (branch.node == NONE ? end != branch.start : hasContent(branch.node))
            throw OnDiskCursor.corrupt("marker that does not fit the piece that it is in");
        return ascentCount;
    }

    private static void checkMarkerNode(int code)
    {
        int contents = OnDiskWriteNodeType.PREFIX_HAS_DESCENT_CONTENT | OnDiskWriteNodeType.PREFIX_HAS_ASCENT_CONTENT;
        if ((code & ~(contents | OnDiskWriteNodeType.PREFIX_HAS_CHILD)) != OnDiskWriteNodeType.PREFIX_BITS || (code & contents) == 0)
            throw OnDiskCursor.corrupt("node with code " + code + " inside one piece");
    }

    /// Makes the deletion that applies before everything that the given branch of a deletion branch has at and below the
    /// given node the one that applies in its source.
    private boolean passDeletions(Branch branch, int node)
    {
        // It is the one before the first marker.
        Content marker = ascentMarkers[0];
        findMarker(branch, node, true, marker);
        return passMarker(marker, contexts);
    }

    /// Finds the first or the last marker of what the given branch of a deletion branch has at and below the given node.
    private void findMarker(Branch branch, int node, boolean isFirst, Content marker)
    {
        byte[] bytes = branch.bytes;
        while (true)
        {
            int code = node & 0xFF;
            int end = node >> 8;
            int length;
            if (code < OnDiskWriteNodeType.CHAIN_BITS)
                length = code;
            else if (code < OnDiskWriteNodeType.PREFIX_BITS)
            {
                if (isChain(node))
                    node = nodeEndingAt(bytes, end - (code & 63) - 1);
                else
                {
                    passed.set(branch.source, bytes, branch.start, node, branch.context);
                    int children = listChildren(passedChildren, passed, 0);
                    node = passedChildren.childNodes[isFirst ? 0 : children - 1];
                }
                continue;
            }
            else
            {
                checkMarkerNode(code);
                length = lengthEndingAt(bytes, end);
                end -= vintLength(bytes, end - 1);
                // The marker of the descent path, which is the first, is before what is below the position, and the one of
                // the ascent path after it.
                boolean hasDescent = (code & OnDiskWriteNodeType.PREFIX_HAS_DESCENT_CONTENT) != 0;
                boolean hasAscent = (code & OnDiskWriteNodeType.PREFIX_HAS_ASCENT_CONTENT) != 0;
                if (!isFirst && hasDescent && hasAscent)
                {
                    end -= length;
                    length = lengthEndingAt(bytes, end);
                    end -= vintLength(bytes, end - 1);
                }
                else if ((isFirst ? !hasDescent : !hasAscent) && (code & OnDiskWriteNodeType.PREFIX_HAS_CHILD) != 0)
                {
                    node = nodeEndingAt(bytes, end - length);
                    continue;
                }
            }
            if (end - length < branch.start)
                throw OnDiskCursor.corrupt("marker that does not fit the piece that it is in");
            marker.set(branch, end - length, end);
            return;
        }
    }

    /// Writes the node with the markers of a position, of which there is at least one, after what is below it.
    private boolean writeMarkers(byte[] descent, int descentLength, byte[] ascent, int ascentLength, boolean hasChildren) throws IOException
    {
        // Their lengths take one byte.
        if (!hasRoom(Math.max(descentLength, 0) + Math.max(ascentLength, 0) + 3))
            return false;
        if (ascentLength == NO_CONTENT)
        {
            copyFew(descent, 0, out, outEnd, descentLength);
            return completeContent(descentLength, hasChildren);
        }

        copyFew(ascent, 0, out, outEnd, ascentLength);
        outEnd += ascentLength;
        out[outEnd++] = (byte) ascentLength;
        int code = OnDiskWriteNodeType.PREFIX_BITS | OnDiskWriteNodeType.PREFIX_HAS_ASCENT_CONTENT;
        if (descentLength != NO_CONTENT)
        {
            copyFew(descent, 0, out, outEnd, descentLength);
            outEnd += descentLength;
            out[outEnd++] = (byte) descentLength;
            code |= OnDiskWriteNodeType.PREFIX_HAS_DESCENT_CONTENT;
        }
        if (hasChildren)
            code |= OnDiskWriteNodeType.PREFIX_HAS_CHILD;
        out[outEnd++] = (byte) code;
        return true;
    }

    /// Writes the node of a position with the deletion branch that has been made, which is put in front of what is below
    /// the position in the live branch, i.e. at `start`.
    private boolean writeWithDeletions(byte[] content, int contentLength, int start, boolean hasChildren) throws IOException
    {
        int distance = outEnd - start;
        int pointerBytes = OnDiskWriteNodeType.sizeAlternateBranchPointer(distance);
        if (!hasRoom(otherOutEnd + pointerBytes + 1 + contentLength))
            return false;
        System.arraycopy(out, start, out, start + otherOutEnd, distance);
        System.arraycopy(otherOut, 0, out, start, otherOutEnd);
        outEnd += otherOutEnd;

        output.moveTo(outEnd);
        if (pointerBytes > 0)
            OnDiskBaseTrieWriter.writeReversedSized(output, distance, pointerBytes);
        output.writeByte(pointerBytes);
        outEnd += pointerBytes + 1;
        copyFew(content, 0, out, outEnd, contentLength);
        outEnd += contentLength;
        return completeNode(contentLength, OnDiskWriteNodeType.PREFIX_HAS_ASCENT_CONTENT | (hasChildren ? OnDiskWriteNodeType.PREFIX_HAS_CHILD : 0));
    }

    /// Merges what the live branches of the given level have below the nodes that they are at, where none of the deletion
    /// branches has anything. The same deletion applies to all of it. `depth` is the one of the level below.
    private int mergeLiveBelow(Level level, int depth, int resultContext) throws IOException
    {
        int left = 0;
        // Whether something may have to be done to what is left, other than merging it.
        boolean affected = false;
        long deletedUpTo = deletedUpTo();
        Branch only = null;
        for (int i = 0; i < level.count; ++i)
        {
            Branch branch = level.branches[i];
            if (branch.node == NONE)
                continue;
            if (maxTimestamps[branch.source] <= deletedUpTo)
            {
                branch.node = NONE;
                continue;
            }
            affected |= minTimestamps[branch.source] <= deletedUpTo || examined[branch.source];
            only = branch;
            ++left;
        }
        if (left == 0)
            return NOTHING;
        if (left == 1 && !affected && isSameContext(contexts, only.context, resultContext))
            return copyBranch(level, only) ? LIVE : FAILED;
        if (depth == MAX_DEPTH)
            return FAILED;
        if (!affected)
            return mergeUnaffected(level, depth, resultContext);
        deletionLevel(depth).count = 0;
        return mergeBelow(level, deletionLevel(depth - 1), depth, resultContext);
    }

    /// Merges what the branches of the given levels have below the nodes that they are at, and writes what is left of it
    /// to the two outputs, ending with the node that leads to it. `depth` is the one of the levels below.
    private int mergeBelow(Level level, DeletionLevel deletions, int depth, int resultContext) throws IOException
    {
        // What only one of the sources has is copied if nothing has to be done to it.
        int source = onlySource(level, deletions);
        if (source >= 0 && !examined[source] && deletedUpToByOthers(source) == NOT_DELETED)
        {
            Branch live = withNode(level.of(source));
            Branch deletion = withNode(deletions.of(source));
            if ((live == null || isSameContext(contexts, live.context, resultContext))
                && (deletion == null || isSameDeletionContext(contexts, deletion.context, deletionContext)))
            {
                if (live != null && !copyBranch(level, live))
                    return FAILED;
                if (deletion != null)
                {
                    switchOutput();
                    boolean copied = copyBranch(deletions, deletion);
                    switchOutput();
                    if (!copied || !passDeletions(deletion, deletion.node))
                        return FAILED;
                }
                return (live != null ? LIVE : NOTHING) | (deletion != null ? DELETIONS : NOTHING);
            }
        }

        if (depth == MAX_DEPTH)
            return FAILED;
        // If these are chains that begin with the same transition, they are what is to be merged below.
        Level below = level(depth);
        DeletionLevel deletionsBelow = deletionLevel(depth);
        int transition = below.addChains(level, -1);
        if (transition != Level.NO_COMMON_TRANSITION)
            transition = deletionsBelow.addChains(deletions, transition);
        if (transition == Level.NO_COMMON_TRANSITION)
            return mergeChildren(level, deletions, depth, resultContext);
        deletionsBelow.transition = -1;
        return mergeSelected(depth, resultContext);
    }

    private static Branch withNode(Branch branch)
    {
        return branch != null && branch.node != NONE ? branch : null;
    }

    /// The source of the branches that have something below the nodes that the given levels are at, -1 if there are
    /// several.
    private static int onlySource(Level level, Level deletions)
    {
        int source = -1;
        for (int i = 0; i < level.count + deletions.count; ++i)
        {
            Branch branch = i < level.count ? level.branches[i] : deletions.branches[i - level.count];
            if (branch.node == NONE || branch.source == source)
                continue;
            if (source >= 0)
                return -1;
            source = branch.source;
        }
        return source;
    }

    /// Merges the branches that were put in the levels of the given depth.
    private int mergeSelected(int depth, int resultContext) throws IOException
    {
        Level level = levels[depth];
        if (deletionLevels[depth].count == 0)
        {
            // The same deletion applies to all of it.
            long deletedUpTo = deletedUpTo();
            boolean affected = false;
            if (deletedUpTo == NOT_DELETED)
            {
                for (int i = 0; examines && i < level.count; ++i)
                    affected |= examined[level.branches[i].source];
            }
            else
            {
                int kept = 0;
                for (int i = 0; i < level.count; ++i)
                {
                    Branch branch = level.branches[i];
                    if (maxTimestamps[branch.source] <= deletedUpTo)
                        continue;
                    affected |= minTimestamps[branch.source] <= deletedUpTo || examined[branch.source];
                    level.branches[i] = level.branches[kept];
                    level.branches[kept++] = branch;
                }
                level.count = kept;
                if (kept == 0)
                    return NOTHING;
            }
            if (!affected)
                return mergeUnaffected(null, depth, resultContext);
        }
        return mergeAll(depth, resultContext);
    }

    /// As [#mergeBelow] for nodes of which some list children, or lead on with different transitions.
    private int mergeChildren(Level level, DeletionLevel deletions, int depth, int resultContext) throws IOException
    {
        level.listAllChildren();
        deletions.listAllChildren();
        Level below = level(depth);
        DeletionLevel deletionsBelow = deletionLevel(depth);
        while (true)
        {
            int transition = Math.max(level.lastTransitionLeft(-1), deletions.lastTransitionLeft(-1));
            if (transition < 0)
                break;

            int source = onlySourceWith(level, deletions, transition);
            if (source >= 0 && (!examined[source] || deletedUpTo() != NOT_DELETED))
            {
                int passed = passChildren(level, deletions, source, resultContext);
                if (passed == FAILED)
                    return FAILED;
                if (passed != NOTHING)
                    continue;
            }

            below.count = 0;
            deletionsBelow.count = 0;
            deletionsBelow.transition = transition;
            level.moveChildren(transition, below);
            deletions.moveChildren(transition, deletionsBelow);
            int merged = mergeSelected(depth, resultContext);
            if (merged == FAILED)
                return FAILED;
            if ((merged & LIVE) != 0)
                level.addMerged(transition, outEnd);
            if ((merged & DELETIONS) != 0)
                deletions.addMerged(transition, otherOutEnd);
        }

        int result = NOTHING;
        if (level.merged > 0)
        {
            if (!writeNode(level))
                return FAILED;
            result |= LIVE;
        }
        if (deletions.merged > 0)
        {
            switchOutput();
            boolean written = writeNode(deletions);
            switchOutput();
            if (!written)
                return FAILED;
            result |= DELETIONS;
        }
        return result;
    }

    /// The source of the branches whose last child that is left has the given transition, -1 if there are several.
    private static int onlySourceWith(Level level, Level deletions, int transition)
    {
        int source = -1;
        for (int i = 0; i < level.count + deletions.count; ++i)
        {
            Level from = i < level.count ? level : deletions;
            Branch branch = from.branches[i < level.count ? i : i - level.count];
            if (from.nextTransition(branch) != transition || branch.source == source)
                continue;
            if (source >= 0)
                return -1;
            source = branch.source;
        }
        return source;
    }

    /// Deals with the last of the children that are left, which only the given source has, together with the ones before
    /// them for which this is so too, if they can be copied, or skipped because all of it is deleted. Returns [#FAILED]
    /// if there is no room for them, and [#NOTHING] if they have to be merged.
    private int passChildren(Level level, DeletionLevel deletions, int source, int resultContext)
    {
        // What the others have next
        int before = Math.max(level.lastTransitionLeft(source), deletions.lastTransitionLeft(source));
        Branch live = level.of(source);
        Branch deletion = deletions.of(source);
        int liveNext = live != null ? level.nextTransition(live) : -1;
        int deletionNext = deletion != null ? deletions.nextTransition(deletion) : -1;
        long deletedByOthers = deletedUpToByOthers(source);

        boolean copiesDeletions = deletionNext > before
                                  && !examined[source]
                                  && deletedByOthers == NOT_DELETED
                                  && isSameDeletionContext(contexts, deletion.context, deletionContext);
        // Without its deletions, the live children that are after them can be.
        if (!copiesDeletions)
            before = Math.max(before, deletionNext);
        boolean hasLive = liveNext > before;
        if (hasLive)
        {
            if (!copiesDeletions && maxTimestamps[source] <= deletedUpTo())
            {
                level.passChildrenAfter(live, before);
                return LIVE;
            }
            if (examined[source] || deletedByOthers >= minTimestamps[source] || !isSameContext(contexts, live.context, resultContext))
                return NOTHING;
            if (!copyChildrenAfter(level, live, before))
                return FAILED;
        }
        if (!copiesDeletions)
            return hasLive ? LIVE : NOTHING;

        switchOutput();
        boolean copied = copyChildrenAfter(deletions, deletion, before);
        switchOutput();
        // The one that was copied last is the first of them.
        return copied && passDeletions(deletion, deletions.childNodes[deletion.nextChild + 1]) ? DELETIONS : FAILED;
    }
}
