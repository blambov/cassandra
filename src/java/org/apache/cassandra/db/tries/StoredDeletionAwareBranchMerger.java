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
/// it has expired. If this can be so ([#setExamined]), the subclass deals with all that is merged of the source like with
/// the content that deletions can apply to. This can leave nothing of a merge.
///
/// Where this or the timestamps of a source say that something of it may have to be changed, a branch that no other source
/// has is first scanned ([#scan]): its nodes are next to each other in the order of a walk, so one pass over its bytes, which
/// takes much less time than a merge, shows all that is in it. If nothing has to be changed the branch is copied, and if all
/// of it is deleted it is skipped. Otherwise this is tried again with its parts, down to the ones that do change.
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

    /// What [#scan] returns: that nothing of the branch changes, which is known without looking at it ([#UNAFFECTED]) or from
    /// having done that ([#UNCHANGED]), that all of it is deleted, or that neither is so, or may not be.
    private static final int UNAFFECTED = 0;
    private static final int UNCHANGED = 1;
    private static final int DELETED = 2;
    private static final int CHANGED = 3;

    /// What [#scanContent] returns: that the content changes, or that it does not, and whether what is below it has the same
    /// context as the content.
    protected static final int CHANGES = -1;
    protected static final int SAME_CONTEXT = 0;
    protected static final int OTHER_CONTEXT = 1;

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
    /// For [#findMarker].
    private final Branch passed = new Branch();
    private final Level passedChildren = new Level(0);

    private final Scans liveScans = new Scans();
    private final Scans deletionScans = new Scans();
    /// For the contexts that a scan has to come back to, the number of branches that were left when they were set aside.
    private final int[] leftWhenSetAside = new int[MAX_DEPTH];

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

    /// Called before a scan, which gives everything that a branch of one source has to [#scanContent] and [#scanMarker], in the
    /// order of a walk except that the deletion branch of a position comes before what is below it.
    ///
    /// @param isExamined whether something may have to be changed or left out for what it is, see [#setExamined]
    /// @param deletedUpTo the timestamp of the deletion of other sources that applies to all of the branch, [#NOT_DELETED] if
    ///                    there is none
    protected abstract void startScan(boolean isExamined, long deletedUpTo);

    /// Looks at live content in a scan. Returns [#CHANGES], which ends the scan, if the result is not to have it as it is,
    /// or if this cannot tell. If a deletion applies to the branch and all content so far is deleted, this is not a change
    /// yet, see [#endScan]. Otherwise returns if what is below the content has the context that it has itself. If not, this
    /// puts that context in `contexts` from the index `contextBelow` on, unless this is negative because there is nothing.
    ///
    /// @param context the index in `contexts` of the context that the content was written with
    protected abstract int scanContent(byte[] bytes, int start, int end, long[] contexts, int context, int contextBelow);

    /// Looks at a marker, written with the context at the index `context` of `contexts`, in a scan. Returns false, which ends
    /// the scan, if the result is not to have it as it is, or if this cannot tell.
    protected abstract boolean scanMarker(byte[] bytes, int start, int end, long[] contexts, int context);

    /// Called at the end of a scan that did not come to a change. Returns whether the result is to have everything that was
    /// given to the scan. If not, all live content is deleted. If so, it is copied, and none of the other methods is called
    /// for it.
    protected abstract boolean endScan();

    /// Sets the least and the greatest timestamp that any live content of the given source can have.
    protected final void setTimestamps(int source, long minTimestamp, long maxTimestamp)
    {
        minTimestamps[source] = minTimestamp;
        // Without a deletion nothing is deleted, whatever its timestamp is.
        maxTimestamps[source] = Math.max(maxTimestamp, NOT_DELETED + 1);
    }

    /// Sets whether everything of the given source has to be looked at, because something of it may have to be changed or left
    /// out even where no other source has anything. What a scan does not find to stay as it is, is then given to
    /// [#applyDeletions] and [#mergeMarkers].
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

    /// Called for every marker that is written by itself, i.e. not copied with others.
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
        liveScans.changes = new int[sources];
        deletionScans.changes = new int[sources];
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
        forgetChanges();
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
        forgetChanges();
        return mergeSelected(0, resultContext) != FAILED;
    }

    @Override
    boolean mergeWithAlternateBranches(int depth, int resultContext, int from, int contentCount, int left, int longest) throws IOException
    {
        deletionLevel(depth).count = 0;
        if (!examines)
            forgetChanges();
        // The deletion branch is a part of the node that is written, and all that it has if nothing is left live.
        return mergePosition(depth, resultContext, from, contentCount, left, longest) == LIVE;
    }

    /// Merges the branches of the level with the given depth, or what the ones of `above`, the level above it, have below
    /// their nodes if it is given, as [StoredBranchMerger] does: no deletion applies to them, and nothing has to be changed.
    /// `isScanned` says whether this is known from a scan, in which the subclass has seen all that this writes.
    private int mergeUnaffected(Level above, int depth, int resultContext, boolean isScanned) throws IOException
    {
        boolean wasExamining = examines;
        int copiedBefore = copied;
        int start = outEnd;
        examines = false;
        boolean merged = above != null ? mergeBelow(above, depth, resultContext) : merge(depth, resultContext);
        examines = wasExamining;
        copied = isScanned ? copiedBefore : copiedBefore + outEnd - start;
        return merged ? LIVE : FAILED;
    }

    // Scans

    /// What is known from the scans of live branches, or of the ones of deletion branches, about the ones that follow.
    private static final class Scans
    {
        /// The number of scans one after the other that have to find a change before most branches are no longer scanned.
        private static final int MANY = 16;
        /// The number of branches of which one is scanned after that.
        private static final int INTERVAL = 8;

        /// For each source, where the last scan that came to something that changes did so: the index in the bytes of the
        /// unit, 0 if there was none.
        int[] changes = new int[0];
        /// The number of scans since the last one that found nothing that changes.
        private int inVain;
        private int untilNext;

        /// Whether it is to be expected that something changes in any branch, as e.g. where all data has expired. Scans then
        /// only add to the time that the merge takes.
        boolean areInVain()
        {
            return inVain >= MANY;
        }

        /// Whether to scan the branch that a source has from `start` to `end`. If not, something in it changes or is expected
        /// to.
        boolean tries(int source, int start, int end)
        {
            int change = changes[source];
            if (change > start && change <= end)
                return false;
            if (areInVain() && --untilNext > 0)
                return false;
            untilNext = INTERVAL;
            return true;
        }

        /// Notes what came of a scan that [#tries] allowed.
        void tried(boolean successful)
        {
            inVain = successful ? 0 : Math.min(inVain + 1, MANY);
        }
    }

    private void forgetChanges()
    {
        Arrays.fill(liveScans.changes, 0, sourceCount, 0);
        Arrays.fill(deletionScans.changes, 0, sourceCount, 0);
    }

    /// Tells what becomes of a live branch that only one source has, from `start` to the end of `node`, where nothing but a
    /// deletion of others with the given timestamp applies to it. Scans it if this is not known.
    private int scan(Branch branch, int node, int start, long deletedUpTo)
    {
        int source = branch.source;
        boolean isExamined = mustBeExamined(source);
        if (deletedUpTo == NOT_DELETED || deletedUpTo < minTimestamps[source])
        {
            if (!isExamined)
                return UNAFFECTED;
        }
        else if (deletedUpTo >= maxTimestamps[source])
            return DELETED;

        if (!liveScans.tries(source, start, node >> 8))
            return CHANGED;
        startScan(isExamined, deletedUpTo);
        int change = scanLive(branch, node, start);
        liveScans.tried(change == 0);
        if (change > 0)
        {
            liveScans.changes[source] = change;
            return CHANGED;
        }
        return endScan() ? UNCHANGED : DELETED;
    }

    /// The same for a branch of a deletion branch, where no other source has a deletion.
    private int scanDeletions(Branch branch, int node, int start)
    {
        int source = branch.source;
        if (!mustBeExamined(source))
            return UNAFFECTED;
        if (!deletionScans.tries(source, start, node >> 8))
            return CHANGED;
        startScan(true, NOT_DELETED);
        int end = scanMarkers(branch, node, branch.context);
        deletionScans.tried(end >= 0);
        if (end < 0)
            return CHANGED;
        if (end != start)
            throw OnDiskCursor.corrupt("deletion branch that does not fit the piece that it is in");
        endScan();
        return UNCHANGED;
    }

    private boolean mustBeExamined(int source)
    {
        return examines && examined[source];
    }

    /// Gives all contents of a live branch, and the markers in the deletion branches that it has, to the subclass, until it
    /// comes to one that changes. Returns the index where this ends, or 0 if nothing changes.
    ///
    /// A node is written after everything below it, starting with its last child. What precedes its bytes is thus the first of
    /// its children, or, if it has none, the next child of the closest node above it that has one left. To find where the
    /// branch begins it is enough to know how many children all nodes together have left.
    private int scanLive(Branch branch, int node, int start)
    {
        byte[] bytes = branch.bytes;
        int context = branch.context;
        int code = node & 0xFF;
        // What is before this index is left to be scanned.
        int end = node >> 8;
        // The branches of which something is left.
        int left = 1;
        // The contexts that apply again once there are fewer branches left than when they were set aside.
        int setAside = 0;
        int contextsBefore = contextsEnd;
        makeRoomForContext();
        // Where the deletion branch of the last partition is, which is scanned before what is between the two.
        int deletionsStart = 0;
        int deletionsEnd = -1;
        int change = 0;
        while (true)
        {
            boolean hasChild = true;
            if (code < OnDiskWriteNodeType.CHAIN_BITS)
            {
                int contentEnd = end;
                end -= code;
                if (scanContent(bytes, end, contentEnd, contexts, context, -1) == CHANGES)
                {
                    change = contentEnd;
                    break;
                }
                hasChild = false;
            }
            else if (code < OnDiskWriteNodeType.PREFIX_BITS)
            {
                if (isChain(code))
                    end -= (code & 63) + 1;
                else
                {
                    int children = countChildren(bytes, code, end);
                    end -= sizeOfList(code, children);
                    left += children - 1;
                }
            }
            else
            {
                checkContentNode(code);
                hasChild = (code & OnDiskWriteNodeType.PREFIX_HAS_CHILD) != 0;
                int length = lengthEndingAt(bytes, end);
                int contentEnd = end - vintLength(bytes, end - 1);
                end = contentEnd - length;
                int result = scanContent(bytes, end, contentEnd, contexts, context, contextsEnd);
                if (result == CHANGES || setAside == MAX_DEPTH)
                {
                    change = contentEnd;
                    break;
                }
                if (hasAlternateBranch(code))
                {
                    if (deletionsEnd >= 0)
                        throw OnDiskCursor.corrupt("deletion branch inside another");
                    int childrenEnd = endOfChildren(bytes, end);
                    deletionsEnd = startOfChildren(bytes, end, childrenEnd);
                    deletionsStart = scanMarkers(branch, nodeEndingAt(bytes, deletionsEnd), result == OTHER_CONTEXT ? contextsEnd : context);
                    if (deletionsStart < 0)
                    {
                        change = contentEnd;
                        break;
                    }
                    end = childrenEnd;
                }
                if (result == OTHER_CONTEXT && hasChild)
                {
                    leftWhenSetAside[setAside++] = left;
                    context = contextsEnd;
                    contextsEnd += contextSize;
                    makeRoomForContext();
                }
            }

            if (!hasChild)
            {
                if (end == deletionsEnd)
                {
                    end = deletionsStart;
                    deletionsEnd = -1;
                }
                if (--left == 0)
                    break;
                while (setAside > 0 && left < leftWhenSetAside[setAside - 1])
                {
                    --setAside;
                    contextsEnd -= contextSize;
                    context = setAside > 0 ? contextsEnd - contextSize : branch.context;
                }
            }
            code = bytes[--end] & 0xFF;
        }
        contextsEnd = contextsBefore;
        if (change == 0 && end != start)
            throw OnDiskCursor.corrupt("branch that does not fit the piece that it is in");
        return change;
    }

    /// Makes sure that there is room for a context after [#contextsEnd].
    private void makeRoomForContext()
    {
        contextsEnd += contextSize;
        ensureContexts();
        contextsEnd -= contextSize;
    }

    /// As [#scanLive] for the branch of a deletion branch that the given node leads to, which was written with the given
    /// context. Returns where it begins, or -1 if a marker changes.
    private int scanMarkers(Branch branch, int node, int context)
    {
        byte[] bytes = branch.bytes;
        int code = node & 0xFF;
        int end = node >> 8;
        int left = 1;
        while (true)
        {
            int markers = 0;
            boolean hasChild = true;
            if (code < OnDiskWriteNodeType.CHAIN_BITS)
            {
                markers = 1;
                hasChild = false;
            }
            else if (code < OnDiskWriteNodeType.PREFIX_BITS)
            {
                if (isChain(code))
                    end -= (code & 63) + 1;
                else
                {
                    int children = countChildren(bytes, code, end);
                    end -= sizeOfList(code, children);
                    left += children - 1;
                }
            }
            else
            {
                checkMarkerNode(code);
                markers = Integer.bitCount(code & (OnDiskWriteNodeType.PREFIX_HAS_DESCENT_CONTENT | OnDiskWriteNodeType.PREFIX_HAS_ASCENT_CONTENT));
                hasChild = (code & OnDiskWriteNodeType.PREFIX_HAS_CHILD) != 0;
            }
            for (; markers > 0; --markers)
            {
                int length = code;
                if (code >= OnDiskWriteNodeType.CHAIN_BITS)
                {
                    length = lengthEndingAt(bytes, end);
                    end -= vintLength(bytes, end - 1);
                }
                if (!scanMarker(bytes, end - length, end, contexts, context))
                {
                    deletionScans.changes[branch.source] = end;
                    return -1;
                }
                end -= length;
            }
            if (!hasChild && --left == 0)
                return end;
            code = bytes[--end] & 0xFF;
        }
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
        checkContentNode(code);
        int length = lengthEndingAt(bytes, end);
        end -= vintLength(bytes, end - 1);
        content.set(branch, end - length, end);
        end -= length;

        int childrenEnd = endOfChildren(bytes, end);
        int childrenStart = startOfChildren(bytes, end, childrenEnd);
        if (childrenStart <= branch.start || childrenStart > childrenEnd || hasChildren != childrenStart < childrenEnd)
            throw OnDiskCursor.corrupt("alternate branch that is not next to the children of its node");
        deletions.branches[deletions.count++].set(branch.source, bytes, branch.start, nodeEndingAt(bytes, childrenStart), index);
        branch.start = childrenStart;
        branch.node = hasChildren ? nodeEndingAt(bytes, childrenEnd) : NONE;
        if (hasChildren && hasContent(branch.node))
            throw OnDiskCursor.corrupt("content that does not fit the piece that it is in");
    }

    /// Checks the code of a node that has content, is not a leaf, and can have a deletion branch.
    private static void checkContentNode(int code)
    {
        int others = OnDiskWriteNodeType.PREFIX_HAS_ASCENT_CONTENT | OnDiskWriteNodeType.PREFIX_HAS_CHILD;
        if ((code & ~others) != (OnDiskWriteNodeType.PREFIX_BITS | OnDiskWriteNodeType.PREFIX_HAS_DESCENT_CONTENT))
            throw OnDiskCursor.corrupt("node with code " + code + " inside one piece");
    }

    /// Where the children of a node with a deletion branch end, given where its content starts. The size of the children is
    /// between the two, if there are any.
    private static int endOfChildren(byte[] bytes, int contentStart)
    {
        int pointerBytes = bytes[contentStart - 1];
        if (pointerBytes < 0 || pointerBytes > Integer.BYTES)
            throw OnDiskCursor.corrupt("alternate branch that is outside the piece of its node");
        return contentStart - 1 - pointerBytes;
    }

    /// Where these children start, which is where the deletion branch ends.
    private static int startOfChildren(byte[] bytes, int contentStart, int childrenEnd)
    {
        int pointerBytes = contentStart - 1 - childrenEnd;
        return pointerBytes > 0 ? childrenEnd - pointer(bytes, contentStart - 1, pointerBytes) : childrenEnd;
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
            affected |= minTimestamps[branch.source] <= deletedUpTo || mustBeExamined(branch.source);
            only = branch;
            ++left;
        }
        if (left == 0)
            return NOTHING;
        boolean isScanned = false;
        if (left == 1)
        {
            int result = scan(only, only.node, only.start, deletedUpTo);
            if (result == DELETED)
                return NOTHING;
            affected = result == CHANGED;
            isScanned = result == UNCHANGED;
            if (!affected && isSameContext(contexts, only.context, resultContext))
                return copyBranch(level, only, isScanned) ? LIVE : FAILED;
        }
        if (depth == MAX_DEPTH)
            return FAILED;
        if (!affected)
            return mergeUnaffected(level, depth, resultContext, isScanned);
        deletionLevel(depth).count = 0;
        return mergeBelow(level, deletionLevel(depth - 1), depth, resultContext);
    }

    /// Merges what the branches of the given levels have below the nodes that they are at, and writes what is left of it
    /// to the two outputs, ending with the node that leads to it. `depth` is the one of the levels below.
    private int mergeBelow(Level level, DeletionLevel deletions, int depth, int resultContext) throws IOException
    {
        int passed = NOTHING;
        int source = onlySource(level, deletions);
        if (source >= 0)
        {
            passed = passBranches(level, deletions, source, resultContext);
            if (passed == FAILED || onlySource(level, deletions) < 0)
                return passed;
        }

        if (depth == MAX_DEPTH)
            return FAILED;
        // If these are chains that begin with the same transition, they are what is to be merged below.
        Level below = level(depth);
        DeletionLevel deletionsBelow = deletionLevel(depth);
        int transition = below.addChains(level, -1);
        if (transition != Level.NO_COMMON_TRANSITION)
            transition = deletionsBelow.addChains(deletions, transition);
        int merged;
        if (transition == Level.NO_COMMON_TRANSITION)
            merged = mergeChildren(level, deletions, depth, resultContext);
        else
        {
            deletionsBelow.transition = -1;
            merged = mergeSelected(depth, resultContext);
        }
        return merged == FAILED ? FAILED : passed | merged;
    }

    /// Copies what the given source has below the nodes that the given levels are at, where no other has anything, or skips
    /// it, if it need not be merged. Leaves the branches that this was done for with nothing below their nodes, and returns
    /// what was written.
    private int passBranches(Level level, DeletionLevel deletions, int source, int resultContext)
    {
        int written = NOTHING;
        long deletedUpTo = deletedUpToByOthers(source);
        // The deletions of the source itself do not apply to its live content.
        Branch live = withNode(level.of(source));
        if (live != null)
        {
            int result = isSameContext(contexts, live.context, resultContext) ? scan(live, live.node, live.start, deletedUpTo) : CHANGED;
            // The deletions are needed for the merge of the live content.
            if (result == CHANGED)
                return NOTHING;
            if (result != DELETED)
            {
                if (!copyBranch(level, live, result == UNCHANGED))
                    return FAILED;
                written = LIVE;
            }
            live.node = NONE;
        }

        Branch deletion = withNode(deletions.of(source));
        if (deletion == null || deletedUpTo != NOT_DELETED || !isSameDeletionContext(contexts, deletion.context, deletionContext))
            return written;
        int result = scanDeletions(deletion, deletion.node, deletion.start);
        if (result == CHANGED)
            return written;
        switchOutput();
        boolean copied = copyBranch(deletions, deletion, result == UNCHANGED);
        switchOutput();
        if (!copied || !passDeletions(deletion, deletion.node))
            return FAILED;
        deletion.node = NONE;
        return written | DELETIONS;
    }

    /// As [#copyBranch(Level, Branch)] for a branch of which it may be known from a scan that nothing in it changes.
    private boolean copyBranch(Level level, Branch branch, boolean isScanned)
    {
        if (!isScanned)
            return copyBranch(level, branch);
        // The subclass has seen what is in it, and the scan has checked its nodes.
        int length = endOf(branch.node) - branch.start;
        if (!hasRoom(length))
            return false;
        System.arraycopy(branch.bytes, branch.start, out, outEnd, length);
        outEnd += length;
        // The node can be the rest of a chain node.
        out[outEnd - 1] = (byte) branch.node;
        return true;
    }

    /// As [#copyChildren(Level, Branch, int, int)] for children of which it may be known from scans that nothing in them
    /// changes.
    private boolean copyChildren(Level level, Branch branch, int first, int last, boolean areScanned)
    {
        int copiedBefore = copied;
        boolean areCopied = copyChildren(level, branch, first, last);
        if (areScanned)
            copied = copiedBefore;
        return areCopied;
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
                for (int i = 0; i < level.count; ++i)
                    affected |= mustBeExamined(level.branches[i].source);
            }
            else
            {
                int kept = 0;
                for (int i = 0; i < level.count; ++i)
                {
                    Branch branch = level.branches[i];
                    if (maxTimestamps[branch.source] <= deletedUpTo)
                        continue;
                    affected |= minTimestamps[branch.source] <= deletedUpTo || mustBeExamined(branch.source);
                    level.branches[i] = level.branches[kept];
                    level.branches[kept++] = branch;
                }
                level.count = kept;
                if (kept == 0)
                    return NOTHING;
            }
            if (!affected)
                return mergeUnaffected(null, depth, resultContext, false);
            if (level.count == 1)
            {
                Branch only = level.branches[0];
                int result = scan(only, only.node, only.start, deletedUpTo);
                if (result == DELETED)
                    return NOTHING;
                if (result != CHANGED && isSameContext(contexts, only.context, resultContext))
                    return copyBranch(level, only, true) ? LIVE : FAILED;
                if (result != CHANGED)
                    return mergeUnaffected(null, depth, resultContext, true);
            }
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
            if (source >= 0)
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

    /// The source of the branches whose last child that is left has the given transition, -1 if there are several, or if this
    /// is a live one that is expected to change. ([#mergeSelected] scans some of these too, but no deletions.)
    private int onlySourceWith(Level level, Level deletions, int transition)
    {
        int source = -1;
        boolean expectsChange = true;
        for (int i = 0; i < level.count + deletions.count; ++i)
        {
            Level from = i < level.count ? level : deletions;
            Branch branch = from.branches[i < level.count ? i : i - level.count];
            if (from.nextTransition(branch) != transition)
                continue;
            if (source >= 0 && branch.source != source)
                return -1;
            source = branch.source;
            expectsChange &= from == level && mustBeExamined(source) && liveScans.areInVain();
        }
        return expectsChange ? -1 : source;
    }

    /// Copies the last of the children that are left, which only the given source has, together with the ones before them for
    /// which this is so too, or skips them, as far as they need not be merged. Returns [#FAILED] if there is no room for them,
    /// and [#NOTHING] if there are none.
    private int passChildren(Level level, DeletionLevel deletions, int source, int resultContext)
    {
        // What the others have next. The same deletion of theirs applies to everything after it.
        int before = Math.max(level.lastTransitionLeft(source), deletions.lastTransitionLeft(source));
        long deletedUpTo = deletedUpToByOthers(source);
        int passed = NOTHING;

        // The deletions of the source itself do not apply to its live content.
        Branch live = level.of(source);
        if (live != null && level.nextTransition(live) > before)
        {
            passed = passLiveChildren(level, live, before, deletedUpTo, resultContext);
            if (passed == FAILED)
                return FAILED;
            // The ones that are before the next child are needed when this is merged.
            before = Math.max(before, level.nextTransition(live));
        }

        Branch deletion = deletions.of(source);
        if (deletion == null || deletedUpTo != NOT_DELETED || !isSameDeletionContext(contexts, deletion.context, deletionContext))
            return passed;
        int last = deletion.nextChild;
        boolean areScanned = false;
        while (deletions.nextTransition(deletion) > before)
        {
            int child = deletion.nextChild;
            int result = scanDeletions(deletion, deletions.childNodes[child], deletions.childStart(deletion, child));
            if (result == CHANGED)
                break;
            areScanned = result == UNCHANGED;
            --deletion.nextChild;
        }
        int first = deletion.nextChild + 1;
        if (first > last)
            return passed;
        switchOutput();
        boolean areCopied = copyChildren(deletions, deletion, first, last, areScanned);
        switchOutput();
        return areCopied && passDeletions(deletion, deletions.childNodes[first]) ? DELETIONS : FAILED;
    }

    /// Does this for the live children of the given branch that have transitions after `before`.
    private int passLiveChildren(Level level, Branch live, int before, long deletedUpTo, int resultContext)
    {
        // All have to be written with another context, if they are not deleted.
        if (deletedUpTo < maxTimestamps[live.source] && !isSameContext(contexts, live.context, resultContext))
            return NOTHING;
        int lastLeft = live.nextChild;
        // The ones after the next child up to this one are to be copied.
        int last = lastLeft;
        boolean areScanned = false;
        while (level.nextTransition(live) > before)
        {
            int child = live.nextChild;
            int result = scan(live, level.childNodes[child], level.childStart(live, child), deletedUpTo);
            if (result == CHANGED)
                break;
            --live.nextChild;
            if (result == DELETED)
            {
                if (child < last && !copyChildren(level, live, child + 1, last, areScanned))
                    return FAILED;
                last = live.nextChild;
            }
            else
                areScanned = result == UNCHANGED;
        }
        if (live.nextChild < last && !copyChildren(level, live, live.nextChild + 1, last, areScanned))
            return FAILED;
        return live.nextChild < lastLeft ? LIVE : NOTHING;
    }
}
