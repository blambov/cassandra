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
import java.util.NoSuchElementException;

import org.agrona.DirectBuffer;

import org.apache.cassandra.utils.Closeable;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/// One walk of a basic deletion-aware trie, presented as a sequence of tries (sections) that together hold its
/// content, transformed on the way. This is for consumers that take a whole trie at a time, e.g. the writers of
/// on-disk tries, when what the source holds has to be divided among several of them at places that are only
/// decided as the walk reaches them.
///
/// The source must be made of branches that each start with live content for which [#isBoundary] is true, with no
/// content or deletion outside these branches, and no boundary inside another: e.g. a trie of partitions, each under
/// its key with a marker at its root. A section is a run of consecutive branches. It starts with the branch that
/// ended the one before, and ends before the first branch for which the consumer's [SectionEnd] says so, which is
/// asked at the root of every branch after the section's first.
///
/// The subclass sees all content in the order of the walk: [#mapBoundary] the content at the root of each branch,
/// together with the path that leads to it, [#mapContent] every other live content and [#mapDeletion] every deletion
/// boundary (the one at the root of a branch after the content of that root). What these return is what the sections
/// present; null leaves the content or deletion out. A boundary that is left out still divides the walk.
///
/// The sections share the cursor of the source: a section must be walked to its end before the next one is taken,
/// and can only be walked once. [#close] releases the cursor.
///
/// @param <T> The content type for live data in the trie
/// @param <D> The deletion marker type
public abstract class BasicTrieSections<T, D extends RangeState<D>> implements Closeable
{
    /// Tells a section where to end.
    public interface SectionEnd<T>
    {
        /// Whether the section that is being walked ends before the branch whose root has the given (mapped) content,
        /// which is null if the mapping has left it out. If it does, that branch is the first of the next section.
        boolean endsBefore(T boundary);

        /// Whether the consumer has to be asked about the branches whose paths begin with the first `length` bytes
        /// of `path` (which must not be changed or kept), i.e. whether the section can end before one of them. If
        /// not, the sections can present that part of the source in the form that it is stored in, where it is
        /// stored (see [BasicCursor#storedBranch]): the consumer is then not asked about the branches in it, and
        /// does not see their roots unless it walks what it is offered.
        default boolean canEndUnder(byte[] path, int length)
        {
            return true;
        }
    }

    private final BasicDeletionAwareTrie<T, D> trie;
    /// The cursor of the source, made when the first section is asked about.
    private BasicDeletionAwareCursor<T, D> source;
    /// The position of the source.
    private long position;
    /// The path of the position of the source, which has as many bytes as the position is deep.
    private byte[] path = new byte[64];
    /// The mapped content and deletion of the position of the source, unless they are still to be mapped. Inside a branch
    /// they are read and mapped when they are first asked for, or when the walk goes on from the position: what the
    /// consumer takes as it is stored ([Section#storedUnits]) is neither.
    private T content;
    private D deletion;
    private boolean contentToMap;
    private boolean deletionToMap;
    /// The depth of the root of the branch that the source is in, -1 if it is not in one.
    private int branchDepth = -1;
    /// The depth of the position above the branches of which the consumer has last taken children as they are
    /// stored, while the source is below it; -1 otherwise. No section can end there, see [Section#storedSources].
    private int takenAboveBranchesDepth = -1;
    /// Whether the source is at the root of a branch that no section has presented yet.
    private boolean atNextBoundary;
    /// The section that was taken last.
    private Section current;

    /// Takes the transitions that the source gives when it descends more than one level, for the path, and passes
    /// them on to the consumer of the section.
    private final BasicCursor.TransitionsReceiver pathCollector = new BasicCursor.TransitionsReceiver()
    {
        @Override
        public void addPathByte(int nextByte)
        {
            setPathByte(collected++, nextByte);
            receiver.addPathByte(nextByte);
        }

        @Override
        public void addPathBytes(DirectBuffer buffer, int pos, int count)
        {
            ensurePath(collected + count);
            buffer.getBytes(pos, path, collected, count);
            collected += count;
            receiver.addPathBytes(buffer, pos, count);
        }
    };
    /// The number of bytes of the path that are known while the source advances, and what the consumer of the
    /// section gave to receive them.
    private int collected;
    private BasicCursor.TransitionsReceiver receiver;

    protected BasicTrieSections(BasicDeletionAwareTrie<T, D> trie)
    {
        this.trie = trie;
    }

    /// Whether the given content of the source is at the root of a branch.
    protected abstract boolean isBoundary(T content);

    /// Called when the walk reaches the root of a branch, with its content and the path that leads to it (the first
    /// `length` bytes of `path`, which must not be changed or kept). Returns what the sections present in its place.
    protected abstract T mapBoundary(T content, byte[] path, int length);

    /// Called for the live content of each position inside a branch other than its root. Returns what the sections
    /// present in its place.
    protected abstract T mapContent(T content);

    /// Called for each deletion boundary. Returns what the sections present in its place.
    protected abstract D mapDeletion(D deletion);

    /// Called when the walk has reached the end of the source.
    protected void onExhausted()
    {
    }

    /// Whether the sections can present what the source has below a position in the form that it is stored in, if
    /// the source has it in one (see [BasicCursor#storedBranch]). If they do and the consumer takes the stored form,
    /// what is below the position is not walked and thus not mapped, so this can only be true if the mapping would
    /// return it all as it is, or if the consumer does what it does.
    ///
    /// @param insideBranch whether the position is at or below the root of a branch; if not, what is below it has
    ///                     whole branches, whose roots are then not given to [#mapBoundary]
    protected boolean canPresentStored(boolean insideBranch)
    {
        return false;
    }

    /// Called when the consumer has taken something in the form that it is stored in, in place of walking it:
    /// everything below the current position of the walk, or some of the children of that position, each with
    /// everything below it (see [BasicCursor#storedChildrenTaken]). The path of the position is the first
    /// `length` bytes of `path`, which must not be changed or kept. `anyWritten` tells whether the consumer has written
    /// anything of it.
    protected void onStoredTaken(boolean insideBranch, byte[] path, int length, boolean anyWritten)
    {
    }

    /// Whether there is another section, i.e. a branch that no section has presented.
    public boolean hasNext()
    {
        assert current == null || current.done : "The previous section has not been walked to its end";
        if (source == null)
            start();
        return atNextBoundary;
    }

    /// The (mapped) content at the root of the first branch of the next section.
    public T nextBoundary()
    {
        if (!hasNext())
            throw new NoSuchElementException();
        return content;
    }

    /// The next section, which ends where the given object says, or with the source.
    public BasicDeletionAwareTrie<T, D> next(SectionEnd<? super T> end)
    {
        if (!hasNext())
            throw new NoSuchElementException();

        Section section = current = new Section(end);
        atNextBoundary = false;
        return () ->
        {
            assert !section.taken : "A section can only be walked once";
            section.taken = true;
            return section;
        };
    }

    @Override
    public void close()
    {
        if (source != null)
            source.close();
    }

    private void ensurePath(int length)
    {
        if (length > path.length)
            path = Arrays.copyOf(path, Math.max(length, path.length * 2));
    }

    private void setPathByte(int index, int value)
    {
        ensurePath(index + 1);
        path[index] = (byte) value;
    }

    /// Takes the source to the root of its first branch.
    private void start()
    {
        source = trie.basicCursor();
        position = source.getPositionAndAssertFresh();
        while (true)
        {
            T sourceContent = BasicCursor.content(source, position);
            D sourceDeletion = BasicDeletionAwareCursor.deletion(source, position);
            if (sourceContent != null && isBoundary(sourceContent))
            {
                atBoundary(sourceContent, sourceDeletion);
                atNextBoundary = true;
                return;
            }
            if (sourceContent != null || sourceDeletion != null)
                throw new IllegalArgumentException("The trie has " + (sourceContent != null ? "content " + sourceContent : "deletion " + sourceDeletion) +
                                                   " outside the branches that its sections are made of, at " + Cursor.toString(position));

            position = source.advance();
            if (Cursor.isExhausted(position))
            {
                onExhausted();
                return;
            }
            setPathByte(Cursor.depth(position) - 1, Cursor.incomingTransition(position));
        }
    }

    private void atBoundary(T sourceContent, D sourceDeletion)
    {
        branchDepth = Cursor.depth(position);
        content = mapBoundary(sourceContent, path, Cursor.depth(position));
        deletion = sourceDeletion != null ? mapDeletion(sourceDeletion) : null;
    }

    /// Advances the source inside a section and brings the path and the mapped content up to its new position.
    /// Returns the new position for the section, which is the exhausted one if the source is, and also if it has
    /// reached the root of a branch that the section ends before, in which case [#atNextBoundary] is set.
    private long advanceInSection(BasicCursor.TransitionsReceiver receiver, SectionEnd<? super T> end)
    {
        mapPosition();
        long next;
        if (receiver != null)
        {
            this.receiver = receiver;
            collected = Cursor.depth(position);
            next = source.advanceMultiple(pathCollector);
        }
        else
            next = source.advance();
        return movedInSection(next, end);
    }

    /// Brings the path and the mapped content up to the position that the source has moved to inside a section, and
    /// returns the new position for the section, see [#advanceInSection].
    private long movedInSection(long next, SectionEnd<? super T> end)
    {
        position = next;
        if (Cursor.isExhausted(next))
        {
            content = null;
            deletion = null;
            branchDepth = -1;
            takenAboveBranchesDepth = -1;
            onExhausted();
            return next;
        }

        int depth = Cursor.depth(next);
        if (depth <= branchDepth)
            branchDepth = -1;
        if (depth <= takenAboveBranchesDepth)
            takenAboveBranchesDepth = -1;
        if (depth > 0)
            setPathByte(depth - 1, Cursor.incomingTransition(next));

        if (branchDepth >= 0)
        {
            contentToMap = true;
            deletionToMap = true;
            return next;
        }

        T sourceContent = BasicCursor.content(source, next);
        D sourceDeletion = BasicDeletionAwareCursor.deletion(source, next);
        if (sourceContent != null && isBoundary(sourceContent))
        {
            atBoundary(sourceContent, sourceDeletion);
            if (end.endsBefore(content))
            {
                assert takenAboveBranchesDepth < 0 : "A section ends among the children of a position of which some were taken as they are stored";
                atNextBoundary = true;
                return Cursor.exhaustedPosition(next);
            }
        }
        else
        {
            content = sourceContent != null ? mapContent(sourceContent) : null;
            deletion = sourceDeletion != null ? mapDeletion(sourceDeletion) : null;
        }
        return next;
    }

    /// The mapped content of the position of the source.
    private T mappedContent()
    {
        if (contentToMap)
        {
            contentToMap = false;
            T sourceContent = BasicCursor.content(source, position);
            if (sourceContent != null && isBoundary(sourceContent))
                throw new IllegalArgumentException("The trie has a branch that its sections are made of inside another, at " + Cursor.toString(position));
            content = sourceContent != null ? mapContent(sourceContent) : null;
        }
        return content;
    }

    /// The mapped deletion of the position of the source.
    private D mappedDeletion()
    {
        if (deletionToMap)
        {
            deletionToMap = false;
            D sourceDeletion = BasicDeletionAwareCursor.deletion(source, position);
            deletion = sourceDeletion != null ? mapDeletion(sourceDeletion) : null;
        }
        return deletion;
    }

    /// Maps what the position of the source has before the walk goes on from it.
    private void mapPosition()
    {
        mappedContent();
        mappedDeletion();
    }

    /// The cursor of a section. It starts at the root, descends along the path of the root of the section's first
    /// branch, where the source is, and follows the source from there.
    private final class Section implements BasicDeletionAwareCursor<T, D>
    {
        private final SectionEnd<? super T> end;
        /// The position of the root of the first branch, where the source is when the section starts, and its depth.
        private final long startPosition;
        private final int startDepth;
        /// How much of the path to the first branch has been descended; `startDepth` once the source is followed.
        private int descended;
        private long sectionPosition;
        /// What [#storedBranch] gave at the current position, if it gave something.
        private OnDiskCursor<?> offeredStored;
        boolean taken;
        boolean done;

        Section(SectionEnd<? super T> end)
        {
            this.end = end;
            this.startPosition = position;
            this.startDepth = Cursor.depth(position);
            this.descended = 0;
            this.sectionPosition = startDepth == 0 ? startPosition : Cursor.rootPosition(Cursor.direction(startPosition));
        }

        private boolean followingSource()
        {
            return descended == startDepth;
        }

        @Override
        public long encodedPosition()
        {
            return sectionPosition;
        }

        @Override
        public T content()
        {
            return followingSource() && !done ? mappedContent() : null;
        }

        @Override
        public D deletion()
        {
            return followingSource() && !done ? mappedDeletion() : null;
        }

        @Override
        public ByteComparable.Version byteComparableVersion()
        {
            return source.byteComparableVersion();
        }

        @Override
        public long advance()
        {
            return advanceMultiple(null);
        }

        @Override
        public long advanceMultiple(BasicCursor.TransitionsReceiver receiver)
        {
            assert !done : "The section has been walked to its end";
            if (followingSource())
            {
                sectionPosition = advanceInSection(receiver, end);
                done = Cursor.isExhausted(sectionPosition);
                return sectionPosition;
            }

            // Descend to the root of the first branch, in one step if the transitions on the way can be given.
            if (receiver != null)
            {
                while (descended < startDepth - 1)
                    receiver.addPathByte(path[descended++] & 0xFF);
            }
            ++descended;
            return sectionPosition = followingSource() ? startPosition
                                                       : Cursor.encode(descended, path[descended - 1] & 0xFF, Cursor.direction(startPosition));
        }

        @Override
        public OnDiskCursor<?> storedBranch()
        {
            if (!followingSource() || done)
                return null;
            boolean insideBranch = branchDepth >= 0;
            if (!canPresentStored(insideBranch))
                return null;
            // What is not inside a branch has the roots of branches, which the section may have to end before.
            if (!insideBranch && end.canEndUnder(path, Cursor.depth(position)))
                return null;
            return offeredStored = source.storedBranch();
        }

        @Override
        public long skipBranch()
        {
            // The consumer skips what it was given by storedBranch at this position.
            assert followingSource() && !done && offeredStored != null;
            mapPosition();
            onStoredTaken(branchDepth >= 0, path, Cursor.depth(position), true);
            offeredStored = null;
            sectionPosition = movedInSection(source.skipBranch(), end);
            done = Cursor.isExhausted(sectionPosition);
            return sectionPosition;
        }

        @Override
        public int storedSources(OnDiskCursor<?>[] sources, int offset)
        {
            if (!followingSource() || done)
                return -1;
            boolean insideBranch = branchDepth >= 0;
            if (!canPresentStored(insideBranch))
                return -1;
            // What is not inside a branch has the roots of branches, which the section may have to end before.
            if (!insideBranch && end.canEndUnder(path, Cursor.depth(position)))
                return -1;
            return source.storedSources(sources, offset);
        }

        @Override
        public void storedChildrenTaken(long kept0, long kept1, long kept2, long kept3, boolean anyWritten)
        {
            // What the consumer has taken was offered to it by storedSources at this position, and is not shown to
            // this cursor either: the source leaves it out.
            assert followingSource() && !done;
            if (branchDepth < 0 && takenAboveBranchesDepth < 0)
                takenAboveBranchesDepth = Cursor.depth(position);
            onStoredTaken(branchDepth >= 0, path, Cursor.depth(position), anyWritten);
            source.storedChildrenTaken(kept0, kept1, kept2, kept3, anyWritten);
        }

        /// What the consumer takes like this is not mapped, so it has to do this before it asks for the content or the
        /// deletion of the position.
        @Override
        public boolean storedUnits(StoredUnits units)
        {
            return contentToMap && deletionToMap && !done && canPresentStored(true) && source.storedUnits(units);
        }

        @Override
        public long skipPosition(boolean anyWritten)
        {
            assert contentToMap && deletionToMap && !done;
            contentToMap = false;
            deletionToMap = false;
            content = null;
            deletion = null;
            onStoredTaken(true, path, Cursor.depth(position), anyWritten);
            sectionPosition = movedInSection(source.skipPosition(anyWritten), end);
            done = Cursor.isExhausted(sectionPosition);
            return sectionPosition;
        }

        @Override
        public void close()
        {
            // The cursor of the source is shared by the sections, and closed with them all.
        }
    }
}
