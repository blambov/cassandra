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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.function.Function;

import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.db.tries.BasicCursorWalks.Step;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

import static org.apache.cassandra.db.tries.DataPoint.fromList;
import static org.apache.cassandra.db.tries.TrieUtil.VERSION;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.quicktheories.QuickTheory.qt;
import static org.quicktheories.generators.SourceDSL.integers;
import static org.quicktheories.generators.SourceDSL.lists;

/// Tests of [BasicTrieSections]: one walk of a trie made of branches, given as a sequence of tries that each have
/// some of the branches. The sources here are merges of random deletion-aware tries, each put under its own prefix
/// with a marker at its root, so that the roots of the branches can also be the roots of deletion branches.
@RunWith(Parameterized.class)
public class BasicTrieSectionsTest extends DeletionAwareTestBase
{
    /// The live points at the roots of the branches have timestamps at or below this, which nothing else has.
    private static final int BOUNDARY = -1000;

    private static boolean isBoundary(LivePoint point)
    {
        return point.timestamp <= BOUNDARY;
    }

    private static int branchIndex(LivePoint boundary)
    {
        return BOUNDARY - boundary.timestamp;
    }

    /// The prefixes are of the same length, and some of them share their first byte.
    private static byte[] prefix(int branch)
    {
        return new byte[]{ (byte) (branch / 3 + 1), (byte) (branch % 3 * 0x55) };
    }

    private static DeletionAwareTrie<LivePoint, DeletionMarker> source(List<List<DataPoint>> branches)
    {
        if (branches.isEmpty())
            return DeletionAwareTrie.empty(VERSION);

        List<DeletionAwareTrie<LivePoint, DeletionMarker>> tries = new ArrayList<>();
        for (int i = 0; i < branches.size(); ++i)
        {
            DeletionAwareTrie<LivePoint, DeletionMarker> boundary = DeletionAwareTrie.singleton(ByteComparable.EMPTY, VERSION, new LivePoint(ByteComparable.EMPTY, BOUNDARY - i));
            DeletionAwareTrie<LivePoint, DeletionMarker> branch = boundary.mergeWith(fromList(branches.get(i)),
                                                                                    (a, b) -> { throw new AssertionError(); },
                                                                                    (a, b) -> { throw new AssertionError(); },
                                                                                    (deletion, live) -> live,
                                                                                    false);
            tries.add(branch.prefixedBy(ByteComparable.preencoded(VERSION, prefix(i))));
        }
        return DeletionAwareTrie.mergeDistinct(tries);
    }

    /// Sections that record what they are asked and told, and map the content with the given functions.
    private static class TestSections extends BasicTrieSections<LivePoint, DeletionMarker>
    {
        final Function<LivePoint, LivePoint> boundaryMapper;
        final Function<LivePoint, LivePoint> contentMapper;
        final Function<DeletionMarker, DeletionMarker> deletionMapper;
        final List<byte[]> boundaryPaths = new ArrayList<>();
        int exhausted;

        TestSections(BasicDeletionAwareTrie<LivePoint, DeletionMarker> trie,
                     Function<LivePoint, LivePoint> boundaryMapper,
                     Function<LivePoint, LivePoint> contentMapper,
                     Function<DeletionMarker, DeletionMarker> deletionMapper)
        {
            super(trie);
            this.boundaryMapper = boundaryMapper;
            this.contentMapper = contentMapper;
            this.deletionMapper = deletionMapper;
        }

        TestSections(BasicDeletionAwareTrie<LivePoint, DeletionMarker> trie)
        {
            this(trie, Function.identity(), Function.identity(), Function.identity());
        }

        @Override
        protected boolean isBoundary(LivePoint content)
        {
            return BasicTrieSectionsTest.isBoundary(content);
        }

        @Override
        protected LivePoint mapBoundary(LivePoint content, byte[] path, int length)
        {
            boundaryPaths.add(Arrays.copyOf(path, length));
            return boundaryMapper.apply(content);
        }

        @Override
        protected LivePoint mapContent(LivePoint content)
        {
            assertFalse(BasicTrieSectionsTest.isBoundary(content));
            return contentMapper.apply(content);
        }

        @Override
        protected DeletionMarker mapDeletion(DeletionMarker deletion)
        {
            return deletionMapper.apply(deletion);
        }

        @Override
        protected void onExhausted()
        {
            ++exhausted;
        }
    }

    private static List<Step> walk(BasicDeletionAwareTrie<LivePoint, DeletionMarker> trie, boolean multiple)
    {
        return multiple ? BasicCursorWalks.walkMultiple(trie.basicCursor()) : BasicCursorWalks.walk(trie.basicCursor());
    }

    /// The sections, walked one after the other, present what the source does, whatever the places they are divided
    /// at and the way they are walked; a section ends before each branch that its end accepts, which it is asked about
    /// for every branch but its first.
    @Test
    public void testSectionsPresentTheSource()
    {
        qt().forAll(lists().of(dataPointListGen()).ofSizeBetween(0, 7), integers().all())
            .checkAssert((branches, seed) -> {
                Random random = new Random(seed);
                boolean[] endsBefore = new boolean[branches.size()];
                for (int i = 0; i < endsBefore.length; ++i)
                    endsBefore[i] = random.nextInt(3) == 0;

                DeletionAwareTrie<LivePoint, DeletionMarker> source = source(branches);
                List<Step> expected = walk(source, false);

                TestSections sections = new TestSections(source);
                List<Step> actual = new ArrayList<>();
                List<Integer> asked = new ArrayList<>();
                List<Integer> expectedAsked = new ArrayList<>();
                int count = 0;
                int next = 0;
                while (sections.hasNext())
                {
                    assertEquals(next, branchIndex(sections.nextBoundary()));
                    BasicDeletionAwareTrie<LivePoint, DeletionMarker> section = sections.next(boundary -> {
                        asked.add(branchIndex(boundary));
                        return endsBefore[branchIndex(boundary)];
                    });
                    List<Step> steps = walk(section, random.nextBoolean());
                    // everything of the section is in its branches
                    int first = next;
                    for (++next; next < endsBefore.length && !endsBefore[next]; ++next)
                        expectedAsked.add(next);
                    if (next < endsBefore.length)
                        expectedAsked.add(next);
                    for (Step step : steps)
                        if (step.content != null || step.deletion != null)
                            assertTrue(step + " in section of " + first + " to " + next, inBranches(step.path, first, next));

                    actual.addAll(steps);
                    ++count;
                }

                assertEquals(expected, actual);
                assertEquals(expectedAsked, asked);
                assertEquals(branches.size(), sections.boundaryPaths.size());
                for (int i = 0; i < branches.size(); ++i)
                    assertArrayEquals(prefix(i), sections.boundaryPaths.get(i));
                assertEquals(1, sections.exhausted);

                int expectedCount = 0;
                for (int i = 0; i < endsBefore.length; ++i)
                    if (i == 0 || endsBefore[i])
                        ++expectedCount;
                assertEquals(expectedCount, count);
                sections.close();
            });
    }

    private static boolean inBranches(byte[] path, int from, int to)
    {
        for (int i = from; i < to; ++i)
        {
            byte[] prefix = prefix(i);
            if (path.length >= prefix.length && Arrays.equals(path, 0, prefix.length, prefix, 0, prefix.length))
                return true;
        }
        return false;
    }

    /// What the sections present is what the subclass makes of the content of the source, which can be nothing. A
    /// branch whose root is left without content still starts a section.
    @Test
    public void testMappedContent()
    {
        Function<LivePoint, LivePoint> boundaryMapper = point -> branchIndex(point) % 3 == 1 ? null : new LivePoint(point.position, point.timestamp - 5000);
        Function<LivePoint, LivePoint> contentMapper = point -> point.timestamp % 3 == 0 ? null : new LivePoint(point.position, point.timestamp + 1000);
        Function<DeletionMarker, DeletionMarker> deletionMapper = marker -> marker.leftSide % 2 == 0 ? null : marker;

        qt().forAll(lists().of(dataPointListGen()).ofSizeBetween(0, 7), integers().all())
            .checkAssert((branches, seed) -> {
                Random random = new Random(seed);
                DeletionAwareTrie<LivePoint, DeletionMarker> source = source(branches);
                List<Step> expected = new ArrayList<>();
                for (Step step : walk(source, false))
                {
                    LivePoint content = (LivePoint) step.content;
                    if (content != null)
                        content = isBoundary(content) ? boundaryMapper.apply(content) : contentMapper.apply(content);
                    DeletionMarker deletion = step.deletion != null ? deletionMapper.apply((DeletionMarker) step.deletion) : null;
                    if (content != null || deletion != null || step.isDeletionBranchRoot)
                        expected.add(new Step(step.path, step.onReturnPath, step.isDeletionBranchRoot, content, deletion));
                }

                TestSections sections = new TestSections(source, boundaryMapper, contentMapper, deletionMapper);
                List<Step> actual = new ArrayList<>();
                int count = 0;
                while (sections.hasNext())
                {
                    actual.addAll(walk(sections.next(boundary -> true), random.nextBoolean()));
                    ++count;
                }
                assertEquals(expected, actual);
                // a branch whose root is left without content divides the walk like any other
                assertEquals(branches.size(), count);
                sections.close();
            });
    }

    /// A section must be walked to its end before the next can be taken, and can only be walked once.
    @Test
    public void testOneSectionAtATime()
    {
        List<DataPoint> points = List.of(new LivePoint(at(3), 5), new LivePoint(at(7), 6));
        TestSections sections = new TestSections(source(List.of(points, points, points)));
        assertTrue(sections.hasNext());
        BasicDeletionAwareTrie<LivePoint, DeletionMarker> section = sections.next(boundary -> true);
        assertThatThrownBy(sections::hasNext).isInstanceOf(AssertionError.class).hasMessageContaining("not been walked to its end");

        BasicDeletionAwareCursor<LivePoint, DeletionMarker> cursor = section.basicCursor();
        assertThatThrownBy(section::basicCursor).isInstanceOf(AssertionError.class).hasMessageContaining("only be walked once");
        while (!Cursor.isExhausted(cursor.advance())) {}
        assertTrue(sections.hasNext());
        assertEquals(1, branchIndex(sections.nextBoundary()));
        assertEquals(0, sections.exhausted);

        // the other two branches, each with its boundary and two points
        assertEquals(6, walk(sections.next(boundary -> false), true).stream().filter(step -> step.content != null).count());
        assertFalse(sections.hasNext());
        assertEquals(1, sections.exhausted);
        sections.close();
    }

    /// Content that is not in a branch is rejected, as it would not be in any section.
    @Test
    public void testContentOutsideBranches()
    {
        DeletionAwareTrie<LivePoint, DeletionMarker> source = fromList(List.of(new LivePoint(at(3), 5), new LivePoint(at(7), 6)));
        TestSections sections = new TestSections(source);
        assertThatThrownBy(sections::hasNext).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("outside the branches");
        sections.close();
    }
}
