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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

import org.agrona.DirectBuffer;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.quicktheories.core.Gen;

import static org.apache.cassandra.db.tries.DataPoint.fromList;
import static org.apache.cassandra.db.tries.OnDiskDeletionAwareTrieTest.LIVE;
import static org.apache.cassandra.db.tries.OnDiskDeletionAwareTrieTest.MARKER;
import static org.apache.cassandra.db.tries.TrieUtil.VERSION;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.quicktheories.QuickTheory.qt;
import static org.quicktheories.generators.SourceDSL.booleans;
import static org.quicktheories.generators.SourceDSL.integers;
import static org.quicktheories.generators.SourceDSL.lists;

/// The merge of basic deletion-aware cursors ([BasicCollectionMergeCursor.DeletionAware]), which must present what
/// the merge of the full cursors of the same sources presents when it is walked as a basic trie, and what applying
/// the sources to an in-memory trie one after the other gives.
@RunWith(Parameterized.class)
public class BasicCollectionMergeTest extends DeletionAwareTestBase
{
    private static final TrieUtil.OnDiskWriterKind[] WRITER_KINDS = { TrieUtil.pageAwareForward(64), TrieUtil.IMMEDIATE_FORWARD };

    @BeforeClass
    public static void setUpOnDisk()
    {
        // The on-disk readers pull in BufferPools, whose static initializer needs configuration.
        DatabaseDescriptor.toolInitialization();
    }

    private Gen<List<List<DataPoint>>> sourcesGen()
    {
        return lists().of(dataPointListGen()).ofSizeBetween(2, 6);
    }

    /// Sources with live points and ranges of deletions between them, with the deletion branches of all sources at
    /// the root or each at the place that its ranges give it.
    @Test
    public void testMergeOfRandomSources()
    {
        qt().forAll(sourcesGen(), booleans().all())
            .checkAssert((lists, deletionsAtRoot) -> {
                List<DeletionAwareTrie<LivePoint, DeletionMarker>> sources = new ArrayList<>();
                for (List<DataPoint> list : lists)
                    sources.add(fromList(list, false, deletionsAtRoot));
                assertMergeIsCorrect(sources, deletionsAtRoot);
            });
    }

    /// The same, with the sources read from their on-disk form, as a compaction has them.
    @Test
    public void testMergeOfSourcesOnDisk()
    {
        qt().forAll(sourcesGen(), booleans().all())
            .checkAssert((lists, deletionsAtRoot) -> {
                List<DeletionAwareTrie<LivePoint, DeletionMarker>> inMemory = new ArrayList<>();
                List<DeletionAwareTrie<LivePoint, DeletionMarker>> onDisk = new ArrayList<>();
                for (List<DataPoint> list : lists)
                {
                    DeletionAwareTrie<LivePoint, DeletionMarker> source = fromList(list, false, deletionsAtRoot);
                    inMemory.add(source);
                    onDisk.add(onDisk(source, WRITER_KINDS[0]));
                }
                assertEquals(dump(fullMerge(inMemory, deletionsAtRoot)), dump(basicMerge(onDisk)));
            });
    }

    /// Sources that delete whole branches, which places boundaries on the return paths of nodes, including ones that
    /// other sources have content below and ones nested in the branches that other sources delete. The deletion
    /// branches are rooted at any point at or above the deleted branch, and the live content is at keys of any
    /// length, so that the positions with content can also be the roots of deletion branches and have other content
    /// below them, as the roots of partitions and rows do.
    @Test
    public void testMergeWithDeletedBranches()
    {
        qt().forAll(integers().all())
            .checkAssert(seed -> {
                Random rand = new Random(seed);
                List<DeletionAwareTrie<LivePoint, DeletionMarker>> sources = new ArrayList<>();
                int count = 2 + rand.nextInt(4);
                for (int i = 0; i < count; ++i)
                    sources.add(sourceWithDeletedBranches(rand));
                assertMergeIsCorrect(sources, false);
            });
    }

    private DeletionAwareTrie<LivePoint, DeletionMarker> sourceWithDeletedBranches(Random rand)
    {
        InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie = InMemoryDeletionAwareTrie.shortLived(VERSION);
        var mutator = mutator(trie);
        try
        {
            for (int i = rand.nextInt(MAX_POINTS); i > 0; --i)
            {
                ByteComparable key = at(rand.nextInt(MAX_VALUE + 1));
                if (rand.nextInt(3) == 0)
                    key = ByteComparable.cut(key, 1 + rand.nextInt(key.asByteComparableArray(VERSION).length));
                mutator.apply(DeletionAwareTrie.singleton(key, VERSION, new LivePoint(key, 1 + rand.nextInt(MAX_TIMESTAMP))));
            }

            // The deletions remove the older live points that they cover from this source, as they must.
            for (int i = rand.nextInt(4); i > 0; --i)
            {
                ByteComparable key = at(rand.nextInt(MAX_VALUE + 1));
                int keyLength = key.asByteComparableArray(VERSION).length;
                int branchLength = 1 + rand.nextInt(keyLength);
                int rootLength = rand.nextInt(branchLength + 1);
                int timestamp = 1 + rand.nextInt(MAX_TIMESTAMP);
                ByteComparable branch = ByteComparable.cut(key, branchLength);
                DeletionMarker deletion = new DeletionMarker(branch, timestamp, timestamp);
                mutator.apply(DeletionAwareTrie.deletionBranch(ByteComparable.cut(branch, rootLength),
                                                               VERSION,
                                                               RangeTrie.branch(ByteComparable.skipFirst(branch, rootLength), VERSION, deletion)));
            }
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new AssertionError(e);
        }
        return trie;
    }

    @Test
    public void testSingleSourceIsReturned()
    {
        DeletionAwareTrie<LivePoint, DeletionMarker> source = fromList(List.of(new LivePoint(at(3), 5)));
        assertSame(source, basicMerge(List.of(source)));
    }

    private void assertMergeIsCorrect(List<DeletionAwareTrie<LivePoint, DeletionMarker>> sources, boolean deletionsAtFixedPoints)
    {
        BasicDeletionAwareTrie<LivePoint, DeletionMarker> merged = basicMerge(sources);
        String mergedDump = dump(merged);
        try
        {
            assertEquals("merge of the full cursors", dump(fullMerge(sources, deletionsAtFixedPoints)), mergedDump);
            assertEquals("sources applied to an in-memory trie", dump(applied(sources)), mergedDump);
            assertDeletionsAreUnderMarkedRoots(merged);

            // What consumes basic tries must be able to take the merge.
            assertEquals("merge applied to an in-memory trie", mergedDump, dump(applied(List.of(merged))));
            for (TrieUtil.OnDiskWriterKind kind : WRITER_KINDS)
                assertEquals("merge written with " + kind, mergedDump, dump(onDisk(merged, kind)));
        }
        catch (AssertionError e)
        {
            for (DeletionAwareTrie<LivePoint, DeletionMarker> source : sources)
                System.out.println("Source:\n" + source.dumpAsBasic());
            System.out.println("Merged:\n" + merged.dumpAsBasic());
            throw e;
        }
    }

    private static BasicDeletionAwareTrie<LivePoint, DeletionMarker> basicMerge(List<? extends BasicDeletionAwareTrie<LivePoint, DeletionMarker>> sources)
    {
        return BasicDeletionAwareTrie.merge(sources,
                                            LivePoint::combineCollection,
                                            DeletionMarker::combineCollection,
                                            DeletionMarker::applyTo);
    }

    private static DeletionAwareTrie<LivePoint, DeletionMarker> fullMerge(List<DeletionAwareTrie<LivePoint, DeletionMarker>> sources,
                                                                          boolean deletionsAtFixedPoints)
    {
        return DeletionAwareTrie.merge(sources,
                                       LivePoint::combineCollection,
                                       DeletionMarker::combineCollection,
                                       DeletionMarker::applyTo,
                                       deletionsAtFixedPoints);
    }

    private static InMemoryDeletionAwareTrie<LivePoint, DeletionMarker>.Mutator<LivePoint, DeletionMarker> mutator(InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie)
    {
        return trie.mutator(DataPoint::combineLive,
                            DataPoint::combineDeletion,
                            DataPoint::deleteLive,
                            DataPoint::deleteLive,
                            false,
                            v -> false);
    }

    private static DeletionAwareTrie<LivePoint, DeletionMarker> applied(List<? extends BasicDeletionAwareTrie<LivePoint, DeletionMarker>> sources)
    {
        InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie = InMemoryDeletionAwareTrie.shortLived(VERSION);
        var mutator = mutator(trie);
        try
        {
            for (BasicDeletionAwareTrie<LivePoint, DeletionMarker> source : sources)
                mutator.apply(source);
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new AssertionError(e);
        }
        return trie;
    }

    private static DeletionAwareTrie<LivePoint, DeletionMarker> onDisk(BasicDeletionAwareTrie<LivePoint, DeletionMarker> trie, TrieUtil.OnDiskWriterKind kind)
    {
        try (DataOutputBuffer out = kind.newOutput())
        {
            OnDiskDeletionAwareTrieWriter.write(trie, LIVE, MARKER, out, kind.nodeWriterType);
            return OnDiskDeletionAwareTrie.open(out.asNewBuffer(), LIVE, MARKER, VERSION, kind.childOrder(), -1);
        }
        catch (IOException e)
        {
            throw new AssertionError(e);
        }
    }

    /// The content and deletions of the trie with their paths, and nothing for the paths that have neither (which a
    /// merge presents where a source has content that another one deletes). The keys that the test content carries
    /// are left out: a deletion that results from a merge has the key of any one of its sources.
    private static String dump(BasicDeletionAwareTrie<LivePoint, DeletionMarker> trie)
    {
        return trie.process(new EntryDumper());
    }

    private static class EntryDumper implements BasicDeletionAwareTrie.DeletionAwareWalker<LivePoint, DeletionMarker, String>
    {
        private final StringBuilder entries = new StringBuilder();
        private byte[] path = new byte[16];
        private int length;
        private boolean onReturnPath;

        @Override
        public void resetPathLength(int newLength)
        {
            length = newLength;
            onReturnPath = false;
        }

        @Override
        public void addPathByte(int nextByte)
        {
            if (length == path.length)
                path = Arrays.copyOf(path, length * 2);
            path[length++] = (byte) nextByte;
            onReturnPath = false;
        }

        @Override
        public void addPathBytes(DirectBuffer buffer, int pos, int count)
        {
            for (int i = 0; i < count; ++i)
                addPathByte(buffer.getByte(pos + i));
        }

        @Override
        public void onReturnPath()
        {
            onReturnPath = true;
        }

        private StringBuilder entry()
        {
            for (int i = 0; i < length; ++i)
                entries.append(String.format("%02x", path[i]));
            return entries.append(onReturnPath ? "^ " : " ");
        }

        @Override
        public void content(LivePoint content)
        {
            entry().append('L').append(content.timestamp).append('\n');
        }

        @Override
        public void deletion(DeletionMarker deletion)
        {
            entry().append(deletion.leftSide).append('/').append(deletion.rightSide).append('\n');
        }

        @Override
        public String complete()
        {
            return entries.toString();
        }
    }

    /// Checks what [BasicDeletionAwareCursor] requires of the deletions: that they are at or below a position marked
    /// as a deletion branch root, and that the ranges opened under such a root are closed under it.
    private static void assertDeletionsAreUnderMarkedRoots(BasicDeletionAwareTrie<LivePoint, DeletionMarker> trie)
    {
        try (BasicDeletionAwareCursor<LivePoint, DeletionMarker> cursor = trie.basicCursor())
        {
            int rootDepth = -1;
            int active = -1;
            for (long position = cursor.encodedPosition(); !Cursor.isExhausted(position); position = cursor.advance())
            {
                int depth = Cursor.depth(position);
                if (rootDepth >= 0 && !(depth > rootDepth || depth == rootDepth && Cursor.isOnReturnPath(position)))
                {
                    assertEquals("Deletion left open under its root", -1, active);
                    rootDepth = -1;
                }
                if (rootDepth < 0 && BasicDeletionAwareCursor.isDeletionBranchRoot(position))
                    rootDepth = depth;

                DeletionMarker deletion = BasicDeletionAwareCursor.deletion(cursor, position);
                if (deletion != null)
                {
                    assertTrue("Deletion outside of a deletion branch at " + Cursor.toString(position), rootDepth >= 0);
                    assertTrue("Deletion that is not a boundary", deletion.isBoundary());
                    assertEquals("Deletion does not continue the one before it", active, deletion.leftSide);
                    active = deletion.rightSide;
                }
            }
            assertEquals("Deletion left open", -1, active);
        }
    }
}
