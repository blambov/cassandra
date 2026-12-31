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
package org.apache.cassandra.io.sstable.format.trie;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.lifecycle.Tracker;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.IndexComponentDiscovery;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.SSTableRewriter;
import org.apache.cassandra.io.sstable.SSTableWriterTestBase;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.notifications.INotificationConsumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

/// Storage-attached indexes on trie sstables. They are built from the rows that a flush or a compaction gives to the
/// writer of an sstable, or by scanning an sstable that is there already. Both must number the rows of the sstable in
/// the same way, as an index that is built later uses the primary keys written for the ones before it.
public class TrieSSTableIndexTest extends SAITester
{
    private static final String TABLE = "CREATE TABLE %s (pk int, ck int, s int static, v int, t text, m map<int, int>, PRIMARY KEY (pk, ck))";
    /// What the tests index. Neither the static column nor any other is there in all partitions and rows.
    private static final List<String> INDEXED = Arrays.asList("v", "s", "t", "ck", "KEYS(m)");
    private static final int PARTITIONS = 40;
    private static final int ROWS = 12;
    /// The number of different values of the indexed columns.
    private static final int VALUES = 6;

    private SSTableFormat<?, ?> selectedBefore;

    @BeforeClass
    public static void registerTrieFormat()
    {
        TrieSSTableTest.registerTrieFormat();
    }

    @Before
    public void selectTrieFormat()
    {
        selectedBefore = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(TrieFormat.getInstance());
    }

    @After
    public void restoreSelected()
    {
        DatabaseDescriptor.setSelectedSSTableFormat(selectedBefore);
        SAIUtil.resetCurrentVersion();
    }

    /// The versions that can be used with trie sstables: all but the first, which refers to rows by position.
    private static List<Version> versions()
    {
        List<Version> versions = new ArrayList<>(Version.ALL);
        assertTrue(versions.remove(Version.AA));
        assertThat(versions).contains(Version.BA, Version.LATEST);
        return versions;
    }

    /// The first and last of [#versions], which write the primary keys differently.
    private static List<Version> mainVersions()
    {
        return Arrays.asList(Version.BA, Version.LATEST);
    }

    private void createTableOfVersion(Version version)
    {
        SAIUtil.setCurrentVersion(version);
        createTable(TABLE);
        disableCompaction();
    }

    private String index(String column)
    {
        return createSAIIndex(column, null);
    }

    /// Writes a part of the data. Each part overwrites and deletes some of the content of the ones before it.
    private void write(int part)
    {
        for (int pk = 0; pk < PARTITIONS; ++pk)
        {
            if (pk % 3 != 0)
                execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, (pk + part) % VALUES);
            for (int ck = part; ck < ROWS; ck += 1 + pk % 4)
            {
                if (ck % 5 == 4)
                    execute("INSERT INTO %s (pk, ck) VALUES (?, ?)", pk, ck);
                else
                    execute("INSERT INTO %s (pk, ck, v, t, m) VALUES (?, ?, ?, ?, ?)",
                            pk, ck, (pk + ck + part) % VALUES, "t" + (pk * ck) % VALUES, map(ck % VALUES, pk, VALUES, part));
            }
        }
        execute("DELETE FROM %s WHERE pk = ?", 5 + part);
        execute("DELETE FROM %s WHERE pk = ? AND ck > 2 AND ck < 7", 10 + part);
        execute("DELETE FROM %s WHERE pk = ? AND ck = 3", 15 + part);
        execute("DELETE v FROM %s WHERE pk = ? AND ck = 4", 20 + part);
        execute("DELETE s FROM %s WHERE pk = ?", 25 + part);
        execute("DELETE FROM %s WHERE pk = ?", 1000 + part);
        execute("INSERT INTO %s (pk, s) VALUES (?, 1)", 2000 + part);
    }

    /// Checks that queries by the indexed columns give the rows that have the values.
    private void checkQueries(String... columns)
    {
        Object[][] all = getRows(execute("SELECT pk, ck, s, v, t, m FROM %s"));
        assertTrue(all.length > PARTITIONS);
        for (String column : columns)
        {
            int results = 0;
            for (int i = 0; i <= VALUES; ++i)
            {
                int value = i;
                switch (column)
                {
                    case "v":
                        results += checkQuery(all, row -> row[3] != null && (Integer) row[3] == value, "v = ?", value);
                        results += checkQuery(all, row -> row[3] != null && (Integer) row[3] > value, "v > ?", value);
                        break;
                    case "s":
                        results += checkQuery(all, row -> row[2] != null && (Integer) row[2] == value, "s = ?", value);
                        break;
                    case "t":
                        results += checkQuery(all, row -> ("t" + value).equals(row[4]), "t = ?", "t" + value);
                        break;
                    case "ck":
                        results += checkQuery(all, row -> row[1] != null && (Integer) row[1] == value, "ck = ?", value);
                        break;
                    case "KEYS(m)":
                        results += checkQuery(all, row -> row[5] != null && row[5].toString().contains(value + "="), "m CONTAINS KEY ?", value);
                        break;
                    default:
                        throw new AssertionError(column);
                }
            }
            assertTrue(column, results > PARTITIONS / 2);
        }
        if (Arrays.asList(columns).containsAll(INDEXED))
            checkQuery(all,
                       row -> row[2] != null && (Integer) row[2] < 4 && row[3] != null && (Integer) row[3] > 2 && "t0".equals(row[4]),
                       "s < 4 AND v > 2 AND t = ?", "t0");
    }

    private int checkQuery(Object[][] all, Predicate<Object[]> condition, String where, Object value)
    {
        Object[][] expected = Arrays.stream(all).filter(condition).toArray(Object[][]::new);
        assertRowsIgnoringOrder(execute("SELECT pk, ck, s, v, t, m FROM %s WHERE " + where, value), expected);
        return expected.length;
    }

    private Set<SSTableReader> liveSSTables()
    {
        return getCurrentColumnFamilyStore().getLiveSSTables();
    }

    /// Checks the sstables of the table, whose indexes must be of the given version and all listed in the tables of
    /// contents.
    private void checkSSTables(int count, SSTableFormat<?, ?> format, Version version) throws Throwable
    {
        assertEquals(count, liveSSTables().size());
        for (SSTableReader sstable : liveSSTables())
            assertEquals(format, sstable.descriptor.getFormat());
        verifySAIVersionInUse(version);
        LifecycleTransaction.waitForDeletions();
        assertIndexFilesInToc(indexFiles());
    }

    /// Indexes that are built as sstables are written.
    @Test
    public void testFlushAndCompaction() throws Throwable
    {
        String[] indexed = INDEXED.toArray(String[]::new);
        for (Version version : versions())
        {
            createTableOfVersion(version);
            INDEXED.forEach(this::index);
            for (int part = 0; part < 3; ++part)
            {
                write(part);
                flush();
                checkQueries(indexed);
            }
            checkSSTables(3, TrieFormat.getInstance(), version);

            compact();
            checkQueries(indexed);
            checkSSTables(1, TrieFormat.getInstance(), version);
        }
    }

    /// Indexes that are built from sstables that are there already.
    @Test
    public void testExistingSSTables() throws Throwable
    {
        String[] indexed = INDEXED.toArray(String[]::new);
        for (Version version : mainVersions())
        {
            createTableOfVersion(version);
            for (int part = 0; part < 2; ++part)
            {
                write(part);
                flush();
            }

            // One by one: all but the first use the primary keys that were written with it.
            for (int i = 0; i < indexed.length; ++i)
            {
                index(indexed[i]);
                checkQueries(Arrays.copyOf(indexed, i + 1));
            }
            checkSSTables(2, TrieFormat.getInstance(), version);

            rebuildTableIndexes();
            checkQueries(indexed);
            compact();
            checkQueries(indexed);
            checkSSTables(1, TrieFormat.getInstance(), version);
        }
    }

    /// Indexes that are added to sstables written with another one use the primary keys written with it, and remain
    /// usable when that one is rebuilt, which writes the primary keys again.
    @Test
    public void testIndexesAddedLater() throws Throwable
    {
        String[] indexed = INDEXED.toArray(String[]::new);
        for (Version version : mainVersions())
        {
            createTableOfVersion(version);
            String first = index(indexed[0]);
            for (int part = 0; part < 2; ++part)
            {
                write(part);
                flush();
            }
            for (boolean compacted : new boolean[]{ false, true })
            {
                long longAgo = 1_000_000_000_000L;
                for (File marker : primaryKeyMarkers())
                    assertTrue(marker.trySetLastModified(longAgo));

                List<String> added = new ArrayList<>();
                for (String column : INDEXED.subList(1, INDEXED.size()))
                    added.add(index(column));
                checkQueries(indexed);
                assertThat(primaryKeyMarkers()).allMatch(marker -> marker.lastModified() == longAgo);

                rebuildIndexes(first);
                checkQueries(indexed);
                assertThat(primaryKeyMarkers()).noneMatch(marker -> marker.lastModified() == longAgo);
                checkSSTables(compacted ? 1 : 2, TrieFormat.getInstance(), version);

                for (String index : added)
                    dropIndex("DROP INDEX %s." + index);
                if (!compacted)
                    compact();
            }
        }
    }

    /// The files that were written when the primary keys for the indexes of each sstable were complete.
    private List<File> primaryKeyMarkers()
    {
        List<File> markers = new ArrayList<>();
        for (SSTableReader sstable : liveSSTables())
        {
            File marker = loadDescriptor(sstable, getCurrentColumnFamilyStore()).perSSTableComponents().get(IndexComponentType.GROUP_COMPLETION_MARKER).file();
            assertTrue(marker.exists());
            markers.add(marker);
        }
        assertThat(markers).isNotEmpty();
        return markers;
    }

    /// Rows and static rows that have nothing but data of dropped columns are still in the sstable, and have a number in
    /// the primary keys that were written with it, but the data is not to be indexed if the columns are added again.
    @Test
    public void testDroppedColumns() throws Throwable
    {
        for (Version version : mainVersions())
        {
            createTableOfVersion(version);
            String first = index("v");
            for (int pk = 0; pk < PARTITIONS; ++pk)
            {
                if (pk % 3 != 0)
                    execute("UPDATE %s SET s = ? WHERE pk = ?", pk % VALUES, pk);
                for (int ck = 0; ck < ROWS; ++ck)
                {
                    if (ck % 3 == 0)
                        execute("UPDATE %s SET t = ? WHERE pk = ? AND ck = ?", "t" + ck % VALUES, pk, ck);
                    else if (ck % 3 == 1)
                        execute("UPDATE %s SET m = ? WHERE pk = ? AND ck = ?", map(ck % VALUES, pk), pk, ck);
                    else
                        execute("INSERT INTO %s (pk, ck, v, t, m) VALUES (?, ?, ?, 't1', {1: 1})", pk, ck, (pk + ck) % VALUES);
                }
            }
            flush();

            for (String column : new String[]{ "s", "t", "m" })
                alterTable("ALTER TABLE %s DROP " + column);
            assertEquals(PARTITIONS * ROWS / 3, execute("SELECT * FROM %s").size());
            index("ck");
            for (int i = 0; i < ROWS; ++i)
                assertRowCount(execute("SELECT * FROM %s WHERE ck = ?", i), i % 3 == 2 ? PARTITIONS : 0);

            alterTable("ALTER TABLE %s ADD t text");
            alterTable("ALTER TABLE %s ADD m map<int, int>");
            index("t");
            index("KEYS(m)");
            checkDroppedDataIsNotFound();
            alterTable("ALTER TABLE %s ADD s int static");
            checkDroppedDataIsNotFound();
            checkQueries("v", "ck");
            write(1);
            flush();
            index("s");
            checkQueries(INDEXED.toArray(String[]::new));

            // the primary keys are written again, and used by the others
            rebuildIndexes(first);
            reloadSSTableIndex();
            checkQueries(INDEXED.toArray(String[]::new));
            checkSSTables(2, TrieFormat.getInstance(), version);
        }
    }

    private void checkDroppedDataIsNotFound() throws Throwable
    {
        for (int i = 0; i < VALUES; ++i)
        {
            assertEmpty(execute("SELECT * FROM %s WHERE t = ?", "t" + i));
            assertEmpty(execute("SELECT * FROM %s WHERE m CONTAINS KEY ?", i));
            assertRowCount(execute("SELECT * FROM %s WHERE m NOT CONTAINS KEY ?", i), PARTITIONS * ROWS / 3);
            assertRowCount(execute("SELECT * FROM %s WHERE v >= 0 AND m NOT CONTAINS KEY ?", i), PARTITIONS * ROWS / 3);
        }
    }

    /// Compactions to and from the trie format.
    @Test
    public void testOtherFormats() throws Throwable
    {
        String[] indexed = INDEXED.toArray(String[]::new);
        createTableOfVersion(Version.LATEST);
        INDEXED.forEach(this::index);
        List<SSTableFormat<?, ?>> formats = Arrays.asList(BtiFormat.getInstance(), TrieFormat.getInstance());
        for (int part = 0; part < 4; ++part)
        {
            write(part);
            DatabaseDescriptor.setSelectedSSTableFormat(formats.get(part % 2));
            flush();
            checkQueries(indexed);
            compact();
            checkQueries(indexed);
            checkSSTables(1, formats.get(part % 2), Version.LATEST);
        }
    }

    /// Queries while an operation has completed some of its sstables, and after it is completed or aborted.
    @Test
    public void testOperationWithSeveralResults() throws Throwable
    {
        String[] indexed = INDEXED.toArray(String[]::new);
        createTableOfVersion(Version.LATEST);
        INDEXED.forEach(this::index);
        write(0);
        write(1);
        flush();

        for (boolean complete : new boolean[]{ false, true })
        {
            rewrite(complete, () -> checkQueries(indexed));
            checkQueries(indexed);
            checkSSTables(complete ? 3 : 1, TrieFormat.getInstance(), Version.LATEST);
        }
        compact();
        checkQueries(indexed);
    }

    /// Compactions that split their result, one after the other, which opens the parts as they are completed, and in
    /// parallel, which does not allow opening any before the end.
    @Test
    public void testCompactionWithSeveralResults() throws Throwable
    {
        String[] indexed = INDEXED.toArray(String[]::new);
        SAIUtil.setCurrentVersion(Version.LATEST);
        int openInterval = DatabaseDescriptor.getSSTablePreemptiveOpenIntervalInMiB();
        DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMiB(0);
        try
        {
            for (boolean parallel : new boolean[]{ false, true })
            {
                createTable(TABLE + " WITH compaction = {'class': 'UnifiedCompactionStrategy', 'base_shard_count': '4', " +
                            "'min_sstable_size': '0B', 'parallelize_output_shards': '" + parallel + "'}");
                disableCompaction();
                INDEXED.forEach(this::index);
                for (int part = 0; part < 3; ++part)
                {
                    write(part);
                    flush();
                }
                Set<SSTableReader.OpenReason> openReasons = Collections.synchronizedSet(EnumSet.noneOf(SSTableReader.OpenReason.class));
                INotificationConsumer listener = (notification, sender) -> {
                    for (SSTableReader sstable : liveSSTables())
                        openReasons.add(sstable.openReason);
                };
                Tracker tracker = getCurrentColumnFamilyStore().getTracker();
                tracker.subscribe(listener);
                compact();
                tracker.unsubscribe(listener);
                checkQueries(indexed);
                checkSSTables(4, TrieFormat.getInstance(), Version.LATEST);
                assertEquals(parallel ? EnumSet.of(SSTableReader.OpenReason.NORMAL)
                                      : EnumSet.of(SSTableReader.OpenReason.NORMAL, SSTableReader.OpenReason.EARLY, SSTableReader.OpenReason.MOVED_START),
                             openReasons);
            }
        }
        finally
        {
            DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMiB(openInterval);
        }
    }

    /// An index that is built when what is written elsewhere is no longer read from an sstable has all of it, as the
    /// operation that writes it can still be aborted.
    @Test
    public void testIndexOfSSTableWithMovedStart() throws Throwable
    {
        for (Version version : mainVersions())
        {
            createTableOfVersion(version);
            write(0);
            write(1);
            flush();
            boolean[] indexed = new boolean[1];
            rewrite(false, () -> {
                if (indexed[0])
                    return;
                assertThat(liveSSTables()).anyMatch(sstable -> sstable.openReason == SSTableReader.OpenReason.MOVED_START);
                index("v");
                index("s");
                indexed[0] = true;
            });
            checkQueries("v", "s");
            checkSSTables(1, TrieFormat.getInstance(), version);
        }
    }

    /// Writes the only sstable of the table as three, opened as they are completed.
    ///
    /// @param complete whether the operation is completed; aborted if not
    /// @param whenOpened run after each time that one of them has been opened
    private void rewrite(boolean complete, CheckedFunction whenOpened) throws Throwable
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader source = liveSSTables().iterator().next();
        long partitions = source.estimatedKeys();
        try (LifecycleTransaction txn = cfs.getTracker().tryModify(source, OperationType.COMPACTION);
             ISSTableScanner scanner = source.getScanner();
             SSTableRewriter rewriter = SSTableRewriter.construct(cfs, txn, false, 1000))
        {
            for (int i = 0; scanner.hasNext(); ++i)
            {
                if (i % (partitions / 3 + 1) == 0)
                {
                    rewriter.switchWriter(SSTableWriterTestBase.getWriter(TrieFormat.getInstance(), cfs, cfs.getDirectories().getDirectoryForNewSSTables(), txn));
                    if (i > 0)
                    {
                        assertThat(liveSSTables()).anyMatch(sstable -> sstable.openReason == SSTableReader.OpenReason.EARLY);
                        whenOpened.apply();
                    }
                }
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    rewriter.append(partition);
                }
            }
            if (complete)
                rewriter.finish();
            else
                rewriter.abort();
        }
    }

    /// The first version writes the positions of partitions, which trie sstables do not have.
    @Test
    public void testVersionThatNeedsPositions() throws Throwable
    {
        for (Version version : Version.ALL)
        {
            createTableOfVersion(version);
            index("v");
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            for (SSTableFormat<?, ?> format : Arrays.asList(BtiFormat.getInstance(), TrieFormat.getInstance()))
            {
                try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.WRITE, cfs.metadata))
                {
                    File directory = cfs.getDirectories().getDirectoryForNewSSTables();
                    if (version == Version.AA && !format.hasPartitionPositions())
                    {
                        assertThatThrownBy(() -> SSTableWriterTestBase.getWriter(format, cfs, directory, txn))
                        .isInstanceOf(UnsupportedOperationException.class)
                        .hasMessageContaining("need the positions of partitions");
                    }
                    else
                    {
                        SSTableWriter writer = SSTableWriterTestBase.getWriter(format, cfs, directory, txn);
                        writer.abort();
                    }
                }
            }
        }

        // building an index of an sstable that is there already
        createTableOfVersion(Version.AA);
        write(0);
        flush();
        String index = createIndexAsync(String.format(CREATE_INDEX_TEMPLATE, "v"));
        verifyInitialIndexFailed(index);
        assertEquals(1, liveSSTables().size());

        // the node is started again with another version
        SAIUtil.setCurrentVersion(Version.LATEST);
        simulateNodeRestart();
        checkQueries("v");
        checkSSTables(1, TrieFormat.getInstance(), Version.LATEST);
    }

    /// The index files of an sstable are the ones that its table of contents lists, not whatever is in its directory.
    @Test
    public void testIndexFilesAreFoundByTableOfContents() throws Throwable
    {
        createTableOfVersion(Version.LATEST);
        String name = index("v");
        write(0);
        flush();
        SSTableReader sstable = liveSSTables().iterator().next();
        var found = IndexComponentDiscovery.instance().discoverComponents(sstable);
        assertThat(found.includedIndexes()).containsExactly(name);

        // as if the build of another index had been interrupted
        for (File file : indexFiles())
        {
            String copy = file.name().replace(name, "other");
            if (!copy.equals(file.name()))
                FileUtils.copyWithConfirm(file, new File(file.parent(), copy));
        }
        assertNotEquals(found.toString(), 0, indexFiles().stream().filter(file -> file.name().contains("other")).count());
        assertEquals(found, IndexComponentDiscovery.instance().discoverComponents(sstable));
    }

    /// An index file that has lost its content is found when the files are validated. That only affects the indexes of
    /// its sstable: index files and tries are read with different byte orders, through buffers that they may share.
    @Test
    public void testEmptyIndexFile() throws Throwable
    {
        createTableOfVersion(Version.LATEST);
        index("v");
        write(0);
        flush();
        Object[][] all = getRows(execute("SELECT * FROM %s"));

        corruptIndexComponent(IndexComponentType.GROUP_META, CorruptionType.EMPTY_FILE);
        reloadSSTableIndex();
        assertThatThrownBy(() -> execute("SELECT * FROM %s WHERE v = 1")).isInstanceOf(ReadFailureException.class).hasMessageContaining("INDEX_NOT_AVAILABLE");
        assertRows(execute("SELECT * FROM %s"), all);

        rebuildTableIndexes();
        checkQueries("v");
    }
}
