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
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.io.sstable.SSTableWriterTestBase;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.util.File;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/// Storage-attached indexes on trie sstables, which are built from the rows that a flush or a compaction gives to the
/// writer of an sstable.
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
    }
}
