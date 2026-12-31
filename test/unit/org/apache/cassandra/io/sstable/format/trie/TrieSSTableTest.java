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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.IntConsumer;
import java.util.stream.Collectors;

import com.google.common.collect.Iterators;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.filter.ClusteringIndexNamesFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.BTreePartitionUpdate;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.RandomPartitionUpdates;
import org.apache.cassandra.db.partitions.TriePartitionUpdate;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.RangeTombstoneBoundMarker;
import org.apache.cassandra.db.rows.RangeTombstoneBoundaryMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.streaming.CassandraOutgoingFile;
import org.apache.cassandra.db.tries.BasicCursorWalks;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.TrieUtil;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.StubIndexGroup;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.IScrubber;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.KeyIterator;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.SSTableFlushObserver;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.io.sstable.SSTableRewriter;
import org.apache.cassandra.io.sstable.SSTableWriterTestBase;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.util.ReadPattern;
import org.apache.cassandra.io.util.Rebufferer;
import org.apache.cassandra.io.util.RebuffererFactory;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.btree.BTreeSet;
import org.apache.cassandra.utils.concurrent.Ref;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/// Tests of the trie sstable format as the format selected for a node: written by flushes and compactions through
/// the interfaces every sstable is written through, and read by queries, scans and compactions.
///
/// The format is not registered in the storage compatibility mode that tests run in by default. It is registered here
/// if it is not, and remains so: while it is selected, as it is for each test of this class, the system tables are
/// flushed to it as well, and their sstables are not gone when the tests of the class are done.
public class TrieSSTableTest extends CQLTester
{
    private SSTableFormat<?, ?> selectedBefore;

    /// A factory that gives the format that is already in use rather than another instance of it.
    private static SSTableFormat.Factory existing(SSTableFormat<?, ?> format)
    {
        return new SSTableFormat.Factory()
        {
            @Override
            public String name()
            {
                return format.name();
            }

            @Override
            public SSTableFormat<?, ?> getInstance(Map<String, String> options)
            {
                return format;
            }
        };
    }

    /// Whether this has registered the format, for the test classes that run in the same JVM as another.
    private static boolean registeredHere;

    @BeforeClass
    public static void registerTrieFormat()
    {
        if (registeredHere)
            return;

        Map<String, SSTableFormat<?, ?>> formats = DatabaseDescriptor.getSSTableFormats();
        boolean registered = formats.containsKey(TrieFormat.NAME);
        assertEquals("The trie format is registered unless a storage compatibility mode is in effect",
                     StorageCompatibilityMode.onDisk().disabled(), registered);
        SSTableFormat<?, ?> selected = DatabaseDescriptor.getSelectedSSTableFormat();
        assertFalse("The trie format is not the one selected by default", TrieFormat.is(selected));
        if (registered)
            return;

        List<SSTableFormat.Factory> factories = formats.values().stream().map(TrieSSTableTest::existing).collect(Collectors.toList());
        factories.add(new TrieFormat.TrieFormatFactory());
        Config.SSTableConfig config = new Config.SSTableConfig();
        config.selected_format = selected.name();
        DatabaseDescriptor.resetSSTableFormats(factories, config);
        // the same instance as before
        DatabaseDescriptor.setSelectedSSTableFormat(selected);
        registeredHere = true;
    }

    /// What reads data files directly as rows asks the formats whether it can be used with their sstables.
    @Test
    public void testFormatCapabilities()
    {
        Map<String, SSTableFormat<?, ?>> formats = DatabaseDescriptor.getSSTableFormats();
        assertEquals(3, formats.size());
        for (SSTableFormat<?, ?> format : formats.values())
        {
            boolean dataFileOfRows = !TrieFormat.is(format);
            assertEquals(format.name(), dataFileOfRows, format.supportsCursorCompaction());
            assertEquals(format.name(), dataFileOfRows, format.supportsStreaming());
            assertEquals(format.name(), dataFileOfRows, format.supportsOpeningIncompleteSSTables());
            assertEquals(format.name(), dataFileOfRows, format.hasPartitionPositions());
        }
        assertTrue(TrieFormat.getInstance().getLatestVersion().hasIndexComponentsInTOC());
    }

    @Before
    public void selectTrieFormat()
    {
        selectedBefore = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(TrieFormat.getInstance());
    }

    @After
    public void restoreSelectedFormat()
    {
        DatabaseDescriptor.setSelectedSSTableFormat(selectedBefore);
    }

    /// The queries whose results from the memtable and from the sstables are compared.
    private static final String[] QUERIES = {
        "SELECT * FROM %s",
        "SELECT * FROM %s WHERE pk = 0",
        "SELECT * FROM %s WHERE pk = 3",
        "SELECT * FROM %s WHERE pk = 4",
        "SELECT * FROM %s WHERE pk = 5",
        "SELECT * FROM %s WHERE pk = 6",
        "SELECT * FROM %s WHERE pk = 7",
        "SELECT * FROM %s WHERE pk = 1000",
        "SELECT * FROM %s WHERE pk = 1 AND ck = 5",
        "SELECT * FROM %s WHERE pk = 1 AND ck = 1000",
        "SELECT * FROM %s WHERE pk = 1 AND ck >= 3 AND ck < 7",
        "SELECT * FROM %s WHERE pk = 1 AND ck > 3 AND ck <= 7 ORDER BY ck DESC",
        "SELECT * FROM %s WHERE pk = 2 ORDER BY ck DESC",
        "SELECT * FROM %s WHERE pk = 2 AND ck IN (1, 3, 5, 42)",
        "SELECT * FROM %s WHERE pk IN (1, 3, 5, 7, 42)",
        "SELECT s FROM %s WHERE pk = 2",
        "SELECT DISTINCT pk, s FROM %s",
        "SELECT v FROM %s WHERE pk = 8 AND ck = 2",
        "SELECT m FROM %s WHERE pk = 7",
        "SELECT pk, ck, writetime(v) FROM %s WHERE pk = 9",
        "SELECT * FROM %s WHERE token(pk) > token(3)",
        "SELECT * FROM %s WHERE token(pk) >= token(3) AND token(pk) <= token(7)",
        "SELECT * FROM %s WHERE token(pk) > token(3) AND token(pk) < token(3)",
        "SELECT * FROM %s WHERE ck = 3 ALLOW FILTERING",
        "SELECT * FROM %s LIMIT 17",
        "SELECT * FROM %s PER PARTITION LIMIT 2",
        "SELECT count(*) FROM %s",
    };

    private static final String TABLE = "CREATE TABLE %s (pk int, ck int, s int static, v text, m map<int, text>, l list<int>, PRIMARY KEY (pk, ck))";

    private List<Object[][]> results() throws Throwable
    {
        List<Object[][]> results = new ArrayList<>();
        for (String query : QUERIES)
            results.add(getRows(execute(query)));
        return results;
    }

    private void assertResults(String state, List<Object[][]> expected) throws Throwable
    {
        for (int i = 0; i < QUERIES.length; ++i)
        {
            UntypedResultSet result = execute(QUERIES[i]);
            try
            {
                assertRows(result, expected.get(i));
            }
            catch (AssertionError e)
            {
                throw new AssertionError(state + ", query " + QUERIES[i] + ": " + e.getMessage(), e);
            }
        }
    }

    private void populate() throws Throwable
    {
        for (int pk = 0; pk < 20; ++pk)
        {
            execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, pk * 100);
            for (int ck = 0; ck < 10; ++ck)
                execute("INSERT INTO %s (pk, ck, v, m, l) VALUES (?, ?, ?, ?, ?)",
                        pk, ck, "value " + pk + '/' + ck, map(ck, "one", ck + 1, "two"), list(pk, ck));
        }

        // every kind of deletion
        execute("DELETE FROM %s WHERE pk = 3 AND ck = 4");
        execute("DELETE FROM %s WHERE pk = 4 AND ck >= 2 AND ck < 5");
        execute("DELETE FROM %s WHERE pk = 4 AND ck > 7");
        execute("DELETE FROM %s WHERE pk = 5");
        execute("DELETE v FROM %s WHERE pk = 6 AND ck = 1");
        execute("DELETE s FROM %s WHERE pk = 6");
        execute("DELETE m FROM %s WHERE pk = 7 AND ck = 2");
        execute("DELETE m[3] FROM %s WHERE pk = 7 AND ck = 3");
        execute("UPDATE %s SET m = m + {100: 'hundred'}, l = l + [7] WHERE pk = 7 AND ck = 4");
        execute("UPDATE %s SET m = {5: 'only'} WHERE pk = 7 AND ck = 5");
        // rows without primary key liveness, and with nothing but it
        execute("UPDATE %s SET v = 'updated' WHERE pk = 8 AND ck = 100");
        execute("INSERT INTO %s (pk, ck) VALUES (8, 101)");
        // timestamps and expiration
        execute("INSERT INTO %s (pk, ck, v) VALUES (9, 100, 'old') USING TIMESTAMP 1000");
        execute("INSERT INTO %s (pk, ck, v) VALUES (9, 101, 'expiring') USING TTL 100000");
        execute("UPDATE %s USING TTL 100000 AND TIMESTAMP 2000 SET v = 'expiring too' WHERE pk = 9 AND ck = 102");
        // a partition that is deleted and written to again, and ones with nothing but a deletion
        execute("DELETE FROM %s USING TIMESTAMP 5000 WHERE pk = 10");
        execute("INSERT INTO %s (pk, ck, v) VALUES (10, 1, 'after deletion')");
        execute("DELETE FROM %s WHERE pk = 1001");
        execute("DELETE FROM %s WHERE pk = 1002 AND ck > 5");
        // a partition with nothing but a static row
        execute("INSERT INTO %s (pk, s) VALUES (1003, 7)");
    }

    private Set<SSTableReader> liveSSTables()
    {
        return getCurrentColumnFamilyStore().getLiveSSTables();
    }

    private static void assertTrieSSTables(Set<SSTableReader> sstables)
    {
        assertFalse(sstables.isEmpty());
        for (SSTableReader sstable : sstables)
        {
            assertTrue("An sstable of " + sstable.descriptor.getFormat(), sstable instanceof TrieTableReader);
            assertTrue(TrieFormat.is(sstable.descriptor.getFormat()));
            assertTrue(sstable.getFilename(), sstable.getFilename().contains("-trie-"));
        }
    }

    /// Flushes the table of the test, which is expected to make one sstable of the trie format.
    private TrieTableReader flushToTrie() throws Throwable
    {
        Set<SSTableReader> before = liveSSTables();
        flush();
        Set<SSTableReader> flushed = new HashSet<>(liveSSTables());
        flushed.removeAll(before);
        assertEquals(1, flushed.size());
        assertTrieSSTables(flushed);
        return (TrieTableReader) flushed.iterator().next();
    }

    private void testFlushReadAndCompact(String memtable) throws Throwable
    {
        createTable(TABLE + " WITH memtable = '" + memtable + '\'');
        disableCompaction();
        populate();

        List<Object[][]> expected = results();
        assertTrue(expected.get(0).length > 100);
        TrieTableReader sstable = flushToTrie();
        assertResults("Flushed", expected);
        // what remains of a TTL changes with time
        for (int ck = 100; ck <= 102; ++ck)
        {
            UntypedResultSet.Row ttl = execute("SELECT ttl(v) FROM %s WHERE pk = 9 AND ck = ?", ck).one();
            if (ck == 100)
                assertFalse(ttl.has("ttl(v)"));
            else
                assertTrue("TTL " + ttl.getInt("ttl(v)"), ttl.getInt("ttl(v)") > 99000 && ttl.getInt("ttl(v)") <= 100000);
        }

        // The sstable as it is found on disk, e.g. after a restart.
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader reopened = SSTableReader.open(cfs, sstable.descriptor);
        try
        {
            assertTrue(reopened instanceof TrieTableReader);
            assertEquals(sstable.getFirst(), reopened.getFirst());
            assertEquals(sstable.getLast(), reopened.getLast());
            assertEquals(scan(sstable), scan(reopened));
        }
        finally
        {
            reopened.selfRef().release();
        }

        // More data over the same partitions in a second sstable, read together with the first.
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 5, 'overwritten')");
        execute("DELETE FROM %s WHERE pk = 2 AND ck < 3");
        execute("INSERT INTO %s (pk, ck, v) VALUES (5, 1, 'back')");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1000, 1, 'new partition')");
        expected = results();
        flushToTrie();
        assertEquals(2, liveSSTables().size());
        assertResults("Two sstables", expected);

        // A compaction reads the sstables through their scanners, and writes the format selected for the node.
        compact();
        assertEquals(1, liveSSTables().size());
        assertTrieSSTables(liveSSTables());
        assertResults("Compacted", expected);

        // Into a row format, and back from it: the latter is what compaction by sstable cursors can do.
        DatabaseDescriptor.setSelectedSSTableFormat(BtiFormat.getInstance());
        compact();
        assertEquals(1, liveSSTables().size());
        assertEquals(BtiFormat.getInstance(), liveSSTables().iterator().next().descriptor.getFormat());
        assertResults("Compacted to bti", expected);

        DatabaseDescriptor.setSelectedSSTableFormat(TrieFormat.getInstance());
        compact();
        assertEquals(1, liveSSTables().size());
        assertTrieSSTables(liveSSTables());
        assertResults("Compacted from bti", expected);
    }

    @Test
    public void testFlushReadAndCompactTrieMemtable() throws Throwable
    {
        testFlushReadAndCompact("trie");
    }

    @Test
    public void testFlushReadAndCompactSkipListMemtable() throws Throwable
    {
        testFlushReadAndCompact("skiplist");
    }

    /// Compactions from the row formats by iterators and by sstable cursors, which give the writer its content whole
    /// partitions at a time and row by row respectively, write the same.
    @Test
    public void testCompactionByIteratorsAndCursors() throws Throwable
    {
        boolean cursorsAllowed = CassandraRelevantProperties.ALLOW_CURSOR_COMPACTION.getBoolean();
        List<List<String>> written = new ArrayList<>();
        try
        {
            for (boolean cursors : new boolean[]{ false, true })
            {
                CassandraRelevantProperties.ALLOW_CURSOR_COMPACTION.setBoolean(cursors);
                DatabaseDescriptor.setSelectedSSTableFormat(BtiFormat.getInstance());
                createTable(TABLE);
                disableCompaction();
                populate();
                flush();
                execute("INSERT INTO %s (pk, ck, v) VALUES (1, 5, 'overwritten')");
                execute("DELETE FROM %s WHERE pk = 2 AND ck < 3");
                execute("INSERT INTO %s (pk, s) VALUES (2, 22)");
                execute("INSERT INTO %s (pk, ck, v) VALUES (1000, 1, 'new partition') USING TIMESTAMP 1");
                List<Object[][]> expected = results();
                flush();
                assertEquals(2, liveSSTables().size());

                DatabaseDescriptor.setSelectedSSTableFormat(TrieFormat.getInstance());
                compact();
                assertEquals(1, liveSSTables().size());
                assertTrieSSTables(liveSSTables());
                assertResults("Compacted by " + (cursors ? "cursors" : "iterators"), expected);
                written.add(scan(liveSSTables().iterator().next()));
            }
        }
        finally
        {
            CassandraRelevantProperties.ALLOW_CURSOR_COMPACTION.setBoolean(cursorsAllowed);
        }
        // Only the time of the deletions differs between the two tables, which is not in what is compared: local
        // deletion times are of the second.
        assertEquals(written.get(0).size(), written.get(1).size());
    }

    /// An sstable numbers its columns by their position among the columns of its header, which are the ones that
    /// something was written to, not among the ones of the table: here they are the last of the regular and of the
    /// static columns in one sstable, and ones in the middle in another.
    @Test
    public void testColumnsThatAreNotInTheSSTable() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, a int, b text, c map<int, int>, d int, s int static, t int static, PRIMARY KEY (pk, ck))");
        disableCompaction();
        execute("INSERT INTO %s (pk, ck, d) VALUES (1, 1, 14)");
        execute("INSERT INTO %s (pk, t) VALUES (1, 19)");
        TrieTableReader first = flushToTrie();
        assertEquals("[d]", first.header.columns().regulars.toString());
        assertEquals("[t]", first.header.columns().statics.toString());
        assertRows(execute("SELECT pk, ck, a, b, c, d, s, t FROM %s"), row(1, 1, null, null, null, 14, null, 19));
        assertRows(execute("SELECT d, t FROM %s WHERE pk = 1 AND ck = 1"), row(14, 19));

        execute("INSERT INTO %s (pk, ck, b) VALUES (1, 2, 'two')");
        execute("UPDATE %s SET c = c + {3: 4} WHERE pk = 2 AND ck = 1");
        execute("INSERT INTO %s (pk, s) VALUES (2, 28)");
        TrieTableReader second = flushToTrie();
        assertEquals("[b c]", second.header.columns().regulars.toString());
        assertEquals("[s]", second.header.columns().statics.toString());
        Object[][] expected = { row(1, 1, null, null, null, 14, null, 19),
                                row(1, 2, null, "two", null, null, null, 19),
                                row(2, 1, null, null, map(3, 4), null, 28, null) };
        assertRows(execute("SELECT pk, ck, a, b, c, d, s, t FROM %s"), expected);
        assertRows(execute("SELECT b, t FROM %s WHERE pk = 1 AND ck = 2"), row("two", 19));

        // together they have the columns of both, numbered anew
        compact();
        assertEquals(1, liveSSTables().size());
        assertTrieSSTables(liveSSTables());
        SSTableReader compacted = liveSSTables().iterator().next();
        assertEquals("[b d c]", compacted.header.columns().regulars.toString());
        assertEquals("[s t]", compacted.header.columns().statics.toString());
        assertRows(execute("SELECT pk, ck, a, b, c, d, s, t FROM %s"), expected);
        assertRows(execute("SELECT c FROM %s WHERE pk = 2 AND ck = 1"), row(map(3, 4)));
    }

    /// A table whose columns are added and dropped after an sstable was written, which changes the position of the
    /// columns among the ones of the table, but not among the ones of the sstable's header, which is what the
    /// sstable numbers them by.
    @Test
    public void testSchemaChanges() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, b int, d int, t int static, PRIMARY KEY (pk, ck))");
        disableCompaction();
        for (int pk = 0; pk < 4; ++pk)
        {
            execute("INSERT INTO %s (pk, t) VALUES (?, ?)", pk, pk * 1000);
            for (int ck = 0; ck < 3; ++ck)
                execute("INSERT INTO %s (pk, ck, b, d) VALUES (?, ?, ?, ?)", pk, ck, pk * 10 + ck, pk * 100 + ck);
        }
        flushToTrie();
        assertRows(execute("SELECT pk, ck, b, d, t FROM %s WHERE pk = 1"),
                   row(1, 0, 10, 100, 1000), row(1, 1, 11, 101, 1000), row(1, 2, 12, 102, 1000));

        // a column after all the others
        execute("ALTER TABLE %s ADD e int");
        assertRows(execute("SELECT pk, ck, b, d, e, t FROM %s WHERE pk = 1 AND ck = 1"), row(1, 1, 11, 101, null, 1000));

        // ones before them, regular and static
        execute("ALTER TABLE %s ADD a int");
        execute("ALTER TABLE %s ADD s int static");
        assertRows(execute("SELECT pk, ck, a, b, d, e, s, t FROM %s WHERE pk = 1"),
                   row(1, 0, null, 10, 100, null, null, 1000),
                   row(1, 1, null, 11, 101, null, null, 1000),
                   row(1, 2, null, 12, 102, null, null, 1000));
        assertRows(execute("SELECT d FROM %s WHERE pk = 2 AND ck > 0 ORDER BY ck DESC"), row(202), row(201));
        assertEquals(12, execute("SELECT * FROM %s").size());

        // data written with the new columns is in an sstable that numbers the columns differently
        execute("INSERT INTO %s (pk, ck, a, b, d, e) VALUES (1, 1, -1, -11, -101, -1001)");
        execute("INSERT INTO %s (pk, s) VALUES (2, -2)");
        flushToTrie();
        assertRows(execute("SELECT pk, ck, a, b, d, e, s, t FROM %s WHERE pk = 1"),
                   row(1, 0, null, 10, 100, null, null, 1000),
                   row(1, 1, -1, -11, -101, -1001, null, 1000),
                   row(1, 2, null, 12, 102, null, null, 1000));
        assertRows(execute("SELECT DISTINCT pk, s, t FROM %s WHERE pk = 2"), row(2, -2, 2000));

        // a dropped column is gone, also when it is added again
        execute("ALTER TABLE %s DROP b");
        assertRows(execute("SELECT pk, ck, a, d, e FROM %s WHERE pk = 1"),
                   row(1, 0, null, 100, null), row(1, 1, -1, -101, -1001), row(1, 2, null, 102, null));
        execute("ALTER TABLE %s ADD b int");
        assertRows(execute("SELECT pk, ck, a, b, d FROM %s WHERE pk = 1"),
                   row(1, 0, null, null, 100), row(1, 1, -1, null, -101), row(1, 2, null, null, 102));
        execute("INSERT INTO %s (pk, ck, b) VALUES (1, 0, 5)");
        assertRows(execute("SELECT pk, ck, a, b, d FROM %s WHERE pk = 1"),
                   row(1, 0, null, 5, 100), row(1, 1, -1, null, -101), row(1, 2, null, null, 102));

        Object[][] all = getRows(execute("SELECT * FROM %s"));
        flushToTrie();
        assertRows(execute("SELECT * FROM %s"), all);
        compact();
        assertEquals(1, liveSSTables().size());
        assertTrieSSTables(liveSSTables());
        assertRows(execute("SELECT * FROM %s"), all);
    }

    /// Sstables with data of a column that the table has dropped since, which are compacted while the column is
    /// dropped: the result has a column in its header that the table does not have.
    ///
    /// The readers of the format leave out all data of a column that the table does not have, as the trie memtable
    /// does, while the row formats keep what is newer than the drop, so that data comes back if the column is added
    /// again before it is compacted away... and after it too. The two only differ for data written with a timestamp
    /// ahead of the drop, as here.
    @Test
    public void testDataOfDroppedColumn() throws Throwable
    {
        List<Object[][]> results = new ArrayList<>();
        for (SSTableFormat<?, ?> format : new SSTableFormat<?, ?>[]{ BtiFormat.getInstance(), TrieFormat.getInstance() })
        {
            DatabaseDescriptor.setSelectedSSTableFormat(format);
            createTable("CREATE TABLE %s (pk int, ck int, a int, b int, c int, m map<int, int>, PRIMARY KEY (pk, ck))");
            disableCompaction();
            long future = (System.currentTimeMillis() + 3600_000) * 1000; // checkstyle: permit system clock
            execute("INSERT INTO %s (pk, ck, a, b, c, m) VALUES (1, 1, 11, 12, 13, {5: 6})");
            execute("INSERT INTO %s (pk, ck, a, b, c, m) VALUES (1, 2, 21, 22, 23, {1: 2}) USING TIMESTAMP ?", future);
            flush();
            execute("INSERT INTO %s (pk, ck, a, c) VALUES (2, 1, 31, 33)");
            flush();

            execute("ALTER TABLE %s DROP b");
            execute("ALTER TABLE %s DROP m");
            Object[][] afterDrop = getRows(execute("SELECT * FROM %s"));
            compact();
            assertEquals(1, liveSSTables().size());
            SSTableReader compacted = liveSSTables().iterator().next();
            assertEquals(format, compacted.descriptor.getFormat());
            assertEquals("[a b c m]", compacted.header.columns().regulars.toString());
            assertRows(execute("SELECT * FROM %s"), afterDrop);

            execute("ALTER TABLE %s ADD b int");
            results.add(afterDrop);
            results.add(getRows(execute("SELECT pk, ck, a, b, c FROM %s")));
            // once more, with the column in the table again
            execute("INSERT INTO %s (pk, ck, b) VALUES (3, 1, 42)");
            flush();
            compact();
            assertEquals(1, liveSSTables().size());
            results.add(getRows(execute("SELECT pk, ck, a, b, c FROM %s WHERE pk = 3")));
        }
        assertThat(results.get(0)).isDeepEqualTo(new Object[][]{ row(1, 1, 11, 13), row(1, 2, 21, 23), row(2, 1, 31, 33) });
        assertThat(results.get(3)).isDeepEqualTo(results.get(0));
        assertThat(results.get(1)).isDeepEqualTo(new Object[][]{ row(1, 1, 11, null, 13), row(1, 2, 21, 22, 23), row(2, 1, 31, null, 33) });
        assertThat(results.get(4)).isDeepEqualTo(new Object[][]{ row(1, 1, 11, null, 13), row(1, 2, 21, null, 23), row(2, 1, 31, null, 33) });
        assertThat(results.get(2)).isDeepEqualTo(new Object[][]{ row(3, 1, null, 42, null) });
        assertThat(results.get(5)).isDeepEqualTo(results.get(2));
    }

    /// Enough data for the trie to take many pages, with partitions that are larger than a page among them, a reader
    /// whose start is moved, and a compaction that would open what it has written early if it could.
    @Test
    public void testManyPagesAndEarlyOpen() throws Throwable
    {
        createTable("CREATE TABLE %s (pk text, ck int, v text, PRIMARY KEY (pk, ck))");
        disableCompaction();
        Random rand = new Random(1);
        int partitions = 1500;
        for (int i = 0; i < partitions; ++i)
        {
            // a few wide partitions among many small ones
            int rows = i % 100 == 0 ? 400 : 1 + rand.nextInt(6);
            for (int ck = 0; ck < rows; ++ck)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", "key" + i, ck, "v".repeat(rand.nextInt(200)) + ck);
        }
        execute("DELETE FROM %s WHERE pk = 'key100' AND ck >= 100 AND ck < 300");

        Object[][] all = getRows(execute("SELECT * FROM %s"));
        Object[][] wide = getRows(execute("SELECT * FROM %s WHERE pk = 'key100'"));
        Object[][] wideSlice = getRows(execute("SELECT * FROM %s WHERE pk = 'key200' AND ck > 150 AND ck <= 250 ORDER BY ck DESC"));
        assertEquals(200, wide.length);
        assertEquals(100, wideSlice.length);

        TrieTableReader sstable = flushToTrie();
        assertTrue("Data file of " + sstable.uncompressedLength() + " bytes", sstable.uncompressedLength() > 100 * 4096);
        assertRows(execute("SELECT * FROM %s"), all);
        assertRows(execute("SELECT * FROM %s WHERE pk = 'key100'"), wide);
        assertRows(execute("SELECT * FROM %s WHERE pk = 'key200' AND ck > 150 AND ck <= 250 ORDER BY ck DESC"), wideSlice);
        for (int i = 0; i < partitions; i += 37)
            assertRows(execute("SELECT pk, ck FROM %s WHERE pk = ? AND ck = 0", "key" + i), row("key" + i, 0));
        assertEquals(0, execute("SELECT * FROM %s WHERE pk = 'none'").size());

        // what the reader knows about its keys
        assertEquals(partitions, sstable.estimatedKeys());
        List<DecoratedKey> keys = new ArrayList<>();
        try (KeyIterator it = sstable.keyIterator())
        {
            while (it.hasNext())
                keys.add(it.next());
        }
        assertEquals(partitions, keys.size());
        assertEquals(sstable.getFirst(), keys.get(0));
        assertEquals(sstable.getLast(), keys.get(partitions - 1));
        for (int i = 1; i < keys.size(); ++i)
            assertTrue(keys.get(i - 1).compareTo(keys.get(i)) < 0);
        assertEquals(keys.get(1), sstable.firstKeyBeyond(keys.get(0)));
        assertEquals(keys.get(0), sstable.firstKeyBeyond(keys.get(0).getToken().minKeyBound()));
        assertNull(sstable.firstKeyBeyond(sstable.getLast()));
        assertTrue(sstable.getPosition(keys.get(700), SSTableReader.Operator.EQ) >= 0);
        assertTrue(sstable.getPosition(keys.get(700), SSTableReader.Operator.EQ) <= sstable.getPosition(keys.get(1400), SSTableReader.Operator.EQ));
        long half = sstable.estimatedKeysForRanges(Collections.singleton(new Range<>(keys.get(0).getToken(), keys.get(partitions / 2).getToken())));
        assertTrue("Estimated " + half + " keys in the first half", half > partitions / 4 && half < partitions * 3 / 4);

        // a scan of a range of tokens
        Range<Token> range = new Range<>(keys.get(99).getToken(), keys.get(199).getToken());
        int scanned = 0;
        try (ISSTableScanner scanner = sstable.getScanner(Collections.singleton(range)))
        {
            while (scanner.hasNext())
            {
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    assertEquals(keys.get(100 + scanned), partition.partitionKey());
                    ++scanned;
                }
            }
        }
        assertEquals(100, scanned);

        // a source of a compaction whose start is moved
        SSTableReader moved = sstable.cloneWithNewStart(keys.get(1000));
        try
        {
            assertEquals(keys.get(1000), moved.getFirst());
            assertEquals(scan(sstable).size() - scanSize(sstable, keys.get(0), keys.get(999)), scan(moved).size());
            assertTrue(moved.getPosition(keys.get(10), SSTableReader.Operator.EQ) < 0);
            assertTrue(moved.getPosition(keys.get(1200), SSTableReader.Operator.EQ) >= 0);
            assertEquals(keys.get(1000), moved.firstKeyBeyond(keys.get(5)));
        }
        finally
        {
            moved.selfRef().release();
        }

        // A compaction of more data than the interval after which it would open what has been written of its result.
        int openInterval = DatabaseDescriptor.getSSTablePreemptiveOpenIntervalInMiB();
        DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMiB(0);
        try
        {
            compact();
        }
        finally
        {
            DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMiB(openInterval);
        }
        assertEquals(1, liveSSTables().size());
        assertTrieSSTables(liveSSTables());
        assertRows(execute("SELECT * FROM %s"), all);
        assertEquals(partitions, liveSSTables().iterator().next().estimatedKeys());
    }

    /// What is no longer read from an sstable, because its start has been moved or a column has been dropped, is still
    /// there for a scan of its data file.
    @Test
    public void testScanOfDataFile() throws Throwable
    {
        createTable(TABLE);
        disableCompaction();
        populate();
        TrieTableReader sstable = flushToTrie();
        List<String> all = scan(sstable.getScanner());
        List<String> rows = rowKeys(sstable.getScanner());
        assertSameContent("Unchanged", all, scan(sstable.getDataFileScanner()));

        DecoratedKey middle;
        try (KeyIterator keys = sstable.keyIterator())
        {
            Iterators.advance(keys, 10);
            middle = keys.next();
        }
        SSTableReader moved = sstable.cloneWithNewStart(middle);
        try
        {
            List<String> rest = scan(moved.getScanner());
            assertTrue(rest.size() < all.size());
            assertSameContent("Moved start", all.subList(all.size() - rest.size(), all.size()), rest);
            assertSameContent("Moved start", all, scan(moved.getDataFileScanner()));

            // rows and static rows that have nothing else
            execute("ALTER TABLE %s DROP v");
            execute("ALTER TABLE %s DROP s");
            assertThat(rows).containsAll(rowKeys(sstable.getScanner()));
            assertThat(rowKeys(sstable.getScanner())).hasSizeLessThan(rows.size() - 20);
            assertSameContent("Dropped columns", all, scan(sstable.getDataFileScanner()));
            assertSameContent("Dropped columns and moved start", all, scan(moved.getDataFileScanner()));
        }
        finally
        {
            moved.selfRef().release();
        }
    }

    /// The sstables that an operation completes before its end are opened then, unless early opening is disabled. The
    /// one that is being written never is.
    @Test
    public void testOnlyCompletedSSTablesAreOpenedEarly() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck))");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        int partitions = 40;
        int partitionsPerSSTable = 15;
        for (int pk = 0; pk < partitions; ++pk)
            for (int ck = 0; ck < 5; ++ck)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, ck, "v".repeat(2000) + pk);
        Object[][] all = getRows(execute("SELECT * FROM %s"));
        flushToTrie();

        int openInterval = DatabaseDescriptor.getSSTablePreemptiveOpenIntervalInMiB();
        try
        {
            // the smallest interval, for which other formats open what has been written before each partition
            for (int interval : new int[]{ -1, 0 })
            {
                DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMiB(interval);
                SSTableReader source = liveSSTables().iterator().next();
                List<DecoratedKey> keys = new ArrayList<>();
                try (LifecycleTransaction txn = cfs.getTracker().tryModify(source, OperationType.COMPACTION);
                     ISSTableScanner scanner = source.getScanner();
                     SSTableRewriter rewriter = SSTableRewriter.construct(cfs, txn, false, 1000))
                {
                    for (int i = 0; i < partitions; ++i)
                    {
                        if (i % partitionsPerSSTable == 0)
                            rewriter.switchWriter(SSTableWriterTestBase.getWriter(TrieFormat.getInstance(), cfs, cfs.getDirectories().getDirectoryForNewSSTables(), txn));
                        try (UnfilteredRowIterator partition = scanner.next())
                        {
                            keys.add(partition.partitionKey());
                            rewriter.append(partition);
                        }

                        List<SSTableReader> live = new ArrayList<>(liveSSTables());
                        live.sort(SSTableReader.firstKeyComparator);
                        int completed = interval < 0 ? 0 : i / partitionsPerSSTable;
                        assertEquals("Live sstables after " + i, completed + 1, live.size());
                        for (int j = 0; j < completed; ++j)
                        {
                            assertEquals(SSTableReader.OpenReason.EARLY, live.get(j).openReason);
                            assertEquals(keys.get(j * partitionsPerSSTable), live.get(j).getFirst());
                            assertEquals(keys.get((j + 1) * partitionsPerSSTable - 1), live.get(j).getLast());
                        }
                        // what has been written elsewhere is no longer read from the source
                        SSTableReader rest = live.get(completed);
                        assertEquals(source, rest);
                        assertEquals(completed == 0 ? SSTableReader.OpenReason.NORMAL : SSTableReader.OpenReason.MOVED_START, rest.openReason);
                        assertEquals(keys.get(completed * partitionsPerSSTable), rest.getFirst());
                        if (i % 7 == 0)
                            assertRows(execute("SELECT * FROM %s"), all);
                    }
                    rewriter.finish();
                }
                assertEquals(3, liveSSTables().size());
                assertTrieSSTables(liveSSTables());
                for (SSTableReader sstable : liveSSTables())
                    assertEquals(SSTableReader.OpenReason.NORMAL, sstable.openReason);
                assertRows(execute("SELECT * FROM %s"), all);
                compact();
                assertEquals(1, liveSSTables().size());
            }
        }
        finally
        {
            DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMiB(openInterval);
        }
    }

    /// The number of items [#scan] lists for the partitions between the two keys, both included.
    private static int scanSize(SSTableReader sstable, DecoratedKey from, DecoratedKey to)
    {
        int size = 0;
        AbstractBounds<PartitionPosition> bounds = new Bounds<>(from, to);
        try (ISSTableScanner scanner = sstable.getScanner(Collections.singleton(bounds).iterator()))
        {
            while (scanner.hasNext())
            {
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    ++size;
                    while (partition.hasNext())
                    {
                        partition.next();
                        ++size;
                    }
                }
            }
        }
        return size;
    }

    /// Other shapes of table: a compound partition key, clustering columns in mixed order, counters, a strategy that
    /// splits what it writes into shards, and an index that is a table of its own.
    @Test
    public void testOtherTables() throws Throwable
    {
        createTable("CREATE TABLE %s (a text, b int, c text, d int, v set<text>, PRIMARY KEY ((a, b), c, d)) " +
                    "WITH CLUSTERING ORDER BY (c DESC, d ASC) " +
                    "AND compaction = {'class': 'UnifiedCompactionStrategy', 'base_shard_count': '4'}");
        disableCompaction();
        for (int i = 0; i < 300; ++i)
            execute("INSERT INTO %s (a, b, c, d, v) VALUES (?, ?, ?, ?, ?)", "a" + i % 30, i % 7, "c" + i % 5, i, set("x" + i, "y"));
        execute("DELETE FROM %s WHERE a = 'a3' AND b = 3 AND c > 'c1'");
        String[] queries = {
            "SELECT * FROM %s",
            "SELECT * FROM %s WHERE a = 'a3' AND b = 3",
            "SELECT * FROM %s WHERE a = 'a4' AND b = 4 AND c >= 'c2' ORDER BY c ASC, d DESC",
            "SELECT * FROM %s WHERE a = 'a5' AND b = 5 AND c = 'c0' AND d > 100",
        };
        List<Object[][]> expected = new ArrayList<>();
        for (String query : queries)
            expected.add(getRows(execute(query)));
        flush();
        assertTrieSSTables(liveSSTables());
        for (int i = 0; i < queries.length; ++i)
            assertRows(execute(queries[i]), expected.get(i));
        compact();
        assertTrieSSTables(liveSSTables());
        for (int i = 0; i < queries.length; ++i)
            assertRows(execute(queries[i]), expected.get(i));

        createTable("CREATE TABLE %s (pk int, ck int, n counter, PRIMARY KEY (pk, ck))");
        disableCompaction();
        for (int i = 0; i < 50; ++i)
            execute("UPDATE %s SET n = n + ? WHERE pk = ? AND ck = ?", (long) i, i % 5, i % 10);
        Object[][] counters = getRows(execute("SELECT * FROM %s"));
        flushToTrie();
        assertRows(execute("SELECT * FROM %s"), counters);
        // an increment reads the value from the sstable
        execute("UPDATE %s SET n = n + 1000 WHERE pk = 0 AND ck = 0");
        assertRows(execute("SELECT n FROM %s WHERE pk = 0 AND ck = 0"), row(1000L + 0 + 10 + 20 + 30 + 40));
        flushToTrie();
        assertRows(execute("SELECT n FROM %s WHERE pk = 0 AND ck = 0"), row(1000L + 0 + 10 + 20 + 30 + 40));
        compact();
        assertTrieSSTables(liveSSTables());
        assertRows(execute("SELECT n FROM %s WHERE pk = 0 AND ck = 0"), row(1000L + 0 + 10 + 20 + 30 + 40));

        // An index of the kind that is a table: both the table and the index are flushed to the format.
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        createIndex("CREATE INDEX ON %s (v) USING 'legacy_local_table'");
        for (int i = 0; i < 20; ++i)
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", i % 4, i, i % 3);
        Object[][] indexed = getRows(execute("SELECT * FROM %s WHERE v = 1"));
        assertEquals(7, indexed.length);
        flush();
        assertTrieSSTables(liveSSTables());
        for (ColumnFamilyStore index : getCurrentColumnFamilyStore().indexManager.getAllIndexColumnFamilyStores())
        {
            index.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            assertTrieSSTables(index.getLiveSSTables());
        }
        assertRows(execute("SELECT * FROM %s WHERE v = 1"), indexed);
    }

    /// What needs the data file to be made of rows is refused, not misread.
    @Test
    public void testUnsupportedOperations() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        disableCompaction();
        execute("INSERT INTO %s (pk, v) VALUES (1, 1)");
        TrieTableReader sstable = flushToTrie();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();

        assertThatThrownBy(() -> sstable.openDataReader(ReadPattern.RANDOM)).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(sstable::openDataReaderForScan).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> sstable.getFileDataInput(0)).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> sstable.openKeyFetcher(false)).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> sstable.getVerifier(cfs, new OutputHandler.LogOutput(), false, null)).isInstanceOf(UnsupportedOperationException.class);
        try (LifecycleTransaction txn = cfs.getTracker().tryModify(sstable, OperationType.SCRUB))
        {
            assertThatThrownBy(() -> TrieFormat.getInstance().getScrubber(cfs, txn, new OutputHandler.LogOutput(), IScrubber.options().build()))
            .isInstanceOf(UnsupportedOperationException.class);
        }

        // nothing can be read of an sstable that is not complete
        try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.WRITE, cfs.metadata);
             ISSTableScanner scanner = sstable.getScanner();
             UnfilteredRowIterator partition = scanner.next())
        {
            SSTableWriter writer = SSTableWriterTestBase.getWriter(TrieFormat.getInstance(), cfs, cfs.getDirectories().getDirectoryForNewSSTables(), txn);
            writer.append(partition);
            assertThatThrownBy(() -> writer.openEarly(reader -> fail("Opened " + reader))).isInstanceOf(UnsupportedOperationException.class);
            writer.abort();
        }

        // streaming sends sections of the data file
        Token minimum = sstable.getPartitioner().getMinimumToken();
        List<Range<Token>> everything = Collections.singletonList(new Range<>(minimum, minimum));
        Ref<SSTableReader> ref = sstable.ref();
        try
        {
            assertThatThrownBy(() -> new CassandraOutgoingFile(StreamOperation.REPAIR, ref, sstable.getPositionsForRanges(everything), everything, 1))
            .isInstanceOf(UnsupportedOperationException.class)
            .hasMessageContaining("Streaming is not supported");
        }
        finally
        {
            ref.release();
        }

        // an index that is built as the sstable is written, and refers to the positions of its partitions
        RecordingObserver observer = new RecordingObserver(true);
        try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.WRITE, cfs.metadata))
        {
            assertThatThrownBy(() -> writer(TrieFormat.getInstance(), cfs, txn, observer))
            .isInstanceOf(UnsupportedOperationException.class)
            .hasMessageContaining("need the positions of partitions")
            .hasMessageContaining("RecordingObserver");
        }
        assertEquals(Arrays.asList("begin", "abort"), observer.calls);
    }

    private static SSTableWriter writer(SSTableFormat<?, ?> format, ColumnFamilyStore cfs, LifecycleTransaction txn, SSTableFlushObserver observer)
    {
        Index.Group group = new StubIndexGroup()
        {
            @Override
            public SSTableFlushObserver getFlushObserver(Descriptor descriptor, LifecycleNewTracker tracker, TableMetadata tableMetadata, long keyCount)
            {
                return observer;
            }
        };
        return SSTableWriterTestBase.getWriter(format, cfs, cfs.getDirectories().getDirectoryForNewSSTables(), txn, Collections.singleton(group));
    }

    /// Writes all that an sstable has to another one.
    private static SSTableReader copy(SSTableReader source, SSTableWriter writer)
    {
        try (ISSTableScanner scanner = source.getScanner())
        {
            while (scanner.hasNext())
            {
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    writer.append(partition);
                }
            }
        }
        return writer.finish(true, null);
    }

    /// Lists what a flush observer is told.
    private static class RecordingObserver implements SSTableFlushObserver
    {
        private final boolean needsPositions;
        /// Everything but the positions, as text.
        final List<String> calls = new ArrayList<>();
        /// The positions that were given for the partitions.
        final List<Long> positions = new ArrayList<>();
        /// The keys of the rows, see [#rowKeys].
        final List<String> rowKeys = new ArrayList<>();
        /// If this is not null, the first call that contains it fails.
        String failOn;

        private DecoratedKey key;

        RecordingObserver(boolean needsPositions)
        {
            this.needsPositions = needsPositions;
        }

        private void record(String call)
        {
            calls.add(call);
            if (failOn != null && call.contains(failOn))
                throw new IllegalArgumentException("Failing on " + failOn);
        }

        @Override
        public boolean needsPositions()
        {
            return needsPositions;
        }

        @Override
        public void begin()
        {
            record("begin");
        }

        @Override
        public void startPartition(DecoratedKey key, long keyPosition, long keyPositionForSASI)
        {
            this.key = key;
            positions.add(keyPosition);
            positions.add(keyPositionForSASI);
            record("partition " + key);
        }

        @Override
        public void staticRow(Row staticRow)
        {
            assertTrue(staticRow.isStatic());
            if (!staticRow.isEmpty())
                rowKeys.add(rowKey(key, staticRow));
            record("static row " + (staticRow.isEmpty() ? "without content" : staticRow));
        }

        @Override
        public void nextUnfilteredCluster(Unfiltered unfiltered)
        {
            if (unfiltered.isRow())
            {
                assertFalse(((Row) unfiltered).isStatic());
                rowKeys.add(rowKey(key, (Row) unfiltered));
            }
            record((unfiltered.isRow() ? "row " : "marker ") + unfiltered);
        }

        @Override
        public void complete(SSTable sstable)
        {
            record("complete");
        }

        @Override
        public void abort(Throwable accumulate)
        {
            calls.add("abort");
        }
    }

    private static String rowKey(DecoratedKey key, Row row)
    {
        return key + " " + (row.isStatic() ? "static" : Arrays.stream(row.clustering().getBufferArray())
                                                             .map(ByteBufferUtil::bytesToHex)
                                                             .collect(Collectors.joining(":")));
    }

    /// The rows of an sstable in order, i.e. by the numbers that they have in the indexes that are attached to it.
    private static List<String> rowKeys(ISSTableScanner sstableScanner)
    {
        List<String> rows = new ArrayList<>();
        try (ISSTableScanner scanner = sstableScanner)
        {
            while (scanner.hasNext())
            {
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    if (!partition.staticRow().isEmpty())
                        rows.add(rowKey(partition.partitionKey(), partition.staticRow()));
                    while (partition.hasNext())
                    {
                        Unfiltered unfiltered = partition.next();
                        if (unfiltered.isRow())
                            rows.add(rowKey(partition.partitionKey(), (Row) unfiltered));
                    }
                }
            }
        }
        return rows;
    }

    /// The observers of a writer are told the same as by the writers of the other formats, except for positions.
    @Test
    public void testObservers() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v text, m map<int, text>, PRIMARY KEY (pk, ck))");
        disableCompaction();
        for (int pk = 0; pk < 20; ++pk)
        {
            if (pk % 3 == 0)
                execute("DELETE FROM %s USING TIMESTAMP 1000 WHERE pk = ?", pk);
            if (pk % 4 == 0)
                execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, pk);
            if (pk % 5 == 0)
                execute("DELETE FROM %s USING TIMESTAMP 2000 WHERE pk = ? AND ck > 1 AND ck < 8", pk);
            for (int ck = 0; ck < pk % 7; ++ck)
                execute("INSERT INTO %s (pk, ck, v, m) VALUES (?, ?, ?, ?)", pk, ck, "v" + ck, map(ck, "m"));
        }
        SSTableReader source = flushToTrie();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();

        List<List<String>> calls = new ArrayList<>();
        for (SSTableFormat<?, ?> format : Arrays.asList(BtiFormat.getInstance(), TrieFormat.getInstance()))
        {
            RecordingObserver observer = new RecordingObserver(false);
            try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.WRITE, cfs.metadata))
            {
                SSTableReader written = copy(source, writer(format, cfs, txn, observer));
                try
                {
                    assertEquals(rowKeys(written.getScanner()), observer.rowKeys);
                }
                finally
                {
                    written.selfRef().release();
                }
            }
            for (long position : observer.positions)
                assertEquals(format.name(), format.hasPartitionPositions(), position != SSTableFlushObserver.NO_POSITION);
            calls.add(observer.calls);
        }
        assertSameContent("Calls", calls.get(0), calls.get(1));
        for (String call : new String[]{ "begin", "partition ", "static row without content", "static row [", "row [", "marker ", "complete" })
            assertThat(calls.get(1)).as(call).anyMatch(x -> x.startsWith(call));
        assertThat(calls.get(1)).doesNotContain("abort");
    }

    /// A writer cannot be completed without what an observer failed to make.
    @Test
    public void testFailingObserver() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v int, PRIMARY KEY (pk, ck))");
        disableCompaction();
        for (int pk = 0; pk < 10; ++pk)
        {
            execute("INSERT INTO %s (pk, ck, s, v) VALUES (?, 1, ?, ?)", pk, pk, pk);
            execute("DELETE FROM %s WHERE pk = ? AND ck > 1", pk);
        }
        SSTableReader source = flushToTrie();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        for (String failOn : new String[]{ "partition ", "static row ", "row [", "marker " })
        {
            RecordingObserver observer = new RecordingObserver(false);
            SSTableWriter writer;
            try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.WRITE, cfs.metadata);
                 ISSTableScanner scanner = source.getScanner())
            {
                writer = writer(TrieFormat.getInstance(), cfs, txn, observer);
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    writer.append(partition);
                }
                observer.failOn = failOn;
                writer.mark();
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    assertThatThrownBy(() -> writer.append(partition)).isInstanceOf(IllegalArgumentException.class).hasMessage("Failing on " + failOn);
                }
                observer.failOn = null;
                assertThatThrownBy(() -> writer.addUnfiltered(Rows.EMPTY_STATIC_ROW)).isInstanceOf(IllegalStateException.class).hasCauseInstanceOf(IllegalArgumentException.class);
                assertThatThrownBy(writer::resetAndTruncate).isInstanceOf(UnsupportedOperationException.class).hasCauseInstanceOf(IllegalArgumentException.class);
                assertThatThrownBy(writer::mark).isInstanceOf(IllegalStateException.class).hasCauseInstanceOf(IllegalArgumentException.class);
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    assertThatThrownBy(() -> writer.append(partition)).isInstanceOf(IllegalStateException.class).hasCauseInstanceOf(IllegalArgumentException.class);
                }
                assertThatThrownBy(() -> writer.finish(true, null)).isInstanceOf(IllegalStateException.class).hasCauseInstanceOf(IllegalArgumentException.class);
                writer.abort();
                assertNoWriterThreads();
            }
            assertThat(observer.calls).as(failOn).contains("abort").doesNotContain("complete");
            LifecycleTransaction.waitForDeletions();
            assertThat(writer.descriptor.discoverComponents()).as(failOn).isEmpty();
        }
    }

    private DecoratedKey key(int pk)
    {
        return getCurrentColumnFamilyStore().decorateKey(Int32Type.instance.decompose(pk));
    }

    /// A memtable can have partitions without content, which an update with nothing in it leaves. Like the row
    /// formats, the format does not write them.
    @Test
    public void testPartitionsWithoutContent() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();

        // nothing but such partitions makes no sstable
        for (int pk = 0; pk < 10; ++pk)
            new Mutation(PartitionUpdate.emptyUpdate(cfs.metadata(), key(pk))).applyUnsafe();
        assertFalse(cfs.getTracker().getView().getCurrentMemtable().isClean());
        flush();
        assertEquals(0, liveSSTables().size());

        // some of them before, between and after the partitions that have content
        for (int pk = 0; pk < 30; ++pk)
            new Mutation(PartitionUpdate.emptyUpdate(cfs.metadata(), key(pk))).applyUnsafe();
        for (int pk = 10; pk < 20; ++pk)
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, 1, ?)", pk, pk);
        Object[][] all = getRows(execute("SELECT * FROM %s"));
        assertEquals(10, all.length);

        TrieTableReader sstable = flushToTrie();
        assertEquals(10, sstable.estimatedKeys());
        assertRows(execute("SELECT * FROM %s"), all);
        for (int pk = 0; pk < 30; ++pk)
            assertEquals(pk >= 10 && pk < 20 ? 1 : 0, execute("SELECT * FROM %s WHERE pk = ?", pk).size());

        int scanned = 0;
        try (ISSTableScanner scanner = sstable.getScanner())
        {
            while (scanner.hasNext())
            {
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    assertFalse(partition.isEmpty());
                    ++scanned;
                }
            }
        }
        assertEquals(10, scanned);
    }

    /// Writes the given partitions, which must be in the order of their keys, to an sstable of the format, as whole
    /// partitions or piece by piece, and opens it. The result must be released.
    private static SSTableReader write(ColumnFamilyStore cfs, Iterable<? extends PartitionUpdate> partitions, boolean pieceByPiece) throws Exception
    {
        return write(cfs, partitions, pieceByPiece, new RecordingObserver(false));
    }

    private static SSTableReader write(ColumnFamilyStore cfs,
                                       Iterable<? extends PartitionUpdate> partitions,
                                       boolean pieceByPiece,
                                       SSTableFlushObserver observer) throws Exception
    {
        try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.WRITE, cfs.metadata))
        {
            SSTableWriter writer = writer(TrieFormat.getInstance(), cfs, txn, observer);
            for (PartitionUpdate update : partitions)
            {
                try (UnfilteredRowIterator partition = update.unfilteredIterator())
                {
                    if (!pieceByPiece)
                    {
                        writer.append(partition);
                        continue;
                    }
                    if (partition.isEmpty())
                        continue;
                    assertTrue(writer.startPartition(partition.partitionKey(), partition.partitionLevelDeletion()));
                    if (!partition.staticRow().isEmpty())
                        writer.addUnfiltered(partition.staticRow());
                    while (partition.hasNext())
                        writer.addUnfiltered(partition.next());
                    assertTrue(writer.endPartition() != null);
                }
            }
            return writer.finish(true, null);
        }
    }

    /// Checks that the trie of the sstable has none of the content that the in-memory tries drop when they find it
    /// without children, and no deletion branch without deletions.
    private static void assertNoMarkersWithNothingBelow(SSTableReader sstable)
    {
        List<BasicCursorWalks.Step> steps = BasicCursorWalks.walk(((TrieTableReader) sstable).trie().basicCursor());
        for (BasicCursorWalks.Step step : steps)
            assertEquals("In " + steps, step, BasicCursorWalks.filterUnproductive(step, steps, false));
    }

    /// The partition as text. The deletions of rows that are backed by a trie say what kind of deletion they are,
    /// which the ones of other rows do not.
    private static List<String> content(UnfilteredRowIterator partition)
    {
        List<String> content = new ArrayList<>();
        content.add("partition " + partition.partitionKey() + " " + partition.partitionLevelDeletion()
                    + " static " + partition.staticRow().toString(partition.metadata(), true));
        while (partition.hasNext())
            content.add(partition.next().toString(partition.metadata(), true));
        content.replaceAll(line -> line.replaceAll("\\[(PARTITION|RANGE|ROW|COLUMN)]", ""));
        return content;
    }

    private static void assertSameContent(String message, List<String> expected, List<String> actual)
    {
        for (int i = 0; i < Math.min(expected.size(), actual.size()); ++i)
            assertEquals(message + ", item " + i, expected.get(i), actual.get(i));
        assertEquals(message + ": " + expected + " vs " + actual, expected.size(), actual.size());
    }

    /// The view of rows as a trie has markers for rows and complex columns before it is known whether anything will
    /// follow below them: a row whose cells may be deleted or expiring gets a pair in the deletion branch, and so does
    /// one whose cells all turn out to be shadowed by a deletion of the same partition, which are left out. Like the
    /// trie of a memtable, an sstable has no markers with nothing below them, nor the paths that lead to them.
    @Test
    public void testMarkersWithNothingBelowAreNotWritten() throws Throwable
    {
        createTable(TABLE);
        disableCompaction();
        for (int pk = 0; pk < 5; ++pk)
        {
            execute("INSERT INTO %s (pk, s) VALUES (?, ?) USING TTL 100000", pk, pk);
            for (int ck = 0; ck < 5; ++ck)
            {
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?) USING TTL 100000", pk, ck, "v" + ck);
                // adding to a collection does not delete what it had, as setting it does
                execute("UPDATE %s USING TTL 100000 SET m = m + ? WHERE pk = ? AND ck = ?", map(ck, "x", 2, "y"), pk, ck);
            }
        }
        // cell tombstones are in the live branch
        execute("DELETE v FROM %s WHERE pk = 1 AND ck = 1");
        execute("DELETE m[2] FROM %s WHERE pk = 1 AND ck = 2");
        // a deletion that takes a deletion branch
        execute("DELETE FROM %s WHERE pk = 2 AND ck = 3");
        Object[][] all = getRows(execute("SELECT * FROM %s"));
        TrieTableReader sstable = flushToTrie();
        assertRows(execute("SELECT * FROM %s"), all);
        for (int pk = 0; pk < 5; ++pk)
        {
            DeletionAwareTrie<Object, TrieTombstoneMarker> partition = sstable.trie().tailTrie(key(pk));
            assertEquals("Deletion branch of partition " + pk + ":\n" + partition.dump(), pk == 2, partition.hasDeletionBranchAtRoot());
        }
        assertNoMarkersWithNothingBelow(sstable);

        // Content that is shadowed by deletions of the same partition, which the rows that are flushed and compacted
        // do not normally have.
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata metadata = cfs.metadata();
        ColumnMetadata v = metadata.getColumn(ByteBufferUtil.bytes("v"));
        ColumnMetadata m = metadata.getColumn(ByteBufferUtil.bytes("m"));
        PartitionUpdate.Builder builder = BTreePartitionUpdate.FACTORY.builder(metadata, key(100), metadata.regularAndStaticColumns(), 4);
        builder.addPartitionDeletion(DeletionTime.build(100, 1000));
        // nothing but shadowed cells
        Row.Builder row = BTreeRow.sortedBuilder();
        row.newRow(metadata.comparator.make(1));
        row.addCell(BufferCell.live(v, 50, ByteBufferUtil.bytes("shadowed")));
        row.addCell(BufferCell.live(m, 60, ByteBufferUtil.bytes("shadowed"), CellPath.create(Int32Type.instance.decompose(1))));
        builder.add(row.build());
        // something that is not shadowed
        row.newRow(metadata.comparator.make(2));
        row.addPrimaryKeyLivenessInfo(LivenessInfo.create(200, 1000));
        row.addCell(BufferCell.live(v, 50, ByteBufferUtil.bytes("shadowed")));
        row.addCell(BufferCell.live(m, 200, ByteBufferUtil.bytes("live"), CellPath.create(Int32Type.instance.decompose(1))));
        builder.add(row.build());
        // a complex column of which nothing but its deletion remains
        row.newRow(metadata.comparator.make(3));
        row.addComplexDeletion(m, DeletionTime.build(300, 1000));
        row.addCell(BufferCell.live(m, 250, ByteBufferUtil.bytes("shadowed"), CellPath.create(Int32Type.instance.decompose(1))));
        builder.add(row.build());
        // a row deletion that shadows all of the row
        row.newRow(metadata.comparator.make(4));
        row.addRowDeletion(Row.Deletion.regular(DeletionTime.build(400, 1000)));
        row.addCell(BufferCell.live(v, 350, ByteBufferUtil.bytes("shadowed")));
        builder.add(row.build());
        PartitionUpdate update = builder.build();

        for (boolean pieceByPiece : new boolean[]{ false, true })
        {
            RecordingObserver observer = new RecordingObserver(false);
            SSTableReader written = write(cfs, Collections.singletonList(update), pieceByPiece, observer);
            try
            {
                assertEquals(3, observer.rowKeys.size());
                assertEquals(rowKeys(written.getScanner()), observer.rowKeys);
                assertEquals(3, written.getTotalRows());
                List<String> content = scan(written);
                assertEquals(content.toString(), 4, content.size());
                assertTrue(content.get(0), content.get(0).contains("deletedAt=100"));
                assertTrue(content.get(1), content.get(1).contains("ck=2") && content.get(1).contains("m[1]=live") && !content.get(1).contains("shadowed"));
                assertTrue(content.get(2), content.get(2).contains("ck=3") && content.get(2).contains("del(m)=deletedAt=300") && !content.get(2).contains("shadowed"));
                assertTrue(content.get(3), content.get(3).contains("ck=4") && content.get(3).contains("del=deletedAt=400") && !content.get(3).contains("shadowed"));
                assertNoMarkersWithNothingBelow(written);
            }
            finally
            {
                written.selfRef().release();
            }
        }
    }

    /// Rows with nothing that is not deleted by the deletion of the partition or of the open range tombstone, whichever
    /// is newer, are not in the sstable, and are not shown to observers.
    @Test
    public void testRowsWithNothingToWrite() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v int, m map<int, int>, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata metadata = cfs.metadata();
        ColumnMetadata s = metadata.getColumn(ByteBufferUtil.bytes("s"));
        ColumnMetadata v = metadata.getColumn(ByteBufferUtil.bytes("v"));
        ColumnMetadata m = metadata.getColumn(ByteBufferUtil.bytes("m"));
        CellPath path = CellPath.create(Int32Type.instance.decompose(1));
        ByteBuffer value = Int32Type.instance.decompose(1);
        DeletionTime partitionDeletion = DeletionTime.build(100, 1000);

        List<Unfiltered> unfiltereds = new ArrayList<>();
        List<Integer> written = new ArrayList<>();
        Row.Builder row = BTreeRow.sortedBuilder();
        IntConsumer newRow = ck -> row.newRow(metadata.comparator.make(ck));

        // as old as the deletion or older: deleted
        for (int timestamp : new int[]{ 50, 100, 101 })
        {
            newRow.accept(timestamp);
            row.addPrimaryKeyLivenessInfo(LivenessInfo.create(timestamp, 1000));
            unfiltereds.add(row.build());
            newRow.accept(timestamp + 200);
            row.addCell(BufferCell.live(v, timestamp, value));
            unfiltereds.add(row.build());
            newRow.accept(timestamp + 400);
            row.addCell(BufferCell.live(m, timestamp, value, path));
            unfiltereds.add(row.build());
            // deletions of the row and of a column, which can also be newer by their local time
            for (int localDeletionTime = 999; localDeletionTime <= 1001; ++localDeletionTime)
            {
                DeletionTime deletion = DeletionTime.build(timestamp, localDeletionTime);
                newRow.accept(timestamp + 600 + localDeletionTime * 1000);
                row.addRowDeletion(Row.Deletion.regular(deletion));
                unfiltereds.add(row.build());
                newRow.accept(timestamp + 800 + localDeletionTime * 1000);
                row.addComplexDeletion(m, deletion);
                unfiltereds.add(row.build());
                if (timestamp > 100 || timestamp == 100 && localDeletionTime > 1000)
                    written.addAll(Arrays.asList(timestamp + 600 + localDeletionTime * 1000, timestamp + 800 + localDeletionTime * 1000));
            }
        }
        written.addAll(Arrays.asList(101, 301, 501));
        Row emptyRow = BTreeRow.emptyRow(metadata.comparator.make(1));
        unfiltereds.add(emptyRow);

        // range tombstones that are older and newer than the partition deletion, and what follows them
        int start = 2_000_000;
        long[] ranges = { 50, 200, 300, 0 };
        for (int i = 0; i < ranges.length; ++i)
        {
            DeletionTime before = i > 0 ? DeletionTime.build(ranges[i - 1], 1000) : null;
            DeletionTime after = ranges[i] > 0 ? DeletionTime.build(ranges[i], 1000) : null;
            Clustering<?> position = metadata.comparator.make(start + i * 1000);
            if (before == null)
                unfiltereds.add(RangeTombstoneBoundMarker.inclusiveOpen(false, position, after));
            else if (after == null)
                unfiltereds.add(RangeTombstoneBoundMarker.exclusiveClose(false, position, before));
            else
                unfiltereds.add(RangeTombstoneBoundaryMarker.exclusiveCloseInclusiveOpen(false, position, before, after));
            for (int timestamp : new int[]{ 40, 60, 100, 101, 200, 201, 300, 301 })
            {
                int ck = start + i * 1000 + timestamp;
                newRow.accept(ck);
                row.addCell(BufferCell.live(v, timestamp, value));
                unfiltereds.add(row.build());
                if (timestamp > Math.max(100, ranges[i]))
                    written.add(ck);
            }
        }
        unfiltereds.sort((a, b) -> metadata.comparator.compare(a.clustering(), b.clustering()));
        Collections.sort(written);
        newRow.accept(2);
        row.addCell(BufferCell.live(v, 1, value));
        Row liveRow = row.build();
        // the partition with the above, and one without deletions
        List<DecoratedKey> keys = Arrays.asList(key(1), key(2));
        Collections.sort(keys);

        for (int timestamp = 99; timestamp <= 101; ++timestamp)
        {
            row.newRow(Clustering.STATIC_CLUSTERING);
            row.addCell(BufferCell.live(s, timestamp, value));
            Row staticRow = row.build();
            RecordingObserver observer = new RecordingObserver(false);
            try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.WRITE, cfs.metadata))
            {
                SSTableWriter writer = writer(TrieFormat.getInstance(), cfs, txn, observer);
                writer.startPartition(keys.get(0), partitionDeletion);
                writer.addUnfiltered(staticRow);
                for (Unfiltered unfiltered : unfiltereds)
                    writer.addUnfiltered(unfiltered);
                writer.endPartition();
                writer.startPartition(keys.get(1), DeletionTime.LIVE);
                writer.addUnfiltered(emptyRow);
                writer.addUnfiltered(liveRow);
                writer.endPartition();
                SSTableReader sstable = writer.finish(true, null);
                try
                {
                    List<String> expected = new ArrayList<>();
                    if (timestamp > 100)
                        expected.add(rowKey(keys.get(0), staticRow));
                    for (int ck : written)
                        expected.add(rowKey(keys.get(0), BTreeRow.emptyRow(metadata.comparator.make(ck))));
                    expected.add(rowKey(keys.get(1), liveRow));
                    assertSameContent("Rows", expected, rowKeys(sstable.getScanner()));
                    assertSameContent("Rows told", expected, observer.rowKeys);
                    assertEquals(expected.size(), sstable.getTotalRows());
                    assertThat(observer.calls.get(2)).startsWith(timestamp > 100 ? "static row [" : "static row without content");
                    assertNoMarkersWithNothingBelow(sstable);
                }
                finally
                {
                    sstable.selfRef().release();
                }
            }
        }
    }

    /// Sstables written before CASSANDRA-14894 can have range tombstone boundaries with the same deletion on both sides,
    /// which a scrub gives to the writer. What is written is the same as without them.
    @Test
    public void testBoundariesThatChangeNothing() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        ClusteringComparator comparator = cfs.metadata().comparator;
        DeletionTime first = DeletionTime.build(200, 1000);
        DeletionTime second = DeletionTime.build(300, 1000);
        Row row = BTreeRow.singleCellRow(comparator.make(6), BufferCell.live(cfs.metadata().getColumn(ByteBufferUtil.bytes("v")), 400, Int32Type.instance.decompose(6)));
        List<Unfiltered> unfiltereds = Arrays.asList(RangeTombstoneBoundMarker.inclusiveOpen(false, comparator.make(1), first),
                                                     RangeTombstoneBoundaryMarker.exclusiveCloseInclusiveOpen(false, comparator.make(3), first, first),
                                                     RangeTombstoneBoundaryMarker.inclusiveCloseExclusiveOpen(false, comparator.make(5), first, first),
                                                     row,
                                                     RangeTombstoneBoundaryMarker.exclusiveCloseInclusiveOpen(false, comparator.make(7), first, second),
                                                     RangeTombstoneBoundaryMarker.exclusiveCloseInclusiveOpen(false, comparator.make(8), second, second),
                                                     RangeTombstoneBoundMarker.exclusiveClose(false, comparator.make(9), second));

        // the deletion of the partition is not there, older than the ranges, as old as one of them, and newer
        for (long partitionDeletion : new long[]{ Long.MIN_VALUE, 100, 200, 300, 350 })
        {
            List<List<String>> written = new ArrayList<>();
            for (boolean withAll : new boolean[]{ true, false })
            {
                try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.WRITE, cfs.metadata))
                {
                    SSTableWriter writer = SSTableWriterTestBase.getWriter(TrieFormat.getInstance(), cfs, cfs.getDirectories().getDirectoryForNewSSTables(), txn);
                    writer.startPartition(key(1), partitionDeletion == Long.MIN_VALUE ? DeletionTime.LIVE : DeletionTime.build(partitionDeletion, 1000));
                    for (Unfiltered unfiltered : unfiltereds)
                    {
                        if (withAll || !(unfiltered instanceof RangeTombstoneBoundaryMarker) || unfiltered == unfiltereds.get(4))
                            writer.addUnfiltered(unfiltered);
                    }
                    writer.endPartition();
                    SSTableReader sstable = writer.finish(true, null);
                    try
                    {
                        written.add(scan(sstable));
                        assertNoMarkersWithNothingBelow(sstable);
                    }
                    finally
                    {
                        sstable.selfRef().release();
                    }
                }
            }
            assertSameContent("Partition deletion " + partitionDeletion, written.get(1), written.get(0));
            // the partition, the row, and the markers of the ranges that are newer
            assertEquals(2 + (partitionDeletion < 200 ? 3 : partitionDeletion < 300 ? 2 : 0), written.get(0).size());
        }
    }

    /// Random partitions with deletions of all kinds, expiring cells and cell tombstones, also ones that shadow other
    /// content of the same partition: what is read of the sstable is what the conversion of the partitions to tries
    /// presents, whichever way the partitions are given to the writer. The rows that observers are told of are the
    /// ones that the sstable has, as an index that is built from it later must number them in the same way.
    @Test
    public void testRandomPartitions() throws Throwable
    {
        createTable("CREATE TABLE %s (" + RandomPartitionUpdates.TABLE_COLUMNS + ')');
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata metadata = cfs.metadata();
        ColumnFilter columns = ColumnFilter.all(metadata);
        Random rand = new Random(17);
        for (int round = 0; round < 300; ++round)
        {
            RandomPartitionUpdates generator = new RandomPartitionUpdates(metadata, BTreePartitionUpdate.FACTORY, rand, rand.nextBoolean(), rand.nextBoolean());
            TreeMap<DecoratedKey, PartitionUpdate> partitions = new TreeMap<>();
            for (int i = 0; i < 8; ++i)
            {
                PartitionUpdate update = generator.update();
                if (!update.isEmpty())
                    partitions.putIfAbsent(update.partitionKey(), update);
            }
            if (partitions.isEmpty())
                continue;

            List<String> expected = new ArrayList<>();
            for (PartitionUpdate update : partitions.values())
            {
                try (UnfilteredRowIterator partition = TriePartitionUpdate.asTrieUpdate(update).unfilteredIterator())
                {
                    expected.addAll(content(partition));
                }
            }

            RecordingObserver observer = new RecordingObserver(false);
            SSTableReader written = write(cfs, partitions.values(), round % 2 == 1, observer);
            try
            {
                assertSameContent("Round " + round + " of " + partitions.values(), expected, scan(written));
                assertSameContent("Rows in round " + round + " of " + partitions.values(), rowKeys(written.getScanner()), observer.rowKeys);
                assertEquals("Rows in round " + round, observer.rowKeys.size(), written.getTotalRows());
                assertNoMarkersWithNothingBelow(written);
                assertEquals(partitions.size(), written.estimatedKeys());
                assertEquals(partitions.firstKey(), written.getFirst());
                assertEquals(partitions.lastKey(), written.getLast());
                for (PartitionUpdate update : partitions.values())
                {
                    for (boolean reversed : new boolean[]{ false, true })
                    {
                        try (UnfilteredRowIterator fromUpdate = TriePartitionUpdate.asTrieUpdate(update).unfilteredIterator(columns, Slices.ALL, reversed);
                             UnfilteredRowIterator fromSSTable = written.rowIterator(update.partitionKey(), Slices.ALL, columns, reversed, SSTableReadsListener.NOOP_LISTENER))
                        {
                            assertSameContent("Round " + round + (reversed ? " reversed " : " ") + update, content(fromUpdate), content(fromSSTable));
                        }
                    }
                }
            }
            finally
            {
                written.selfRef().release();
            }
        }
        LifecycleTransaction.waitForDeletions();
    }

    private static Set<Thread> writerThreads()
    {
        return Thread.getAllStackTraces().keySet().stream().filter(t -> t.getName().startsWith("TrieTableWriter:")).collect(Collectors.toSet());
    }

    private static void assertNoWriterThreads() throws InterruptedException
    {
        // a thread that has been joined is no longer alive
        assertThat(writerThreads().stream().filter(Thread::isAlive)).isEmpty();
    }

    /// The writer as its users drive it: the thread that writes the trie only exists while there is something for it
    /// to write, what is reported as written is never nothing once a partition is in, and a writer that is given up
    /// leaves neither thread nor files.
    @Test
    public void testWriterLifecycle() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck))");
        disableCompaction();
        DatabaseDescriptor.setSelectedSSTableFormat(BtiFormat.getInstance());
        for (int pk = 0; pk < 50; ++pk)
            for (int ck = 0; ck < 5; ++ck)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, ck, "v" + pk + '/' + ck);
        flush();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader source = cfs.getLiveSSTables().iterator().next();
        assertEquals(50, source.estimatedKeys());
        assertNoWriterThreads();

        // given up before anything is appended, and after some partitions, one of them unfinished
        List<Descriptor> aborted = new ArrayList<>();
        for (int partitions : new int[]{ 0, 7 })
        {
            try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.WRITE, cfs.metadata))
            {
                SSTableWriter writer = SSTableWriterTestBase.getWriter(TrieFormat.getInstance(), cfs, cfs.getDirectories().getDirectoryForNewSSTables(), txn);
                assertNoWriterThreads();
                assertEquals(0, writer.getFilePointer());
                try (ISSTableScanner scanner = source.getScanner())
                {
                    for (int i = 0; i < partitions; ++i)
                    {
                        try (UnfilteredRowIterator partition = scanner.next())
                        {
                            assertTrue(writer.append(partition) != null);
                        }
                        assertTrue("Nothing reported as written after a partition", writer.getFilePointer() > 0);
                    }
                    if (partitions > 0)
                    {
                        assertEquals(1, writerThreads().size());
                        try (UnfilteredRowIterator partition = scanner.next())
                        {
                            assertTrue(writer.startPartition(partition.partitionKey(), partition.partitionLevelDeletion()));
                            writer.addUnfiltered(partition.next());
                        }
                    }
                }
                writer.abort();
                assertNoWriterThreads();
                // nothing can be appended to it any more
                if (partitions > 0)
                    assertThatThrownBy(writer::endPartition).isInstanceOf(RuntimeException.class);
                aborted.add(writer.descriptor);
            }
        }
        // the files of a writer are removed with its transaction
        LifecycleTransaction.waitForDeletions();
        for (Descriptor descriptor : aborted)
            assertThat(descriptor.discoverComponents()).as("Files left of %s", descriptor).isEmpty();

        // What has been appended cannot be taken back, as a scrub does with a partition that it cannot read to the
        // end. The writer is then of no more use and cannot be completed, and never claims to have nothing, which
        // would make its users drop it quietly.
        for (int goodPartitions : new int[]{ 0, 3 })
        {
            try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.WRITE, cfs.metadata))
            {
                SSTableWriter writer = SSTableWriterTestBase.getWriter(TrieFormat.getInstance(), cfs, cfs.getDirectories().getDirectoryForNewSSTables(), txn);
                try (ISSTableScanner scanner = source.getScanner())
                {
                    for (int i = 0; i < goodPartitions; ++i)
                    {
                        writer.mark();
                        try (UnfilteredRowIterator partition = scanner.next())
                        {
                            writer.append(partition);
                        }
                    }
                    writer.mark();
                    try (UnfilteredRowIterator partition = scanner.next())
                    {
                        assertTrue(writer.startPartition(partition.partitionKey(), partition.partitionLevelDeletion()));
                        writer.addUnfiltered(partition.next());
                    }
                    assertThatThrownBy(writer::resetAndTruncate).isInstanceOf(UnsupportedOperationException.class);
                    assertTrue(writer.getFilePointer() > 0);
                    assertThatThrownBy(writer::mark).isInstanceOf(IllegalStateException.class).hasCauseInstanceOf(UnsupportedOperationException.class);
                    try (UnfilteredRowIterator partition = scanner.next())
                    {
                        assertThatThrownBy(() -> writer.append(partition)).isInstanceOf(IllegalStateException.class);
                    }
                    assertThatThrownBy(() -> writer.finish(true, null)).isInstanceOf(IllegalStateException.class).hasCauseInstanceOf(UnsupportedOperationException.class);
                }
                writer.abort();
                assertNoWriterThreads();
            }
        }

        // written row by row, as compaction by cursors does, and completed
        try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.WRITE, cfs.metadata))
        {
            SSTableWriter writer = SSTableWriterTestBase.getWriter(TrieFormat.getInstance(), cfs, cfs.getDirectories().getDirectoryForNewSSTables(), txn);
            try (ISSTableScanner scanner = source.getScanner())
            {
                while (scanner.hasNext())
                {
                    try (UnfilteredRowIterator partition = scanner.next())
                    {
                        assertTrue(writer.startPartition(partition.partitionKey(), partition.partitionLevelDeletion()));
                        while (partition.hasNext())
                            writer.addUnfiltered(partition.next());
                        assertTrue(writer.endPartition() != null);
                    }
                }
            }
            // partitions must be given in order
            assertThatThrownBy(() -> writer.startPartition(source.getFirst(), DeletionTime.LIVE))
            .isInstanceOf(AssertionError.class).hasMessageContaining("Last written key");
            assertEquals(1, writerThreads().size());
            // nothing to take back is fine
            writer.mark();
            writer.resetAndTruncate();

            SSTableReader written = writer.finish(true, null);
            try
            {
                assertNoWriterThreads();
                assertTrue(written instanceof TrieTableReader);
                assertEquals(written.uncompressedLength(), writer.getFilePointer());
                assertEquals(50, written.estimatedKeys());
                assertEquals(source.getFirst(), written.getFirst());
                assertEquals(source.getLast(), written.getLast());
                assertEquals(scan(source), scan(written));
            }
            finally
            {
                written.selfRef().release();
            }
        }
    }

    /// What goes wrong in the thread that writes the trie reaches the thread that appends: at the latest when the
    /// writer is completed, which fails. Here it is content for a column that the header of the sstable does not have.
    @Test
    public void testFailureWhileWritingTheTrie() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, w int, PRIMARY KEY (pk, ck))");
        TableMetadata withW = currentTableMetadata();
        ColumnMetadata w = withW.getColumn(ByteBufferUtil.bytes("w"));
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();

        List<PartitionUpdate> partitions = new ArrayList<>();
        TreeMap<DecoratedKey, Integer> keys = new TreeMap<>();
        for (int pk = 0; pk < 2000; ++pk)
            keys.put(key(pk), pk);
        for (DecoratedKey key : keys.keySet())
        {
            Row.Builder row = BTreeRow.sortedBuilder();
            row.newRow(withW.comparator.make(1));
            row.addCell(BufferCell.live(w, 1, ByteBufferUtil.bytes(1)));
            partitions.add(BTreePartitionUpdate.FACTORY.singleRowUpdate(withW, key, row.build()));
        }

        try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.WRITE, cfs.metadata))
        {
            SSTableWriter writer = SSTableWriterTestBase.getWriter(TrieFormat.getInstance(), cfs, cfs.getDirectories().getDirectoryForNewSSTables(), txn);
            Throwable failure = null;
            int appended = 0;
            try
            {
                for (PartitionUpdate update : partitions)
                {
                    try (UnfilteredRowIterator partition = update.unfilteredIterator())
                    {
                        writer.append(partition);
                        ++appended;
                    }
                }
                writer.finish(true, null);
            }
            catch (Throwable t)
            {
                failure = t;
            }
            assertThat(failure).as("After %s partitions", appended)
                               .isInstanceOf(RuntimeException.class)
                               .hasMessageContaining("Failed to write the trie")
                               .hasCauseInstanceOf(NullPointerException.class);
            // and it stays that way
            assertThatThrownBy(() -> writer.finish(true, null)).isInstanceOf(RuntimeException.class);
            writer.abort();
            assertNoWriterThreads();
        }
    }

    /// A source of the buffers of a data file that counts the readers opened on it, on top of the ones that are still
    /// open.
    private static class CountingSource extends TrieUtil.CountingRebuffererFactory
    {
        int opened;

        CountingSource(RebuffererFactory wrapped)
        {
            super(wrapped);
        }

        @Override
        public Rebufferer instantiateRebufferer(boolean isScan)
        {
            ++opened;
            return super.instantiateRebufferer(isScan);
        }
    }

    private static void assertReleased(CountingSource source, String read)
    {
        assertEquals("Readers of the data file left open by " + read, 0, source.outstanding);
    }

    /// Whatever is read of an sstable, and however far the read is taken, the readers of the data file that the read
    /// opened are closed when what was returned for it is closed: a reader that is left open holds a buffer, which
    /// is not given back if the file is not mapped to memory. What was returned for the read remains usable.
    @Test
    public void testReadsReleaseTheMappedFile() throws Throwable
    {
        testReadsReleaseTheFile(Config.DiskAccessMode.mmap);
    }

    @Test
    public void testReadsReleaseTheBufferedFile() throws Throwable
    {
        testReadsReleaseTheFile(Config.DiskAccessMode.standard);
    }

    private void testReadsReleaseTheFile(Config.DiskAccessMode accessMode) throws Throwable
    {
        Config.DiskAccessMode usualMode = DatabaseDescriptor.getDiskAccessMode();
        DatabaseDescriptor.setDiskAccessMode(accessMode);
        try
        {
            createTable(TABLE);
            disableCompaction();
            populate();
            List<Object[][]> expected = results();
            TrieTableReader sstable = flushToTrie();
            assertResults("Flushed, with access mode " + accessMode, expected);

            // Another reader of the same sstable, whose use of the data file is counted.
            CountingSource[] wrapper = new CountingSource[1];
            String[] wrapped = new String[1];
            TrieTableReader reader = sstable.cloneWithDataSource(source -> {
                wrapped[0] = source.getClass().getSimpleName();
                return wrapper[0] = new CountingSource(source);
            });
            try
            {
                CountingSource source = wrapper[0];
                assertEquals("The data file is read through " + wrapped[0], accessMode == Config.DiskAccessMode.mmap, wrapped[0].contains("Mmap"));

                assertEquals(scan(sstable), scan(reader));
                assertReleased(source, "a scan");
                assertTrue(source.opened > 0);
                checkReadsReleaseTheFile(reader, source);

                // The same when the table has a column that the sstable does not know of.
                execute("ALTER TABLE %s ADD a int");
                checkReadsReleaseTheFile(reader, source);
            }
            finally
            {
                reader.selfRef().release();
            }
        }
        finally
        {
            DatabaseDescriptor.setDiskAccessMode(usualMode);
        }
    }

    private void checkReadsReleaseTheFile(TrieTableReader reader, CountingSource source) throws Throwable
    {
        TableMetadata metadata = reader.metadata();
        ColumnFilter columns = ColumnFilter.all(metadata);
        SSTableReadsListener listener = SSTableReadsListener.NOOP_LISTENER;
        DecoratedKey key = key(1);  // ten rows and a static one, nothing deleted

        // a partition that is read to its end, whose rows have no need of the file
        List<Row> rows = new ArrayList<>();
        try (UnfilteredRowIterator partition = reader.rowIterator(key, Slices.ALL, columns, false, listener))
        {
            rows.add(partition.staticRow());
            while (partition.hasNext())
                rows.add((Row) partition.next());
        }
        assertReleased(source, "a partition read to its end");
        assertEquals(11, rows.size());
        int opened = source.opened;
        assertTrue(rows.get(0).toString(metadata, true), rows.get(0).toString(metadata, true).contains("s=100"));
        for (int ck = 0; ck < 10; ++ck)
        {
            Row row = rows.get(ck + 1);
            assertEquals(metadata.comparator.make(ck), row.clustering());
            assertTrue(row.toString(metadata, true), row.toString(metadata, true).contains("value 1/" + ck));
            assertEquals(3, row.columnCount());
        }
        assertEquals("Rows read the data file after they were returned", opened, source.opened);

        // reads that are given up
        reader.rowIterator(key, Slices.ALL, columns, false, listener).close();
        assertReleased(source, "a partition of which nothing is read");
        try (UnfilteredRowIterator partition = reader.rowIterator(key, Slices.ALL, columns, true, listener))
        {
            assertEquals(metadata.comparator.make(9), partition.next().clustering());
            assertEquals(metadata.comparator.make(8), partition.next().clustering());
        }
        assertReleased(source, "a partition read in part");
        Slices slices = Slices.with(metadata.comparator, Slice.make(metadata.comparator.make(3), metadata.comparator.make(7)));
        try (UnfilteredRowIterator partition = reader.rowIterator(key, slices, columns, false, listener))
        {
            assertEquals(metadata.comparator.make(3), partition.next().clustering());
        }
        assertReleased(source, "a slice of a partition read in part");
        try (UnfilteredRowIterator partition = reader.rowIterator(key(5), Slices.ALL, columns, false, listener))
        {
            // a deleted partition
            assertFalse(partition.partitionLevelDeletion().isLive());
            assertFalse(partition.hasNext());
        }
        try (UnfilteredRowIterator partition = reader.rowIterator(key(123456), Slices.ALL, columns, false, listener))
        {
            assertTrue(partition.isEmpty());
        }
        assertReleased(source, "partitions without rows");

        // rows asked for by their clustering
        BTreeSet.Builder<Clustering<?>> clusterings = BTreeSet.builder(metadata.comparator);
        clusterings.add(metadata.comparator.make(2));
        clusterings.add(metadata.comparator.make(4));
        clusterings.add(metadata.comparator.make(99));
        DataRange named = new DataRange(new Bounds<>(key, key), new ClusteringIndexNamesFilter(clusterings.build(), false));
        try (UnfilteredPartitionIterator partitions = reader.partitionIterator(columns, named, listener))
        {
            try (UnfilteredRowIterator partition = partitions.next())
            {
                assertEquals(key, partition.partitionKey());
                assertEquals(metadata.comparator.make(2), partition.next().clustering());
            }
            assertFalse(partitions.hasNext());
        }
        assertReleased(source, "rows asked for by their clustering");

        // scans that are given up; closing the partitions is up to the user of the scanner, and can be done after
        // the next one is taken and after the scanner is closed
        UnfilteredRowIterator first, second, third;
        try (ISSTableScanner scanner = reader.getScanner())
        {
            first = scanner.next();
            second = scanner.next();
            first.close();
            third = scanner.next();
            if (third.hasNext())
                third.next();
            assertTrue(scanner.hasNext());
        }
        DecoratedKey secondKey = second.partitionKey();
        List<String> secondContent = content(second);
        second.close();
        third.close();
        assertReleased(source, "a scan that is given up");
        try (UnfilteredRowIterator partition = reader.rowIterator(secondKey, Slices.ALL, columns, false, listener))
        {
            assertEquals("Read after the scanner was closed", content(partition), secondContent);
        }
        try (UnfilteredPartitionIterator partitions = reader.partitionIterator(columns, DataRange.allData(reader.getPartitioner()), listener))
        {
            try (UnfilteredRowIterator partition = partitions.next())
            {
                partition.hasNext();
            }
            assertTrue(partitions.hasNext());
        }
        assertReleased(source, "a range read that is given up");

        // keys
        assertEquals(reader.getFirst(), reader.firstKeyBeyond(reader.getPartitioner().getMinimumToken().minKeyBound()));
        assertTrue(reader.getPosition(key, SSTableReader.Operator.EQ) >= 0);
        assertTrue(reader.getPosition(key, SSTableReader.Operator.GE) >= 0);
        assertTrue(reader.getPosition(reader.getFirst(), SSTableReader.Operator.GT) >= 0);
        assertTrue(reader.getPosition(reader.getLast(), SSTableReader.Operator.GT) < 0);
        assertReleased(source, "lookups of keys");
        try (KeyIterator keys = reader.keyIterator())
        {
            assertEquals(reader.getFirst(), keys.next());
            assertTrue(keys.hasNext());
        }
        assertReleased(source, "keys read in part");
        int keyCount = 0;
        try (KeyIterator keys = reader.keyIterator())
        {
            for (; keys.hasNext(); keys.next())
                ++keyCount;
        }
        assertEquals(reader.estimatedKeys(), keyCount);
        assertReleased(source, "keys read to the end");
    }

    /// Everything the scanner of the sstable presents, as text.
    private static List<String> scan(SSTableReader sstable)
    {
        return scan(sstable.getScanner());
    }

    private static List<String> scan(ISSTableScanner sstableScanner)
    {
        List<String> content = new ArrayList<>();
        try (ISSTableScanner scanner = sstableScanner)
        {
            while (scanner.hasNext())
            {
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    content.addAll(content(partition));
                }
            }
        }
        assertFalse(content.isEmpty());
        return content;
    }
}
