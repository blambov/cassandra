/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.test.microbench.instance;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import com.google.common.base.Throwables;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.trie.TrieTableReader;
import org.apache.cassandra.utils.FBUtilities;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;

@State(Scope.Benchmark)
public abstract class SimpleTableWriter extends CQLTester
{
    private final static Logger logger = LoggerFactory.getLogger(SimpleTableWriter.class);

    static String keyspace;
    String table;
    ColumnFamilyStore cfs;
    Random rand;
    String writeStatement;
    ExecutorService executorService;

    @Param({"1000000"})
    int count = 1_000_000;

    @Param({ "1000" })
    int BATCH = 1_000;

    @Param({ "default" })
    String memtableClass = "default";

    /// The name of the sstable format that flushes and compactions write, "default" for the one that is configured.
    /// A format must be registered to be selected; the trie format is not when a storage compatibility mode is in
    /// effect, so it needs `-Dcassandra.test.storage_compatibility_mode=NONE`.
    @Param({ "default" })
    String sstableFormat = "default";

    @Param({ "false" })
    boolean useNet = false;

    /// With this false no commit log is written at all, so nothing here measures commit-log cost.
    @Param({ "true" })
    boolean durableWrites = true;

    @Param({ "32" })
    int threadCount;

    @Param({"1", "1000"})
    int rowsPerPartition = 1;

    /// The number of bigint columns that the table has besides `commentid`. Each is written with the value of that
    /// one, by the same statement, so that all the cells of a row have the row's timestamp.
    @Param({"0"})
    int extraColumns = 0;

    /// The number of entries of a map that every row has besides the other columns, if it is to have one. The write of a
    /// row replaces the whole map, for which it also deletes what the map had.
    @Param({"0"})
    int mapEntries = 0;

    int partitions;

    public void commonSetup() throws Throwable
    {
        rand = new Random(1);
        executorService = Executors.newFixedThreadPool(threadCount);
        partitions = Math.max(1, count / rowsPerPartition);
        CQLTester.setUpClass();
        DatabaseDescriptor.setAutoSnapshot(false);
        if (!sstableFormat.equals("default"))
        {
            SSTableFormat<?, ?> format = DatabaseDescriptor.getSSTableFormats().get(sstableFormat);
            if (format == null)
                throw new IllegalArgumentException("The sstable format " + sstableFormat + " is not among the registered ones: " +
                                                   DatabaseDescriptor.getSSTableFormats().keySet());
            DatabaseDescriptor.setSelectedSSTableFormat(format);
        }
        logger.info("setupClass done.");
        String memtableSetup = "";
        if (!memtableClass.isEmpty())
            memtableSetup = String.format(" AND memtable = '%s'", memtableClass);
        keyspace = createKeyspace("CREATE KEYSPACE %s with replication = { 'class' : 'SimpleStrategy', 'replication_factor' : 1 } and durable_writes = " + durableWrites);
        StringBuilder extraDefinitions = new StringBuilder();
        StringBuilder extraNames = new StringBuilder();
        StringBuilder extraMarkers = new StringBuilder();
        for (int i = 1; i <= extraColumns; ++i)
        {
            extraDefinitions.append("c").append(i).append(" bigint, ");
            extraNames.append(",c").append(i);
            extraMarkers.append(",?");
        }
        if (mapEntries > 0)
        {
            extraDefinitions.append("items map<bigint, bigint>, ");
            extraNames.append(",items");
            extraMarkers.append(",?");
        }
        table = createTable(keyspace,
                            "CREATE TABLE %s ( userid " + keyType() + ", picid bigint, commentid bigint, " + extraDefinitions +
                            "PRIMARY KEY(userid, picid)) with compression = {'enabled': false}" +
                            memtableSetup);
        execute("use " + keyspace + ";");
        if (useNet)
        {
            CQLTester.requireNetwork();
            executeNet(getDefaultVersion(), "use " + keyspace + ";");
        }
        writeStatement = "INSERT INTO " + table + "(userid,picid,commentid" + extraNames + ")VALUES(?,?,?" + extraMarkers + ")" + writeOptions();
        System.err.println(String.format("Prepared, batch %s threads %s flush %s", BATCH, threadCount, extraInfo()));
        System.err.println(String.format("%s writes in %s partitions x %s rows, %s columns", count, partitions, rowsPerPartition, 1 + extraColumns + (mapEntries > 0 ? 1 : 0)));
        System.err.println("Disk access mode " + DatabaseDescriptor.getDiskAccessMode() +
                           " index " + DatabaseDescriptor.getIndexAccessMode() +
                           " sstable format " + DatabaseDescriptor.getSelectedSSTableFormat().name());

        cfs = Keyspace.open(keyspace).getColumnFamilyStore(table);
        cfs.disableAutoCompaction();
        cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.USER_FORCED);
    }

    /// The CQL type of the partition key.
    String keyType()
    {
        return "bigint";
    }

    /// What follows the values in the write statement, for which [#writeValues] must have what it takes.
    String writeOptions()
    {
        return "";
    }

    /// The key and the value of row `i`: its partition key, its clustering and the value of `commentid`.
    abstract Object[] writeArguments(long i);

    /// What the write statement takes for row `i`: [#writeArguments], and the value again for each extra column and each
    /// entry of the map.
    Object[] writeValues(long i)
    {
        Object[] arguments = writeArguments(i);
        if (extraColumns == 0 && mapEntries == 0)
            return arguments;

        Object value = arguments[arguments.length - 1];
        Object[] values = Arrays.copyOf(arguments, arguments.length + extraColumns + (mapEntries > 0 ? 1 : 0));
        Arrays.fill(values, arguments.length, arguments.length + extraColumns, value);
        if (mapEntries > 0)
        {
            Map<Object, Object> items = new TreeMap<>();
            for (long key = 0; key < mapEntries; ++key)
                items.put(key, value);
            values[values.length - 1] = items;
        }
        return values;
    }

    /// The sizes in bytes of the components of the table's sstables, by component.
    String componentSizes()
    {
        Map<String, Long> sizes = new TreeMap<>();
        for (SSTableReader sstable : cfs.getLiveSSTables())
            for (Component component : sstable.components())
                sizes.merge(component.name(), sstable.descriptor.fileFor(component).length(), Long::sum);
        return sizes.toString();
    }

    /// Prints what the bytes of the data files of the table's sstables are used for, per row for the given number
    /// of rows, if the sstables are of the trie format (see [TrieDataFileBreakdown]).
    void printDataFileBreakdown(long rows)
    {
        try
        {
            TrieDataFileBreakdown breakdown = new TrieDataFileBreakdown();
            for (SSTableReader sstable : cfs.getLiveSSTables())
                if (sstable instanceof TrieTableReader)
                    breakdown.add(sstable.descriptor.fileFor(SSTableFormat.Components.DATA));
            if (breakdown.files() > 0)
                System.err.print(breakdown.report(rows));
        }
        catch (Exception e)
        {
            // The breakdown reads the files in its own way and may not know everything a newer format writes.
            System.err.println("No data file breakdown: " + e);
        }

        try
        {
            TrieDataFilePages pages = new TrieDataFilePages();
            for (SSTableReader sstable : cfs.getLiveSSTables())
                if (sstable instanceof TrieTableReader)
                    pages.add(sstable.descriptor.fileFor(SSTableFormat.Components.DATA));
            if (pages.files() > 0)
                System.err.print(pages.report());
        }
        catch (Exception e)
        {
            System.err.println("No pages read: " + e);
        }
    }

    public void performWrite(long ofs, int count) throws Throwable
    {
        if (useNet)
        {
            if (threadCount == 1)
                performWriteSerialNet(ofs, count);
            else
                performWriteThreadsNet(ofs, count);
        }
        else
        {
            if (threadCount == 1)
                performWriteSerial(ofs, count);
            else
                performWriteThreads(ofs, count);
        }
    }

    public void performWriteSerial(long ofs, int count) throws Throwable
    {
        for (long i = ofs; i < ofs + count; ++i)
            execute(writeStatement, writeValues(i));
    }

    public void performWriteThreads(long ofs, int count) throws Throwable
    {
        List<Future<Integer>> futures = new ArrayList<>();
        for (int i = 0; i < count; ++i)
        {
            long pos = ofs + i;
            futures.add(executorService.submit(() ->
                                               {
                                                   try
                                                   {
                                                       execute(writeStatement, writeValues(pos));
                                                       return 1;
                                                   }
                                                   catch (Throwable throwable)
                                                   {
                                                       Throwables.throwIfUnchecked(throwable);
                                                       throw new RuntimeException(throwable);
                                                   }
                                               }));
        }
        int done = 0;
        for (Future<Integer> f : futures)
            done += f.get();
        assert count == done;
    }

    public void performWriteSerialNet(long ofs, int count) throws Throwable
    {
        for (long i = ofs; i < ofs + count; ++i)
            sessionNet().execute(writeStatement, writeValues(i));
    }

    public void performWriteThreadsNet(long ofs, int count) throws Throwable
    {
        List<Future<Integer>> futures = new ArrayList<>();
        for (long i = 0; i < count; ++i)
        {
            long pos = ofs + i;
            futures.add(executorService.submit(() ->
                                               {
                                                   try
                                                   {
                                                       sessionNet().execute(writeStatement, writeValues(pos));
                                                       return 1;
                                                   }
                                                   catch (Throwable throwable)
                                                   {
                                                       Throwables.throwIfUnchecked(throwable);
                                                       throw new RuntimeException(throwable);
                                                   }
                                               }));
        }
        long done = 0;
        for (Future<Integer> f : futures)
            done += f.get();
        assert count == done;
    }

    @TearDown(Level.Trial)
    public void teardown() throws InterruptedException
    {
        executorService.shutdown();
        executorService.awaitTermination(15, TimeUnit.SECONDS);

        Memtable memtable = cfs.getTracker().getView().getCurrentMemtable();
        Memtable.MemoryUsage usage = Memtable.getMemoryUsage(memtable);
        logger.info("\n{} in {} mode: {} ops, {} serialized bytes, {}\n",
                          memtable.getClass().getSimpleName(),
                          DatabaseDescriptor.getMemtableAllocationType(),
                          memtable.operationCount(),
                          FBUtilities.prettyPrintMemory(memtable.getLiveDataSize()),
                          usage);

        doExtraChecks();

        // do a flush to print sizes
        cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.USER_FORCED);

        CommitLog.instance.shutdownBlocking();
        CQLTester.tearDownClass();
        CQLTester.cleanup();
    }

    abstract void doExtraChecks();
    abstract String extraInfo();
}
