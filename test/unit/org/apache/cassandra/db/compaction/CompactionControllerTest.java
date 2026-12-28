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

package org.apache.cassandra.db.compaction;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.LongPredicate;

import com.google.common.collect.Iterables;
import com.google.common.collect.Sets;
import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.sstable.filter.BloomFilterMetrics;
import org.apache.cassandra.metrics.TableMetrics;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.WrappedRunnable;
import org.awaitility.Awaitility;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;
import org.mockito.Mockito;

import static org.apache.cassandra.config.CassandraRelevantProperties.ALLOW_UNSAFE_AGGRESSIVE_SSTABLE_EXPIRATION;
import static org.apache.cassandra.db.ColumnFamilyStore.FlushReason.UNIT_TESTS;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.assertNotNull;

@RunWith(BMUnitRunner.class)
public class CompactionControllerTest extends SchemaLoader
{
    private static final String KEYSPACE = "CompactionControllerTest";
    private static final String CF1 = "Standard1";
    private static final String CF2 = "Standard2";
    private static CountDownLatch compaction2FinishLatch = new CountDownLatch(1);
    private static CountDownLatch createCompactionControllerLatch = new CountDownLatch(1);
    private static CountDownLatch compaction1RefreshLatch = new CountDownLatch(1);
    private static CountDownLatch refreshCheckLatch = new CountDownLatch(1);
    private static int overlapRefreshCounter = 0;
    private static boolean shouldThrowOnConfigCleanup = false;

    @BeforeClass
    public static void defineSchema() throws ConfigurationException
    {
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE,
                                    KeyspaceParams.simple(1),
                                    TableMetadata.builder(KEYSPACE, CF1)
                                                 .addPartitionKeyColumn("pk", AsciiType.instance)
                                                 .addClusteringColumn("ck", AsciiType.instance)
                                                 .addRegularColumn("val", AsciiType.instance),
                                    TableMetadata.builder(KEYSPACE, CF2)
                                                 .addPartitionKeyColumn("pk", AsciiType.instance)
                                                 .addClusteringColumn("ck", AsciiType.instance)
                                                 .addRegularColumn("val", AsciiType.instance));
    }

    @Test
    public void testMaxPurgeableTimestamp()
    {
        Keyspace keyspace = Keyspace.open(KEYSPACE);
        ColumnFamilyStore cfs = keyspace.getColumnFamilyStore(CF1);
        cfs.truncateBlocking();

        DecoratedKey key = Util.dk("k1");

        long timestamp1 = FBUtilities.timestampMicros(); // latest timestamp
        long timestamp2 = timestamp1 - 5;
        long timestamp3 = timestamp2 - 5; // oldest timestamp

        // add to first memtable
        applyMutation(cfs.metadata(), key, timestamp1);

        // check max purgeable timestamp without any sstables
        try(CompactionController controller = new CompactionController(cfs, null, 0))
        {
            assertPurgeBoundary(controller.getPurgeEvaluator(key), timestamp1); //memtable only

            cfs.forceBlockingFlush(UNIT_TESTS);
            assertTrue(controller.getPurgeEvaluator(key).test(Long.MAX_VALUE)); //no memtables and no sstables
        }

        Set<SSTableReader> compacting = Sets.newHashSet(cfs.getLiveSSTables()); // first sstable is compacting

        // create another sstable
        applyMutation(cfs.metadata(), key, timestamp2);
        cfs.forceBlockingFlush(UNIT_TESTS);

        // check max purgeable timestamp when compacting the first sstable with and without a memtable
        try (CompactionController controller = new CompactionController(cfs, compacting, 0))
        {
            assertPurgeBoundary(controller.getPurgeEvaluator(key), timestamp2);

            applyMutation(cfs.metadata(), key, timestamp3);

            assertPurgeBoundary(controller.getPurgeEvaluator(key), timestamp3); //second sstable and second memtable
        }

        // check max purgeable timestamp again without any sstables but with different insertion orders on the memtable
        cfs.forceBlockingFlush(UNIT_TESTS);

        //newest to oldest
        try (CompactionController controller = new CompactionController(cfs, null, 0))
        {
            applyMutation(cfs.metadata(), key, timestamp1);
            applyMutation(cfs.metadata(), key, timestamp2);
            applyMutation(cfs.metadata(), key, timestamp3);

            assertPurgeBoundary(controller.getPurgeEvaluator(key), timestamp3); //memtable only
        }

        cfs.forceBlockingFlush(UNIT_TESTS);

        //oldest to newest
        try (CompactionController controller = new CompactionController(cfs, null, 0))
        {
            applyMutation(cfs.metadata(), key, timestamp3);
            applyMutation(cfs.metadata(), key, timestamp2);
            applyMutation(cfs.metadata(), key, timestamp1);

            assertPurgeBoundary(controller.getPurgeEvaluator(key), timestamp3);
        }
    }

    /**
     * What can be purged from a partition does not depend on the order in which the partitions come, and what can be purged
     * from all of them can be purged from each.
     */
    @Test
    public void testPurgeInAnyOrder() throws Exception
    {
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(CF1);
        cfs.truncateBlocking();
        List<DecoratedKey> keys = new ArrayList<>();
        for (int i = 0; i < 40; ++i)
            keys.add(Util.dk("k" + i));
        Collections.sort(keys);

        long base = 1_000_000;
        for (DecoratedKey key : keys)
            applyMutation(cfs.metadata(), key, base + 100);
        cfs.forceBlockingFlush(UNIT_TESTS);
        Set<SSTableReader> compacting = Sets.newHashSet(cfs.getLiveSSTables());

        // Sstables that have every other key from one to another, with a timestamp. Some keys are in the range of several,
        // some in that of none.
        long[][] others = { { 2, 10, base }, { 5, 29, base + 10 }, { 6, 8, base + 10 }, { 28, 34, base - 10 }, { 33, 33, base + 5 } };
        for (long[] other : others)
        {
            for (int i = (int) other[0]; i <= other[1]; i += 2)
                applyMutation(cfs.metadata(), keys.get(i), other[2]);
            cfs.forceBlockingFlush(UNIT_TESTS);
        }
        applyMutation(cfs.metadata(), keys.get(20), base - 5);

        try (CompactionController inOrder = new CompactionController(cfs, compacting, 0);
             CompactionController inAnyOrder = new CompactionController(cfs, compacting, 0);
             CompactionRealm.OverlapTracker tracker = cfs.getOverlapTracker(compacting))
        {
            CompactionRealm.OverlapTracker simple = Mockito.mock(CompactionRealm.OverlapTracker.class);
            Mockito.doReturn(tracker.overlaps()).when(simple).overlaps();
            Mockito.when(simple.overlapsInAnyOrder(Mockito.any())).thenCallRealMethod();

            List<LongPredicate> evaluators = new ArrayList<>();
            List<Set<CompactionSSTable>> overlaps = new ArrayList<>();
            for (DecoratedKey key : keys)
            {
                evaluators.add(inOrder.getPurgeEvaluator(key));
                overlaps.add(new HashSet<>(tracker.overlaps(key)));
            }
            assertEquals(3, overlaps.get(7).size());
            assertEquals(0, overlaps.get(1).size());

            Random random = new Random(1);
            for (int i = 0; i < 1000; ++i)
            {
                int index = random.nextInt(keys.size());
                DecoratedKey key = keys.get(index);
                assertEquals(overlaps.get(index), new HashSet<>(tracker.overlapsInAnyOrder(key)));
                assertEquals(overlaps.get(index), new HashSet<>(simple.overlapsInAnyOrder(key)));
                long timestamp = base - 12 + random.nextInt(25);
                boolean canPurge = inAnyOrder.getPurgeEvaluatorInAnyOrder(key).test(timestamp);
                assertEquals(evaluators.get(index).test(timestamp), canPurge);
                assertTrue(canPurge || !inAnyOrder.getPurgeEvaluatorForAllPartitions().test(timestamp));
            }

            // the oldest data is in an sstable, then in a memtable, and then in an sstable that is not known to be there
            LongPredicate before = inAnyOrder.getPurgeEvaluatorForAllPartitions();
            assertPurgeBoundary(before, base - 10);
            applyMutation(cfs.metadata(), keys.get(39), base - 20);
            assertPurgeBoundary(inAnyOrder.getPurgeEvaluatorForAllPartitions(), base - 20);
            // what it says does not change
            assertPurgeBoundary(before, base - 10);
            assertPurgeBoundary(inAnyOrder.getPurgeEvaluatorInAnyOrder(keys.get(39)), base - 20);
            cfs.forceBlockingFlush(UNIT_TESTS);
            assertPurgeBoundary(inAnyOrder.getPurgeEvaluatorForAllPartitions(), base - 10);
            inAnyOrder.refreshOverlaps();
            assertPurgeBoundary(inAnyOrder.getPurgeEvaluatorForAllPartitions(), base - 20);
            assertPurgeBoundary(inAnyOrder.getPurgeEvaluatorInAnyOrder(keys.get(39)), base - 20);
        }

        cfs.setNeverPurgeTombstones(true);
        try (CompactionController controller = new CompactionController(cfs, compacting, 0))
        {
            assertFalse(controller.getPurgeEvaluatorInAnyOrder(keys.get(0)).test(Long.MIN_VALUE));
            assertFalse(controller.getPurgeEvaluatorForAllPartitions().test(Long.MIN_VALUE));
        }
        finally
        {
            cfs.setNeverPurgeTombstones(false);
        }
    }

    @Test
    public void testGetFullyExpiredSSTables()
    {
        Keyspace keyspace = Keyspace.open(KEYSPACE);
        ColumnFamilyStore cfs = keyspace.getColumnFamilyStore(CF2);
        cfs.truncateBlocking();

        DecoratedKey key = Util.dk("k1");

        long timestamp1 = FBUtilities.timestampMicros(); // latest timestamp
        long timestamp2 = timestamp1 - 5;
        long timestamp3 = timestamp2 - 5; // oldest timestamp

        // create sstable with tombstone that should be expired in no older timestamps
        applyDeleteMutation(cfs.metadata(), key, timestamp2);
        cfs.forceBlockingFlush(UNIT_TESTS);

        // first sstable with tombstone is compacting
        Set<SSTableReader> compacting = Sets.newHashSet(cfs.getLiveSSTables());

        // create another sstable with more recent timestamp
        applyMutation(cfs.metadata(), key, timestamp1);
        cfs.forceBlockingFlush(UNIT_TESTS);

        // second sstable is overlapping
        Set<SSTableReader> overlapping = Sets.difference(Sets.newHashSet(cfs.getLiveSSTables()), compacting);

        // the first sstable should be expired because the overlapping sstable is newer and the gc period is later
        int gcBefore = (int) (System.currentTimeMillis() / 1000) + 5;
        Set<CompactionSSTable> expired = CompactionController.getFullyExpiredSSTables(cfs, compacting, x -> overlapping, gcBefore);
        assertNotNull(expired);
        assertEquals(1, expired.size());
        assertEquals(compacting.iterator().next(), expired.iterator().next());

        // however if we add an older mutation to the memtable then the sstable should not be expired
        applyMutation(cfs.metadata(), key, timestamp3);
        expired = CompactionController.getFullyExpiredSSTables(cfs, compacting, x -> overlapping, gcBefore);
        assertNotNull(expired);
        assertEquals(0, expired.size());

        // Now if we explicitly ask to ignore overlaped sstables, we should get back our expired sstable
        expired = CompactionController.getFullyExpiredSSTables(cfs, compacting, x -> overlapping, gcBefore, true);
        assertNotNull(expired);
        assertEquals(1, expired.size());
    }

    @Test
    @BMRule(name = "DelayCompaction",
    targetClass = "CompactionTask$CompactionOperation",
    targetMethod = "maybeStopOrUpdateState",
    action = "java.lang.Thread.sleep(1000L);")
    public void testInFlightBloomFilterMemory()
    {
        int earlyOpen = DatabaseDescriptor.getSSTablePreemptiveOpenIntervalInMiB();
        try
        {
            DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMiB(0);

            Keyspace keyspace = Keyspace.open(KEYSPACE);
            ColumnFamilyStore cfs = keyspace.getColumnFamilyStore(CF1);
            cfs.truncateBlocking();
            cfs.disableAutoCompaction();

            for (int s = 0; s < 3; ++s)
            {
                for (int k = 0; k < 5; k++)
                    writeRows(cfs, Util.dk("k" + k), k, k + 1);
                cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            }

            TableMetrics tableMetrics = ColumnFamilyStore.metricsForIfPresent(cfs.metadata.id);
            long bloomFilterMemoryBeforeCompaction = BloomFilterMetrics.instance.bloomFilterOffHeapMemoryUsed.getTableGauge(cfs).getValue();
            assertNotEquals(0, bloomFilterMemoryBeforeCompaction);
            assertEquals(0, tableMetrics.inFlightBloomFilterOffHeapMemoryUsed.get());

            // Submit a compaction where all tombstones are expired to make compactor read memtables.
            Future<?> future = Executors.newCachedThreadPool().submit(() -> {
                cfs.forceMajorCompaction();
            });

            Awaitility.await("In flight bloom filter is tracked")
                      .pollInterval(1, TimeUnit.MILLISECONDS)
                      .atMost(10, TimeUnit.SECONDS)
                      .until(() ->
                             {
                                 // in-flight bf memory is included
                                 return tableMetrics.inFlightBloomFilterOffHeapMemoryUsed.get() != 0 &&
                                        bloomFilterMemoryBeforeCompaction < BloomFilterMetrics.instance.bloomFilterOffHeapMemoryUsed.getTableGauge(cfs).getValue() &&
                                        // in-flight sstable is not part of tracker
                                        3 == cfs.getLiveSSTables().size();
                             });

            // Compaction must have succeeded.
            FBUtilities.waitOnFuture(future);
            assertEquals(1, cfs.getLiveSSTables().size());

            // In flight bloom filter is clear
            assertEquals(0, tableMetrics.inFlightBloomFilterOffHeapMemoryUsed.get());
        }
        finally
        {
            DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMiB(earlyOpen);
        }
    }

    @Test
    @BMRule(name = "Simulate an non standard exception while opening a keyspace",
    targetClass = "org.apache.cassandra.schema.Schema",
    targetMethod = "getKeyspaceInstance",
    targetLocation = "AT ENTRY",
    condition = "org.apache.cassandra.db.compaction.CompactionControllerTest.shouldThrowOnConfigCleanup",
    action = "throw new java.lang.RuntimeException(\"Expected exception\");")
    public void testRethrowingExceptionOnConfigCleanup()
    {
        try
        {
            // given the config was stored
            CompactionManager.storeControllerConfig();
            // below flag is read by byteman, it is needed to throw the exception on the second call of cleanupControllerConfig
            shouldThrowOnConfigCleanup = true;
            // when
            // unhandled exception is throw while cleaning up the controller config
            // then the excepion is not swallowed
            assertThatExceptionOfType(RuntimeException.class)
            .isThrownBy(CompactionManager::cleanupControllerConfig)
            .withMessage("Expected exception");
        }
        finally
        {
            shouldThrowOnConfigCleanup = false;
        }
    }

    @Test
    @BMRules(rules = {
    @BMRule(name = "Pause compaction",
    targetClass = "CompactionTask",
    targetMethod = "runMayThrow",
    targetLocation = "INVOKE createCompactionOperation",
    condition = "Thread.currentThread().getName().equals(\"compaction1\")",
    action = "org.apache.cassandra.db.compaction.CompactionControllerTest.createCompactionControllerLatch.countDown();" +
             "com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly" +
             "(org.apache.cassandra.db.compaction.CompactionControllerTest.compaction2FinishLatch);"),
    @BMRule(name = "Check overlaps",
    targetClass = "CompactionAwareWriter",
    targetMethod = "finish",
    targetLocation = "INVOKE finished",
    condition = "Thread.currentThread().getName().equals(\"compaction1\")",
    action = "org.apache.cassandra.db.compaction.CompactionControllerTest.compaction1RefreshLatch.countDown();" +
             "com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly" +
             "(org.apache.cassandra.db.compaction.CompactionControllerTest.refreshCheckLatch);"),
    @BMRule(name = "Increment overlap refresh counter",
    targetClass = "ColumnFamilyStore",
    targetMethod = "getAndReferenceOverlappingLiveSSTables",
    condition = "Thread.currentThread().getName().equals(\"compaction1\")",
    action = "org.apache.cassandra.db.compaction.CompactionControllerTest.incrementOverlapRefreshCounter();")
    })
    public void testIgnoreOverlaps() throws Exception
    {
        testOverlapIterator(true);
        overlapRefreshCounter = 0;
        compaction2FinishLatch = new CountDownLatch(1);
        createCompactionControllerLatch = new CountDownLatch(1);
        compaction1RefreshLatch = new CountDownLatch(1);
        refreshCheckLatch = new CountDownLatch(1);
        testOverlapIterator(false);
    }

    static CountDownLatch memtableRaceStartLatch = new CountDownLatch(1);
    static CountDownLatch memtableRaceFinishLatch = new CountDownLatch(1);

    @Test
    @BMRules(rules = {
      @BMRule(name = "Pause between getting and processing partition",
              targetClass = "org.apache.cassandra.db.partitions.TrieBackedPartition",
              targetMethod = "create",
              targetLocation = "AT ENTRY",
              condition = "Thread.currentThread().getName().matches(\"CompactionExecutor:.*\")",
              action = "System.out.println(\"Byteman rule firing\");" +
                       "org.apache.cassandra.db.compaction.CompactionControllerTest.memtableRaceStartLatch.countDown();" +
                       "com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly(" +
                       "    org.apache.cassandra.db.compaction.CompactionControllerTest.memtableRaceFinishLatch, " +
                       "    5, java.util.concurrent.TimeUnit.SECONDS);")
    })
    public void testMemtableRace() throws Exception
    {
        // If CompactionController does not take an OpOrder group for reading the memtable, it is open to a race
        // making its reads corrupted. See CNDB-11398

        Keyspace keyspace = Keyspace.open(KEYSPACE);
        ColumnFamilyStore cfs = keyspace.getColumnFamilyStore(CF1);
        cfs.truncateBlocking();
        cfs.disableAutoCompaction();

        DecoratedKey pk = Util.dk("k1");
        for (int j = 0; j < 3; ++j)
        {
            writeRows(cfs, pk, j, j + 100);
            deleteRows(cfs, pk, 0, j + 1); // make sure we have some tombstones to trigger purging
            cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        }
        writeRows(cfs, pk, 5, 5 + 5000);

        // We have a few sstables and a memtable, let's compact and have compaction sleep while we insert more data.
        Runnable addDataToMemtable = new WrappedRunnable()
        {
            @Override
            public void runMayThrow() throws Exception
            {
                assertTrue("BMRule did not trigger", memtableRaceStartLatch.await(5, TimeUnit.SECONDS));
                writeRows(cfs, pk, 8, 8 + 5000);
                memtableRaceFinishLatch.countDown();
            }
        };
        var addDataFuture = ForkJoinPool.commonPool().submit(addDataToMemtable);

        // Submit a compaction where all tombstones are expired to make compactor read memtables.
        FBUtilities.waitOnFutures(CompactionManager.instance.submitMaximal(cfs, Integer.MAX_VALUE, false));
        // We must have had a signal and written data to the memtable.
        addDataFuture.get();
        // Compaction must have succeeded.
        assertEquals(1, cfs.getLiveSSTables().size());
    }

    private static void writeRows(ColumnFamilyStore cfs, DecoratedKey pk, int start, int end)
    {
        for (int i = start; i < end; ++i)
        {
            TableMetadata cfm = cfs.metadata();
            long timestamp = FBUtilities.timestampMicros();
            ByteBuffer val = ByteBufferUtil.bytes(1L);

            new RowUpdateBuilder(cfm, timestamp, pk)
            .clustering("ck" + i)
            .add("val", val)
            .build()
            .applyUnsafe();
        }
    }

    private static void deleteRows(ColumnFamilyStore cfs, DecoratedKey pk, int start, int end)
    {
        for (int i = start; i < end; ++i)
        {
            TableMetadata cfm = cfs.metadata();
            long timestamp = FBUtilities.timestampMicros();

            RowUpdateBuilder.deleteRowAt(cfm, timestamp, (int) (timestamp / 1000000), pk, "ck" + i)
                            .applyUnsafe();
        }
    }

    public void testOverlapIterator(boolean ignoreOverlaps) throws Exception
    {

        Keyspace keyspace = Keyspace.open(KEYSPACE);
        ColumnFamilyStore cfs = keyspace.getColumnFamilyStore(CF1);
        cfs.truncateBlocking();
        cfs.disableAutoCompaction();

        //create 2 overlapping sstables
        DecoratedKey key = Util.dk("k1");
        long timestamp1 = FBUtilities.timestampMicros();
        long timestamp2 = timestamp1 - 5;
        applyMutation(cfs.metadata(), key, timestamp1);
        cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        assertEquals(cfs.getLiveSSTables().size(), 1);
        Set<SSTableReader> sstables = cfs.getLiveSSTables();

        applyMutation(cfs.metadata(), key, timestamp2);
        cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        assertEquals(cfs.getLiveSSTables().size(), 2);
        String sstable2 = cfs.getLiveSSTables().iterator().next().getFilename();

        ALLOW_UNSAFE_AGGRESSIVE_SSTABLE_EXPIRATION.setBoolean(true);
        Map<String, String> options = new HashMap<>();
        options.put(TimeWindowCompactionStrategyOptions.COMPACTION_WINDOW_SIZE_KEY, "30");
        options.put(TimeWindowCompactionStrategyOptions.COMPACTION_WINDOW_UNIT_KEY, "SECONDS");
        options.put(TimeWindowCompactionStrategyOptions.TIMESTAMP_RESOLUTION_KEY, "MILLISECONDS");
        options.put(TimeWindowCompactionStrategyOptions.EXPIRED_SSTABLE_CHECK_FREQUENCY_SECONDS_KEY, "0");
        options.put(TimeWindowCompactionStrategyOptions.UNSAFE_AGGRESSIVE_SSTABLE_EXPIRATION_KEY, Boolean.toString(ignoreOverlaps));
        TimeWindowCompactionStrategy twcs = new TimeWindowCompactionStrategy(new CompactionStrategyFactory(cfs), options);
        for (SSTableReader sstable : cfs.getLiveSSTables())
            twcs.addSSTable(sstable);

        twcs.startup();

        CompactionTasks tasks = twcs.getUserDefinedTasks(sstables, 0);

        CompactionTask task = (CompactionTask) tasks.iterator().next();

        assertNotNull(task);
        assertEquals(1, Iterables.size(task.transaction.originals()));

        //start a compaction for the first sstable (compaction1)
        //the overlap iterator should contain sstable2
        //this compaction will be paused by the BMRule
        Thread t = new Thread(() -> {
            task.execute();
        });

        //start a compaction for the second sstable (compaction2)
        //the overlap iterator should contain sstable1
        //this compaction should complete as normal
        Thread t2 = new Thread(() -> {
            Uninterruptibles.awaitUninterruptibly(createCompactionControllerLatch);
            assertEquals(1, overlapRefreshCounter);
            CompactionManager.instance.forceUserDefinedCompaction(sstable2);

            //after compaction2 is finished, wait 1 minute and then resume compaction1 (this gives enough time for the overlapIterator to be refreshed)
            //after resuming, the overlap iterator for compaction1 should be updated to include the new sstable created by compaction2,
            //and it should not contain sstable2
            try
            {
                TimeUnit.MINUTES.sleep(1);
            }
            catch (InterruptedException e)
            {
                throw new RuntimeException(e);
            }
            compaction2FinishLatch.countDown();
        });

        t.setName("compaction1");
        t.start();
        t2.start();

        compaction1RefreshLatch.await();
        //at this point, the overlap iterator for compaction1 should be refreshed

        //verify that the overlap iterator for compaction1 is refreshed twice, (once during the constructor, and again after compaction2 finishes)
        assertEquals(2, overlapRefreshCounter);

        refreshCheckLatch.countDown();
        t.join();
    }

    private void applyMutation(TableMetadata cfm, DecoratedKey key, long timestamp)
    {
        ByteBuffer val = ByteBufferUtil.bytes(1L);

        new RowUpdateBuilder(cfm, timestamp, key)
        .clustering("ck")
        .add("val", val)
        .build()
        .applyUnsafe();
    }

    private void applyDeleteMutation(TableMetadata cfm, DecoratedKey key, long timestamp)
    {
        new Mutation(PartitionUpdate.fullPartitionDelete(cfm, key, timestamp, FBUtilities.nowInSeconds()))
        .applyUnsafe();
    }

    private void assertPurgeBoundary(LongPredicate evaluator, long boundary)
    {
        assertFalse(evaluator.test(boundary));
        assertTrue(evaluator.test(boundary - 1));
    }

    public static void incrementOverlapRefreshCounter()
    {
        overlapRefreshCounter++;
    }
}
