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

package org.apache.cassandra.db.memtable;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * A schema change must switch the memtable that is current when it takes the table's lock. A switch for another reason
 * can create the next memtable with the old metadata before the change publishes the new one, and install it after.
 */
@RunWith(BMUnitRunner.class)
@BMRules(rules = { @BMRule(name = "Run a test's action when a schema change reaches a table, before the table switches its memtable",
                           targetClass = "ColumnFamilyStore",
                           targetMethod = "reload",
                           action = "org.apache.cassandra.db.memtable.SchemaChangeMemtableSwitchTest.reloading($0)"),
                   @BMRule(name = "Hold a switch of a table's memtable after it has created the new memtable, and before it installs it",
                           targetClass = "org.apache.cassandra.db.lifecycle.Tracker",
                           targetMethod = "switchMemtable",
                           action = "org.apache.cassandra.db.memtable.SchemaChangeMemtableSwitchTest.installingMemtable($0.cfstore)") })
public class SchemaChangeMemtableSwitchTest extends CQLTester
{
    /** The table whose next switch {@link #installingMemtable} holds. */
    private static volatile String heldTable;
    private static final AtomicBoolean held = new AtomicBoolean();
    private static volatile CountDownLatch started;
    private static volatile CountDownLatch released;
    /** Run when the schema change reaches the table. */
    private static volatile Runnable onReload;

    public static void reloading(ColumnFamilyStore cfs)
    {
        Runnable action = onReload;
        if (action != null && cfs.name.equals(heldTable))
        {
            onReload = null;
            action.run();
        }
    }

    /** Called with the table's lock taken, when the new memtable has been created and not yet installed. */
    public static void installingMemtable(ColumnFamilyStore cfs)
    {
        if (!cfs.name.equals(heldTable) || !held.compareAndSet(false, true))
            return;
        started.countDown();
        Uninterruptibles.awaitUninterruptibly(released, 1, TimeUnit.MINUTES);
    }

    @Test
    public void testTrieMemtable() throws Throwable
    {
        testSchemaChangeSwitchesMemtableCreatedByConcurrentSwitch("trie");
    }

    @Test
    public void testSkipListMemtable() throws Throwable
    {
        testSchemaChangeSwitchesMemtableCreatedByConcurrentSwitch("skiplist");
    }

    private void testSchemaChangeSwitchesMemtableCreatedByConcurrentSwitch(String memtableConfiguration) throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, b int, PRIMARY KEY(k, c)) WITH memtable = '" + memtableConfiguration + '\'');
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Memtable initial = cfs.getCurrentMemtable();

        held.set(false);
        started = new CountDownLatch(1);
        released = new CountDownLatch(1);
        AtomicReference<FutureTask<Void>> release = new AtomicReference<>();
        onReload = () -> release.set(releaseOnceBlocked(Thread.currentThread(), cfs));
        heldTable = currentTable();
        try
        {
            FutureTask<Void> limitSwitch = start(() -> cfs.signalFlushRequired(initial, ColumnFamilyStore.FlushReason.MEMTABLE_LIMIT));
            assertTrue("The switch for the memtable size limit did not start", started.await(1, TimeUnit.MINUTES));
            alterTable("ALTER TABLE %s ADD a int");
            release.get().get(1, TimeUnit.MINUTES);
            limitSwitch.get(1, TimeUnit.MINUTES);
        }
        finally
        {
            heldTable = null;
            onReload = null;
            released.countDown();
        }

        assertFalse("The memtable is older than the table's metadata",
                    cfs.getCurrentMemtable().shouldSwitch(ColumnFamilyStore.FlushReason.SCHEMA_CHANGE));
        execute("INSERT INTO %s (k, c, a, b) VALUES (0, 1, 2, 3)");
        beforeAndAfterFlush(() -> assertRows(execute("SELECT c, a, b FROM %s WHERE k = 0"), row(1, 2, 3)));
    }

    private static FutureTask<Void> start(Runnable action)
    {
        FutureTask<Void> task = new FutureTask<>(action, null);
        new Thread(task).start();
        return task;
    }

    /** Lets the held switch go once the thread waits for the table's lock, which the switch holds. */
    private static FutureTask<Void> releaseOnceBlocked(Thread thread, ColumnFamilyStore cfs)
    {
        return start(() -> {
            try
            {
                Util.spinAssertEquals("The schema change did not wait for the table's lock",
                                      true,
                                      () -> isBlockedOn(thread, cfs.getTracker()),
                                      1, TimeUnit.MINUTES);
            }
            finally
            {
                released.countDown();
            }
        });
    }

    private static boolean isBlockedOn(Thread thread, Object lock)
    {
        ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(thread.getId());
        return info != null
               && info.getThreadState() == Thread.State.BLOCKED
               && info.getLockInfo().getIdentityHashCode() == System.identityHashCode(lock);
    }
}
