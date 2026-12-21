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

import java.util.List;

import com.google.common.collect.ImmutableList;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.WrappingUnfilteredRowIterator;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.junit.Assert.assertEquals;

/**
 * The minimum timestamp and local deletion time of a memtable, which it takes from the {@link EncodingStats} of the
 * updates it is given. Compaction uses the first to decide what it may purge, and reads the second.
 */
@RunWith(Parameterized.class)
public class MemtableMinimumsTest extends CQLTester
{
    @Parameterized.Parameter()
    public String memtableClass;

    @Parameterized.Parameters(name = "{0}")
    public static List<Object> parameters()
    {
        // Sharded memtables require Cassandra 5.0+, skip them in compatibility mode
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        boolean skipSharded = mode != null && mode.isBefore(CassandraVersion.CASSANDRA_5_0.major);

        ImmutableList.Builder<Object> params = ImmutableList.builder();
        params.add("skiplist");
        if (!skipSharded)
            params.add("skiplist_sharded", "skiplist_sharded_locking");
        params.add("trie", "trie_stage1", "trie_stage2", "trie_stage3");
        return params.build();
    }

    @BeforeClass
    public static void setUp()
    {
        CQLTester.setUpClass();
        CQLTester.prepareServer();
    }

    @Test
    public void testMinimums() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = '" + memtableClass + "'");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        TableMetadata metadata = cfs.metadata();
        Memtable memtable = cfs.getCurrentMemtable();

        // nothing to bound
        assertMinimums(memtable, Memtable.NO_MIN_TIMESTAMP, Cell.NO_DELETION_TIME);
        new Mutation(PartitionUpdate.emptyUpdate(metadata, key(metadata, 1))).apply();
        assertMinimums(memtable, Memtable.NO_MIN_TIMESTAMP, Cell.NO_DELETION_TIME);

        // an update with nothing deleted or expiring adds no deletion time
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 1) USING TIMESTAMP 2000");
        assertMinimums(memtable, 2000, Cell.NO_DELETION_TIME);
        execute("INSERT INTO %s (pk, ck, v) VALUES (2, 1, 1) USING TIMESTAMP 1000");
        assertMinimums(memtable, 1000, Cell.NO_DELETION_TIME);
        execute("INSERT INTO %s (pk, ck, v) VALUES (3, 1, 1) USING TIMESTAMP 3000");
        assertMinimums(memtable, 1000, Cell.NO_DELETION_TIME);
        new Mutation(PartitionUpdate.emptyUpdate(metadata, key(metadata, 1))).apply();
        assertMinimums(memtable, 1000, Cell.NO_DELETION_TIME);

        // the updates that the factory makes directly count too
        new Mutation(PartitionUpdate.singleRowUpdate(metadata, key(metadata, 4), row(500))).apply();
        assertMinimums(memtable, 500, Cell.NO_DELETION_TIME);
        new Mutation(PartitionUpdate.fullPartitionDelete(metadata, key(metadata, 5), 400, 12345)).apply();
        assertMinimums(memtable, 400, 12345);
        execute("DELETE FROM %s USING TIMESTAMP 450 WHERE pk = 1 AND ck = 1");
        assertMinimums(memtable, 400, 12345);

        // an update whose statistics were not collected can hold anything
        PartitionUpdate known = PartitionUpdate.singleRowUpdate(metadata, key(metadata, 6), row(5000));
        try (UnfilteredRowIterator iterator = known.unfilteredIterator())
        {
            PartitionUpdate unknown = metadata.partitionUpdateFactory().fromIterator(new WrappingUnfilteredRowIterator()
            {
                public UnfilteredRowIterator wrapped()
                {
                    return iterator;
                }

                public EncodingStats stats()
                {
                    return EncodingStats.NOT_COLLECTED;
                }
            });
            assertEquals(EncodingStats.NOT_COLLECTED, unknown.stats());
            new Mutation(unknown).apply();
        }
        assertMinimums(memtable, Long.MIN_VALUE, Long.MIN_VALUE);
        assertEquals(memtable, cfs.getCurrentMemtable());
    }

    private static void assertMinimums(Memtable memtable, long minTimestamp, long minLocalDeletionTime)
    {
        assertEquals("Minimum timestamp", minTimestamp, memtable.getMinTimestamp());
        assertEquals("Minimum local deletion time", minLocalDeletionTime, memtable.getMinLocalDeletionTime());
    }

    private static DecoratedKey key(TableMetadata metadata, int pk)
    {
        return metadata.partitioner.decorateKey(ByteBufferUtil.bytes(pk));
    }

    private static Row row(long timestamp)
    {
        Row.Builder builder = BTreeRow.sortedBuilder();
        builder.newRow(Clustering.make(ByteBufferUtil.bytes(1)));
        builder.addPrimaryKeyLivenessInfo(LivenessInfo.create(timestamp, 0));
        return builder.build();
    }
}
