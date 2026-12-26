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

package org.apache.cassandra.io.sstable.filter;

import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.format.FilterComponent;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableReaderWithFilter;
import org.apache.cassandra.utils.BloomFilter;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.IFilter;
import org.apache.cassandra.utils.QuotientFilter;

import static org.assertj.core.api.Assertions.assertThat;

public class SSTableFilterTypeTest extends CQLTester
{
    private static final int KEYS = 2000;

    @Test
    public void filterTypeCanBeChangedBetweenSSTables() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH bloom_filter_fp_chance = 0.01");
        disableCompaction();

        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.SSTABLE_FILTER_TYPE, "quotient"))
        {
            write(0);
            check(1, QuotientFilter.class);
        }

        // both types side by side
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.SSTABLE_FILTER_TYPE, "bloom"))
        {
            write(KEYS);
        }
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertThat(cfs.getLiveSSTables()).extracting(sstable -> (Class) filter(sstable).getClass())
                                         .containsExactlyInAnyOrder(QuotientFilter.class, BloomFilter.class);
        checkContent(2 * KEYS);

        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.SSTABLE_FILTER_TYPE, "quotient"))
        {
            compact();
            check(2, QuotientFilter.class);
        }

        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.SSTABLE_FILTER_TYPE, "bloom"))
        {
            compact();
            check(2, BloomFilter.class);
        }
    }

    /**
     * The partitions that compaction drops are only in the filter of the result if it was made of the filters of the
     * sources.
     */
    @Test
    public void compactionMergesFilters() throws Throwable
    {
        for (String compaction : new String[]{ "{'class': 'SizeTieredCompactionStrategy'}",
                                               "{'class': 'LeveledCompactionStrategy', 'sstable_size_in_mb': '1'}",
                                               "{'class': 'UnifiedCompactionStrategy', 'base_shard_count': '4', 'min_sstable_size': '0B'}" })
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH bloom_filter_fp_chance = 0.01 AND gc_grace_seconds = 0 " +
                        "AND compaction = " + compaction);
            disableCompaction();
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.SSTABLE_FILTER_TYPE, "quotient"))
            {
                write(0);
                write(KEYS);
                for (int i = KEYS; i < 2 * KEYS; ++i)
                    execute("DELETE FROM %s WHERE k = ?", i);
                flush();
                Thread.sleep(2000); // for the tombstones to become purgeable
                compact();

                int outputs = getCurrentColumnFamilyStore().getLiveSSTables().size();
                if (compaction.contains("Unified"))
                    assertThat(outputs).isGreaterThan(1);
                assertThat(droppedInFilters()).as(compaction).isGreaterThan(KEYS * 9 / 10);
                checkLive();

                // The merged filter must also survive a reload, and the result must be mergeable again.
                compact();
                assertThat(droppedInFilters()).as(compaction).isGreaterThan(KEYS * 9 / 10);
                checkLive();

                // Without a filter to merge, it is made of the keys.
                for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
                    sstable.descriptor.fileFor(Components.FILTER).delete();
                compact();
                assertThat(droppedInFilters()).as(compaction).isLessThan(KEYS / 10);
                checkLive();
            }
        }
    }

    private void checkLive() throws Throwable
    {
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
        {
            assertThat(filter(sstable)).isInstanceOf(QuotientFilter.class);
            assertThat(sstable.descriptor.fileFor(Components.FILTER).exists()).isTrue();
        }
        checkContent(KEYS);
    }

    private int droppedInFilters()
    {
        int found = 0;
        for (int i = KEYS; i < 2 * KEYS; ++i)
        {
            boolean present = false;
            for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
                present |= filter(sstable).isPresent(sstable.decorateKey(ByteBufferUtil.bytes(i)));
            if (present)
                ++found;
        }
        return found;
    }

    private void write(int firstKey) throws Throwable
    {
        for (int i = firstKey; i < firstKey + KEYS; ++i)
            execute("INSERT INTO %s (k, v) VALUES (?, ?)", i, i);
        flush();
    }

    private void check(int batches, Class<? extends IFilter> type) throws Throwable
    {
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
        {
            IFilter filter = filter(sstable);
            assertThat(filter).isInstanceOf(type);
            // Quotient filter files also have what is needed for merging.
            long length = sstable.descriptor.fileFor(Components.FILTER).length();
            if (type == QuotientFilter.class)
                assertThat(length).isGreaterThan(filter.serializedSize(false));
            else
                assertThat(length).isEqualTo(filter.serializedSize(false));
            assertThat(length).isEqualTo(((SSTableReaderWithFilter) sstable).getFilterSerializedSize());

            try (IFilter loaded = FilterComponent.load(sstable.descriptor))
            {
                assertThat(loaded).isInstanceOf(type);
                int falsePositives = 0;
                for (int i = 0; i < 100_000; ++i)
                {
                    IFilter.FilterKey key = sstable.decorateKey(ByteBufferUtil.bytes(i));
                    assertThat(loaded.isPresent(key)).isEqualTo(filter.isPresent(key));
                    if (i >= batches * KEYS && loaded.isPresent(key))
                        ++falsePositives;
                }
                assertThat(falsePositives).isLessThan(1500);
            }
        }
        checkContent(batches * KEYS);
    }

    private void checkContent(int keys) throws Throwable
    {
        for (int i = 0; i < keys; ++i)
            assertRows(execute("SELECT v FROM %s WHERE k = ?", i), row(i));
        for (int i = keys; i < keys + 1000; ++i)
            assertEmpty(execute("SELECT v FROM %s WHERE k = ?", i));
    }

    private static IFilter filter(SSTableReader sstable)
    {
        return ((SSTableReaderWithFilter) sstable).getFilter();
    }
}
