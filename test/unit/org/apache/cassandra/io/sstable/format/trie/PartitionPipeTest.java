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
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ClusteringBound;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.RangeTombstoneBoundMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/// Tests of [PartitionPipe]: what one thread pushes is what another pulls, the two wait for each other, and either
/// can end the exchange without leaving the other waiting.
public class PartitionPipeTest
{
    private static TableMetadata metadata;
    private static ColumnMetadata v;
    private static ColumnMetadata s;

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
        metadata = TableMetadata.builder("ks", "tbl")
                                .addPartitionKeyColumn("pk", Int32Type.instance)
                                .addClusteringColumn("ck", Int32Type.instance)
                                .addRegularColumn("v", Int32Type.instance)
                                .addStaticColumn("s", Int32Type.instance)
                                .build();
        v = metadata.getColumn(ByteBufferUtil.bytes("v"));
        s = metadata.getColumn(ByteBufferUtil.bytes("s"));
    }

    private static Row row(int ck)
    {
        Row.Builder builder = BTreeRow.sortedBuilder();
        builder.newRow(metadata.comparator.make(ck));
        builder.addPrimaryKeyLivenessInfo(LivenessInfo.create(1, 1));
        builder.addCell(BufferCell.live(v, 1, ByteBufferUtil.bytes(ck)));
        return builder.build();
    }

    private static Row staticRow(int value)
    {
        Row.Builder builder = BTreeRow.sortedBuilder();
        builder.newRow(org.apache.cassandra.db.Clustering.STATIC_CLUSTERING);
        builder.addCell(BufferCell.live(s, 1, ByteBufferUtil.bytes(value)));
        return builder.build();
    }

    private static Unfiltered marker(int ck)
    {
        return new RangeTombstoneBoundMarker(ClusteringBound.inclusiveStartOf(metadata.comparator.make(ck)), DeletionTime.build(5, 5));
    }

    private static PartitionPipe pipe(Runnable onPartitionRead)
    {
        return new PartitionPipe(metadata, metadata.regularAndStaticColumns(), onPartitionRead);
    }

    private static <T> T get(CompletableFuture<T> future) throws Exception
    {
        return future.get(30, TimeUnit.SECONDS);
    }

    /// Partitions of all shapes come out as they went in, with the static row where an iterator has it, and with more
    /// rows than the pipe holds.
    @Test
    public void testPartitionsComeOutAsPushed() throws Exception
    {
        AtomicInteger partitionsRead = new AtomicInteger();
        PartitionPipe pipe = pipe(partitionsRead::incrementAndGet);
        int manyRows = 3000;

        CompletableFuture<List<Object>> reader = CompletableFuture.supplyAsync(() -> {
            List<Object> read = new ArrayList<>();
            assertSame(metadata, pipe.metadata());
            while (pipe.hasNext())
            {
                // asking again changes nothing
                assertTrue(pipe.hasNext());
                try (UnfilteredRowIterator partition = pipe.next())
                {
                    assertEquals(EncodingStats.NOT_COLLECTED, partition.stats());
                    assertSame(metadata, partition.metadata());
                    assertEquals(metadata.regularAndStaticColumns(), partition.columns());
                    assertFalse(partition.isReverseOrder());
                    read.add(partition.partitionKey());
                    read.add(partition.partitionLevelDeletion());
                    read.add(partition.staticRow());
                    while (partition.hasNext())
                        read.add(partition.next());
                    assertFalse(partition.hasNext());
                }
            }
            assertFalse(pipe.hasNext());
            pipe.close();
            return read;
        });

        List<Object> pushed = new ArrayList<>();
        // rows and a marker
        DecoratedKey key = Util.dk(ByteBufferUtil.bytes(1));
        pipe.startPartition(key, DeletionTime.LIVE);
        pushed.add(key);
        pushed.add(DeletionTime.LIVE);
        pushed.add(Rows.EMPTY_STATIC_ROW);
        for (Unfiltered unfiltered : new Unfiltered[]{ row(1), marker(2), row(3) })
        {
            pipe.add(unfiltered);
            pushed.add(unfiltered);
        }
        pipe.endPartition();
        // nothing but a deletion
        key = Util.dk(ByteBufferUtil.bytes(2));
        DeletionTime deletion = DeletionTime.build(10, 10);
        pipe.startPartition(key, deletion);
        pushed.add(key);
        pushed.add(deletion);
        pushed.add(Rows.EMPTY_STATIC_ROW);
        pipe.endPartition();
        // nothing but a static row
        key = Util.dk(ByteBufferUtil.bytes(3));
        Row staticRow = staticRow(7);
        pipe.startPartition(key, DeletionTime.LIVE);
        pipe.add(staticRow);
        pushed.add(key);
        pushed.add(DeletionTime.LIVE);
        pushed.add(staticRow);
        pipe.endPartition();
        // a static row and many rows
        key = Util.dk(ByteBufferUtil.bytes(4));
        staticRow = staticRow(8);
        pipe.startPartition(key, DeletionTime.LIVE);
        pipe.add(staticRow);
        pushed.add(key);
        pushed.add(DeletionTime.LIVE);
        pushed.add(staticRow);
        for (int ck = 0; ck < manyRows; ++ck)
        {
            Row row = row(ck);
            pipe.add(row);
            pushed.add(row);
        }
        pipe.endPartition();
        pipe.end();

        List<Object> read = get(reader);
        assertEquals(pushed.size(), read.size());
        for (int i = 0; i < pushed.size(); ++i)
            assertSame("Item " + i, pushed.get(i), read.get(i));
        // before each partition, and before the end
        assertEquals(5, partitionsRead.get());
    }

    /// The pushing thread waits when the pipe is full, and goes on when the reader takes something.
    @Test
    public void testWriterWaitsForReader() throws Exception
    {
        PartitionPipe pipe = pipe(() -> {});
        AtomicInteger pushed = new AtomicInteger();
        int rows = 5000;
        CompletableFuture<Void> writer = CompletableFuture.runAsync(() -> {
            pipe.startPartition(Util.dk(ByteBufferUtil.bytes(1)), DeletionTime.LIVE);
            for (int ck = 0; ck < rows; ++ck)
            {
                pipe.add(row(ck));
                pushed.incrementAndGet();
            }
            pipe.endPartition();
            pipe.end();
        });

        assertThatThrownBy(() -> writer.get(500, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
        int pushedWhileNothingWasRead = pushed.get();
        assertThat(pushedWhileNothingWasRead).isLessThan(rows);

        assertTrue(pipe.hasNext());
        try (UnfilteredRowIterator partition = pipe.next())
        {
            for (int ck = 0; ck < rows; ++ck)
                assertEquals(metadata.comparator.make(ck), partition.next().clustering());
            assertFalse(partition.hasNext());
        }
        assertFalse(pipe.hasNext());
        get(writer);
        assertEquals(rows, pushed.get());
    }

    /// A reader that does not take all of a partition gets the next one when it asks for it.
    @Test
    public void testPartitionReadInPart() throws Exception
    {
        PartitionPipe pipe = pipe(() -> {});
        CompletableFuture<Void> writer = CompletableFuture.runAsync(() -> {
            for (int pk = 1; pk <= 3; ++pk)
            {
                pipe.startPartition(Util.dk(ByteBufferUtil.bytes(pk)), DeletionTime.LIVE);
                for (int ck = 0; ck < 1000; ++ck)
                    pipe.add(row(ck));
                pipe.endPartition();
            }
            pipe.end();
        });

        // nothing of the first, some of the second by closing it, and some of the third by going on
        UnfilteredRowIterator first = pipe.next();
        assertEquals(Util.dk(ByteBufferUtil.bytes(1)), first.partitionKey());
        UnfilteredRowIterator second = pipe.next();
        assertEquals(Util.dk(ByteBufferUtil.bytes(2)), second.partitionKey());
        assertFalse("A partition that the reader has left has nothing more", first.hasNext());
        assertEquals(metadata.comparator.make(0), second.next().clustering());
        second.close();
        assertFalse(second.hasNext());
        UnfilteredRowIterator third = pipe.next();
        assertEquals(Util.dk(ByteBufferUtil.bytes(3)), third.partitionKey());
        assertEquals(metadata.comparator.make(0), third.next().clustering());
        assertFalse(pipe.hasNext());
        assertFalse(third.hasNext());
        get(writer);
    }

    /// When the pushing side gives up, the reader's next pull fails, whatever was waiting for it or whether it was
    /// waiting itself.
    @Test
    public void testAbort() throws Exception
    {
        // with content waiting
        PartitionPipe pipe = pipe(() -> {});
        pipe.startPartition(Util.dk(ByteBufferUtil.bytes(1)), DeletionTime.LIVE);
        for (int ck = 1; ck <= 100; ++ck)
            pipe.add(row(ck));
        UnfilteredRowIterator partition = pipe.next();
        assertEquals(metadata.comparator.make(1), partition.next().clustering());
        pipe.abort();
        assertThatThrownBy(partition::hasNext).isInstanceOf(PartitionPipe.AbortedException.class);
        assertThatThrownBy(pipe::hasNext).isInstanceOf(PartitionPipe.AbortedException.class);
        assertThatThrownBy(pipe::hasNext).isInstanceOf(PartitionPipe.AbortedException.class);

        // with the reader waiting
        PartitionPipe waitedOn = pipe(() -> {});
        CompletableFuture<Boolean> reader = CompletableFuture.supplyAsync(waitedOn::hasNext);
        assertThatThrownBy(() -> reader.get(300, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
        waitedOn.abort();
        assertThatThrownBy(() -> get(reader)).hasCauseInstanceOf(PartitionPipe.AbortedException.class);
    }

    /// When the reader stops, e.g. because it failed, what is pushed afterwards is dropped, also by a pushing thread
    /// that is already waiting for room.
    @Test
    public void testReaderCloses() throws Exception
    {
        PartitionPipe pipe = pipe(() -> {});
        CompletableFuture<Void> writer = CompletableFuture.runAsync(() -> {
            for (int pk = 1; pk <= 3; ++pk)
            {
                pipe.startPartition(Util.dk(ByteBufferUtil.bytes(pk)), DeletionTime.LIVE);
                for (int ck = 0; ck < 2000; ++ck)
                    pipe.add(row(ck));
                pipe.endPartition();
            }
            pipe.end();
        });
        assertThatThrownBy(() -> writer.get(300, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
        assertEquals(metadata.comparator.make(0), pipe.next().next().clustering());
        pipe.close();
        get(writer);
    }
}
