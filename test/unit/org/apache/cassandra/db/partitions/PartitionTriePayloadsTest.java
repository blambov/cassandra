/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.db.partitions;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Random;
import java.util.TreeMap;
import java.util.TreeSet;

import org.agrona.DirectBuffer;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringBound;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.BufferCellData;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.tries.DeletionAwareCursor;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrie;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrieWriter;
import org.apache.cassandra.db.tries.OnDiskRangeTrie;
import org.apache.cassandra.db.tries.OnDiskTrie;
import org.apache.cassandra.db.tries.OnDiskTrieWriter;
import org.apache.cassandra.db.tries.Trie;
import org.apache.cassandra.db.tries.TrieUtil;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

import static org.apache.cassandra.db.partitions.PartitionTriePayloads.CONTEXT_ONLY;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.DELETION_HAS_LOCAL_TIME;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.DELETION_HAS_TIMESTAMP;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.HAS_LOCAL_TIME;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.HAS_TIMESTAMP;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.HAS_TTL;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.KIND_CELL;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.KIND_COMPLEX_COLUMN;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.KIND_PARTITION;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.KIND_ROW;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.MARKER_HAS_LEFT;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.MARKER_HAS_POINT;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.MARKER_HAS_RIGHT;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.MARKER_LEFT_IS_RIGHT;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.MARKER_ROW_LEVEL;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.STATE_DELETED;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.STATE_EXPIRING;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.STATE_LIVE;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.STATE_NONE;
import static org.apache.cassandra.db.partitions.PartitionTriePayloads.TIMESTAMP_EPOCH;
import static org.apache.cassandra.db.partitions.TrieBackedPartition.BYTE_COMPARABLE_VERSION;
import static org.apache.cassandra.db.partitions.TrieBackedPartition.PARTITION_MARKER;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/// The serialized form of the payloads of a trie of partitions ([PartitionTriePayloads]): what the bytes are, that
/// they depend on nothing but the payloads above them, and that they are read back as written whichever way the
/// trie is written and read.
public class PartitionTriePayloadsTest
{
    private static final int VERSION = MessagingService.VERSION_DS_21;

    /// A time of writing that is some way after the epoch of the format.
    private static final long NOW_MICROS = TIMESTAMP_EPOCH + 400L * 86400 * 1_000_000 + 123_456;
    private static final long NOW = Math.floorDiv(NOW_MICROS, 1_000_000L);

    private static TableMetadata metadata;
    private static ColumnMetadata r1;
    private static ColumnMetadata c1;
    private static DeserializationHelper helper;

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
        // The layout that RandomPartitionUpdates.TABLE_COLUMNS gives.
        metadata = TableMetadata.builder("ks", "tbl")
                                .addPartitionKeyColumn("pk", Int32Type.instance)
                                .addClusteringColumn("ck1", Int32Type.instance)
                                .addClusteringColumn("ck2", Int32Type.instance)
                                .addRegularColumn("r1", Int32Type.instance)
                                .addRegularColumn("r2", UTF8Type.instance)
                                .addRegularColumn("c1", SetType.getInstance(Int32Type.instance, true))
                                .addRegularColumn("c2", SetType.getInstance(Int32Type.instance, true))
                                .addStaticColumn("s1", Int32Type.instance)
                                .addStaticColumn("ss", SetType.getInstance(Int32Type.instance, true))
                                .build();
        r1 = metadata.getColumn(ByteBufferUtil.bytes("r1"));
        c1 = metadata.getColumn(ByteBufferUtil.bytes("c1"));
        helper = new DeserializationHelper(metadata, VERSION, DeserializationHelper.Flag.LOCAL);
    }

    // What the bytes are

    private interface Write
    {
        void to(DataOutputPlus out) throws IOException;
    }

    private static byte[] bytes(Write write)
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            write.to(out);
            return out.toByteArray();
        }
        catch (IOException e)
        {
            throw new AssertionError(e);
        }
    }

    private static <T> void assertPayload(String message, OnDiskTrieWriter.DataSerializer<T> serializer, T content, Write expected)
    {
        assertEquals(message, Hex.bytesToHex(bytes(expected)), Hex.bytesToHex(bytes(out -> serializer.serialize(out, content))));
    }

    private static Cell<?> live(long timestamp, int value)
    {
        return BufferCell.live(r1, timestamp, ByteBufferUtil.bytes(value));
    }

    private static Cell<?> expiring(long timestamp, int ttl, long localDeletionTime, int value)
    {
        return new BufferCell(r1, timestamp, ttl, localDeletionTime, ByteBufferUtil.bytes(value), null);
    }

    private static Cell<?> tombstone(long timestamp, long localDeletionTime)
    {
        return BufferCell.tombstone(r1, timestamp, localDeletionTime);
    }

    /// The cells that are written with their row spend nothing on their times, and the row spends nothing on them
    /// either if it is the first of its partition: the marker of the partition has the timestamp.
    @Test
    public void testRowsOfLiveCells()
    {
        OnDiskTrieWriter.DataSerializer<Object> live = PartitionTriePayloads.serializers().live();
        live.started();
        live.reached(PARTITION_MARKER);

        LivenessInfo first = LivenessInfo.create(NOW_MICROS, NOW);
        live.reached(first);
        Cell<?> cell = live(NOW_MICROS, 5);
        live.reached(cell);
        assertPayload("cell with the timestamp of its row", live, cell, out -> {
            out.writeByte(KIND_CELL | STATE_LIVE);
            out.writeInt(5);
        });
        Cell<?> later = live(NOW_MICROS + 77, 6);
        live.reached(later);
        assertPayload("cell with another timestamp", live, later, out -> {
            out.writeByte(KIND_CELL | STATE_LIVE | HAS_TIMESTAMP);
            out.writeVInt(77L);
            out.writeInt(6);
        });
        assertPayload("first row of the partition", live, first, out -> out.writeByte(KIND_ROW | STATE_LIVE));

        LivenessInfo second = LivenessInfo.create(NOW_MICROS - 5_000_000, NOW - 5);
        live.reached(second);
        cell = live(NOW_MICROS - 5_000_000, 7);
        live.reached(cell);
        assertPayload("cell of the second row", live, cell, out -> {
            out.writeByte(KIND_CELL | STATE_LIVE);
            out.writeInt(7);
        });
        assertPayload("second row of the partition", live, second, out -> {
            out.writeByte(KIND_ROW | STATE_LIVE | HAS_TIMESTAMP);
            out.writeVInt(-5_000_000L);
        });

        byte[] marker = bytes(out -> live.serialize(out, PARTITION_MARKER));
        assertArrayEquals(bytes(out -> {
            out.writeByte(KIND_PARTITION | STATE_NONE | HAS_TIMESTAMP);
            out.writeVInt(NOW_MICROS - TIMESTAMP_EPOCH);
        }), marker);
        // The timestamps of some years around the epoch take seven bytes.
        assertEquals(8, marker.length);
    }

    /// A row that expires gives its TTL to its cells, and to the marker of the partition, which gives it to the rows
    /// that follow. The local expiration time is not written when it is the second of the timestamp plus the TTL.
    @Test
    public void testExpiringRows()
    {
        OnDiskTrieWriter.DataSerializer<Object> live = PartitionTriePayloads.serializers().live();
        live.started();
        live.reached(PARTITION_MARKER);

        LivenessInfo first = LivenessInfo.withExpirationTime(NOW_MICROS, 3600, NOW + 3600);
        live.reached(first);
        Cell<?> cell = expiring(NOW_MICROS, 3600, NOW + 3600, 5);
        live.reached(cell);
        assertPayload("cell that expires with its row", live, cell, out -> {
            out.writeByte(KIND_CELL | STATE_EXPIRING);
            out.writeInt(5);
        });
        cell = expiring(NOW_MICROS, 60, NOW + 60, 5);
        live.reached(cell);
        assertPayload("cell with another TTL", live, cell, out -> {
            out.writeByte(KIND_CELL | STATE_EXPIRING | HAS_TTL);
            out.writeUnsignedVInt32(60);
            out.writeInt(5);
        });
        cell = live(NOW_MICROS, 5);
        live.reached(cell);
        assertPayload("cell that does not expire", live, cell, out -> {
            out.writeByte(KIND_CELL | STATE_LIVE);
            out.writeInt(5);
        });
        assertPayload("first row", live, first, out -> out.writeByte(KIND_ROW | STATE_EXPIRING));

        // A row that the node took in the second after the one that the client stamped it in, with the same TTL.
        LivenessInfo second = LivenessInfo.withExpirationTime(NOW_MICROS + 800_000, 3600, NOW + 1 + 3600);
        live.reached(second);
        cell = expiring(NOW_MICROS + 800_000, 3600, NOW + 1 + 3600, 5);
        live.reached(cell);
        assertPayload("cell of the second row", live, cell, out -> {
            out.writeByte(KIND_CELL | STATE_EXPIRING | HAS_LOCAL_TIME);
            out.writeVInt(1L);
            out.writeInt(5);
        });
        assertPayload("second row", live, second, out -> {
            out.writeByte(KIND_ROW | STATE_EXPIRING | HAS_TIMESTAMP | HAS_LOCAL_TIME);
            out.writeVInt(800_000L);
            out.writeVInt(1L);
        });

        assertPayload("marker of the partition", live, PARTITION_MARKER, out -> {
            out.writeByte(KIND_PARTITION | STATE_NONE | HAS_TIMESTAMP | HAS_TTL);
            out.writeVInt(NOW_MICROS - TIMESTAMP_EPOCH);
            out.writeUnsignedVInt32(3600);
        });
    }

    /// A row without liveness carries the timestamp and the TTL of its first cell for the others, where they are not
    /// what the partition already gives.
    @Test
    public void testRowsWithoutLiveness()
    {
        OnDiskTrieWriter.DataSerializer<Object> live = PartitionTriePayloads.serializers().live();
        live.started();
        live.reached(PARTITION_MARKER);

        live.reached(LivenessInfo.EMPTY);
        for (int i = 0; i < 2; ++i)
        {
            Cell<?> cell = live(NOW_MICROS, i);
            live.reached(cell);
            int value = i;
            assertPayload("cell " + i, live, cell, out -> {
                out.writeByte(KIND_CELL | STATE_LIVE);
                out.writeInt(value);
            });
        }
        assertPayload("first row", live, LivenessInfo.EMPTY, out -> out.writeByte(KIND_ROW | STATE_NONE));

        live.reached(LivenessInfo.EMPTY);
        live.reached(TrieBackedRow.COMPLEX_COLUMN_MARKER);
        for (int i = 0; i < 2; ++i)
        {
            Cell<?> cell = expiring(NOW_MICROS + 10, 60, NOW + 60, i);
            live.reached(cell);
            int value = i;
            assertPayload("cell " + i + " of a complex column", live, cell, out -> {
                out.writeByte(KIND_CELL | STATE_EXPIRING);
                out.writeInt(value);
            });
        }
        assertPayload("marker of a complex column", live, TrieBackedRow.COMPLEX_COLUMN_MARKER, out -> out.writeByte(KIND_COMPLEX_COLUMN | STATE_NONE));
        // The partition has taken the TTL of the first expiring cell below it, which is this row's.
        assertPayload("second row", live, LivenessInfo.EMPTY, out -> {
            out.writeByte(KIND_ROW | STATE_NONE | HAS_TIMESTAMP);
            out.writeVInt(10L);
        });

        // A row with nothing below it that needs a time carries none.
        live.reached(LivenessInfo.EMPTY);
        assertPayload("row with nothing below", live, LivenessInfo.EMPTY, out -> out.writeByte(KIND_ROW | STATE_NONE));

        assertPayload("marker of the partition", live, PARTITION_MARKER, out -> {
            out.writeByte(KIND_PARTITION | STATE_NONE | HAS_TIMESTAMP | HAS_TTL);
            out.writeVInt(NOW_MICROS - TIMESTAMP_EPOCH);
            out.writeUnsignedVInt32(60);
        });
    }

    /// Without a payload above them, times are written against the epoch of the format and with their TTL, and the
    /// marker of a partition that has nothing with a time below it is a byte.
    @Test
    public void testPayloadsWithNothingAbove()
    {
        OnDiskTrieWriter.DataSerializer<Object> live = PartitionTriePayloads.serializers().live();
        live.started();
        Cell<?> cell = tombstone(NOW_MICROS, NOW);
        live.reached(cell);
        assertPayload("cell tombstone", live, cell, out -> {
            out.writeByte(KIND_CELL | STATE_DELETED | HAS_TIMESTAMP);
            out.writeVInt(NOW_MICROS - TIMESTAMP_EPOCH);
        });
        cell = tombstone(1, NOW);
        live.reached(cell);
        assertPayload("cell tombstone with a timestamp that is not a time", live, cell, out -> {
            out.writeByte(KIND_CELL | STATE_DELETED | HAS_TIMESTAMP | HAS_LOCAL_TIME);
            out.writeVInt(1 - TIMESTAMP_EPOCH);
            out.writeVInt(NOW);
        });
        LivenessInfo liveness = LivenessInfo.withExpirationTime(TIMESTAMP_EPOCH, 60, Math.floorDiv(TIMESTAMP_EPOCH, 1_000_000L) + 60);
        live.reached(liveness);
        assertPayload("expiring liveness", live, liveness, out -> {
            out.writeByte(KIND_ROW | STATE_EXPIRING | HAS_TTL);
            out.writeUnsignedVInt32(60);
        });
        live.reached(PARTITION_MARKER);
        assertPayload("marker of a partition with nothing below", live, PARTITION_MARKER, out -> out.writeByte(KIND_PARTITION | STATE_NONE));
    }

    /// Deletions are written against the timestamp that the marker of their partition carries, which they give it
    /// if nothing has, and lead with the one that applies after them.
    @Test
    public void testDeletions()
    {
        PartitionTriePayloads.Serializers serializers = PartitionTriePayloads.serializers();
        OnDiskTrieWriter.DataSerializer<Object> live = serializers.live();
        OnDiskTrieWriter.DataSerializer<TrieTombstoneMarker> deletions = serializers.deletions();
        live.started();
        live.reached(PARTITION_MARKER);
        deletions.started();

        TrieTombstoneMarker.Covering range = TrieTombstoneMarker.covering(NOW_MICROS, NOW, TrieTombstoneMarker.Kind.RANGE);
        TrieTombstoneMarker.Covering row = TrieTombstoneMarker.covering(NOW_MICROS + 50, NOW + 1, TrieTombstoneMarker.Kind.ROW);
        int rangeKind = TrieTombstoneMarker.Kind.RANGE.ordinal();
        int rowKind = TrieTombstoneMarker.Kind.ROW.ordinal();

        assertPayload("start of a range", deletions, TrieTombstoneMarker.make(null, range, null), out -> {
            out.writeByte(MARKER_HAS_RIGHT);
            out.writeByte(rangeKind);
        });
        assertPayload("row deleted in the range", deletions, new TrieTombstoneMarker.Point(row, range), out -> {
            out.writeByte(MARKER_HAS_RIGHT | MARKER_LEFT_IS_RIGHT | MARKER_HAS_POINT);
            out.writeByte(rangeKind);
            out.writeByte(rowKind | DELETION_HAS_TIMESTAMP | DELETION_HAS_LOCAL_TIME);
            out.writeVInt(50L);
            out.writeVInt(1L);
        });
        assertPayload("change of deletion at the root of a row", deletions, TrieTombstoneMarker.make(range, row, TrieTombstoneMarker.LevelMarker.ROW), out -> {
            out.writeByte(MARKER_HAS_RIGHT | MARKER_HAS_LEFT | MARKER_ROW_LEVEL);
            out.writeByte(rowKind | DELETION_HAS_TIMESTAMP | DELETION_HAS_LOCAL_TIME);
            out.writeVInt(50L);
            out.writeVInt(1L);
            out.writeByte(rangeKind);
        });
        assertPayload("end of a range", deletions, TrieTombstoneMarker.make(range, null, null), out -> {
            out.writeByte(MARKER_HAS_LEFT);
            out.writeByte(rangeKind);
        });
        assertPayload("root of a row", deletions, TrieTombstoneMarker.LevelMarker.ROW, out -> out.writeByte(MARKER_ROW_LEVEL));
        assertPayload("row deleted on its own", deletions, TrieTombstoneMarker.point(row, TrieTombstoneMarker.Kind.ROW), out -> {
            out.writeByte(MARKER_HAS_POINT);
            out.writeByte(rowKind | DELETION_HAS_TIMESTAMP | DELETION_HAS_LOCAL_TIME);
            out.writeVInt(50L);
            out.writeVInt(1L);
        });
        // Two deletions of the same time are not the same if their kinds differ.
        TrieTombstoneMarker.Covering sameTime = TrieTombstoneMarker.covering(NOW_MICROS, NOW, TrieTombstoneMarker.Kind.ROW);
        assertPayload("deletions of the same time", deletions, TrieTombstoneMarker.make(range, sameTime, TrieTombstoneMarker.LevelMarker.ROW), out -> {
            out.writeByte(MARKER_HAS_RIGHT | MARKER_HAS_LEFT | MARKER_ROW_LEVEL);
            out.writeByte(rowKind);
            out.writeByte(rangeKind);
        });

        assertPayload("marker of the partition", live, PARTITION_MARKER, out -> {
            out.writeByte(KIND_PARTITION | STATE_NONE | HAS_TIMESTAMP);
            out.writeVInt(NOW_MICROS - TIMESTAMP_EPOCH);
        });

        // A deletion branch that is not in a partition is written against the epoch.
        deletions.started();
        assertPayload("deletion outside of a partition", deletions, TrieTombstoneMarker.make(null, range, null), out -> {
            out.writeByte(MARKER_HAS_RIGHT);
            out.writeByte(rangeKind | DELETION_HAS_TIMESTAMP);
            out.writeVInt(NOW_MICROS - TIMESTAMP_EPOCH);
        });
    }

    /// What a writer leaves out is not above anything: the payloads that follow are encoded against what is above it.
    @Test
    public void testDroppedPayloads()
    {
        PartitionTriePayloads.Serializers serializers = PartitionTriePayloads.serializers();
        OnDiskTrieWriter.DataSerializer<Object> live = serializers.live();
        live.started();
        live.reached(PARTITION_MARKER);
        live.reached(LivenessInfo.EMPTY);
        live.reached(TrieBackedRow.COMPLEX_COLUMN_MARKER);
        live.dropped(TrieBackedRow.COMPLEX_COLUMN_MARKER);
        live.dropped(LivenessInfo.EMPTY);

        LivenessInfo liveness = LivenessInfo.create(NOW_MICROS, NOW);
        live.reached(liveness);
        assertPayload("row after a dropped one", live, liveness, out -> out.writeByte(KIND_ROW | STATE_LIVE));
        assertPayload("marker of the partition", live, PARTITION_MARKER, out -> {
            out.writeByte(KIND_PARTITION | STATE_NONE | HAS_TIMESTAMP);
            out.writeVInt(NOW_MICROS - TIMESTAMP_EPOCH);
        });

        // The marker of a partition whose deletions are written, merged or copied cannot be left out: they are encoded against
        // it.
        live.reached(PARTITION_MARKER);
        serializers.deletions().started();
        bytes(out -> serializers.deletions().serialize(out, TrieTombstoneMarker.point(DeletionTime.build(NOW_MICROS, NOW), TrieTombstoneMarker.Kind.ROW)));
        assertThrows(IllegalStateException.class, () -> live.dropped(PARTITION_MARKER));
        live.reached(PARTITION_MARKER);
        serializers.deletions().started();
        serializers.deletions().storedMerged(new byte[]{ 1 }, 1, 10);
        assertThrows(IllegalStateException.class, () -> live.dropped(PARTITION_MARKER));
        live.reached(PARTITION_MARKER);
        assertTrue(live.hasAlternateBranchContext(new long[]{ NOW_MICROS, 0, NOW_MICROS }, 0));
        assertThrows(IllegalStateException.class, () -> live.dropped(PARTITION_MARKER));
    }

    // Reading

    /// A trie that is one node with the given payload.
    private static ByteBuffer leaf(byte[] payload)
    {
        assertTrue(payload.length < 64);
        ByteBuffer buffer = ByteBuffer.allocate(payload.length + 1);
        buffer.put(payload).put((byte) payload.length).flip();
        return buffer;
    }

    private static Object readLive(Write payload)
    {
        return OnDiskTrie.open(leaf(bytes(payload)), PartitionTriePayloads.liveDeserializer(helper, false), BYTE_COMPARABLE_VERSION, false, -1)
                         .get(ByteComparable.EMPTY);
    }

    private static TrieTombstoneMarker readDeletion(Write payload)
    {
        return OnDiskRangeTrie.open(leaf(bytes(payload)), PartitionTriePayloads.deletionDeserializer(), BYTE_COMPARABLE_VERSION, -1)
                              .applicableRange(ByteComparable.EMPTY);
    }

    private static void assertRejected(String expectedMessage, Runnable read)
    {
        UncheckedIOException e = assertThrows(UncheckedIOException.class, read::run);
        assertTrue(e.getMessage(), e.getMessage().contains(expectedMessage));
    }

    @Test
    public void testPayloadsAreReadAgainstTheEpoch()
    {
        CellData<?, ?> cell = (CellData<?, ?>) readLive(out -> {
            // The bit that is not used is ignored.
            out.writeByte(KIND_CELL | STATE_EXPIRING | HAS_TIMESTAMP | HAS_TTL | HAS_LOCAL_TIME | 0x80);
            out.writeVInt(NOW_MICROS - TIMESTAMP_EPOCH);
            out.writeUnsignedVInt32(60);
            out.writeVInt(-2L);
            out.writeInt(5);
        });
        assertEquals(NOW_MICROS, cell.timestamp());
        assertEquals(60, cell.ttl());
        assertEquals(NOW + 60 - 2, cell.localDeletionTime());
        assertEquals(ByteBufferUtil.bytes(5), cell.buffer());
        assertFalse(cell.isCounterCell());

        cell = (CellData<?, ?>) readLive(out -> out.writeByte(KIND_CELL | STATE_DELETED));
        assertEquals(TIMESTAMP_EPOCH, cell.timestamp());
        assertTrue(cell.isTombstone());
        assertEquals(Math.floorDiv(TIMESTAMP_EPOCH, 1_000_000L), cell.localDeletionTime());

        assertSame(LivenessInfo.EMPTY, readLive(out -> out.writeByte(KIND_ROW | STATE_NONE)));
        assertSame(LivenessInfo.EMPTY, readLive(out -> {
            out.writeByte(KIND_ROW | STATE_NONE | HAS_TIMESTAMP);
            out.writeVInt(5L);
        }));
        assertEquals(LivenessInfo.create(TIMESTAMP_EPOCH + 5, 0), readLive(out -> {
            out.writeByte(KIND_ROW | STATE_LIVE | HAS_TIMESTAMP);
            out.writeVInt(5L);
        }));
        assertSame(PARTITION_MARKER, readLive(out -> out.writeByte(KIND_PARTITION | STATE_NONE)));
        assertSame(TrieBackedRow.COMPLEX_COLUMN_MARKER, readLive(out -> out.writeByte(KIND_COMPLEX_COLUMN | STATE_NONE)));

        TrieTombstoneMarker marker = readDeletion(out -> {
            out.writeByte(MARKER_HAS_RIGHT);
            out.writeByte(TrieTombstoneMarker.Kind.RANGE.ordinal() | DELETION_HAS_TIMESTAMP | DELETION_HAS_LOCAL_TIME);
            out.writeVInt(7L);
            out.writeVInt(3L);
        });
        assertEquals(TrieTombstoneMarker.covering(TIMESTAMP_EPOCH + 7, Math.floorDiv(TIMESTAMP_EPOCH, 1_000_000L) + 3, TrieTombstoneMarker.Kind.RANGE),
                     marker.rightDeletion());
        assertEquals(TrieTombstoneMarker.Kind.RANGE, marker.rightDeletion().deletionKind());
    }

    /// A writer that takes branches as another trie stores them is told the context that they were written with. The
    /// payloads above that have yet to take what they carry take it from the first such branch like they do from a
    /// payload, and a branch with another context gets a payload that gives it, written against what is above.
    @Test
    public void testContextOfCopiedBranches()
    {
        assertNull(PartitionTriePayloads.serializers().live().storedFormat());
        OnDiskTrieWriter.DataSerializer<Object> live = PartitionTriePayloads.serializers("form", false).live();
        assertEquals(live.storedFormat(), PartitionTriePayloads.liveDeserializer(helper, false, "form", 0, 1, 2, 3).storedFormat());
        assertNotEquals(live.storedFormat(), PartitionTriePayloads.liveDeserializer(helper, false, "other form", 0, 1, 2, 3).storedFormat());
        assertNull(PartitionTriePayloads.liveDeserializer(helper, false).storedFormat());

        live.started();
        // Whole partitions are written against the epoch.
        assertTrue(live.hasContext(new long[]{ TIMESTAMP_EPOCH, 0, TIMESTAMP_EPOCH }, 0));
        assertFalse(live.hasContext(new long[]{ TIMESTAMP_EPOCH + 1, 0, TIMESTAMP_EPOCH }, 0));

        live.reached(PARTITION_MARKER);
        // The first branch gives the partition its timestamp and its TTL, whatever the timestamp of its partition
        // was, which only deletions are read with.
        assertTrue(live.hasContext(new long[]{ 5, NOW_MICROS, 60, 0 }, 1));
        assertTrue(live.hasContext(new long[]{ NOW_MICROS, 60, 1 }, 0));

        // A branch that was written against another timestamp.
        long[] other = { NOW_MICROS + 500, 60, NOW_MICROS + 500 };
        assertFalse(live.hasContext(other, 0));
        Object timestampContext = live.contextContent(other, 0);
        live.reached(timestampContext);
        assertTrue(live.hasContext(other, 0));
        assertPayload("context with another timestamp", live, timestampContext, out -> {
            out.writeByte(CONTEXT_ONLY | HAS_TIMESTAMP);
            out.writeVInt(500L);
        });

        // One that was written against no TTL, under a row that gives the timestamp.
        LivenessInfo row = LivenessInfo.create(NOW_MICROS + 7, NOW);
        live.reached(row);
        long[] noTTL = { NOW_MICROS + 7, 0, NOW_MICROS };
        assertFalse(live.hasContext(noTTL, 0));
        Object ttlContext = live.contextContent(noTTL, 0);
        live.reached(ttlContext);
        assertTrue(live.hasContext(noTTL, 0));
        assertPayload("context with another TTL", live, ttlContext, out -> {
            out.writeByte(CONTEXT_ONLY | HAS_TTL);
            out.writeUnsignedVInt32(0);
        });
        assertPayload("row", live, row, out -> {
            out.writeByte(KIND_ROW | STATE_LIVE | HAS_TIMESTAMP);
            out.writeVInt(7L);
        });

        assertPayload("marker of the partition", live, PARTITION_MARKER, out -> {
            out.writeByte(KIND_PARTITION | STATE_NONE | HAS_TIMESTAMP | HAS_TTL);
            out.writeVInt(NOW_MICROS - TIMESTAMP_EPOCH);
            out.writeUnsignedVInt32(60);
        });
    }

    /// A payload that only gives a context is no content, and what is below it is read with what it gives.
    @Test
    public void testContextPayloadsAreRead() throws IOException
    {
        assertNull(readLive(out -> {
            out.writeByte(CONTEXT_ONLY | HAS_TIMESTAMP | HAS_TTL);
            out.writeVInt(5L);
            out.writeUnsignedVInt32(60);
        }));
        assertNull(readLive(out -> out.writeByte(CONTEXT_ONLY)));

        // An expiring cell without times of its own, under the transition 0x07 from a node with the payload.
        byte[] cell = bytes(out -> {
            out.writeByte(KIND_CELL | STATE_EXPIRING);
            out.writeInt(5);
        });
        byte[] context = bytes(out -> {
            out.writeByte(CONTEXT_ONLY | HAS_TIMESTAMP | HAS_TTL);
            out.writeVInt(NOW_MICROS - TIMESTAMP_EPOCH);
            out.writeUnsignedVInt32(60);
        });
        ByteBuffer trie = ByteBuffer.wrap(bytes(out -> {
            out.write(cell);
            out.writeByte(cell.length);     // leaf
            out.writeByte(0x07);
            out.writeByte(0x40);            // chain of one transition
            out.write(context);
            out.writeByte(context.length);
            out.writeByte(0xF5);            // content on the descent side, with children
        }));
        Trie<Object> read = OnDiskTrie.open(trie, PartitionTriePayloads.liveDeserializer(helper, false), BYTE_COMPARABLE_VERSION, false, -1);
        assertNull(read.get(ByteComparable.EMPTY));
        CellData<?, ?> below = (CellData<?, ?>) read.get(ByteComparable.preencoded(BYTE_COMPARABLE_VERSION, new byte[]{ 7 }));
        assertEquals(NOW_MICROS, below.timestamp());
        assertEquals(60, below.ttl());
        assertEquals(NOW + 60, below.localDeletionTime());

        // It has no times of its own.
        assertRejected("neither expiring nor deleted", () -> readLive(out -> {
            out.writeByte(CONTEXT_ONLY | HAS_LOCAL_TIME);
            out.writeVInt(1L);
        }));
    }

    @Test
    public void testInvalidLivePayloadsAreRejected()
    {
        assertRejected("neither expiring nor deleted", () -> readLive(out -> {
            out.writeByte(KIND_CELL | STATE_LIVE | HAS_LOCAL_TIME);
            out.writeVInt(1L);
        }));
        // Nothing above it gives a TTL.
        assertRejected("Expiring payload without a TTL", () -> readLive(out -> out.writeByte(KIND_CELL | STATE_EXPIRING)));
        assertRejected("Expiring payload without a TTL", () -> readLive(out -> {
            out.writeByte(KIND_ROW | STATE_EXPIRING | HAS_TTL);
            out.writeUnsignedVInt32(0);
        }));
        assertRejected("Invalid TTL", () -> readLive(out -> {
            out.writeByte(KIND_CELL | STATE_EXPIRING | HAS_TTL);
            out.writeUnsignedVInt(1L << 31);
        }));
        assertRejected("Invalid local deletion time", () -> readLive(out -> {
            out.writeByte(KIND_CELL | STATE_DELETED | HAS_LOCAL_TIME);
            out.writeVInt(-Math.floorDiv(TIMESTAMP_EPOCH, 1_000_000L) - 1);
        }));
        assertRejected("Invalid local deletion time", () -> readLive(out -> {
            out.writeByte(KIND_CELL | STATE_DELETED | HAS_LOCAL_TIME);
            out.writeVInt(1L << 32);
        }));
        assertRejected("Deleted liveness", () -> readLive(out -> out.writeByte(KIND_ROW | STATE_DELETED)));
        // An empty liveness is only read as the instance that stands for one.
        assertRejected("Liveness without a timestamp", () -> readLive(out -> {
            out.writeByte(KIND_ROW | STATE_LIVE | HAS_TIMESTAMP);
            out.writeVInt(LivenessInfo.NO_TIMESTAMP - TIMESTAMP_EPOCH);
        }));
        assertRejected("marker of a partition with times of its own", () -> readLive(out -> out.writeByte(KIND_PARTITION | STATE_LIVE)));
        assertRejected("marker of a complex column with times", () -> readLive(out -> out.writeByte(KIND_COMPLEX_COLUMN | STATE_LIVE)));
        assertRejected("marker of a complex column with times", () -> readLive(out -> {
            out.writeByte(KIND_COMPLEX_COLUMN | STATE_NONE | HAS_TIMESTAMP);
            out.writeVInt(1L);
        }));
        // Every payload but a cell is read to its end and no further.
        assertRejected("Read 1 bytes of a payload of 2", () -> readLive(out -> out.writeShort((KIND_ROW | STATE_NONE) << 8)));
        assertRejected("Cell read 1 bytes past the end of its payload", () -> readLive(out -> out.writeByte(KIND_CELL | STATE_LIVE | HAS_TIMESTAMP)));
    }

    @Test
    public void testInvalidDeletionsAreRejected()
    {
        int kind = TrieTombstoneMarker.Kind.ROW.ordinal();
        assertRejected("repeats a deletion", () -> readDeletion(out -> out.writeByte(MARKER_LEFT_IS_RIGHT | MARKER_ROW_LEVEL)));
        assertRejected("repeats a deletion", () -> readDeletion(out -> {
            out.writeByte(MARKER_HAS_RIGHT | MARKER_HAS_LEFT | MARKER_LEFT_IS_RIGHT);
            out.writeByte(kind);
            out.writeByte(kind);
        }));
        // A marker with the same deletion on both sides and nothing else changes nothing, and is never written.
        assertRejected("nothing else", () -> readDeletion(out -> {
            out.writeByte(MARKER_HAS_RIGHT | MARKER_LEFT_IS_RIGHT);
            out.writeByte(kind);
        }));
        assertRejected("nothing else", () -> readDeletion(out -> {
            out.writeByte(MARKER_HAS_RIGHT | MARKER_HAS_LEFT);
            out.writeByte(kind);
            out.writeByte(kind);
        }));
        assertRejected("nothing else", () -> readDeletion(out -> out.writeByte(0)));
        assertRejected("Point deletion with a level marker", () -> readDeletion(out -> {
            out.writeByte(MARKER_HAS_POINT | MARKER_ROW_LEVEL);
            out.writeByte(kind);
        }));
        assertRejected("Invalid kind of deletion", () -> readDeletion(out -> {
            out.writeByte(MARKER_HAS_RIGHT);
            out.writeByte(TrieTombstoneMarker.Kind.values().length);
        }));
        // A deletion marker never holds a live deletion.
        assertRejected("Live deletion time", () -> readDeletion(out -> {
            out.writeByte(MARKER_HAS_RIGHT);
            out.writeByte(kind | DELETION_HAS_TIMESTAMP | DELETION_HAS_LOCAL_TIME);
            out.writeVInt(DeletionTime.LIVE.markedForDeleteAt() - TIMESTAMP_EPOCH);
            out.writeVInt(DeletionTime.LIVE.localDeletionTime() - Math.floorDiv(DeletionTime.LIVE.markedForDeleteAt(), 1_000_000L));
        }));
        assertRejected("Invalid local deletion time", () -> readDeletion(out -> {
            out.writeByte(MARKER_HAS_RIGHT);
            out.writeByte(kind | DELETION_HAS_LOCAL_TIME);
            out.writeVInt(1L << 33);
        }));
        assertRejected("Read 2 bytes of a payload of 3", () -> readDeletion(out -> {
            out.writeByte(MARKER_HAS_RIGHT);
            out.writeByte(kind);
            out.writeByte(kind);
        }));
    }

    // Round trips

    /// Generates partitions whose times are of all the kinds that make a difference to how they are written: taken
    /// from one clock or from several, the same throughout a row or a partition or not, close to the epoch of the
    /// format, far from it, and not times at all; with expiration by the same TTL, by different ones, or none.
    private static class Partitions
    {
        private static final long[] CLOCKS = { NOW_MICROS, NOW_MICROS, TIMESTAMP_EPOCH, TIMESTAMP_EPOCH - 1, 0, 5, 1_500_000_000_000_000L,
                                               Long.MAX_VALUE - (1L << 40), Long.MIN_VALUE + (1L << 40) };
        private static final long[] OFFSETS = { 1, -1, 1000, -1_000_000, 86_400_000_000L, -30L * 86_400_000_000L, 1L << 39 };
        private static final int[] TTLS = { 100, 3600, 86400, 630_720_000 };

        final Random rand;
        /// How far the times of one update are spread, 0 for none.
        int spread;
        long clock;
        int ttl;

        Partitions(Random rand)
        {
            this.rand = rand;
        }

        long timestamp()
        {
            return spread > 0 && rand.nextInt(spread) == 0 ? clock + OFFSETS[rand.nextInt(OFFSETS.length)] * (1 + rand.nextInt(3)) : clock;
        }

        int ttl()
        {
            return spread > 0 && rand.nextInt(spread) == 0 ? TTLS[rand.nextInt(TTLS.length)] : ttl;
        }

        /// The time of the node that takes a write with the given timestamp, which is mostly the timestamp's.
        long now(long timestamp)
        {
            long seconds = Math.floorDiv(timestamp, 1_000_000L);
            if (seconds < 0 || seconds > 3_000_000_000L)
                seconds = 1_000_000;
            return seconds + (rand.nextInt(4) == 0 ? rand.nextInt(3) : 0);
        }

        DeletionTime deletion()
        {
            long timestamp = timestamp();
            return DeletionTime.build(timestamp, now(timestamp));
        }

        PartitionUpdate update(int key)
        {
            spread = rand.nextInt(3) == 0 ? 0 : 1 + rand.nextInt(6);
            clock = CLOCKS[rand.nextInt(CLOCKS.length)] + rand.nextInt(1000);
            ttl = TTLS[rand.nextInt(TTLS.length)];
            boolean expiring = rand.nextBoolean();

            PartitionUpdate.Builder builder = BTreePartitionUpdate.FACTORY.builder(metadata,
                                                                                   metadata.partitioner.decorateKey(ByteBufferUtil.bytes(key)),
                                                                                   metadata.regularAndStaticColumns(),
                                                                                   4);
            if (rand.nextInt(5) == 0)
                builder.addPartitionDeletion(deletion());
            if (rand.nextInt(3) == 0)
                builder.add(row(Clustering.STATIC_CLUSTERING, expiring));
            TreeSet<Integer> clusterings = new TreeSet<>();
            for (int i = rand.nextInt(6); i > 0; --i)
                clusterings.add(rand.nextInt(16));
            for (int c : clusterings)
                builder.add(row(Clustering.make(ByteBufferUtil.bytes(c / 4), ByteBufferUtil.bytes(c % 4)), expiring));
            for (int i = rand.nextInt(3); i > 0; --i)
            {
                int start = rand.nextInt(4);
                builder.add(new RangeTombstone(Slice.make(ClusteringBound.inclusiveStartOf(Clustering.make(ByteBufferUtil.bytes(start))),
                                                          ClusteringBound.exclusiveEndOf(Clustering.make(ByteBufferUtil.bytes(start + 1 + rand.nextInt(3))))),
                                               deletion()));
            }
            return builder.build();
        }

        Row row(Clustering<?> clustering, boolean expiring)
        {
            boolean isStatic = clustering == Clustering.STATIC_CLUSTERING;
            Row.Builder builder = BTreeRow.sortedBuilder();
            builder.newRow(clustering);
            boolean hasLiveness = !isStatic && rand.nextInt(3) != 0;
            if (hasLiveness)
            {
                long timestamp = timestamp();
                int ttl = ttl();
                builder.addPrimaryKeyLivenessInfo(expiring ? LivenessInfo.withExpirationTime(timestamp, ttl, now(timestamp) + ttl)
                                                           : LivenessInfo.create(timestamp, now(timestamp)));
            }
            if (!isStatic && rand.nextInt(5) == 0)
                builder.addRowDeletion(Row.Deletion.regular(deletion()));
            boolean empty = !hasLiveness;
            for (ColumnMetadata column : isStatic ? metadata.staticColumns() : metadata.regularColumns())
            {
                if (rand.nextBoolean() && !(empty && column.isSimple()))
                    continue;
                if (column.isSimple())
                    builder.addCell(cell(column, null, expiring));
                else
                {
                    if (rand.nextInt(3) == 0)
                        builder.addComplexDeletion(column, deletion());
                    TreeSet<Integer> paths = new TreeSet<>();
                    for (int i = rand.nextInt(4); i > 0; --i)
                        paths.add(rand.nextInt(8));
                    for (int path : paths)
                        builder.addCell(cell(column, CellPath.create(ByteBufferUtil.bytes(path)), expiring));
                }
                empty = false;
            }
            return builder.build();
        }

        Cell<?> cell(ColumnMetadata column, CellPath path, boolean expiring)
        {
            ByteBuffer value = path != null ? ByteBufferUtil.EMPTY_BYTE_BUFFER
                                            : column.type.fromString(column.type == UTF8Type.instance ? "v" + rand.nextInt(10)
                                                                                                    : Integer.toString(rand.nextInt(10)));
            long timestamp = timestamp();
            int kind = rand.nextInt(8);
            if (kind == 0)
                return BufferCell.tombstone(column, timestamp, now(timestamp), path);
            if (expiring ? kind < 6 : kind < 2)
            {
                int ttl = ttl();
                return new BufferCell(column, timestamp, ttl, now(timestamp) + ttl, value, path);
            }
            return BufferCell.live(column, timestamp, value, path);
        }
    }

    /// A partition update as a message or a commit log record has it, whose trie is written from a walk in reverse.
    @Test
    public void testPartitionUpdates() throws IOException
    {
        Partitions partitions = new Partitions(new Random(1));
        for (int i = 0; i < 3000; ++i)
        {
            TriePartitionUpdate update = TriePartitionUpdate.asTrieUpdate(partitions.update(i % 5));
            for (Direction direction : Direction.values())
            {
                byte[] written;
                try (DataOutputBuffer out = new DataOutputBuffer())
                {
                    TriePartitionUpdateSerializer.serialize(update, out, VERSION, direction);
                    written = out.toByteArray();
                }
                if (direction == Direction.REVERSE)
                    assertEquals(TriePartitionUpdateSerializer.serializedSize(update, VERSION), written.length);
                try (DataInputBuffer in = new DataInputBuffer(written))
                {
                    TriePartitionUpdate read = TriePartitionUpdateSerializer.deserialize(in, VERSION, DeserializationHelper.Flag.LOCAL, metadata);
                    for (boolean reversed : new boolean[]{ false, true })
                        assertEquals("Update " + i + " written " + direction + (reversed ? " and read in reverse" : ""),
                                     content(update, reversed), content(read, reversed));
                }
            }
        }
    }

    /// What the update presents as rows and markers, with all their times. (The updates are not compared directly:
    /// that takes their [PartitionUpdate#deletionInfo], which the trie update cannot give for a row with a complex
    /// column deletion inside a range tombstone.)
    private static List<String> content(TriePartitionUpdate update, boolean reversed)
    {
        List<String> content = new ArrayList<>();
        try (UnfilteredRowIterator partition = update.unfilteredIterator(ColumnFilter.all(metadata), Slices.ALL, reversed))
        {
            content.add("partition " + partition.partitionKey() + " " + partition.partitionLevelDeletion()
                        + " static " + partition.staticRow().toString(metadata, true));
            while (partition.hasNext())
                content.add(partition.next().toString(metadata, true));
        }
        return content;
    }

    /// Several partitions in one trie, as an sstable has them: written from the view of rows as a trie, which can
    /// only be walked forward and has markers that the writers leave out, by both kinds of node writers. What is read
    /// is compared with what is read of the same trie written with every payload on its own, by walks in both
    /// directions and from the roots of all partitions and rows, which are read with what was above them.
    @Test
    public void testTriesOfPartitions() throws IOException
    {
        Partitions partitions = new Partitions(new Random(2));
        TrieUtil.OnDiskWriterKind[] kinds = { TrieUtil.pageAwareForward(4096), TrieUtil.pageAwareForward(64), TrieUtil.IMMEDIATE_FORWARD };
        for (int i = 0; i < 300; ++i)
        {
            TreeMap<DecoratedKey, PartitionUpdate> updates = new TreeMap<>();
            for (int j = 0; j < 8; ++j)
            {
                PartitionUpdate update = partitions.update(partitions.rand.nextInt(20));
                if (!update.isEmpty())
                    updates.putIfAbsent(update.partitionKey(), update);
            }
            TrieUtil.OnDiskWriterKind kind = kinds[i % kinds.length];

            // What every payload is, written as its index in this list.
            List<Object> written = new ArrayList<>();
            DeletionAwareTrie<Object, TrieTombstoneMarker> expected;
            try (DataOutputBuffer out = kind.newOutput())
            {
                long root = OnDiskDeletionAwareTrieWriter.<Object, TrieTombstoneMarker>write(PartitionUpdateTrieView.of(iterator(updates.values()), metadata.regularAndStaticColumns()),
                                                                                             (o, content) -> writeIndexed(o, content, written),
                                                                                             (o, marker) -> writeIndexed(o, marker, written),
                                                                                             out,
                                                                                             kind.nodeWriterType,
                                                                                             TrieBackedRow::shouldPreserveContentWithoutChildren);
                expected = OnDiskDeletionAwareTrie.open(out.asNewBuffer(),
                                                        (in, length) -> written.get(in.readInt()),
                                                        (in, length) -> (TrieTombstoneMarker) written.get(in.readInt()),
                                                        BYTE_COMPARABLE_VERSION,
                                                        kind.childOrder(),
                                                        root);
            }

            DeletionAwareTrie<Object, TrieTombstoneMarker> actual;
            try (DataOutputBuffer out = kind.newOutput())
            {
                PartitionTriePayloads.Serializers serializers = PartitionTriePayloads.serializers();
                long root = OnDiskDeletionAwareTrieWriter.write(PartitionUpdateTrieView.of(iterator(updates.values()), metadata.regularAndStaticColumns()),
                                                                serializers.live(),
                                                                serializers.deletions(),
                                                                out,
                                                                kind.nodeWriterType,
                                                                TrieBackedRow::shouldPreserveContentWithoutChildren);
                actual = OnDiskDeletionAwareTrie.open(out.asNewBuffer(),
                                                      PartitionTriePayloads.liveDeserializer(helper, false),
                                                      PartitionTriePayloads.deletionDeserializer(),
                                                      BYTE_COMPARABLE_VERSION,
                                                      kind.childOrder(),
                                                      root);
            }

            String message = "Round " + i + " with " + kind;
            List<byte[]> roots = new ArrayList<>();
            for (Direction direction : Direction.values())
                assertEquals(message + " " + direction, dump(expected, direction, roots), dump(actual, direction, null));
            assertFalse(message, updates.size() > 0 && roots.isEmpty());
            for (byte[] path : roots)
            {
                ByteComparable key = ByteComparable.preencoded(BYTE_COMPARABLE_VERSION, path);
                for (boolean includeCoveringDeletions : new boolean[]{ false, true })
                {
                    DeletionAwareTrie<Object, TrieTombstoneMarker> expectedTail = expected.tailTrie(key, includeCoveringDeletions);
                    DeletionAwareTrie<Object, TrieTombstoneMarker> actualTail = actual.tailTrie(key, includeCoveringDeletions);
                    assertNotNull(message, actualTail);
                    for (Direction direction : Direction.values())
                        assertEquals(message + " tail at " + Hex.bytesToHex(path) + " " + direction,
                                     dump(expectedTail, direction, null), dump(actualTail, direction, null));
                }
            }
        }
    }

    private static void writeIndexed(DataOutputPlus out, Object content, List<Object> written) throws IOException
    {
        out.writeInt(written.size());
        written.add(content);
    }

    private static UnfilteredPartitionIterator iterator(Iterable<PartitionUpdate> updates)
    {
        Iterator<PartitionUpdate> iterator = updates.iterator();
        return new AbstractUnfilteredPartitionIterator()
        {
            @Override
            public TableMetadata metadata()
            {
                return metadata;
            }

            @Override
            public boolean hasNext()
            {
                return iterator.hasNext();
            }

            @Override
            public UnfilteredRowIterator next()
            {
                return iterator.next().unfilteredIterator();
            }
        };
    }

    /// Everything that a walk of the trie in the given direction presents, deletion branches included, with all that
    /// the payloads are. The paths of the roots of partitions and rows are added to `roots` if it is given.
    private static String dump(DeletionAwareTrie<Object, TrieTombstoneMarker> trie, Direction direction, List<byte[]> roots)
    {
        return trie.process(direction, new Dumper(roots));
    }

    private static class Dumper implements DeletionAwareCursor.DeletionAwareWalker<Object, TrieTombstoneMarker, String>
    {
        private final StringBuilder entries = new StringBuilder();
        private final List<byte[]> roots;
        private byte[] path = new byte[32];
        private int length;
        private boolean onReturnPath;
        /// The length of the path to the root of the deletion branch that the walk is in, whose path lengths start
        /// at that root; -1 if it is in none.
        private int branchRootLength = -1;

        Dumper(List<byte[]> roots)
        {
            this.roots = roots;
        }

        @Override
        public void resetPathLength(int newLength)
        {
            length = newLength + Math.max(branchRootLength, 0);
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
            return entries.append(branchRootLength >= 0 ? "  D " : "").append(Hex.bytesToHex(path, 0, length)).append(onReturnPath ? "^ " : " ");
        }

        @Override
        public void content(Object content)
        {
            if (roots != null && (content instanceof LivenessInfo || TrieBackedPartition.isPartitionBoundary(content)))
                roots.add(Arrays.copyOf(path, length));
            entry().append(describe(content)).append('\n');
        }

        @Override
        public boolean enterDeletionsBranch()
        {
            entry().append("deletions:\n");
            branchRootLength = length;
            return true;
        }

        @Override
        public void deletionMarker(TrieTombstoneMarker marker)
        {
            entry().append(describe(marker)).append('\n');
        }

        @Override
        public void exitDeletionsBranch()
        {
            length = branchRootLength;
            branchRootLength = -1;
        }

        @Override
        public String complete()
        {
            return entries.toString();
        }
    }

    private static String describe(Object content)
    {
        if (content instanceof CellData)
        {
            CellData<?, ?> cell = (CellData<?, ?>) content;
            return "cell " + cell.timestamp() + '/' + cell.ttl() + '/' + cell.localDeletionTime() + ' ' + ByteBufferUtil.bytesToHex(cell.buffer())
                   + (cell.isCounterCell() ? " counter" : "");
        }
        if (content instanceof LivenessInfo)
        {
            LivenessInfo info = (LivenessInfo) content;
            // The empty one is recognised by identity.
            if (info.isEmpty())
                return info == LivenessInfo.EMPTY ? "no liveness" : "another empty liveness";
            return "liveness " + info.timestamp() + '/' + info.ttl() + '/' + info.localExpirationTime() + ' ' + info.getClass().getSimpleName();
        }
        if (TrieBackedPartition.isPartitionBoundary(content))
            return "partition";
        if (content == TrieBackedRow.COMPLEX_COLUMN_MARKER)
            return "complex column";
        return String.valueOf(content);
    }

    private static String describe(TrieTombstoneMarker marker)
    {
        return marker.getClass().getSimpleName()
               + " left " + describe(marker.leftDeletion())
               + " right " + describe(marker.rightDeletion())
               + " point " + describe(marker.pointDeletion())
               + (marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.ROW) ? " row" : "")
               // What the point deletion's two sides are built with.
               + (marker.leftDeletion() != null && marker.leftDeletion() == marker.rightDeletion() ? " same" : "");
    }

    private static String describe(TrieTombstoneMarker.Covering deletion)
    {
        return deletion == null ? "-" : deletion.markedForDeleteAt() + "/" + deletion.localDeletionTime() + '/' + deletion.deletionKind();
    }

    /// The cells of a counter table are counters unless they are deleted, which is not written.
    @Test
    public void testCounterCells()
    {
        OnDiskCursor.DataDeserializer<Object> counters = PartitionTriePayloads.liveDeserializer(helper, true);
        byte[] live = bytes(out -> out.writeByte(KIND_CELL | STATE_LIVE));
        byte[] deleted = bytes(out -> out.writeByte(KIND_CELL | STATE_DELETED));
        assertTrue(((BufferCellData) OnDiskTrie.open(leaf(live), counters, BYTE_COMPARABLE_VERSION, false, -1).get(ByteComparable.EMPTY)).isCounterCell());
        assertFalse(((BufferCellData) OnDiskTrie.open(leaf(deleted), counters, BYTE_COMPARABLE_VERSION, false, -1).get(ByteComparable.EMPTY)).isCounterCell());
        assertFalse(((BufferCellData) readLive(out -> out.writeByte(KIND_CELL | STATE_LIVE))).isCounterCell());
    }
}
