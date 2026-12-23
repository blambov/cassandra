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

package org.apache.cassandra.db.partitions;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;

import org.agrona.collections.Object2IntHashMap;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.UnfilteredRowIteratorSerializer;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrie;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrieWriter;
import org.apache.cassandra.db.tries.OnDiskNodeWriter;
import org.apache.cassandra.io.util.CountingDataOutputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.LimitedDataOutputPlus;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.DroppedColumn;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * Serializer for {@link TriePartitionUpdate} across messaging versions (VERSION_DS_21+).
 * Encodes partition key, whether the update is empty, row and tombstone counts, data size footprint,
 * {@link SerializationHeader}, the index the trie keys each of the header's columns by, and writes the update's
 * deletion-aware trie in the on-disk trie format
 * with {@link OnDiskDeletionAwareTrieWriter}, node payloads being encoded as {@link PartitionTriePayloads} describes.
 * <p>
 * Clusterings and cell paths are written only as the trie's keys, and are read back from them through byte-comparable
 * decoding, which gives a value equal to the one written under its type's comparison but not always the same bytes:
 * {@code DecimalType} drops trailing zeros, so a decimal clustering or a {@code set<decimal>} element written as 1.00
 * is read back as 1.
 */
public class TriePartitionUpdateSerializer
{
    /// Flag of the update (in the byte that also has `IS_EMPTY`) set when the nodes of the trie list their children
    /// with the last one closest to the node rather than the first, see [OnDiskCursor.ChildOrder]. Which of the two
    /// applies follows from the direction that the trie is walked in to write it. Unlike the unused flags, this one
    /// cannot be ignored by a reader: a trie with the flag set can only be sent to nodes that know it.
    private static final int LAST_CHILD_CLOSEST = 0x80;

    /// The trie is written node by node as it is walked, which is the fastest way and needs no pages.
    private static final OnDiskNodeWriter.Type TRIE_NODE_WRITER = OnDiskNodeWriter.Type.IMMEDIATE;

    /// The direction that the update's trie is walked in to write it. In reverse, the first child of every node is
    /// the one closest to it.
    private static final Direction TRIE_WALK_DIRECTION = Direction.REVERSE;

    private TriePartitionUpdateSerializer()
    {
    }

    /// The trie encoding exists at the versions whose partition updates carry the format byte that says which encoding
    /// follows, and only there.
    private static void checkVersion(int version)
    {
        if (!PartitionUpdate.PartitionUpdateSerializer.hasFormatByte(version))
            throw new IllegalArgumentException("No trie encoding of a partition update at messaging version " + version);
    }

    /**
     * Serializes a partition update using the trie-native wire format.
     * Writes partition key and counters, emits messaging {@link SerializationHeader}, and writes the deletion-aware
     * trie structure.
     */
    public static void serialize(TriePartitionUpdate trieUpdate, DataOutputPlus out, int version) throws IOException
    {
        serialize(trieUpdate, out, version, TRIE_WALK_DIRECTION);
    }

    /// As above, writing the trie from a walk in the given direction. The update's flags record the order of
    /// children that this gives the trie, so the result is read in the same way.
    public static void serialize(TriePartitionUpdate trieUpdate, DataOutputPlus out, int version, Direction trieWalkDirection) throws IOException
    {
        checkVersion(version);
        ByteBufferUtil.writeWithVIntLength(trieUpdate.partitionKey().getKey(), out);
        // The flags follow the key, as in the BTree encoding, and the only one used is the same: that the update is
        // empty, as TriePartitionUpdate#isEmpty has it, so that whether a serialized update is empty can be read from
        // its bytes without its table or its trie (PartitionUpdateSerializer#isEmpty), as Paxos does to tell whether a
        // proposal it keeps is empty. The row and tombstone counts do not tell: neither counts a row whose only
        // content is the deletion of a complex column. The only other one says how the nodes of the trie list their
        // children. Readers ignore the other bits, so they are free for future flags that add no field: the fields
        // after the flags are fixed, so a flag that adds one needs a new messaging version.
        int flags = trieUpdate.isEmpty() ? UnfilteredRowIteratorSerializer.IS_EMPTY : 0;
        if (TRIE_NODE_WRITER.childOrder(trieWalkDirection) == OnDiskCursor.ChildOrder.LAST_CLOSEST)
            flags |= LAST_CHILD_CLOSEST;
        out.writeByte(flags);
        out.writeUnsignedVInt32(trieUpdate.rowCountIncludingStatic);
        out.writeUnsignedVInt32(trieUpdate.tombstoneCount);
        out.writeUnsignedVInt32(trieUpdate.dataSize());

        SerializationHeader header = new SerializationHeader(false, trieUpdate.metadata(), trieUpdate.columns(), trieUpdate.stats());
        SerializationHeader.serializer.serializeForMessaging(header, null, out, true);
        serializeColumnIndexes(trieUpdate.metadata(), header.columns(), out);

        writeTrie(trieUpdate, out, trieWalkDirection);
    }

    /// Writes the index the update's trie keys each of the header's columns by, static ones first: the column's position
    /// among all the static or regular columns of the update's table, as [TrieBackedRow] numbers them. A receiver
    /// whose schema numbers the columns differently -- one that has added or dropped a column the sender has not, or
    /// the other way round -- cannot use the trie's keys as they are, and needs these to translate them.
    private static void serializeColumnIndexes(TableMetadata metadata, RegularAndStaticColumns columns, DataOutputPlus out) throws IOException
    {
        Object2IntHashMap<ColumnIdentifier> staticIds = TrieBackedRow.columnIdsMap(metadata.regularAndStaticColumns().statics);
        for (ColumnMetadata column : columns.statics)
            out.writeUnsignedVInt32(columnIndex(metadata, staticIds, column));
        Object2IntHashMap<ColumnIdentifier> regularIds = TrieBackedRow.columnIdsMap(metadata.regularAndStaticColumns().regulars);
        for (ColumnMetadata column : columns.regulars)
            out.writeUnsignedVInt32(columnIndex(metadata, regularIds, column));
    }

    private static long columnIndexesSerializedSize(TableMetadata metadata, RegularAndStaticColumns columns)
    {
        long size = 0;
        Object2IntHashMap<ColumnIdentifier> staticIds = TrieBackedRow.columnIdsMap(metadata.regularAndStaticColumns().statics);
        for (ColumnMetadata column : columns.statics)
            size += TypeSizes.sizeofUnsignedVInt(columnIndex(metadata, staticIds, column));
        Object2IntHashMap<ColumnIdentifier> regularIds = TrieBackedRow.columnIdsMap(metadata.regularAndStaticColumns().regulars);
        for (ColumnMetadata column : columns.regulars)
            size += TypeSizes.sizeofUnsignedVInt(columnIndex(metadata, regularIds, column));
        return size;
    }

    private static int columnIndex(TableMetadata metadata, Object2IntHashMap<ColumnIdentifier> localIds, ColumnMetadata column)
    {
        int index = localIndex(localIds, column);
        if (index < 0)
            throw new IllegalStateException("Column " + column.name + " of a partition update is not a column of " + metadata);
        return index;
    }

    /// The column's position in `localIds`, the [TrieBackedRow#columnIdsMap] of the static or regular columns of this
    /// node's version of the table, or a negative number if this node does not have the column.
    private static int localIndex(Object2IntHashMap<ColumnIdentifier> localIds, ColumnMetadata column)
    {
        return localIds.getValue(column.name);
    }

    private static int[] deserializeColumnIndexes(DataInputPlus in, Columns columns) throws IOException
    {
        int[] indexes = new int[columns.size()];
        for (int i = 0; i < indexes.length; ++i)
            indexes[i] = in.readUnsignedVInt32();
        return indexes;
    }

    /// Whether the sender keyed the given columns by the indices this node gives them, so that the trie can be read
    /// as it is. A column this node does not have, i.e. one dropped here, has no index of its own.
    private static boolean hasLocalIndexes(Object2IntHashMap<ColumnIdentifier> localIds, Columns columns, int[] indexes)
    {
        int i = 0;
        for (ColumnMetadata column : columns)
        {
            if (localIndex(localIds, column) != indexes[i++])
                return false;
        }
        return true;
    }

    /// Writes the trie in the on-disk trie format, length-prefixed.
    ///
    /// The length is needed because the reader walks the serialized form in place rather than
    /// consuming it from the stream, so it has to be handed the trie's bytes as a block. The
    /// writer emits the root last and pointers run backwards, so the trie is only readable once
    /// its extent is known.
    ///
    /// An output that stops at a limit, as a mutation is written through to be kept only if it is no larger than the
    /// cacheable size, would refuse a trie too long for it only once all of it was laid out. The trie is then laid out
    /// under the room the output has, less the one byte its length takes at the least, so that the layout stops as
    /// soon as the trie cannot fit, and the output decides on one that can.
    private static void writeTrie(TriePartitionUpdate trieUpdate,
                                  DataOutputPlus out,
                                  Direction walkDirection) throws IOException
    {
        try (DataOutputBuffer trieBytes = new DataOutputBuffer())
        {
            layOut(trieUpdate,
                   out instanceof LimitedDataOutputPlus
                   ? new LimitedDataOutputPlus(trieBytes, ((LimitedDataOutputPlus) out).remaining() - 1)
                   : trieBytes,
                   walkDirection);
            // out.write copies the buffer synchronously and leaves its position alone, and nothing
            // touches trieBytes after this, so the trie does not have to be copied out first.
            ByteBufferUtil.writeWithVIntLength(trieBytes.unsafeGetBufferAndFlip(), out);
        }
    }

    /// Lays the update's trie out in the on-disk trie format, from a walk in the given direction.
    private static void layOut(TriePartitionUpdate trieUpdate, DataOutputPlus out, Direction walkDirection) throws IOException
    {
        PartitionTriePayloads.Serializers serializers = PartitionTriePayloads.serializers();
        OnDiskDeletionAwareTrieWriter.write(trieUpdate.trie(), serializers.live(), serializers.deletions(), out, TRIE_NODE_WRITER, walkDirection);
    }

    /**
     * Deserializes a {@link TriePartitionUpdate} from an input stream using messaging version and table metadata.
     * Reconstructs the decorated key and header, and opens the trie bytes as an
     * {@link OnDiskDeletionAwareTrie} that is walked in place rather than rebuilt.
     */
    public static TriePartitionUpdate deserialize(DataInputPlus in, int version, DeserializationHelper.Flag flag, TableMetadata metadata) throws IOException
    {
        checkVersion(version);
        DecoratedKey key = metadata.partitioner.decorateKey(ByteBufferUtil.readWithVIntLength(in));
        int flags = in.readUnsignedByte();
        int rowCountIncludingStatic = in.readUnsignedVInt32();
        int tombstoneCount = in.readUnsignedVInt32();
        int dataSize = in.readUnsignedVInt32();

        // dataSize is an estimate that nothing on the read path depends on, so it is not validated here.
        if (rowCountIncludingStatic < 0 || tombstoneCount < 0)
            throw new IOException(String.format("Corrupt TriePartitionUpdate header counts: rows=%d, tombstones=%d",
                                                rowCountIncludingStatic, tombstoneCount));
        if ((flags & UnfilteredRowIteratorSerializer.IS_EMPTY) != 0 && (rowCountIncludingStatic != 0 || tombstoneCount != 0))
            throw new IOException(String.format("Partition update flagged as empty counts rows=%d, tombstones=%d",
                                                rowCountIncludingStatic, tombstoneCount));

        SerializationHeader header = SerializationHeader.serializer.deserializeForMessaging(in, metadata, null, true);
        Columns statics = header.columns().statics;
        Columns regulars = header.columns().regulars;
        int[] staticIndexes = deserializeColumnIndexes(in, statics);
        int[] regularIndexes = deserializeColumnIndexes(in, regulars);
        DeserializationHelper desHelper = new DeserializationHelper(metadata, version, flag);
        // Only an update holding some timestamp not newer than the latest drop of its columns can hold data of a
        // dropped column to leave out. The minimum timestamp of its stats bounds those of its cells, liveness and
        // deletions (the memtable's minimum timestamp is merged from it, and compaction uses that to decide which
        // tombstones it may purge), and is below any drop if it is not known.
        long latestDropTime = latestDropTime(header.columns(), metadata);
        boolean mayHoldDroppedData = latestDropTime != Long.MIN_VALUE
                                     && header.stats().minTimestamp <= latestDropTime;

        // The trie is walked in place over these bytes rather than rebuilt, so the update holds a
        // view over the buffer. TrieBackedPartition stores a DeletionAwareTrie, not specifically an
        // in-memory one, which is what makes reading without materialising possible.
        ByteBuffer trieBytes = ByteBufferUtil.readWithVIntLength(in);
        DeletionAwareTrie<Object, TrieTombstoneMarker> trie =
            OnDiskDeletionAwareTrie.open(trieBytes,
                                         PartitionTriePayloads.liveDeserializer(desHelper, metadata.isCounter()),
                                         PartitionTriePayloads.deletionDeserializer(),
                                         TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                         (flags & LAST_CHILD_CLOSEST) != 0 ? OnDiskCursor.ChildOrder.LAST_CLOSEST
                                                                           : OnDiskCursor.ChildOrder.FIRST_CLOSEST,
                                         -1);

        // If the sender's schema numbers the columns differently from this node's, the trie's keys point at the wrong
        // columns here, and the update is presented with this node's numbering: as a view of the trie that replaces the
        // column indexes when that is possible, which it is when this node has added columns that the sender does not
        // have; otherwise the update is rebuilt, and the result is in memory. An update that may hold data of a column
        // dropped here not newer than the drop is rebuilt, to leave that data out: the rebuild filters each row by the
        // table's dropped columns, which leaves out the column's cells and complex deletions, and the rows left empty,
        // and counts the rows and tombstones that remain. A column that is dropped here and not added again has no
        // index here, so the update is rebuilt whatever its timestamps. A schema change can still come between reading
        // an update and merging it, so the memtable checks the numbering again (TrieMemtable.put).
        if (mayHoldDroppedData
            || !hasLocalIndexes(TrieBackedRow.columnIdsMap(metadata.regularAndStaticColumns().statics), statics, staticIndexes)
            || !hasLocalIndexes(TrieBackedRow.columnIdsMap(metadata.regularAndStaticColumns().regulars), regulars, regularIndexes))
        {
            TriePartitionUpdate senderKeyed = new TriePartitionUpdate(metadata, key, header.columns(), header.stats(), rowCountIncludingStatic, tombstoneCount, dataSize, trie);
            TriePartitionUpdate localKeyed = TriePartitionUpdate.withColumnIndexes(senderKeyed,
                                                                                   metadata,
                                                                                   TrieBackedRow.columnIds(statics, staticIndexes),
                                                                                   TrieBackedRow.columnIds(regulars, regularIndexes));
            // As below, for the counter leader.
            return metadata.isCounter() ? localKeyed.inMemory() : localKeyed;
        }

        // The counter leader rewrites the counter cells of the update it receives in place (CounterMark.setValue),
        // which bytes read in place cannot take.
        if (metadata.isCounter())
            trie = TriePartitionUpdate.copyToMemory(trie);

        return new TriePartitionUpdate(metadata, key, header.columns(), header.stats(), rowCountIncludingStatic, tombstoneCount, dataSize, trie);
    }

    /// The latest time any of the given columns was dropped here, or `Long.MIN_VALUE` if none of them was.
    private static long latestDropTime(RegularAndStaticColumns columns, TableMetadata metadata)
    {
        long latest = Long.MIN_VALUE;
        if (metadata.droppedColumns.isEmpty())
            return latest;
        for (ColumnMetadata column : columns)
        {
            DroppedColumn dropped = metadata.droppedColumns.get(column.name.bytes);
            if (dropped != null)
                latest = Math.max(latest, dropped.droppedTime);
        }
        return latest;
    }

    /**
     * Computes serialized size of {@link TriePartitionUpdate} wire format.
     */
    public static long serializedSize(TriePartitionUpdate trieUpdate, int version)
    {
        checkVersion(version);
        SerializationHeader header = new SerializationHeader(false, trieUpdate.metadata(), trieUpdate.columns(), trieUpdate.stats());

        return ByteBufferUtil.serializedSizeWithVIntLength(trieUpdate.partitionKey().getKey())
               + TypeSizes.BYTE_SIZE
               + TypeSizes.sizeofUnsignedVInt(trieUpdate.rowCountIncludingStatic)
               + TypeSizes.sizeofUnsignedVInt(trieUpdate.tombstoneCount)
               + TypeSizes.sizeofUnsignedVInt(trieUpdate.dataSize())
               + SerializationHeader.serializer.serializedSizeForMessaging(header, null, true)
               + columnIndexesSerializedSize(trieUpdate.metadata(), header.columns())
               + serializedTrieSize(trieUpdate);
    }

    /// Sizing the trie means writing it: [OnDiskDeletionAwareTrieWriter] emits nodes as the walk ascends and the
    /// total is only known at the end, so unlike the previous format there is no cheap size to read
    /// off the structure. It is written to an output that only counts the bytes.
    private static long serializedTrieSize(TriePartitionUpdate trieUpdate)
    {
        try
        {
            CountingDataOutputPlus trieBytes = new CountingDataOutputPlus();
            layOut(trieUpdate, trieBytes, TRIE_WALK_DIRECTION);
            long trieLength = trieBytes.position();
            return TypeSizes.sizeofUnsignedVInt(trieLength) + trieLength;
        }
        catch (IOException e)
        {
            // This is where a checked exception has to stop: serializedSize implements a contract
            // that cannot report one. The destination only counts bytes, so the only way here
            // is a failure to encode a payload, which the write path reports as IOException.
            throw new UncheckedIOException(e);
        }
    }
}
