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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import javax.annotation.Nullable;

import com.google.common.util.concurrent.Uninterruptibles;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ExecutorFactory;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.ClusteringBound;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.context.CounterContext;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.Partition;
import org.apache.cassandra.db.partitions.PartitionTriePayloads;
import org.apache.cassandra.db.partitions.PartitionTrieSections;
import org.apache.cassandra.db.partitions.PartitionUpdateTrieView;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.RangeTombstoneBoundMarker;
import org.apache.cassandra.db.rows.RangeTombstoneBoundaryMarker;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.WrappingUnfilteredRowIterator;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrie;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrieWriter;
import org.apache.cassandra.db.tries.OnDiskNodeWriter;
import org.apache.cassandra.db.tries.OnDiskTrieWriter;
import org.apache.cassandra.db.tries.TrieTailsIterator;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.sstable.AbstractRowIndexEntry;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.StorageHandler;
import org.apache.cassandra.io.sstable.format.DataComponent;
import org.apache.cassandra.io.sstable.format.FilterComponent;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.io.sstable.metadata.CompactionMetadata;
import org.apache.cassandra.io.sstable.metadata.MetadataComponent;
import org.apache.cassandra.io.sstable.metadata.MetadataType;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.MmappedRegionsCache;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.SequentialWriter;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.BloomFilter;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.FilterFactory;
import org.apache.cassandra.utils.IFilter;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.concurrent.Transactional;

import static com.google.common.base.Preconditions.checkNotNull;
import static com.google.common.base.Preconditions.checkState;

/// Writes an sstable of the trie format (see [TrieFormat]): from the partitions it is given through the interfaces of
/// [SSTableWriter], whole ([#append]) or piece by piece ([#startPartition], [#addUnfiltered], [#endPartition]), which
/// is what the writers of sstables use in general, so they write this format like any other; for a flush, from all
/// that a memtable holds at once ([#append(Memtable.FlushablePartitionSet, BooleanSupplier)]); or, for a compaction
/// whose sources are tries, from the partitions that go into the sstable as one trie
/// ([#append(PartitionTrieSections, Predicate)]).
///
/// ### How a memtable gets written
///
/// A flush gives the writer the flush set of the memtable, i.e. everything that goes into the sstable, so the trie
/// can be written by the thread that flushes, as one walk of one source. The source is the trie of the memtable
/// itself if its flush set gives one ([Memtable.TrieFlushablePartitionSet]) that numbers the columns as this
/// sstable does, which is the case when [TrieFormat] has made the writer for that set. Otherwise it is a view of the
/// partitions of the set as a trie ([PartitionUpdateTrieView]). Nothing can be appended after either. A flush set
/// that comes after something else has been appended is appended partition by partition, as below.
///
/// ### How a compaction of tries gets written
///
/// A compaction whose sources are tries walks their merge once, and gives it as sections that are each the trie of
/// one sstable ([PartitionTrieSections]). The writer takes the next section and walks it into the data file on the
/// calling thread, where the section ends being decided by the caller as the walk proceeds. What the other
/// components are made of is collected from the content of the trie as it is serialized, as for the trie of a
/// memtable, with the keys taken from the markers of the partitions. As after a flush, nothing can be appended to a
/// writer that has written a section, and a section cannot be appended to a writer that has been given something
/// else.
///
/// ### How the trie gets written from partitions
///
/// The writer of an on-disk trie ([OnDiskDeletionAwareTrieWriter]) walks one source from start to end, while this
/// writer is handed its content a piece at a time by callers that do other things between the pieces. The two are
/// brought together by a helper thread. What is appended is pushed into a [PartitionPipe]; the thread takes the other
/// end of the pipe, which presents all that will ever be appended as one iterator of partitions, views that as a trie
/// ([PartitionUpdateTrieView], which converts rows to the form of a trie on the fly), and walks the trie into the data
/// file with the page-aware node writer.
///
/// The thread is started with the first partition, and ends when it has completed the trie, i.e. when the writer is
/// prepared for commit or its result is opened; aborting the writer stops it. Whatever fails in it is thrown to the
/// appending thread, by the next partition at the earliest and at completion at the latest. Until the thread has
/// ended, only it touches the data file.
///
/// From the partitions as they pass, the appending thread collects what the other components are made of, as the
/// writers of the row formats do: the statistics, the bloom filter, and the first and last key. The same is collected
/// from the partitions of a flush set that is written through a view. The trie of a memtable and the sections of
/// a compaction show neither partitions nor rows, and have their own way (see [#appendTrie], [ContentCollector]).
///
/// Like the other writers, this one is used by one thread at a time, which need not always be the same (a flush
/// appends and completes on different threads), with the hand-over between them made visible by their users.
///
/// ### What is written
///
/// The trie numbers the columns by their position among the columns of the serialization header of the sstable, and
/// has the payloads that the trie of a serialized partition update has ([PartitionTriePayloads]). These are encoded
/// against the payloads above them in the trie, and not against the statistics of the header, so that the branch of
/// a partition is the same bytes in every sstable.
/// Nothing follows it in the data file, so its root is at the end of the file. The data file is not compressed,
/// whatever the parameters of the table are, and has the checksums of an uncompressed data file of the other formats.
///
/// The trie of a memtable is written with all that it holds. This can include data of columns that the table has
/// dropped since the memtable was made, which a memtable leaves out of the partitions it gives; the header of the
/// sstable lists such a column, and the readers leave its data out.
///
/// ### Positions
///
/// Nodes are written when enough of them have been collected to fill a page, so the data file lags behind what has
/// been appended, and nothing of it relates to a partition in particular. [#getFilePointer] reports how far the file
/// had got when the helper thread last finished a partition, and never 0 once a partition has been appended, as
/// that is how its users tell a writer that has nothing (while a section of a compaction is being written, once the
/// walk has presented a partition with data); the size recorded for a partition in the statistics is the size of
/// its data, and the index entries returned have a position that means nothing.
///
/// ### What is not supported
///
/// - Taking back a partition of which something has been appended ([#resetAndTruncate]), as scrub does to skip a
///   partition that it finds it cannot read to the end. A writer that is asked to is broken from then on, and
///   cannot be completed: a scrub that writes this format fails if it comes across such a partition, rather than
///   produce an sstable with part of one.
/// - Opening the sstable before it is complete ([#openEarly]): nothing of a trie can be read before its root is
///   written, which is the last thing written. A completed sstable is opened early ([#openFinalEarly]).
/// - Flush observers, i.e. indexes that are built as the sstable is written: they are given positions.
/// - The guardrails on the sizes of partitions and collections, which the writers of the row formats apply.
public class TrieTableWriter extends SSTableWriter
{
    private static final Logger logger = LoggerFactory.getLogger(TrieTableWriter.class);

    /// The node writer that lays out the trie of the data file. The spans that it records let a compaction take what
    /// only one of its sources has in the form that the source has it in, however much it is.
    static final OnDiskNodeWriter.Type NODE_WRITER = CassandraRelevantProperties.TRIE_SSTABLE_STRADDLES_PAGES.getBoolean()
                                                     ? OnDiskNodeWriter.Type.PAGE_STRADDLING_WITH_SPANS
                                                     : OnDiskNodeWriter.Type.PAGE_AWARE_WITH_SPANS;

    private final SequentialWriter dataWriter;
    private final FilterWriter filterWriter;
    private final TrieWriting trieWriting;
    private final FileHandle.Builder dataFileBuilder;

    /// The key of the partition that is being appended, null between partitions.
    private DecoratedKey currentKey;
    /// The size of the data given so far for the partition that is being appended.
    private long currentPartitionSize;
    private DecoratedKey lastWrittenKey;
    private long partitionsAppended;
    /// The number of partitions appended when [#mark] was last called.
    private long partitionsAppendedAtMark = -1;
    /// Set when the writer was asked to take back what it cannot, or when the writing of a whole trie did not
    /// complete, which leaves it unusable.
    private RuntimeException broken;
    /// The partitions of a compaction of which a section is being written, null at any other time.
    private PartitionTrieSections sectionsBeingWritten;
    /// Whether partitions were written before the first one whose key was collected, or after the last one, in the
    /// form that their source stores them in, i.e. without their keys. [#first] or [#last] is then not known until it
    /// is read from the data file ([#readUnknownKeys]).
    private boolean firstKeyUnknown;
    private boolean lastKeyUnknown;
    /// Whether partitions were taken in that form as children of a node before its other children were walked: a
    /// partition whose key is collected after that can precede them, so the last key remains unknown.
    private boolean lastKeyBehindTaken;

    public TrieTableWriter(Builder builder, LifecycleNewTracker lifecycleNewTracker, SSTable.Owner owner)
    {
        super(builder, lifecycleNewTracker, owner);

        SequentialWriter dataWriter = null;
        FilterWriter filterWriter = null;
        try
        {
            if (!observers.isEmpty())
                throw new UnsupportedOperationException("Trie sstables cannot be written for tables with indexes that are built as " +
                                                        "an sstable is written (" + observers.get(0).getClass().getSimpleName() + ')');

            dataWriter = builder.openDataWriter();
            checkNotNull(dataWriter);
            filterWriter = new FilterWriter(builder);

            this.dataWriter = dataWriter;
            this.filterWriter = filterWriter;
            this.trieWriting = new TrieWriting();
            this.dataFileBuilder = TrieTableReaderLoadingBuilder.dataFileBuilder(descriptor, ioOptions, chunkCache);
        }
        catch (RuntimeException | Error ex)
        {
            Throwables.closeNonNullAndAddSuppressed(ex, filterWriter, dataWriter);
            handleConstructionFailure(ex);
            throw ex;
        }
    }

    // Appending

    @Override
    public AbstractRowIndexEntry append(UnfilteredRowIterator partition)
    {
        if (partition.isEmpty())
            return null;

        if (!startPartition(partition.partitionKey(), partition.partitionLevelDeletion()))
            return null;

        Row staticRow = partition.staticRow();
        if (!staticRow.isEmpty())
            addUnfiltered(staticRow);

        while (partition.hasNext())
            addUnfiltered(partition.next());

        return endPartition();
    }

    private void checkUsable()
    {
        if (broken != null)
            throw new IllegalStateException("The writer of " + descriptor + " cannot be used any more", broken);
        trieWriting.checkNotFailed();
    }

    @Override
    public boolean startPartition(DecoratedKey key, DeletionTime partitionLevelDeletion)
    {
        checkUsable();
        checkState(currentKey == null, "Partition %s has not been ended", currentKey);
        trieWriting.checkCanAppend();

        if (!verifyPartition(key))
            return false;

        trieWriting.pipe().startPartition(key, partitionLevelDeletion);
        partitionStarted(key, partitionLevelDeletion);
        return true;
    }

    // What the writers of the row formats collect as they write a partition, for the partitions that are given as
    // rows: when they are appended, and when a flush set is written through a view of its partitions.

    private void partitionStarted(DecoratedKey key, DeletionTime partitionLevelDeletion)
    {
        metadataCollector.updatePartitionDeletion(partitionLevelDeletion);
        currentKey = key;
        currentPartitionSize = key.getKey().remaining();
    }

    /// Returns false for what is not written: an empty static row, which is how the row formats are told that a
    /// partition has none.
    private boolean collect(Unfiltered unfiltered)
    {
        if (unfiltered.isRow())
        {
            Row row = (Row) unfiltered;
            if (row.isStatic())
            {
                if (row.isEmpty())
                    return false;
            }
            else
                metadataCollector.updateClusteringValues(row.clustering());
            Rows.collectStats(row, metadataCollector);
            currentPartitionSize += row.dataSize();
        }
        else
        {
            RangeTombstoneMarker marker = (RangeTombstoneMarker) unfiltered;
            metadataCollector.updateClusteringValuesByBoundOrBoundary(marker.clustering());
            if (marker.isBoundary())
            {
                RangeTombstoneBoundaryMarker boundary = (RangeTombstoneBoundaryMarker) marker;
                metadataCollector.update(boundary.endDeletionTime());
                metadataCollector.update(boundary.startDeletionTime());
            }
            else
            {
                metadataCollector.update(((RangeTombstoneBoundMarker) marker).deletionTime());
            }
            currentPartitionSize += marker.clustering().dataSize();
        }
        return true;
    }

    private void partitionEnded()
    {
        DecoratedKey key = currentKey;
        currentKey = null;
        ++partitionsAppended;

        // The size of a partition in the trie is not known. The size of its data stands for it.
        metadataCollector.addPartitionSizeInBytes(currentPartitionSize);
        addKey(key);
        metadataCollector.addCellPerPartitionCount();

        lastWrittenKey = key;
        last = key;
        if (first == null)
            first = key;
    }

    /// Gives the key of a partition to the filter and to the estimator of the number of keys. Where the filter is
    /// one of tokens, both are given the token, which is all that is known of the partitions that are taken in the
    /// form that they are stored in, and the estimator must be given the same for a partition by every sstable
    /// that has it.
    private void addKey(DecoratedKey key)
    {
        if (filterWriter.ofTokens())
            filterWriter.present(key.getToken().getLongValue());
        else
        {
            metadataCollector.addKey(key.getKey());
            filterWriter.keys.add(key);
        }
    }

    /// The checks that the writers of the row formats make of a key (see `SortedTableWriter#verifyPartition`).
    private boolean verifyPartition(DecoratedKey key)
    {
        assert key != null : "Keys must not be null"; // empty keys ARE allowed b/c of indexed column values

        if (key.getKey().remaining() > FBUtilities.MAX_UNSIGNED_SHORT)
        {
            logger.error("Key size {} exceeds maximum of {}, skipping row", key.getKey().remaining(), FBUtilities.MAX_UNSIGNED_SHORT);
            return false;
        }

        if (lastWrittenKey != null && lastWrittenKey.compareTo(key) >= 0)
            throw new AssertionError("Last written key " + lastWrittenKey + " >= current key " + key + " writing into " + getFilename());

        return true;
    }

    /// Adds a row or range tombstone marker to the partition that was started. The static row of the partition, if it
    /// has one, must be the first thing added.
    @Override
    public void addUnfiltered(Unfiltered unfiltered)
    {
        checkState(currentKey != null, "No partition has been started");

        if (collect(unfiltered))
            trieWriting.pipe().add(unfiltered);
    }

    @Override
    public AbstractRowIndexEntry endPartition()
    {
        checkUsable();
        checkState(currentKey != null, "No partition has been started");

        trieWriting.pipe().endPartition();
        partitionEnded();

        trieWriting.checkNotFailed();
        return new TrieTableReader.IndexEntry(getFilePointer());
    }

    @Override
    public void mark()
    {
        checkUsable();
        checkState(currentKey == null, "Partition %s has not been ended", currentKey);
        partitionsAppendedAtMark = partitionsAppended;
    }

    /// Takes back what was appended since [#mark], which is only possible if that is nothing: what is appended is on
    /// its way into the trie. If it is something, e.g. the start of a partition that could not be read to its end, the
    /// writer is left unusable.
    @Override
    public void resetAndTruncate()
    {
        if (currentKey == null && partitionsAppended == partitionsAppendedAtMark)
            return;

        UnsupportedOperationException unsupported = new UnsupportedOperationException("What has been appended to a trie sstable cannot be taken back: " + descriptor);
        broken = unsupported;
        throw unsupported;
    }

    // Flushing

    /// Writes what a memtable holds for flushing as one trie, on the calling thread, if nothing has been appended yet:
    /// - the trie of the set itself, if the set has one ([Memtable.TrieFlushablePartitionSet]) that numbers the columns
    ///   as the header of this sstable lists them ([#appendTrie]);
    /// - otherwise a view of the partitions of the set as a trie ([#appendAsTrie]).
    ///
    /// Either is the whole trie of the sstable, to which nothing can be appended. If something has already been
    /// appended, the partitions of the set are appended one by one like any others.
    @Override
    public void append(Memtable.FlushablePartitionSet<?> flushSet, BooleanSupplier stop)
    {
        checkUsable();
        checkState(currentKey == null, "Partition %s has not been ended", currentKey);
        if (!trieWriting.canWriteWholeTrie())
        {
            super.append(flushSet, stop);
            return;
        }

        try
        {
            boolean written = flushSet instanceof Memtable.TrieFlushablePartitionSet
                              && appendTrie((Memtable.TrieFlushablePartitionSet<?>) flushSet, stop);
            if (!written)
                appendAsTrie(flushSet, stop);
        }
        catch (IOException e)
        {
            wholeTrieFailed(e);
            throw new FSWriteError(e, dataWriter.getFile());
        }
        catch (RuntimeException | Error e)
        {
            wholeTrieFailed(e);
            throw e;
        }
        trieWriting.wholeTrieWritten(first != null);
    }

    /// Whatever part of a trie has reached the data file cannot be added to.
    private void wholeTrieFailed(Throwable cause)
    {
        if (broken == null)
            broken = new IllegalStateException("The trie of " + descriptor + " was not written to its end", cause);
    }

    /// Writes the trie of the given flush set as it is, which is the data file. As this shows the writer neither
    /// partitions nor rows, what the other components are made of is collected differently:
    /// - the keys (for the bloom filter, the first and last key and the number of partitions) are taken from the
    ///   partitions of the set before the trie is written;
    /// - the statistics are collected from the content of the trie as it is serialized
    ///   ([ContentCollector], [DeletionCollector]);
    /// - the clusterings are not collected, and the sstable is recorded as covering all of them.
    ///
    /// Returns false, having written nothing, if the trie cannot be written as it is; true otherwise, also if `stop`
    /// stopped the flush, which leaves this writer unusable.
    private boolean appendTrie(Memtable.TrieFlushablePartitionSet<?> flushSet, BooleanSupplier stop) throws IOException
    {
        if (!header.columns().equals(flushSet.metadata().regularAndStaticColumns()))
            return false;

        DecoratedKey firstKey = null;
        DecoratedKey lastKey = null;
        long partitions = 0;
        for (Partition partition : flushSet)
        {
            if (stop.getAsBoolean())
            {
                broken = stopped();
                return true;
            }

            DecoratedKey key = partition.partitionKey();
            // A partition with such a key is left out when the partitions are written one by one. What has been
            // collected of the keys until now is collected again then: the estimator of their number takes no
            // harm from that, and the filter is started anew.
            if (key.getKey().remaining() > FBUtilities.MAX_UNSIGNED_SHORT)
            {
                filterWriter.restart();
                return false;
            }

            addKey(key);
            if (firstKey == null)
                firstKey = key;
            lastKey = key;
            ++partitions;
        }
        if (firstKey == null)
            return true;

        metadataCollector.updateClusteringValuesByBoundOrBoundary(ClusteringBound.TOP);
        metadataCollector.updateClusteringValuesByBoundOrBoundary(ClusteringBound.BOTTOM);

        try
        {
            PartitionTriePayloads.Serializers serializers = PartitionTriePayloads.serializers();
            OnDiskDeletionAwareTrieWriter.write(flushSet.trie(),
                                                new ContentCollector(serializers.live(), stop),
                                                new DeletionCollector(serializers.deletions()),
                                                dataWriter,
                                                NODE_WRITER);
        }
        catch (StoppedException e)
        {
            broken = stopped();
            return true;
        }

        first = firstKey;
        last = lastKey;
        lastWrittenKey = lastKey;
        partitionsAppended += partitions;
        return true;
    }

    /// Writes the partitions of the given flush set through a view of them as one trie, which is the data file.
    /// The partitions without content are left out, and what the other components are made of is collected from the
    /// partitions and their rows as the view reads them, as it is from the partitions that are appended.
    private void appendAsTrie(Memtable.FlushablePartitionSet<?> flushSet, BooleanSupplier stop) throws IOException
    {
        FlushedPartitions partitions = new FlushedPartitions(flushSet, stop);
        // The view has markers for rows and complex columns that may turn out to have nothing below them, which are
        // left out as they are from the trie of a memtable. It closes the partitions when its cursor is closed.
        PartitionTriePayloads.Serializers serializers = PartitionTriePayloads.serializers();
        OnDiskDeletionAwareTrieWriter.write(PartitionUpdateTrieView.of(partitions, header.columns()),
                                            serializers.live(),
                                            serializers.deletions(),
                                            dataWriter,
                                            NODE_WRITER,
                                            TrieBackedRow::shouldPreserveContentWithoutChildren);
        partitions.close();
        if (partitions.stopped)
            broken = stopped();
    }

    /// What breaks a writer whose flush was stopped: whatever it has written is not all that it was given.
    private IllegalStateException stopped()
    {
        return new IllegalStateException("The flush into " + descriptor + " was stopped");
    }

    /// The partitions of a flush set that are written, for the view that presents them as a trie
    /// ([PartitionUpdateTrieView]), which reads each to its end before it asks for the next.
    private final class FlushedPartitions implements UnfilteredPartitionIterator
    {
        private final TableMetadata metadata;
        private final Iterator<? extends Partition> partitions;
        private final BooleanSupplier stop;
        /// The partition to return next, if it has been looked for.
        private UnfilteredRowIterator next;
        /// The partition that was returned last, until it is ended.
        private UnfilteredRowIterator current;
        boolean stopped;

        FlushedPartitions(Memtable.FlushablePartitionSet<?> flushSet, BooleanSupplier stop)
        {
            this.metadata = flushSet.metadata();
            this.partitions = flushSet.iterator();
            this.stop = stop;
        }

        @Override
        public TableMetadata metadata()
        {
            return metadata;
        }

        private void endCurrent()
        {
            if (current == null)
                return;
            current.close();
            current = null;
            partitionEnded();
        }

        @Override
        public boolean hasNext()
        {
            if (next != null)
                return true;

            endCurrent();
            while (!stopped && partitions.hasNext())
            {
                if (stop.getAsBoolean())
                {
                    stopped = true;
                    break;
                }

                Partition partition = partitions.next();
                if (partition.isEmpty() || !verifyPartition(partition.partitionKey()))
                    continue;

                next = partition.unfilteredIterator();
                return true;
            }
            return false;
        }

        @Override
        public UnfilteredRowIterator next()
        {
            if (!hasNext())
                throw new NoSuchElementException();

            UnfilteredRowIterator partition = next;
            next = null;
            current = partition;
            partitionStarted(partition.partitionKey(), partition.partitionLevelDeletion());
            collect(partition.staticRow());
            return new Collected(partition);
        }

        @Override
        public void close()
        {
            endCurrent();
            if (next != null)
                next.close();
            next = null;
        }
    }

    /// A partition of a flush set, whose rows and range tombstone markers are collected from as they are read. Its
    /// statistics are given as not collected: the view decides by them whether a partition can have deletions.
    private final class Collected implements WrappingUnfilteredRowIterator
    {
        private final UnfilteredRowIterator partition;

        Collected(UnfilteredRowIterator partition)
        {
            this.partition = partition;
        }

        @Override
        public UnfilteredRowIterator wrapped()
        {
            return partition;
        }

        @Override
        public Unfiltered next()
        {
            Unfiltered unfiltered = partition.next();
            collect(unfiltered);
            return unfiltered;
        }

        @Override
        public EncodingStats stats()
        {
            return EncodingStats.NOT_COLLECTED;
        }
    }

    /// Thrown to stop the writing of a trie that is taken whole.
    private static final class StoppedException extends RuntimeException
    {
        StoppedException()
        {
            super(null, null, false, false);
        }
    }

    /// Serializes the live content of a trie that is written as it is, and collects from it what the writers of the
    /// row formats collect from the rows of a partition. The node writers serialize the content of a node when the
    /// node is complete, i.e. after everything below it, so a row marker follows the cells of its row, and a
    /// partition marker everything of its partition, deletions included.
    ///
    /// The marker at the root of a partition can be any [TrieBackedPartition.PartitionMarker] (the ones of a memtable
    /// hold what it tracks of the partition), and is written as the plain one. The ones of the sections of a
    /// compaction ([PartitionTrieSections.Marker]) give the keys, which are collected from them.
    private final class ContentCollector implements OnDiskTrieWriter.DataSerializer<Object>
    {
        private final OnDiskTrieWriter.DataSerializer<Object> serializer;
        private final boolean isCounterTable = metadata().isCounter();
        private final BooleanSupplier stop;
        /// The size of the data of the partition that is being written, which stands for the size of the partition.
        private long partitionSize;
        /// The cells of the row that is being written. A complex column counts as many columns as it has cells.
        private int cellsInRow;

        /// The number of partitions that the walk is in, i.e. whose markers it has reached and not left: 1 or 0.
        private int partitionsReached;
        /// The rows and cells that a byte of a stored branch stands for, which is what the sstables that such
        /// branches are taken from have on average.
        private final double storedRowsPerByte;
        private final double storedCellsPerByte;
        /// The rows and cells that the branches taken for the partition that is being written are counted as.
        private double storedRows;
        private double storedCells;
        /// The total size of the branches that were taken with whole partitions in them.
        long storedPartitionsSize;

        ContentCollector(OnDiskTrieWriter.DataSerializer<Object> serializer, BooleanSupplier stop)
        {
            this(serializer, stop, 0, 0);
        }

        ContentCollector(OnDiskTrieWriter.DataSerializer<Object> serializer, BooleanSupplier stop, double storedRowsPerByte, double storedCellsPerByte)
        {
            this.serializer = serializer;
            this.stop = stop;
            this.storedRowsPerByte = storedRowsPerByte;
            this.storedCellsPerByte = storedCellsPerByte;
        }

        // The serializer follows the walk of the trie, and must be told all that this is.

        @Override
        public void started()
        {
            serializer.started();
        }

        @Override
        public void reached(Object content)
        {
            if (TrieBackedPartition.isPartitionBoundary(content))
                ++partitionsReached;
            serializer.reached(content);
        }

        @Override
        public void dropped(Object content)
        {
            if (TrieBackedPartition.isPartitionBoundary(content))
            {
                --partitionsReached;
                // Nothing is left of the partition. A source can still have its token, see FilterWriter.
                if (content instanceof PartitionTrieSections.Marker)
                    filterWriter.dropped(((PartitionTrieSections.Marker) content).key().getToken());
            }
            serializer.dropped(content);
        }

        // What is taken in the form that its source stores it in is not serialized here. Its times are within the
        // ones of its source, and it is counted by its size (see collectStored).

        @Override
        public Object storedFormat()
        {
            return serializer.storedFormat();
        }

        @Override
        public boolean hasContext(long[] context, int offset)
        {
            return serializer.hasContext(context, offset);
        }

        @Override
        public Object contextContent(long[] context, int offset)
        {
            return serializer.contextContent(context, offset);
        }

        @Override
        public void storedTaken(OnDiskCursor<?> source, long node, byte[] path, int pathLength, long length)
        {
            if (partitionsReached > 0)
            {
                partitionSize += length;
                storedRows += length * storedRowsPerByte;
                storedCells += length * storedCellsPerByte;
            }
            else
            {
                storedPartitionsSize += length;
                // Whole partitions, whose keys are not seen. A filter of tokens has theirs from the lists of the
                // sources (see FilterWriter).
                if (first == null)
                    firstKeyUnknown = true;
                lastKeyUnknown = true;
                // A branch is taken where the walk is. The children of a node are taken when the walk reaches the
                // node, ahead of the partitions that it finds below the node's other children.
                if (node >= 0)
                    lastKeyBehindTaken = true;
                // A partition with the token that the walk is under can have been dropped, and take the token out,
                // which is then to stay for what is taken here. What is taken where the walk is not under a token
                // yet is all that there is with its tokens, and can be ahead of partitions with lower ones.
                int walkDepth = node >= 0 ? pathLength - 1 : pathLength;
                if (walkDepth >= TokenFilter.TOKEN_END && filterWriter.ofTokens())
                    filterWriter.present(TokenFilter.token(path));
            }
            serializer.storedTaken(source, node, path, pathLength, length);
        }

        @Override
        public void serialize(DataOutputPlus out, Object content) throws IOException
        {
            if (content instanceof CellData)
            {
                CellData<?, ?> cell = (CellData<?, ?>) content;
                metadataCollector.update(cell);
                if (isCounterTable && !cell.isTombstone())
                    metadataCollector.updateHasLegacyCounterShards(hasLegacyShards(cell));
                partitionSize += cell.dataSizeWithoutPath();
                ++cellsInRow;
            }
            else if (content instanceof LivenessInfo)
            {
                LivenessInfo liveness = (LivenessInfo) content;
                metadataCollector.update(liveness);
                metadataCollector.updateColumnSetPerRow(cellsInRow);
                partitionSize += liveness.dataSize();
                cellsInRow = 0;
            }
            else if (TrieBackedPartition.isPartitionBoundary(content))
            {
                if (stop.getAsBoolean())
                    throw new StoppedException();

                --partitionsReached;
                if (content instanceof PartitionTrieSections.Marker)
                    partitionSize += collectKey(((PartitionTrieSections.Marker) content).key());

                if (storedRows > 0)
                {
                    metadataCollector.addUncollected(Math.round(storedRows), Math.round(storedCells));
                    storedRows = 0;
                    storedCells = 0;
                }
                metadataCollector.addPartitionSizeInBytes(partitionSize);
                metadataCollector.addCellPerPartitionCount();
                partitionSize = 0;
                content = TrieBackedPartition.PARTITION_MARKER;
            }
            serializer.serialize(out, content);
        }

        /// Collects the key of a partition whose marker is being written, which is when everything else of the
        /// partition has been. Returns the size of the key.
        private int collectKey(DecoratedKey key)
        {
            if (lastWrittenKey != null && lastWrittenKey.compareTo(key) >= 0)
                throw new AssertionError("Last written key " + lastWrittenKey + " >= current key " + key + " writing into " + getFilename());

            addKey(key);
            if (first == null && !firstKeyUnknown)
                first = key;
            last = key;
            if (!lastKeyBehindTaken)
                lastKeyUnknown = false;
            lastWrittenKey = key;
            ++partitionsAppended;
            return key.getKey().remaining();
        }

        private <V> boolean hasLegacyShards(CellData<V, ?> cell)
        {
            return CounterContext.instance().hasLegacyShards(cell.value(), cell.accessor());
        }
    }

    /// Serializes the deletions of a trie that is written as it is, and collects their times. A deletion is seen
    /// where it starts and where it ends, as a range tombstone is in a partition given as rows.
    private final class DeletionCollector implements OnDiskTrieWriter.DataSerializer<TrieTombstoneMarker>
    {
        private final OnDiskTrieWriter.DataSerializer<TrieTombstoneMarker> serializer;

        DeletionCollector(OnDiskTrieWriter.DataSerializer<TrieTombstoneMarker> serializer)
        {
            this.serializer = serializer;
        }

        @Override
        public void started()
        {
            serializer.started();
        }

        @Override
        public void reached(TrieTombstoneMarker marker)
        {
            serializer.reached(marker);
        }

        @Override
        public void dropped(TrieTombstoneMarker marker)
        {
            serializer.dropped(marker);
        }

        @Override
        public void serialize(DataOutputPlus out, TrieTombstoneMarker marker) throws IOException
        {
            collect(marker.leftDeletion());
            collect(marker.rightDeletion());
            collect(marker.pointDeletion());
            serializer.serialize(out, marker);
        }

        private void collect(TrieTombstoneMarker.Covering deletion)
        {
            if (deletion == null)
                return;
            if (deletion.deletionKind() == TrieTombstoneMarker.Kind.PARTITION)
                metadataCollector.updatePartitionDeletion(deletion);
            else
                metadataCollector.update(deletion);
        }
    }

    // Compaction of tries

    /// Writes the next section of the given partitions of a compaction as the trie of this sstable, on the calling
    /// thread. Nothing can have been appended before, and nothing can be after, unless the section turns out to have
    /// no partition with data, in which case nothing is written.
    ///
    /// The trie must number the columns as the header of this sstable lists them. What the other components are
    /// made of is collected from the trie as it is serialized ([ContentCollector], [DeletionCollector]): the keys
    /// from the markers of the partitions, which the walk leaves in the order of the keys, and the statistics from
    /// the content. The clusterings are not collected, and the sstable is recorded as covering all of them.
    ///
    /// The markers that are left with nothing below them are not written (see [PartitionTrieSections]).
    ///
    /// What the sections present in the form that it is stored in is taken in that form (see
    /// [OnDiskDeletionAwareTrieWriter]), and does not pass through the collectors: see [#collectStored] for what
    /// the statistics are given in its place. Whole partitions are only taken if the sstable has no filter to make
    /// of their keys: none at all, or one of their tokens ([TokenFilter]), which is made of the tokens that the
    /// sstables which they are taken from have kept ([StoredTokens]). If one of these sstables has not, as it was
    /// written when the table had no filter, the walk goes into every partition.
    @Override
    public void append(PartitionTrieSections partitions, PartitionTrieSections.SectionEnd end)
    {
        checkUsable();
        checkState(currentKey == null, "Partition %s has not been ended", currentKey);
        checkState(trieWriting.canWriteWholeTrie(),
                   "A trie can only be written to %s as the whole of its data, and something has already been appended", descriptor);
        if (!header.columns().equals(partitions.columns()))
            throw new IllegalArgumentException("The partitions number their columns by " + partitions.columns() +
                                               ", and " + descriptor + " by " + header.columns());

        // The share of the rows and cells of the sstables whose branches can be taken as they are stored that a
        // branch of them is counted as.
        Collection<SSTableReader> storedSources = partitions.storedSources();
        long storedSourcesSize = 0;
        long storedSourcesRows = 0;
        long storedSourcesCells = 0;
        for (SSTableReader source : storedSources)
        {
            storedSourcesSize += source.uncompressedLength();
            storedSourcesRows += source.getSSTableMetadata().totalRows;
            storedSourcesCells += source.getSSTableMetadata().totalColumnsSet;
        }
        double rowsPerByte = storedSourcesSize > 0 ? (double) storedSourcesRows / storedSourcesSize : 0;
        double cellsPerByte = storedSourcesSize > 0 ? (double) storedSourcesCells / storedSourcesSize : 0;

        // A filter of keys is made of the keys of all partitions, which the ones that are taken whole do not give.
        // One of tokens is made of the tokens that the sources of what can be taken have kept, if all of them have.
        // The first partition of a section is walked, so no token of the section is before its token.
        StoredTokens.Tokens sourceTokens = filterWriter.ofTokens() ? sourceTokens(storedSources, partitions.nextKey().getToken()) : null;
        PartitionTrieSections.SectionEnd sectionEnd = !filterWriter.hasFilter() || sourceTokens != null
                                                      ? end
                                                      : end::endsBefore;

        sectionsBeingWritten = partitions;
        ContentCollector collector;
        try
        {
            filterWriter.startSection(sourceTokens);
            PartitionTriePayloads.Serializers serializers = PartitionTriePayloads.serializers(TrieFormat.storedForm(descriptor.version, header.columns()));
            collector = new ContentCollector(serializers.live(), () -> false, rowsPerByte, cellsPerByte);
            OnDiskDeletionAwareTrieWriter.write(partitions.nextSection(sectionEnd),
                                                collector,
                                                new DeletionCollector(serializers.deletions()),
                                                dataWriter,
                                                NODE_WRITER,
                                                PartitionTrieSections::shouldPreserveLiveWithoutChildren,
                                                PartitionTrieSections::shouldPreserveDeletionWithoutChildren);
            boolean hasStored = partitions.sectionHasStored();
            if (firstKeyUnknown || lastKeyUnknown)
                readUnknownKeys();
            // The tokens of the sources up to the one of the last partition are the ones of this section that
            // have not been told otherwise.
            if (last != null)
                filterWriter.endSection(last.getToken());
            if (hasStored)
            {
                // Different partitions can have one token, so this can be a few less than the partitions taken whole.
                long storedTokens = sourceTokens != null ? Math.max(1, filterWriter.tokens() - partitionsAppended) : -1;
                collectStored(storedSources, storedSourcesSize, collector.storedPartitionsSize, storedTokens, rowsPerByte, cellsPerByte);
            }
        }
        catch (IOException e)
        {
            wholeTrieFailed(e);
            throw new FSWriteError(e, dataWriter.getFile());
        }
        catch (RuntimeException | Error e)
        {
            wholeTrieFailed(e);
            throw e;
        }
        finally
        {
            sectionsBeingWritten = null;
            filterWriter.leaveSection();
            FileUtils.closeQuietly(sourceTokens);
        }

        if (first != null)
        {
            metadataCollector.updateClusteringValuesByBoundOrBoundary(ClusteringBound.TOP);
            metadataCollector.updateClusteringValuesByBoundOrBoundary(ClusteringBound.BOTTOM);
        }
        trieWriting.wholeTrieWritten(first != null);
    }

    /// The tokens of the given sstables from the given one on, which the filter is made of where partitions of these
    /// sstables are taken in the form that they are stored in, without their keys being seen. Null if one of the
    /// sstables has none, as it was written without a filter, or if they cannot be read: whole partitions are then
    /// not taken. (The compaction fails if some of them turn out to be damaged further on, as it does for any other
    /// component. One that is deleted is done without.)
    private StoredTokens.Tokens sourceTokens(Collection<SSTableReader> sources, Token first)
    {
        List<StoredTokens.Source> opened = new ArrayList<>(sources.size());
        StoredTokens.Tokens tokens = null;
        try
        {
            for (SSTableReader source : sources)
            {
                File file = source.descriptor.fileFor(TrieFormat.Components.TOKENS);
                if (!file.exists())
                    return null;
                opened.add(new StoredTokens.Source(file));
            }
            StoredTokens.Tokens union = StoredTokens.Tokens.union(opened);
            union.seek(first.getLongValue());
            tokens = union;
        }
        catch (IOException | CorruptSSTableException | FSReadError e)
        {
            logger.warn("Could not read the tokens of the sources of {}; partitions will not be taken whole", descriptor, e);
        }
        finally
        {
            if (tokens == null)
                opened.forEach(StoredTokens.Source::close);
        }
        return tokens;
    }

    /// Gives the collector of the statistics what stands for the content that was taken in the form that its source
    /// stores it in, which the collector was not given: the bounds of the times of the sstables that it can come
    /// from, whatever of them was taken, and for the partitions that were taken whole, whose size was
    /// `storedPartitionsSize` in all, the share of the rows and cells of these sstables that this size is of
    /// theirs. The partitions are counted by their tokens if the filter has them (`storedPartitionTokens`, which is
    /// negative if not). Otherwise they are the same share of the ones of these sstables, and the estimator of the
    /// number of keys is given all keys of these sstables. (The rows and cells that were taken as parts of
    /// partitions are counted with their partitions.)
    ///
    /// Without a filter of tokens the number of keys can thus be overestimated, by no more than these sstables
    /// have, and the other counts are only as good as the content of these sstables is uniform.
    private void collectStored(Collection<SSTableReader> sources, long sourcesSize, long storedPartitionsSize, long storedPartitionTokens,
                               double rowsPerByte, double cellsPerByte)
    {
        long sourcesKeys = 0;
        for (SSTableReader source : sources)
        {
            metadataCollector.updateBounds(source.getSSTableMetadata());
            sourcesKeys += source.estimatedKeys();
        }
        if (storedPartitionsSize <= 0 || sourcesSize <= 0)
            return;

        long partitions = storedPartitionTokens >= 0
                          ? storedPartitionTokens
                          : Math.max(1, Math.round((double) sourcesKeys * storedPartitionsSize / sourcesSize));
        metadataCollector.addUncollectedPartitions(partitions,
                                                   storedPartitionsSize,
                                                   Math.round(storedPartitionsSize * rowsPerByte),
                                                   Math.round(storedPartitionsSize * cellsPerByte));
        partitionsAppended += partitions;
        if (storedPartitionTokens >= 0)
            return;

        for (SSTableReader source : sources)
        {
            try
            {
                CompactionMetadata metadata = source.getCompactionMetadata().orElse(null);
                if (metadata != null)
                    metadataCollector.mergeCardinality(metadata.cardinalityEstimator);
            }
            catch (IOException e)
            {
                logger.warn("Could not read the key estimator of {}, the keys of {} will be underestimated", source, descriptor, e);
            }
        }
    }

    /// Reads the first and the last key from the data file where they are not known, which is the case when the
    /// partitions at that end were taken in the form that their source stores them in. The trie must be complete.
    private void readUnknownKeys()
    {
        // The root is the last thing written, and nothing can be read before it is in the file.
        dataWriter.sync();
        FileHandle.Builder builder = new FileHandle.Builder(descriptor.fileFor(Components.DATA)).bufferSize(PageAware.PAGE_SIZE);
        dataWriter.updateFileHandle(builder);
        try (FileHandle file = builder.complete())
        {
            DeserializationHelper helper = new DeserializationHelper(metadata(),
                                                                     descriptor.version.correspondingMessagingVersion(),
                                                                     DeserializationHelper.Flag.LOCAL);
            DeletionAwareTrie<Object, TrieTombstoneMarker> trie =
                OnDiskDeletionAwareTrie.open(file.rebuffererFactory(),
                                             PartitionTriePayloads.liveDeserializer(helper, metadata().isCounter()),
                                             PartitionTriePayloads.deletionDeserializer(),
                                             TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                             NODE_WRITER.childOrder(Direction.FORWARD),
                                             file.dataLength());
            if (firstKeyUnknown)
            {
                first = endKey(trie, Direction.FORWARD);
                firstKeyUnknown = false;
            }
            if (lastKeyUnknown)
            {
                last = endKey(trie, Direction.REVERSE);
                lastWrittenKey = last;
                lastKeyUnknown = false;
                lastKeyBehindTaken = false;
            }
        }
    }

    /// The key of the partition that a walk of the given trie in the given direction finds first.
    private DecoratedKey endKey(DeletionAwareTrie<Object, TrieTombstoneMarker> trie, Direction direction)
    {
        IPartitioner partitioner = getPartitioner();
        var keys = new TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<Object, TrieTombstoneMarker, DecoratedKey>(trie, direction, TrieBackedPartition.IS_PARTITION_BOUNDARY)
        {
            @Override
            protected DecoratedKey mapContent(Object content, DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie, byte[] bytes, int byteLength)
            {
                return BufferDecoratedKey.fromByteComparable(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, bytes, 0, byteLength),
                                                             TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                             partitioner);
            }
        };
        try
        {
            if (!keys.hasNext())
                throw new IllegalStateException("No partition in the trie of " + descriptor);
            return keys.next();
        }
        finally
        {
            keys.close();
        }
    }

    // Positions

    @Override
    public long getFilePointer()
    {
        long position = trieWriting.dataPosition();
        if (position > 0)
            return position;

        // Nodes are written when they fill a page, so nothing may have reached the file yet. The users of this take
        // 0 to mean that nothing has been appended, and drop such a writer without completing it.
        boolean nothingAppended = first == null && !firstKeyUnknown && currentKey == null && broken == null;
        if (nothingAppended)
        {
            // The partitions of a section become known to this writer when the walk has left them, which is after
            // the walk has asked about the next one.
            PartitionTrieSections partitions = sectionsBeingWritten;
            nothingAppended = partitions == null || !partitions.sectionHasData();
        }
        return nothingAppended ? 0 : 1;
    }

    @Override
    public long getOnDiskFilePointer()
    {
        // The data file is not compressed.
        return getFilePointer();
    }

    // Completion

    @Override
    protected SSTableWriter.TransactionalProxy txnProxy()
    {
        // In the order of this list, the trie is completed before the data file is, and is stopped before the data
        // file is given up.
        return new TransactionalProxy(() -> FBUtilities.immutableListWithFilteredNulls(trieWriting, filterWriter, dataWriter));
    }

    @Override
    public void openResult(@Nullable StorageHandler storageHandler)
    {
        txnProxy.openResult(storageHandler);
    }

    @Override
    public void openEarly(Consumer<SSTableReader> doWhenReady)
    {
        // Nothing of the trie can be read before its root is written, which is the last thing written.
    }

    @Override
    public SSTableReader openFinalEarly()
    {
        trieWriting.complete();
        dataWriter.sync();
        return openFinal(SSTableReader.OpenReason.EARLY);
    }

    @Override
    protected SSTableReader openFinal(SSTableReader.OpenReason openReason)
    {
        checkState(first != null, "No partition was appended to %s", descriptor);
        checkState(trieWriting.isComplete(), "The trie of %s is not complete", descriptor);

        if (maxDataAge < 0)
            maxDataAge = Clock.Global.currentTimeMillis();

        IFilter filter = null;
        FileHandle dataFile = null;
        try
        {
            // before the metadata are put together: the estimator of the number of keys gets the last tokens with it
            filter = filterWriter.filter().sharedCopy();
            TrieTableReader.Builder builder = unbuildTo(new TrieTableReader.Builder(descriptor), true).setMaxDataAge(maxDataAge)
                                                                                                     .setSerializationHeader(header)
                                                                                                     .setOpenReason(openReason);
            Map<MetadataType, MetadataComponent> finalMetadata = finalizeMetadata();
            builder.setStatsMetadata((StatsMetadata) finalMetadata.get(MetadataType.STATS));
            builder.setCompactionMetadata(Optional.ofNullable((CompactionMetadata) finalMetadata.get(MetadataType.COMPACTION)));

            dataWriter.updateFileHandle(dataFileBuilder);
            dataFile = dataFileBuilder.withMmappedRegionsCache(mmappedRegionsCache).complete();

            return builder.setFirst(first)
                          .setLast(last)
                          .setDataFile(dataFile)
                          .setFilter(filter)
                          .build(owner().orElse(null), true, true);
        }
        catch (RuntimeException | Error ex)
        {
            Throwables.closeNonNullAndAddSuppressed(ex, filter, dataFile);
            // last, as it rethrows some errors (e.g. OutOfMemoryError)
            JVMStabilityInspector.inspectThrowable(ex);
            throw ex;
        }
    }

    /// The writing of the trie by the helper thread, as one of the parts of the sstable writer that are prepared,
    /// committed and aborted together.
    ///
    /// All methods but [#writeTrie] and [#publishPosition] are for the thread that appends to the sstable writer.
    private final class TrieWriting extends Transactional.AbstractTransactional implements Transactional
    {
        private final PartitionPipe pipe = new PartitionPipe(metadata(), header.columns(), this::publishPosition);

        /// The helper thread, null until the first partition is started.
        private Thread thread;
        /// Whether the helper thread has ended, or was never started, so that the data file is this thread's.
        private boolean ended = true;
        private boolean complete;
        /// Whether the trie was written whole by the thread that appends, with nothing for the helper thread to do.
        private boolean wholeTrie;

        /// What stopped the helper thread, if it did not complete the trie.
        private volatile Throwable failure;
        /// The position of the data file when the helper thread last finished a partition.
        private volatile long publishedPosition;

        /// The pipe to push partitions into, with the helper thread at its other end.
        /// Checks that the trie can still be added to, i.e. that the pipe can be used.
        void checkCanAppend()
        {
            checkState(!complete && state() == State.IN_PROGRESS, "The writer of %s is complete or aborted", descriptor);
            checkState(!wholeTrie, "The trie of %s has been written whole, and nothing can be appended to it", descriptor);
        }

        PartitionPipe pipe()
        {
            checkCanAppend();
            if (thread == null)
            {
                ended = false;
                thread = ExecutorFactory.Global.executorFactory().startThread("TrieTableWriter:" + descriptor.baseFile().name(), this::writeTrie);
            }
            return pipe;
        }

        /// Whether a trie can be written whole to the data file by the calling thread: nothing has been appended,
        /// so the helper thread has not been started.
        boolean canWriteWholeTrie()
        {
            return thread == null && !wholeTrie && !complete && state() == State.IN_PROGRESS;
        }

        void wholeTrieWritten(boolean written)
        {
            wholeTrie = written;
        }

        /// Run by the helper thread.
        private void writeTrie()
        {
            try
            {
                // The view has markers for rows and complex columns that may turn out to have nothing below them,
                // which are left out as they are from the trie of a memtable.
                PartitionTriePayloads.Serializers serializers = PartitionTriePayloads.serializers();
                OnDiskDeletionAwareTrieWriter.write(PartitionUpdateTrieView.of(pipe, header.columns()),
                                                    serializers.live(),
                                                    serializers.deletions(),
                                                    dataWriter,
                                                    NODE_WRITER,
                                                    TrieBackedRow::shouldPreserveContentWithoutChildren);
            }
            catch (Throwable t)
            {
                failure = t;
            }
            finally
            {
                // Whatever is pushed from now on is dropped. This is the cursor's to do, but it may not have come to be.
                pipe.close();
            }
        }

        /// Run by the helper thread, between partitions.
        private void publishPosition()
        {
            publishedPosition = dataWriter.position();
        }

        long dataPosition()
        {
            return ended ? dataWriter.position() : publishedPosition;
        }

        boolean isComplete()
        {
            return complete;
        }

        /// Throws what stopped the helper thread, if something has.
        void checkNotFailed()
        {
            Throwable t = failure;
            if (t == null)
                return;
            if (t instanceof PartitionPipe.AbortedException)
                throw new IllegalStateException("The writer of " + descriptor + " has been aborted", t);
            if (t instanceof IOException)
                throw new FSWriteError(t, dataWriter.getFile());
            throw new RuntimeException("Failed to write the trie of " + descriptor, t);
        }

        private void awaitEnd()
        {
            if (!ended)
            {
                Uninterruptibles.joinUninterruptibly(thread);
                ended = true;
            }
        }

        /// Lets the helper thread finish the trie and waits for it. Does nothing if this has been done.
        void complete()
        {
            if (complete)
                return;
            if (broken != null)
                throw new IllegalStateException("The writer of " + descriptor + " cannot be completed", broken);
            checkState(currentKey == null, "Partition %s has not been ended", currentKey);

            if (!ended)
            {
                pipe.end();
                awaitEnd();
            }
            checkNotFailed();
            complete = true;
        }

        @Override
        protected void doPrepare()
        {
            complete();
        }

        @Override
        protected Throwable doCommit(Throwable accumulate)
        {
            return accumulate;
        }

        @Override
        protected Throwable doAbort(Throwable accumulate)
        {
            // The data file must not be touched by anything else before the helper thread is gone.
            try
            {
                if (!ended)
                {
                    pipe.abort();
                    awaitEnd();
                }
            }
            catch (Throwable t)
            {
                accumulate = Throwables.merge(accumulate, t);
            }
            return accumulate;
        }
    }

    /// The bloom filter of the partitions of the sstable, saved when the writer is prepared for commit: one of
    /// their tokens where the format uses such filters (see [TokenFilter]), and of their keys otherwise.
    ///
    /// A filter of tokens is made of tokens that come in their order, and with it the list of these tokens that the
    /// sstable keeps ([StoredTokens]). The partitions that are appended, flushed or walked give theirs in that
    /// order. The ones that a compaction takes from its sources in the form that they are stored in do not: their
    /// tokens are among the ones that the sources have kept, of which the writer of a section of a compaction
    /// takes the ones of its section ([#startSection], [StoredTokens.Section]).
    private final class FilterWriter extends Transactional.AbstractTransactional implements Transactional
    {
        /// The filter if it is one of keys, or what passes everything if the sstable has no filter; null if it is
        /// one of tokens.
        final IFilter keys;
        /// What makes the filter if it is one of tokens.
        private TokenFilter.Builder tokenBuilder;
        private StoredTokens.Writer tokenWriter;
        private final double chance;
        private final boolean failOnMemoryLimit;
        /// The filter of tokens, once it is made.
        private IFilter built;

        /// The tokens of the section of a compaction that is being written, null if no section is or if the filter
        /// is given all of its tokens.
        private StoredTokens.Section section;

        FilterWriter(Builder builder)
        {
            TableMetadata metadata = builder.getTableMetadataRef().getLocal();
            chance = metadata.params.bloomFilterFpChance;
            failOnMemoryLimit = !(builder.getOperationType() == OperationType.FLUSH && BloomFilter.ignoreMemoryLimitOnFlush());
            // The parameters of the table can have changed since the components were chosen.
            if (!builder.getComponents().contains(Components.FILTER) || !FilterComponent.shouldUseBloomFilter(chance))
                keys = FilterFactory.AlwaysPresent;
            else if (TokenFilter.isUsedWith(metadata.partitioner))
            {
                keys = null;
                newTokenBuilder();
            }
            else
                keys = FilterFactory.getFilterForWrite(builder.getKeyCount(), chance, builder.getOperationType(), metadata.partitioner, null);
        }

        private void newTokenBuilder()
        {
            if (components().contains(TrieFormat.Components.TOKENS))
                tokenWriter = new StoredTokens.Writer(descriptor.fileFor(TrieFormat.Components.TOKENS));
            tokenBuilder = new TokenFilter.Builder(chance, failOnMemoryLimit, this::lane);
        }

        /// Takes the tokens of a lane of the filter, which are the next tokens of the sstable in their order: the
        /// estimator of the number of keys is given them, a lane at a time, and they are written down.
        private void lane(long[] lane, int count) throws IOException
        {
            for (int i = 0; i < count; ++i)
                metadataCollector.addKeyHash(TokenFilter.estimatorHash(lane[i]));
            if (tokenWriter != null)
                tokenWriter.lane(lane, count);
        }

        /// Whether the sstable has a filter.
        boolean hasFilter()
        {
            return keys != FilterFactory.AlwaysPresent;
        }

        /// Whether the filter is one of tokens.
        boolean ofTokens()
        {
            return keys == null;
        }

        /// The number of different tokens that a filter of tokens has been given.
        long tokens()
        {
            return tokenBuilder.tokens();
        }

        private FSWriteError failed(IOException e)
        {
            return new FSWriteError(e, descriptor.fileFor(TrieFormat.Components.TOKENS));
        }

        /// Gives a filter of tokens the token of something that the sstable has, which must be no less than any that
        /// it was given before.
        void present(long token)
        {
            try
            {
                if (section != null)
                    section.present(token);
                else
                    tokenBuilder.add(token);
            }
            catch (IOException e)
            {
                throw failed(e);
            }
        }

        /// Tells that nothing was left of a partition with the given token that was walked. Without sources to
        /// take tokens from this does nothing: the token was not given.
        void dropped(Token token)
        {
            if (section == null)
                return;
            try
            {
                section.dropped(token.getLongValue());
            }
            catch (IOException e)
            {
                throw failed(e);
            }
        }

        /// Starts a section of a compaction whose partitions can be taken from sources with the given tokens, the
        /// first of which is no less than the one of the first partition of the section. Null if whole partitions
        /// are not taken, or no tokens are needed for them.
        void startSection(StoredTokens.Tokens sourceTokens)
        {
            section = sourceTokens != null ? new StoredTokens.Section(sourceTokens, tokenBuilder) : null;
        }

        /// Ends the section: the tokens of the sources up to the given one, which is the one of the last partition
        /// of the section, are its tokens, but for the ones that were dropped.
        void endSection(Token last)
        {
            if (section == null)
                return;
            try
            {
                section.end(last.getLongValue());
            }
            catch (IOException e)
            {
                throw failed(e);
            }
        }

        /// Lets go of the tokens of the sources, whether or not the section was ended: it is not if nothing is left
        /// of any of its partitions, and then has no tokens.
        void leaveSection()
        {
            section = null;
        }

        /// Forgets the tokens that a filter of tokens was given, which are to be given again from the first.
        void restart()
        {
            if (!ofTokens())
                return;
            try
            {
                tokenBuilder.close();
                if (tokenWriter != null)
                    tokenWriter.restart();
                tokenWriter = null;
                newTokenBuilder();
            }
            catch (IOException e)
            {
                throw failed(e);
            }
        }

        /// The filter of the sstable, after which it can be given nothing more.
        IFilter filter()
        {
            if (keys != null)
                return keys;
            if (built != null)
                return built;
            try
            {
                built = tokenBuilder.build();
                if (built == null)
                {
                    logger.error("Failed to create the bloom filter of {} with {} tokens: ({}) - " +
                                 "continuing but this will have severe performance implications. Consider increasing FP chance " +
                                 "(bloom_filter_fp_chance) or increasing system ram space or " +
                                 "lowering number of sstables through compaction",
                                 descriptor, tokenBuilder.tokens(), tokenBuilder.failure().getMessage());
                    FilterFactory.metrics.incrementOOMError();
                    built = FilterFactory.AlwaysPresent;
                }
                return built;
            }
            catch (IOException e)
            {
                throw failed(e);
            }
        }

        @Override
        protected void doPrepare()
        {
            IFilter filter = filter();
            try
            {
                if (tokenWriter != null)
                    tokenWriter.finish();
            }
            catch (IOException e)
            {
                throw failed(e);
            }

            if (!components().contains(Components.FILTER))
                return;
            try
            {
                FilterComponent.save(filter, descriptor, true);
            }
            catch (IOException ex)
            {
                throw new FSWriteError(ex, descriptor.fileFor(Components.FILTER));
            }
        }

        @Override
        protected Throwable doCommit(Throwable accumulate)
        {
            return accumulate;
        }

        @Override
        protected Throwable doAbort(Throwable accumulate)
        {
            return accumulate;
        }

        @Override
        protected Throwable doPostCleanup(Throwable accumulate)
        {
            if (tokenBuilder != null)
                tokenBuilder.close();
            if (tokenWriter != null)
                tokenWriter.close();
            if (keys != null)
                accumulate = keys.close(accumulate);
            if (built != null)
                accumulate = built.close(accumulate);
            return accumulate;
        }
    }

    public static class Builder extends SSTableWriter.Builder<TrieTableWriter, Builder>
    {
        private MmappedRegionsCache mmappedRegionsCache;
        private OperationType operationType;

        public Builder(Descriptor descriptor)
        {
            super(descriptor);
        }

        /// The components of an sstable of this format: the data file is never compressed, whatever the parameters
        /// of the table are.
        @Override
        public Builder addDefaultComponents(Collection<Index.Group> indexGroups)
        {
            super.addDefaultComponents(indexGroups);

            Set<Component> components = new HashSet<>(getComponents());
            if (components.remove(Components.COMPRESSION_INFO))
                components.add(Components.CRC);
            TableMetadata metadata = getTableMetadataRef().getLocal();
            if (FilterComponent.shouldUseBloomFilter(metadata.params.bloomFilterFpChance))
            {
                components.add(Components.FILTER);
                // What the filter is made of, for the compactions of the sstable to make theirs of.
                if (TokenFilter.isUsedWith(metadata.partitioner))
                    components.add(TrieFormat.Components.TOKENS);
            }
            return setComponents(components);
        }

        // The following getters can only be used while the writer is being constructed, i.e. during buildInternal.

        @Override
        public MmappedRegionsCache getMmappedRegionsCache()
        {
            checkState(mmappedRegionsCache != null, "The requested resource has not been initialized yet.");
            return mmappedRegionsCache;
        }

        OperationType getOperationType()
        {
            checkState(operationType != null, "The requested resource has not been initialized yet.");
            return operationType;
        }

        SequentialWriter openDataWriter()
        {
            return DataComponent.buildUncompressedWriter(descriptor, getIOOptions().writerOptions);
        }

        @Override
        protected TrieTableWriter buildInternal(LifecycleNewTracker lifecycleNewTracker, Owner owner)
        {
            try
            {
                this.mmappedRegionsCache = new MmappedRegionsCache();
                this.operationType = lifecycleNewTracker.opType();

                return new TrieTableWriter(this, lifecycleNewTracker, owner);
            }
            catch (RuntimeException | Error ex)
            {
                Throwables.closeNonNullAndAddSuppressed(ex, mmappedRegionsCache);
                throw ex;
            }
            finally
            {
                mmappedRegionsCache = null;
                operationType = null;
            }
        }
    }
}
