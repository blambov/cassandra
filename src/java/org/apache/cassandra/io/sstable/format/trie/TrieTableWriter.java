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
import java.util.Collection;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import javax.annotation.Nullable;

import com.google.common.util.concurrent.Uninterruptibles;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ExecutorFactory;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.partitions.PartitionUpdateTrieView;
import org.apache.cassandra.db.partitions.TriePartitionUpdateSerializer;
import org.apache.cassandra.db.rows.RangeTombstoneBoundMarker;
import org.apache.cassandra.db.rows.RangeTombstoneBoundaryMarker;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrieWriter;
import org.apache.cassandra.db.tries.OnDiskNodeWriter;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.sstable.AbstractRowIndexEntry;
import org.apache.cassandra.io.sstable.Component;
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
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.MmappedRegionsCache;
import org.apache.cassandra.io.util.SequentialWriter;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.FilterFactory;
import org.apache.cassandra.utils.IFilter;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.concurrent.Transactional;

import static com.google.common.base.Preconditions.checkNotNull;
import static com.google.common.base.Preconditions.checkState;

/// Writes an sstable of the trie format (see [TrieFormat]) from the partitions it is given through the interfaces of
/// [SSTableWriter], whole ([#append]) or piece by piece ([#startPartition], [#addUnfiltered], [#endPartition]). This is
/// all that flushes, compactions and the other writers of sstables use, so they write this format like any other.
///
/// ### How the trie gets written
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
/// writers of the row formats do: the statistics, the bloom filter, and the first and last key.
///
/// Like the other writers, this one is used by one thread at a time, which need not always be the same (a flush
/// appends and completes on different threads), with the hand-over between them made visible by their users.
///
/// ### What is written
///
/// The trie numbers the columns by their position among the columns of the serialization header of the sstable, and
/// has the payloads of a serialized partition update ([TriePartitionUpdateSerializer]), encoded with the same header.
/// Nothing follows it in the data file, so its root is at the end of the file. The data file is not compressed,
/// whatever the parameters of the table are, and has the checksums of an uncompressed data file of the other formats.
///
/// ### Positions
///
/// Nodes are written when enough of them have been collected to fill a page, so the data file lags behind what has
/// been appended, and nothing of it relates to a partition in particular. [#getFilePointer] reports how far the file
/// had got when the helper thread last finished a partition, and never 0 once a partition has been appended, as
/// that is how its users tell a writer that has nothing; the size recorded for a partition in the statistics is the
/// size of its data, and the index entries returned have a position that means nothing.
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
    /// Set when the writer was asked to take back what it cannot, which leaves it unusable.
    private UnsupportedOperationException broken;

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

        if (!verifyPartition(key))
            return false;

        trieWriting.pipe().startPartition(key, partitionLevelDeletion);
        metadataCollector.updatePartitionDeletion(partitionLevelDeletion);

        currentKey = key;
        currentPartitionSize = key.getKey().remaining();
        return true;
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

        // What follows is what the writers of the row formats collect as they write a partition.
        if (unfiltered.isRow())
        {
            Row row = (Row) unfiltered;
            if (row.isStatic())
            {
                // An empty static row is how the row formats are told that a partition has none.
                if (row.isEmpty())
                    return;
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

        trieWriting.pipe().add(unfiltered);
    }

    @Override
    public AbstractRowIndexEntry endPartition()
    {
        checkUsable();
        DecoratedKey key = currentKey;
        checkState(key != null, "No partition has been started");

        trieWriting.pipe().endPartition();
        currentKey = null;
        ++partitionsAppended;

        // The size of a partition in the trie is not known. The size of its data stands for it.
        metadataCollector.addPartitionSizeInBytes(currentPartitionSize);
        metadataCollector.addKey(key.getKey());
        metadataCollector.addCellPerPartitionCount();
        filterWriter.bf.add(key);

        lastWrittenKey = key;
        last = key;
        if (first == null)
            first = key;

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

        broken = new UnsupportedOperationException("What has been appended to a trie sstable cannot be taken back: " + descriptor);
        throw broken;
    }

    // Positions

    @Override
    public long getFilePointer()
    {
        long position = trieWriting.dataPosition();
        // Nodes are written when they fill a page, so nothing may have reached the file yet. The users of this take
        // 0 to mean that nothing has been appended, and drop such a writer without completing it.
        boolean nothingAppended = first == null && currentKey == null && broken == null;
        return position > 0 || nothingAppended ? position : 1;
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
            TrieTableReader.Builder builder = unbuildTo(new TrieTableReader.Builder(descriptor), true).setMaxDataAge(maxDataAge)
                                                                                                     .setSerializationHeader(header)
                                                                                                     .setOpenReason(openReason);
            Map<MetadataType, MetadataComponent> finalMetadata = finalizeMetadata();
            builder.setStatsMetadata((StatsMetadata) finalMetadata.get(MetadataType.STATS));
            builder.setCompactionMetadata(Optional.ofNullable((CompactionMetadata) finalMetadata.get(MetadataType.COMPACTION)));

            dataWriter.updateFileHandle(dataFileBuilder);
            dataFile = dataFileBuilder.withMmappedRegionsCache(mmappedRegionsCache).complete();
            filter = filterWriter.bf.sharedCopy();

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

        /// What stopped the helper thread, if it did not complete the trie.
        private volatile Throwable failure;
        /// The position of the data file when the helper thread last finished a partition.
        private volatile long publishedPosition;

        /// The pipe to push partitions into, with the helper thread at its other end.
        PartitionPipe pipe()
        {
            checkState(!complete && state() == State.IN_PROGRESS, "The writer of %s is complete or aborted", descriptor);
            if (thread == null)
            {
                ended = false;
                thread = ExecutorFactory.Global.executorFactory().startThread("TrieTableWriter:" + descriptor.baseFile().name(), this::writeTrie);
            }
            return pipe;
        }

        /// Run by the helper thread.
        private void writeTrie()
        {
            try
            {
                // The view has markers for rows and complex columns that may turn out to have nothing below them,
                // which are left out as they are from the trie of a memtable.
                OnDiskDeletionAwareTrieWriter.write(PartitionUpdateTrieView.of(pipe, header.columns()),
                                                    TriePartitionUpdateSerializer.contentSerializer(header),
                                                    TriePartitionUpdateSerializer.markerSerializer(header),
                                                    dataWriter,
                                                    OnDiskNodeWriter.Type.PAGE_AWARE,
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

    /// The bloom filter of the keys of the sstable, saved when the writer is prepared for commit.
    private static class FilterWriter extends Transactional.AbstractTransactional implements Transactional
    {
        private final Descriptor descriptor;
        private final Set<Component> components;
        final IFilter bf;

        FilterWriter(Builder builder)
        {
            this.descriptor = builder.descriptor;
            this.components = builder.getComponents();
            this.bf = FilterFactory.getFilterForWrite(builder.getKeyCount(),
                                                      builder.getTableMetadataRef().getLocal().params.bloomFilterFpChance,
                                                      builder.getOperationType());
        }

        @Override
        protected void doPrepare()
        {
            if (!components.contains(Components.FILTER))
                return;
            try
            {
                FilterComponent.save(bf, descriptor, true);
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
            return bf.close(accumulate);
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
            if (FilterComponent.shouldUseBloomFilter(getTableMetadataRef().getLocal().params.bloomFilterFpChance))
                components.add(Components.FILTER);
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
