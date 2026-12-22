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

package org.apache.cassandra.db.memtable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Throwables;
import com.google.common.collect.Iterators;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.DiskBoundaries;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.db.commitlog.IntervalSet;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.partitions.Partition;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.FSDiskFullWriteError;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableMultiWriter;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.metrics.TableMetrics;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.utils.Throwables.maybeFail;

public class Flushing
{
    private static final Logger logger = LoggerFactory.getLogger(Flushing.class);

    private Flushing() // prevent instantiation
    {
    }

    public static List<FlushRunnable> flushRunnables(ColumnFamilyStore cfs,
                                                     Memtable memtable,
                                                     LifecycleTransaction txn)
    {
        LifecycleTransaction ongoingFlushTransaction = memtable.setFlushTransaction(txn);
        Preconditions.checkState(ongoingFlushTransaction == null,
                                 "Attempted to flush Memtable more than once on %s.%s",
                                 cfs.keyspace.getName(),
                                 cfs.name);

        DiskBoundaries diskBoundaries = cfs.getDiskBoundaries();
        List<Token> boundaries = diskBoundaries.getPositions();
        List<Directories.DataDirectory> locations = diskBoundaries.directories;
        return flushRunnables(cfs, memtable, boundaries, locations, txn);
    }

    @VisibleForTesting
    static List<FlushRunnable> flushRunnables(ColumnFamilyStore cfs,
                                              Memtable memtable,
                                              List<Token> boundaries,
                                              List<Directories.DataDirectory> locations,
                                              LifecycleTransaction txn)
    {
        if (boundaries == null)
        {
            FlushRunnable runnable = flushRunnable(cfs, memtable, null, null, txn, null);
            return Collections.singletonList(runnable);
        }

        List<FlushRunnable> runnables = new ArrayList<>(boundaries.size());
        PartitionPosition rangeStart = boundaries.get(0).getPartitioner().getMinimumToken().minKeyBound();
        try
        {
            for (int i = 0; i < boundaries.size(); i++)
            {
                PartitionPosition t = boundaries.get(i).maxKeyBound();
                FlushRunnable runnable = flushRunnable(cfs, memtable, rangeStart, t, txn, locations.get(i));

                runnables.add(runnable);
                rangeStart = t;
            }
            return runnables;
        }
        catch (Throwable e)
        {
            throw Throwables.propagate(abortRunnables(runnables, e));
        }
    }

    static FlushRunnable flushRunnable(ColumnFamilyStore cfs,
                                       Memtable memtable,
                                       PartitionPosition from,
                                       PartitionPosition to,
                                       LifecycleTransaction txn,
                                       Directories.DataDirectory flushLocation)
    {
        Memtable.FlushablePartitionSet<?> flushSet = memtable.getFlushSet(from, to);
        SSTableFormat<?, ?> format = DatabaseDescriptor.getSelectedSSTableFormat();
        long estimatedSize = format.getWriterFactory().estimateSize(flushSet);

        Descriptor descriptor;
        if (flushLocation == null)
        {
            descriptor = cfs.newSSTableDescriptor(cfs.getDirectories().getWriteableLocationAsFile(estimatedSize), format);
        }
        else
        {
            // exclude directory if its total writeSize does not fit to data directory
            if (flushLocation.getAvailableSpace() < estimatedSize)
                throw new FSDiskFullWriteError(cfs.metadata.keyspace, estimatedSize);

            descriptor = cfs.newSSTableDescriptor(cfs.getDirectories().getLocationForDisk(flushLocation), format);
        }

        // The format makes the writer: it may have its own way of writing what a memtable holds.
        SSTableMultiWriter writer = format.getWriterFactory().createFlushWriter(cfs, flushSet, txn, descriptor);

        return new FlushRunnable(flushSet, writer, cfs.metric, true);
    }

    /**
     * Appends the partitions of the given flush set to a writer one by one, leaving out the ones without content,
     * until there are no more or {@code stop} says to stop. This is how a memtable is flushed unless the writer has
     * another way of taking its content (see {@link SSTableMultiWriter#append(Memtable.FlushablePartitionSet, BooleanSupplier)}).
     */
    public static void appendPartitions(Memtable.FlushablePartitionSet<?> flushSet,
                                        Consumer<UnfilteredRowIterator> writer,
                                        BooleanSupplier stop)
    {
        // (we can't clear out the map as-we-go to free up memory,
        //  since the memtable is being used for queries in the "pending flush" category)
        for (Partition partition : flushSet)
        {
            if (stop.getAsBoolean())
                break;

            if (!partition.isEmpty())
            {
                try (UnfilteredRowIterator iter = partition.unfilteredIterator())
                {
                    writer.accept(iter);
                }
            }
        }
    }

    public static Throwable abortRunnables(List<FlushRunnable> runnables, Throwable t)
    {
        if (runnables != null)
            for (FlushRunnable runnable : runnables)
                t = runnable.abort(t);
        return t;
    }

    /**
     * The valid states for {@link FlushRunnable} writers. The thread writing the contents
     * will transition from IDLE -> RUNNING and back to IDLE when finished using the writer
     * or from ABORTING -> ABORTED if another thread has transitioned from RUNNING -> ABORTING.
     * We can also transition directly from IDLE -> ABORTED. Whichever threads transitions
     * to ABORTED is responsible to abort the writer.
     */
    @VisibleForTesting
    enum FlushRunnableWriterState
    {
        IDLE, // the runnable is idle, either not yet started or completed but with the writer waiting to be committed
        RUNNING, // the runnable is executing, therefore the writer cannot be aborted or else a SEGV may ensue
        ABORTING, // an abort request has been issued, this only happens if abort() is called whilst RUNNING
        ABORTED  // the writer has been aborted, no resources will be leaked
    }

    public static class FlushRunnable implements Callable<SSTableMultiWriter>
    {
        private final Memtable.FlushablePartitionSet<?> toFlush;

        private final SSTableMultiWriter writer;
        private final TableMetrics metrics;
        private final boolean logCompletion;
        private final AtomicReference<FlushRunnableWriterState> state;

        public FlushRunnable(Memtable.FlushablePartitionSet<?> flushSet,
                             SSTableMultiWriter writer,
                             TableMetrics metrics,
                             boolean logCompletion)
        {
            // Each batchlog partition is a separate entry in the log. And for an entry, we only do 2
            // operations: 1) we insert the entry and 2) we delete it. Further, BL data is strictly local,
            // we don't need to preserve tombstones for repair. So if both operation are in this
            // memtable (which will almost always be the case if there is no ongoing failure), we can
            // just skip the entry (CASSANDRA-4667).
            this.toFlush = flushSet.metadata() == SystemKeyspace.Batches ? new BatchlogFlushSet(flushSet) : flushSet;
            this.writer = writer;
            this.metrics = metrics;
            this.logCompletion = logCompletion;
            this.state = new AtomicReference<>(FlushRunnableWriterState.IDLE);
        }

        private void writeSortedContents()
        {
            if (!state.compareAndSet(FlushRunnableWriterState.IDLE, FlushRunnableWriterState.RUNNING))
            {
                logger.debug("Failed to write {}, flushed range = ({}, {}], state: {}",
                             toFlush.memtable().toString(), toFlush.from(), toFlush.to(), state);
                return;
            }

            long before = Clock.Global.nanoTime();
            logger.debug("Writing {}, flushed range = ({}, {}], state: {}",
                         toFlush.memtable().toString(), toFlush.from(), toFlush.to(), state);

            try
            {
                writer.append(toFlush, () -> state.get() == FlushRunnableWriterState.ABORTING);
            }
            finally
            {
                while (true)
                {
                    if (state.compareAndSet(FlushRunnableWriterState.RUNNING, FlushRunnableWriterState.IDLE))
                    {
                        if (logCompletion)
                        {
                            long bytesFlushed = writer.getBytesWritten();
                            long segmentCount = writer.getSegmentCount();
                            logger.debug("Completed flushing {} ({}/{} files) for commitlog position {}",
                                         writer.getFilename(),
                                         FBUtilities.prettyPrintMemory(bytesFlushed),
                                         segmentCount,
                                         toFlush.memtable().getFinalCommitLogUpperBound());
                            // Update the metrics
                            metrics.incBytesFlushed(toFlush.memtable().getLiveDataSize(), bytesFlushed, Clock.Global.nanoTime() - before);
                            metrics.flushSegmentCount.update(segmentCount);
                        }

                        break;
                    }
                    else if (state.compareAndSet(FlushRunnableWriterState.ABORTING, FlushRunnableWriterState.ABORTED))
                    {
                        logger.debug("Flushing of {} aborted", writer.getFilename());
                        maybeFail(writer.abort(null));
                        break;
                    }
                }
            }
        }

        @Override
        public SSTableMultiWriter call()
        {
            writeSortedContents();
            return writer;
            // We don't close the writer on error as the caller aborts all runnables if one happens.
        }

        @Override
        public String toString()
        {
            return "Flush " + toFlush.metadata().keyspace + '.' + toFlush.metadata().name;
        }

        public Throwable abort(Throwable throwable)
        {
            while (true)
            {
                if (state.compareAndSet(FlushRunnableWriterState.IDLE, FlushRunnableWriterState.ABORTED))
                {
                    logger.debug("Flushing of {} aborted", writer.getFilename());
                    return writer.abort(throwable);
                }
                else if (state.compareAndSet(FlushRunnableWriterState.RUNNING, FlushRunnableWriterState.ABORTING))
                {
                    // thread currently executing writeSortedContents() will take care of aborting and throw any exceptions
                    return throwable;
                }
            }
        }

        @VisibleForTesting
        FlushRunnableWriterState state()
        {
            return state.get();
        }
    }

    /**
     * Creates the writer that the given flush set is flushed with, starting with an sstable of the given descriptor,
     * whose sstables list the columns that the set has data for in their headers. This is what the formats give for
     * {@link SSTableFormat.SSTableWriterFactory#createFlushWriter} unless they have their own.
     */
    public static SSTableMultiWriter createFlushWriter(ColumnFamilyStore cfs,
                                                       Memtable.FlushablePartitionSet<?> flushSet,
                                                       LifecycleTransaction txn,
                                                       Descriptor descriptor)
    {
        return createFlushWriter(cfs, flushSet, txn, descriptor, flushSet.columns());
    }

    /**
     * Creates the writer that the given flush set is flushed with, starting with an sstable of the given descriptor,
     * whose sstables list the given columns in their headers. The compaction strategy of the table makes it, and
     * decides how what is flushed is split into sstables.
     */
    public static SSTableMultiWriter createFlushWriter(ColumnFamilyStore cfs,
                                                       Memtable.FlushablePartitionSet<?> flushSet,
                                                       LifecycleTransaction txn,
                                                       Descriptor descriptor,
                                                       RegularAndStaticColumns headerColumns)
    {
        return cfs.createSSTableMultiWriter(descriptor,
                                            flushSet.partitionCount(),
                                            ActiveRepairService.UNREPAIRED_SSTABLE,
                                            ActiveRepairService.NO_PENDING_REPAIR,
                                            false,
                                            new IntervalSet<>(flushSet.commitLogLowerBound(),
                                                              flushSet.commitLogUpperBound()),
                                            new SerializationHeader(true,
                                                                    flushSet.metadata(),
                                                                    headerColumns,
                                                                    flushSet.encodingStats()),
                                            txn);
    }

    /**
     * The flush set of the batchlog table without the entries that are not worth writing (see
     * {@link FlushRunnable}). As these are left out one by one as the partitions are iterated, the set does not give
     * its content in any other form.
     */
    private static final class BatchlogFlushSet implements Memtable.FlushablePartitionSet<Partition>
    {
        private final Memtable.FlushablePartitionSet<?> all;

        BatchlogFlushSet(Memtable.FlushablePartitionSet<?> all)
        {
            this.all = all;
        }

        @Override
        public Iterator<Partition> iterator()
        {
            return Iterators.filter(Iterators.<Partition>unmodifiableIterator(all.iterator()),
                                    partition -> partition.partitionLevelDeletion().isLive() || !partition.hasRows());
        }

        @Override
        public Memtable.FlushablePartitionSet<?> subset(PartitionPosition from, PartitionPosition to)
        {
            return new BatchlogFlushSet(all.subset(from, to));
        }

        @Override
        public Memtable memtable()
        {
            return all.memtable();
        }

        @Override
        public PartitionPosition from()
        {
            return all.from();
        }

        @Override
        public PartitionPosition to()
        {
            return all.to();
        }

        @Override
        public CommitLogPosition commitLogLowerBound()
        {
            return all.commitLogLowerBound();
        }

        @Override
        public CommitLogPosition commitLogUpperBound()
        {
            return all.commitLogUpperBound();
        }

        @Override
        public RegularAndStaticColumns columns()
        {
            return all.columns();
        }

        @Override
        public EncodingStats encodingStats()
        {
            return all.encodingStats();
        }

        @Override
        public TableMetadata metadata()
        {
            return all.metadata();
        }

        @Override
        public long partitionCount()
        {
            return all.partitionCount();
        }

        @Override
        public boolean isEmpty()
        {
            return all.isEmpty();
        }

        @Override
        public long partitionKeysSize()
        {
            return all.partitionKeysSize();
        }

        @Override
        public long dataSize()
        {
            return all.dataSize();
        }
    }
}
