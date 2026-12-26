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

package org.apache.cassandra.db.compaction.writers;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Set;

import org.apache.cassandra.utils.Throwables;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.DiskBoundaries;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.compaction.CompactionRealm;
import org.apache.cassandra.db.compaction.CompactionTask;
import org.apache.cassandra.db.lifecycle.ILifecycleTransaction;
import org.apache.cassandra.db.partitions.PartitionTrieSections;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.io.sstable.AbstractRowIndexEntry;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableRewriter;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;
import org.apache.cassandra.utils.concurrent.Transactional;

/**
 * Class that abstracts away the actual writing of files to make it possible to use CompactionTask for more
 * use cases.
 */
public abstract class CompactionAwareWriter extends Transactional.AbstractTransactional implements Transactional, SSTableDataSink
{
    protected static final Logger logger = LoggerFactory.getLogger(CompactionAwareWriter.class);

    protected final CompactionRealm realm;
    protected final Directories directories;
    protected final Set<SSTableReader> nonExpiredSSTables;
    protected final long estimatedTotalKeys;
    protected final long maxAge;
    protected final long minRepairedAt;
    protected final TimeUUID pendingRepair;
    protected final boolean isTransient;

    protected final SSTableRewriter sstableWriter;
    protected final ILifecycleTransaction txn;
    private final List<Directories.DataDirectory> locations;
    private final List<Token> diskBoundaries;
    private int locationIndex;
    protected Directories.DataDirectory currentDirectory;

    /// Set while the current sstable writer is in the middle of writing a section of a trie, when it cannot be
    /// switched: a switch that is decided is then left for when the section has been written.
    private boolean deferSwitch;
    private boolean switchDeferred;
    private Token deferredSwitchToken;

    protected CompactionAwareWriter(CompactionRealm realm,
                                    Directories directories,
                                    ILifecycleTransaction txn,
                                    Set<SSTableReader> nonExpiredSSTables,
                                    boolean keepOriginals)
    {
        this(realm, directories, txn, nonExpiredSSTables, keepOriginals, true);
    }

    protected CompactionAwareWriter(CompactionRealm realm,
                                    Directories directories,
                                    ILifecycleTransaction txn,
                                    Set<SSTableReader> nonExpiredSSTables,
                                    boolean keepOriginals,
                                    boolean earlyOpenAllowed)
    {
        this.realm = realm;
        this.directories = directories;
        this.nonExpiredSSTables = nonExpiredSSTables;
        this.txn = txn;

        estimatedTotalKeys = SSTableReader.getApproximateKeyCount(nonExpiredSSTables);
        maxAge = CompactionTask.getMaxDataAge(nonExpiredSSTables);
        sstableWriter = SSTableRewriter.construct(realm, txn, keepOriginals, maxAge, earlyOpenAllowed);
        minRepairedAt = CompactionTask.getMinRepairedAt(nonExpiredSSTables);
        pendingRepair = CompactionTask.getPendingRepair(nonExpiredSSTables);
        isTransient = CompactionTask.getIsTransient(nonExpiredSSTables);
        DiskBoundaries db = realm.getDiskBoundaries();
        diskBoundaries = db.getPositions();
        locations = db.directories;
        locationIndex = -1;
    }

    @Override
    protected Throwable doAbort(Throwable accumulate)
    {
        return sstableWriter.abort(accumulate);
    }

    @Override
    protected Throwable doCommit(Throwable accumulate)
    {
        return sstableWriter.commit(accumulate);
    }

    @Override
    protected void doPrepare()
    {
        sstableWriter.prepareToCommit();
    }

    /**
     * we are done, return the finished sstables so that the caller can mark the old ones as compacted
     * @return all the written sstables sstables
     */
    @Override
    public Collection<SSTableReader> finish()
    {
        super.finish();
        return sstableWriter.finished();
    }

    /**
     * estimated number of keys we should write
     */
    public long estimatedKeys()
    {
        return estimatedTotalKeys;
    }

    /**
     * Writes a partition in an implementation specific way
     *
     * @param partition the partition to append
     * @return true if the partition was written, false otherwise
     */
    public AbstractRowIndexEntry append(UnfilteredRowIterator partition)
    {
        maybeSwitchWriter(partition.partitionKey());
        return appendWithoutSwitchingWriters(partition);
    }

    /**
     * Writes partitions that are given as tries, each sstable taking a section of them that is its trie: the first
     * writer is chosen for the first partition, and a section ends before the partition for which the writer is
     * switched as it would be if the partitions were appended one by one. The switch is decided when the walk of the
     * section gets to the partition, which is before the preceding partitions have reached the data file, by the
     * same methods and with the current sstable writer reporting what it can at that point.
     * <p>
     * This requires sstable writers that can take partitions in this form, see
     * {@link SSTableWriter#append(PartitionTrieSections, PartitionTrieSections.SectionEnd)}.
     */
    public void append(PartitionTrieSections partitions)
    {
        if (partitions.hasNext())
            maybeSwitchWriter(partitions.nextKey());

        // Every section after the first starts with the key that the writer has been switched for.
        while (partitions.hasNext())
        {
            deferSwitch = true;
            try
            {
                sstableWriter.currentWriter().append(partitions, sectionEnd);
            }
            finally
            {
                deferSwitch = false;
            }

            if (switchDeferred)
            {
                // Nothing that the making of an sstable writer depends on has changed since the switch was decided.
                switchDeferred = false;
                sstableWriter.switchWriter(sstableWriter(currentDirectory, deferredSwitchToken));
            }
        }
    }

    /**
     * Where the sections of partitions that are given as tries end: before the keys that the writer is switched for.
     * The partitions that it cannot be switched for need not be shown to this, see {@link #maySwitchWriterAmong}.
     */
    private final PartitionTrieSections.SectionEnd sectionEnd = new PartitionTrieSections.SectionEnd()
    {
        @Override
        public boolean endsBefore(DecoratedKey key)
        {
            return switchesWriterDeferred(key);
        }

        @Override
        public boolean needsPartitionsUnder(byte[] keyPrefix, int length)
        {
            return maySwitchWriterAmong(keyPrefix, length);
        }
    };

    /**
     * Whether the writer may have to be switched for one of the keys whose byte-comparable form (in the version of
     * the tries of partitions) begins with the first {@code length} bytes of {@code keyPrefix}. False only if
     * {@link #maybeSwitchWriter} is certain to do nothing for all of them, whichever of them it is given and in
     * whatever state the current sstable writer is.
     */
    protected boolean maySwitchWriterAmong(byte[] keyPrefix, int length)
    {
        // The first writer is yet to be made.
        if (locationIndex < 0)
            return true;
        // The location changes for the tokens that are not before the current boundary.
        if (diskBoundaries != null && !allKeysBefore(keyPrefix, length, diskBoundaries.get(locationIndex)))
            return true;
        return maySwitchWriterInCurrentLocationAmong(keyPrefix, length);
    }

    /**
     * As {@link #maySwitchWriterAmong}, for the switches that {@link #shouldSwitchWriterInCurrentLocation} decides.
     * True by default: a switch that depends on what has been written can come at any key.
     */
    protected boolean maySwitchWriterInCurrentLocationAmong(byte[] keyPrefix, int length)
    {
        return true;
    }

    /**
     * Whether all keys whose byte-comparable form begins with the first {@code length} bytes of {@code keyPrefix}
     * have tokens before the given one.
     */
    protected final boolean allKeysBefore(byte[] keyPrefix, int length, Token token)
    {
        if (token != boundToken)
        {
            // The form of a key begins with the separator of its first component, followed by the token.
            byte[] tokenBytes = ByteSourceInverse.readBytes(token.asComparableBytes(TrieBackedPartition.BYTE_COMPARABLE_VERSION));
            byte[] bytes = new byte[tokenBytes.length + 1];
            bytes[0] = (byte) ByteSource.NEXT_COMPONENT;
            System.arraycopy(tokenBytes, 0, bytes, 1, tokenBytes.length);
            boundBytes = bytes;
            boundToken = token;
        }
        // The forms of tokens are ordered as the tokens are, and none is a prefix of another. The keys are thus all
        // before the token if the prefix differs from the token's form, and is smaller where the two first differ.
        int common = Math.min(length, boundBytes.length);
        return Arrays.compareUnsigned(keyPrefix, 0, common, boundBytes, 0, common) < 0;
    }

    /** The token that {@link #allKeysBefore} was last asked about, and the start of the form of the keys that have it. */
    private Token boundToken;
    private byte[] boundBytes;

    /**
     * Decides whether the writer is to be switched for the given key while the current sstable writer cannot be,
     * leaving the switch itself for later. Returns true if it is.
     */
    private boolean switchesWriterDeferred(DecoratedKey key)
    {
        assert !switchDeferred : "A switch has already been decided";
        maybeSwitchWriter(key);
        return switchDeferred;
    }

    @Override
    public boolean startPartition(DecoratedKey partitionKey, DeletionTime deletionTime) throws IOException
    {
        maybeSwitchWriter(partitionKey);
        return sstableWriter.startPartition(partitionKey, deletionTime);
    }

    @Override
    public AbstractRowIndexEntry endPartition() throws IOException
    {
        return sstableWriter.endPartition();
    }

    @Override
    public void addUnfiltered(Unfiltered unfiltered) throws IOException
    {
        sstableWriter.addUnfiltered(unfiltered);
    }

    /**
     * Write a partition without considering location change.
     * Exposed for TieredCompactionStrategy which needs to control the location itself.
     */
    AbstractRowIndexEntry appendWithoutSwitchingWriters(UnfilteredRowIterator partition)
    {
        return sstableWriter.append(partition);
    }

    public final File getSStableDirectory() throws IOException
    {
        return getDirectories().getLocationForDisk(currentDirectory);
    }

    @Override
    protected Throwable doPostCleanup(Throwable accumulate)
    {
        accumulate = Throwables.close(accumulate, sstableWriter);
        return super.doPostCleanup(accumulate);
    }

    /**
     * Switches the writer if necessary, i.e. if the new key should be placed in a different data directory, or if the
     * specific strategy has decided a new sstable is needed.
     * Guaranteed to be called before the first call to realAppend.
     */
    protected void maybeSwitchWriter(DecoratedKey key)
    {
        if (maybeSwitchLocation(key))
            return;

        if (shouldSwitchWriterInCurrentLocation(key))
            switchCompactionWriter(currentDirectory, key);
    }

    /**
     * Switches the file location and writer and returns true if the new key should be placed in a different data
     * directory.
     */
    protected boolean maybeSwitchLocation(DecoratedKey key)
    {
        if (key == null || diskBoundaries == null)
        {
            if (locationIndex < 0)
            {
                Directories.DataDirectory defaultLocation = getWriteDirectory(nonExpiredSSTables, getExpectedWriteSize());
                switchCompactionWriter(defaultLocation, key);
                locationIndex = 0;
                return true;
            }
            return false;
        }

        if (locationIndex > -1 && key.getToken().compareTo(diskBoundaries.get(locationIndex)) < 0)
            return false;

        int prevIdx = locationIndex;
        while (locationIndex == -1 || key.getToken().compareTo(diskBoundaries.get(locationIndex)) > 0)
            locationIndex++;
        Directories.DataDirectory newLocation = locations.get(locationIndex);
        if (prevIdx >= 0)
            logger.debug("Switching write location from {} to {}", locations.get(prevIdx), newLocation);
        switchCompactionWriter(newLocation, key);
        return true;
    }

    /**
     * Returns true if the writer should be switched for reasons other than switching to a new data directory
     * (e.g. because an sstable size limit has been reached).
     */
    protected abstract boolean shouldSwitchWriterInCurrentLocation(DecoratedKey key);

    /**
     * Implementations of this method should finish the current sstable writer and start writing to this directory.
     * <p>
     * Called once before starting to append and then whenever we see a need to start writing to another directory.
     *
     * @param directory
     * @param nextKey
     */
    protected void switchCompactionWriter(Directories.DataDirectory directory, DecoratedKey nextKey)
    {
        currentDirectory = directory;
        Token nextToken = nextKey != null ? nextKey.getToken() : null;
        if (deferSwitch)
        {
            deferredSwitchToken = nextToken;
            switchDeferred = true;
        }
        else
            sstableWriter.switchWriter(sstableWriter(directory, nextToken));
    }

    protected SSTableWriter sstableWriter(Directories.DataDirectory directory, Token diskBoundary)
    {
        Descriptor descriptor = realm.newSSTableDescriptor(getDirectories().getLocationForDisk(directory));
        return descriptor.getFormat().getWriterFactory().builder(descriptor)
                         .setKeyCount(estimatedTotalKeys)
                         .setRepairedAt(minRepairedAt)
                         .setPendingRepair(pendingRepair)
                         .setTransientSSTable(isTransient)
                         .setTableMetadataRef(realm.metadataRef())
                         .setFilterSources(nonExpiredSSTables)
                         .setMetadataCollector(new MetadataCollector(txn.originals(), realm.metadata().comparator))
                         .setSerializationHeader(SerializationHeader.make(realm.metadata(), nonExpiredSSTables))
                         .addDefaultComponents(realm.getIndexManager().listIndexGroups())
                         .setSecondaryIndexGroups(realm.getIndexManager().listIndexGroups())
                         .build(txn, realm);
    }

    /**
     * The directories we can write to
     */
    public Directories getDirectories()
    {
        return directories;
    }

    /**
     * Return a directory where we can expect expectedWriteSize to fit.
     *
     * @param sstables the sstables to compact
     */
    public Directories.DataDirectory getWriteDirectory(Iterable<SSTableReader> sstables, long estimatedWriteSize)
    {
        Descriptor descriptor = null;
        for (SSTableReader sstable : sstables)
        {
            if (descriptor == null)
                descriptor = sstable.descriptor;
            if (!descriptor.directory.equals(sstable.descriptor.directory))
            {
                logger.trace("All sstables not from the same disk - putting results in {}", descriptor.directory);
                break;
            }
        }
        Directories.DataDirectory d = getDirectories().getDataDirectoryForFile(descriptor);
        if (d != null)
        {
            long availableSpace = d.getAvailableSpace();
            if (availableSpace < estimatedWriteSize)
                throw new RuntimeException(String.format("Not enough space to write %s to %s (%s available)",
                                                         FBUtilities.prettyPrintMemory(estimatedWriteSize),
                                                         d.location,
                                                         FBUtilities.prettyPrintMemory(availableSpace)));
            logger.trace("putting compaction results in {}", descriptor.directory);
            return d;
        }
        d = getDirectories().getWriteableLocation(estimatedWriteSize);
        if (d == null)
            throw new RuntimeException(String.format("Not enough disk space to store %s",
                                                     FBUtilities.prettyPrintMemory(estimatedWriteSize)));
        return d;
    }

    public CompactionAwareWriter setRepairedAt(long repairedAt)
    {
        this.sstableWriter.setRepairedAt(repairedAt);
        return this;
    }

    protected long getExpectedWriteSize()
    {
        return realm.getExpectedCompactedFileSize(nonExpiredSSTables, txn.opType());
    }

    /**
     * It is up to the caller to set the following fields:
     * - {@link SSTableWriter.Builder#setKeyCount(long)},
     * - {@link SSTableWriter.Builder#setSerializationHeader(SerializationHeader)} and,
     * - {@link SSTableWriter.Builder#setMetadataCollector(MetadataCollector)}
     */
    protected SSTableWriter.Builder<?, ?> newWriterBuilder(Descriptor descriptor)
    {
        return descriptor.getFormat().getWriterFactory().builder(descriptor)
                         .setTableMetadataRef(realm.metadataRef())
                         .setFilterSources(nonExpiredSSTables)
                         .setTransientSSTable(isTransient)
                         .setRepairedAt(minRepairedAt)
                         .setPendingRepair(pendingRepair)
                         .setSecondaryIndexGroups(realm.getIndexManager().listIndexGroups())
                         .addDefaultComponents(realm.getIndexManager().listIndexGroups());
    }

    public long bytesWritten()
    {
        return sstableWriter.bytesWritten();
    }

    public String getCurrentFileName()
    {
        return sstableWriter.currentWriter().getFilename();
    }
}
