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

import java.io.UncheckedIOException;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Set;

import com.google.common.collect.ImmutableSet;

import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.TableMetadata;

/// Presents the partitions of a trie sstable that fall in a sequence of key ranges, in order, by walking the roots of
/// the partitions in each range of the trie (see [TrieTableReader#partitions]).
///
/// With a [DataRange], each partition is read with the clustering filter and the columns of a range read; without
/// one, all of each partition is presented, as compactions and the other users of scanners need. The partitions
/// that the scanner returns are for its user to close, and are not tied to it: each can be read after the next one
/// is taken, and after the scanner is closed.
///
/// The positions a scanner has to report are estimates, like all positions of this format: what has been scanned is
/// taken to be the share of the data file that the partitions returned so far are of all its partitions.
public class TrieTableScanner implements ISSTableScanner
{
    private final TrieTableReader sstable;
    private final ColumnFilter columns;
    private final DataRange dataRange;
    private final Iterator<AbstractBounds<PartitionPosition>> rangeIterator;
    private final long estimatedPartitions;

    private TrieTableReader.PartitionIterator partitions;
    private long partitionsReturned;
    private boolean closed;

    /// @param dataRange what to read of each partition, null for all of it (`columns` is then not used)
    /// @param rangeIterator the ranges of keys to scan, in order and without overlap; none wraps around, but each can
    ///                      have the minimum as its right bound to stand for no bound; a single null stands for all
    ///                      that the data file has (see [TrieTableReader#partitions])
    TrieTableScanner(TrieTableReader sstable,
                     ColumnFilter columns,
                     DataRange dataRange,
                     Iterator<AbstractBounds<PartitionPosition>> rangeIterator,
                     SSTableReadsListener listener)
    {
        this.sstable = sstable;
        this.columns = columns;
        this.dataRange = dataRange;
        this.rangeIterator = rangeIterator;
        this.estimatedPartitions = Math.max(sstable.estimatedKeys(), 1);
        listener.onScanningStarted(sstable);
    }

    @Override
    public TableMetadata metadata()
    {
        return sstable.metadata();
    }

    @Override
    public boolean hasNext()
    {
        if (closed)
            return false;

        try
        {
            while (true)
            {
                if (partitions != null)
                {
                    if (partitions.hasNext())
                        return true;
                    partitions = null;  // an exhausted iterator has released what it held
                }

                if (!rangeIterator.hasNext())
                    return false;
                partitions = sstable.partitions(rangeIterator.next());
            }
        }
        catch (UncheckedIOException e)
        {
            sstable.markSuspect();
            throw new CorruptSSTableException(e, sstable.getFilename());
        }
    }

    @Override
    public UnfilteredRowIterator next()
    {
        if (!hasNext())
            throw new NoSuchElementException();

        TrieBackedPartition partition = partitions.next();
        ++partitionsReturned;
        return dataRange == null ? partition.unfilteredIterator()
                                 : dataRange.clusteringIndexFilter(partition.partitionKey()).getUnfilteredRowIterator(columns, partition);
    }

    @Override
    public void close()
    {
        if (closed)
            return;
        closed = true;
        if (partitions != null)
            partitions.close();
        partitions = null;
    }

    @Override
    public long getLengthInBytes()
    {
        return sstable.uncompressedLength();
    }

    @Override
    public long getCompressedLengthInBytes()
    {
        return sstable.onDiskLength();
    }

    @Override
    public long getCurrentPosition()
    {
        return getBytesScanned();
    }

    @Override
    public long getBytesScanned()
    {
        double share = Math.min((double) partitionsReturned / estimatedPartitions, 1);
        return (long) (share * sstable.uncompressedLength());
    }

    @Override
    public Set<SSTableReader> getBackingSSTables()
    {
        return ImmutableSet.of(sstable);
    }

    @Override
    public int level()
    {
        return sstable.getSSTableLevel();
    }

    @Override
    public String toString()
    {
        return getClass().getSimpleName() + '(' + "sstable=" + sstable + ", dataRange=" + dataRange + ')';
    }
}
