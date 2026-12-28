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
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.function.UnaryOperator;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Iterators;
import com.google.common.util.concurrent.RateLimiter;

import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.partitions.PartitionTriePayloads;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterators;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrie;
import org.apache.cassandra.db.tries.TrieTailsIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.AbstractRowIndexEntry;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.IKeyFetcher;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.IVerifier;
import org.apache.cassandra.io.sstable.KeyReader;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.io.sstable.SSTableReadsListener.SelectionReason;
import org.apache.cassandra.io.sstable.SSTableReadsListener.SkippingReason;
import org.apache.cassandra.io.sstable.format.FilterComponent;
import org.apache.cassandra.io.sstable.format.PartitionTrieSource;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReaderWithFilter;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.FileDataInput;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.io.util.ReadPattern;
import org.apache.cassandra.io.util.RebuffererFactory;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.FilterFactory;
import org.apache.cassandra.utils.IFilter;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.QuotientFilter;
import org.apache.cassandra.utils.QuotientFilterBuilder;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.memory.HeapCloner;

import static org.apache.cassandra.db.partitions.TrieBackedPartition.BYTE_COMPARABLE_VERSION;
import static org.apache.cassandra.io.sstable.format.SSTableReader.Operator.EQ;
import static org.apache.cassandra.io.sstable.format.SSTableReader.Operator.GE;
import static org.apache.cassandra.io.sstable.format.SSTableReader.Operator.GT;

/// Reads an sstable of the trie format (see [TrieFormat]) through the interfaces the row formats are read by.
///
/// The data file is opened as a [DeletionAwareTrie] of the same form as the trie of a trie memtable, and partitions
/// are presented the way that memtable presents them: a partition is the tail of the trie at the partition's key,
/// wrapped in a [TrieBackedPartition], which does the conversion to rows. A lookup is a descent by the partition key,
/// and a scan a walk over the roots of the partitions of a range of the trie. Rows are copied out of the trie as they
/// are returned, and have no further need of the file.
///
/// ### Column numbering
///
/// The keys of the trie number the columns by their position among the static or regular columns of the sstable's
/// serialization header (see [TrieBackedRow#columnIdsMap]), and the rows are made with the definitions that the header
/// has for them: the ones of the table, or for a column that the table no longer has, of what it has recorded of the
/// dropped column. Changes of the table's columns thus do not affect how the sstable is read, and what must not be
/// seen of a dropped column is left out of the rows as they are returned, as it is for a memtable.
///
/// ### Positions
///
/// The partitions of this format are not at positions that follow the order of the keys, and the reader has no index
/// that could give them: what it reports as the position of a key is an estimate of how much of the data file
/// precedes the key, taken from where the key's token lies between the first and the last. This serves the size
/// estimates that are made from positions. Everything that would read the data file at a position as a sequence of
/// rows is refused.
public class TrieTableReader extends SSTableReaderWithFilter implements PartitionTrieSource
{
    /// The content of the data file. Null if the reader is opened without a serialization header, as offline tools
    /// can do, in which case the content cannot be read.
    private final DeletionAwareTrie<Object, TrieTombstoneMarker> trie;
    /// The same content, as a trie that offers its branches in the form that the data file has them in (see
    /// [#partitionTrie(Range, boolean)]).
    private final DeletionAwareTrie<Object, TrieTombstoneMarker> trieWithStoredBranches;

    public TrieTableReader(Builder builder, SSTable.Owner owner)
    {
        super(builder, owner);
        if (header != null)
        {
            DeserializationHelper helper = new DeserializationHelper(metadata(),
                                                                     descriptor.version.correspondingMessagingVersion(),
                                                                     DeserializationHelper.Flag.LOCAL);
            RebuffererFactory source = dfile.rebuffererFactory();
            if (builder.dataSourceWrapper != null)
                source = builder.dataSourceWrapper.apply(source);
            // The trie is all of the data file, so its root, which is written last, is where the file ends. The writer
            // walks its source forward.
            this.trie = OnDiskDeletionAwareTrie.open(source,
                                                     PartitionTriePayloads.liveDeserializer(helper, metadata().isCounter()),
                                                     PartitionTriePayloads.deletionDeserializer(),
                                                     BYTE_COMPARABLE_VERSION,
                                                     TrieTableWriter.NODE_WRITER.childOrder(Direction.FORWARD),
                                                     dfile.dataLength());
            Object storedForm = TrieFormat.storedForm(descriptor.version, header.columns());
            this.trieWithStoredBranches = OnDiskDeletionAwareTrie.open(source,
                                                                       PartitionTriePayloads.liveDeserializer(helper,
                                                                                                              metadata().isCounter(),
                                                                                                              storedForm,
                                                                                                              getMinTimestamp(),
                                                                                                              getMaxTimestamp(),
                                                                                                              getMinLocalDeletionTime(),
                                                                                                              getMaxTTL()),
                                                                       PartitionTriePayloads.deletionDeserializer(),
                                                                       BYTE_COMPARABLE_VERSION,
                                                                       TrieTableWriter.NODE_WRITER.childOrder(Direction.FORWARD),
                                                                       dfile.dataLength());
        }
        else
        {
            this.trie = null;
            this.trieWithStoredBranches = null;
        }
        this.approximateBloomFilterMemorySize = isBloomFilterLoaded() ? filter.offHeapSize() : computeExpectedBloomFilterMemorySize();
    }

    /// Another reader of the same sstable that reads the data file through what the given function makes of the
    /// file's source of buffers, for tests to observe the reads. It must be released like any other reader.
    @VisibleForTesting
    TrieTableReader cloneWithDataSource(UnaryOperator<RebuffererFactory> wrapper)
    {
        return unbuildTo(new Builder(descriptor), true).wrapDataSource(wrapper).build(owner().orElse(null), false, true);
    }

    /// The content of the sstable as a trie of the form the trie of a trie memtable has, with plain
    /// [TrieBackedPartition#PARTITION_MARKER]s at the roots of the partitions and the columns numbered by the
    /// serialization header of the sstable.
    ///
    /// This is all of the data file: it is not restricted to the range of an sstable whose start has been moved.
    public DeletionAwareTrie<Object, TrieTombstoneMarker> trie()
    {
        if (trie == null)
            throw new IllegalStateException("The sstable " + descriptor + " was opened without its serialization header");
        return trie;
    }

    /// Whether to leave out what precedes [#first] in the data file: the sources of a compaction have their start moved
    /// as the result is opened early, and their file still has the data.
    private boolean filterFirst()
    {
        return openReason == OpenReason.MOVED_START;
    }

    private RuntimeException corrupt(RuntimeException e)
    {
        markSuspect();
        return new CorruptSSTableException(e, getFilename());
    }

    // Partitions

    /// A partition of the sstable: the tail of the trie at the partition's key.
    ///
    /// The rows of the partition are copied out of the trie as they are returned, like the rows of a memtable whose
    /// memory can be recycled: a row that reads the file when it is asked for its content would only be usable while
    /// the sstable is referenced, and would hold a buffer of the file for every read of it that is not run to the end,
    /// neither of which the users of the rows of an sstable provide for.
    ///
    /// The sstable does not record how many rows and tombstones a partition has, so a partition of it cannot tell.
    /// Nothing that the reader does with its partitions, which is to take iterators over their content, asks.
    private final class Partition extends TrieBackedPartition
    {
        Partition(DecoratedKey key, DeletionAwareTrie<Object, TrieTombstoneMarker> tail, TableMetadata metadata)
        {
            super(key, header.columns(), header.stats(), 0, 0, tail, metadata);
        }

        @Override
        protected Row toRow(DeletionAwareTrie<Object, TrieTombstoneMarker> rowContent, Clustering<?> clustering)
        {
            if (rowContent == null)
                return null;
            return TrieBackedRow.toBTreeRow(columns.columns(clustering == Clustering.STATIC_CLUSTERING), clustering, rowContent, HeapCloner.instance);
        }

        @Override
        public int rowCount()
        {
            throw noCounts();
        }

        @Override
        public boolean isEmpty()
        {
            throw noCounts();
        }

        @Override
        public boolean hasRows()
        {
            throw noCounts();
        }

        private UnsupportedOperationException noCounts()
        {
            return new UnsupportedOperationException("Trie sstables do not record the numbers of rows and tombstones of their partitions: " + descriptor);
        }
    }

    /// The partition with the given key, null if the sstable does not have it.
    private TrieBackedPartition getPartition(DecoratedKey key, SSTableReadsListener listener, boolean updateStats)
    {
        if (filterFirst() && getFirst().compareTo(key) > 0)
        {
            notifySkipped(SkippingReason.MIN_MAX_KEYS, listener, EQ, updateStats);
            return null;
        }

        if (!inBloomFilter(key))
        {
            notifySkipped(SkippingReason.BLOOM_FILTER, listener, EQ, updateStats);
            return null;
        }

        listener.onSSTablePartitionIndexAccessed(this);

        try
        {
            DeletionAwareTrie<Object, TrieTombstoneMarker> tail = trie().tailTrie(key);
            if (tail == null || !TrieBackedPartition.isPartitionBoundary(tail.get(ByteComparable.EMPTY)))
            {
                notifySkipped(SkippingReason.INDEX_ENTRY_NOT_FOUND, listener, EQ, updateStats);
                return null;
            }

            notifySelected(SelectionReason.INDEX_ENTRY_FOUND, listener, EQ, updateStats, new IndexEntry(approximatePosition(key)));
            return new Partition(key, tail, metadata());
        }
        catch (UncheckedIOException e)
        {
            throw corrupt(e);
        }
    }

    /// Walks the roots of the partitions of a trie.
    private abstract class PartitionWalk<V> extends TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<Object, TrieTombstoneMarker, V>
    {
        PartitionWalk(DeletionAwareTrie<Object, TrieTombstoneMarker> source)
        {
            super(source, Direction.FORWARD, TrieBackedPartition.IS_PARTITION_BOUNDARY);
        }

        DecoratedKey key(byte[] bytes, int byteLength)
        {
            return BufferDecoratedKey.fromByteComparable(ByteComparable.preencoded(BYTE_COMPARABLE_VERSION, bytes, 0, byteLength),
                                                         BYTE_COMPARABLE_VERSION,
                                                         getPartitioner());
        }
    }

    final class PartitionIterator extends PartitionWalk<TrieBackedPartition>
    {
        private final TableMetadata metadata = metadata();

        PartitionIterator(DeletionAwareTrie<Object, TrieTombstoneMarker> source)
        {
            super(source);
        }

        @Override
        protected TrieBackedPartition mapContent(Object content, DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie, byte[] bytes, int byteLength)
        {
            return new Partition(key(bytes, byteLength), tailTrie, metadata);
        }
    }

    final class KeyIterator extends PartitionWalk<DecoratedKey>
    {
        KeyIterator(DeletionAwareTrie<Object, TrieTombstoneMarker> source)
        {
            super(source);
        }

        @Override
        protected DecoratedKey mapContent(Object content, DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie, byte[] bytes, int byteLength)
        {
            return key(bytes, byteLength);
        }
    }

    /// The part of the trie with the partitions in the given bounds, which must not wrap around, and of which the
    /// right one can be the minimum to stand for no bound. Null if there can be none. Applies a moved start.
    private DeletionAwareTrie<Object, TrieTombstoneMarker> subtrie(AbstractBounds<PartitionPosition> bounds)
    {
        return subtrie(trie(), bounds);
    }

    private DeletionAwareTrie<Object, TrieTombstoneMarker> subtrie(DeletionAwareTrie<Object, TrieTombstoneMarker> trie,
                                                                   AbstractBounds<PartitionPosition> bounds)
    {
        PartitionPosition left = bounds.left;
        boolean inclusiveLeft = bounds.inclusiveLeft();
        if (filterFirst() && left.compareTo(getFirst()) < 0)
        {
            left = getFirst();
            inclusiveLeft = true;
        }
        PartitionPosition right = bounds.right;
        if (!right.isMinimum())
        {
            int cmp = left.compareTo(right);
            if (cmp > 0 || cmp == 0 && !(inclusiveLeft && bounds.inclusiveRight()))
                return null;
        }

        // All of the trie needs no view of it.
        if (left.isMinimum() && right.isMinimum())
            return trie;
        return trie.subtrie(left.isMinimum() ? null : left.asComparableBound(inclusiveLeft),
                            right.isMinimum() ? null : right.asComparableBound(!bounds.inclusiveRight()));
    }

    /// The partitions in the given range of tokens as a trie, for the operations that work with tries. Applies a
    /// moved start.
    @Override
    public DeletionAwareTrie<Object, TrieTombstoneMarker> partitionTrie(Range<Token> range)
    {
        return partitionTrie(range, false);
    }

    @Override
    public DeletionAwareTrie<Object, TrieTombstoneMarker> partitionTrie(Range<Token> range, boolean storedBranches)
    {
        DeletionAwareTrie<Object, TrieTombstoneMarker> source = trie();
        if (storedBranches)
            source = trieWithStoredBranches;

        if (range == null)
        {
            PartitionPosition minimum = getPartitioner().getMinimumToken().minKeyBound();
            return subtrie(source, new Bounds<>(minimum, minimum));
        }

        assert !range.isTrulyWrapAround() : "Wrapping range " + range;
        return subtrie(source, Range.makeRowRange(range));
    }

    @Override
    public long estimatedDataBefore(PartitionPosition position)
    {
        return approximatePosition(position);
    }

    /// The partitions in the given bounds (see [#subtrie]), in order. The iterator must be closed if it is not
    /// exhausted.
    PartitionIterator partitions(AbstractBounds<PartitionPosition> bounds)
    {
        DeletionAwareTrie<Object, TrieTombstoneMarker> subtrie = subtrie(bounds);
        return subtrie != null ? new PartitionIterator(subtrie) : null;
    }

    /// The first key at or after the given position, or after it if `inclusive` is false. Null if there is none.
    private DecoratedKey firstKeyFrom(PartitionPosition position, boolean inclusive)
    {
        // What precedes a moved start is still in the data file.
        if (filterFirst() && position.compareTo(getFirst()) < 0)
        {
            position = getFirst();
            inclusive = true;
        }

        try
        {
            KeyIterator keys = new KeyIterator(trie().subtrie(position.isMinimum() ? null : position.asComparableBound(inclusive), null));
            try
            {
                return keys.hasNext() ? keys.next() : null;
            }
            finally
            {
                keys.close();
            }
        }
        catch (UncheckedIOException e)
        {
            throw corrupt(e);
        }
    }

    @Override
    public UnfilteredRowIterator rowIterator(DecoratedKey key,
                                             Slices slices,
                                             ColumnFilter selectedColumns,
                                             boolean reversed,
                                             SSTableReadsListener listener)
    {
        TrieBackedPartition partition = getPartition(key, listener, true);
        if (partition == null)
            return UnfilteredRowIterators.noRowsIterator(metadata(), key, Rows.EMPTY_STATIC_ROW, DeletionTime.LIVE, reversed);

        return partition.unfilteredIterator(selectedColumns, slices, reversed);
    }

    @Override
    public UnfilteredPartitionIterator partitionIterator(ColumnFilter columnFilter, DataRange dataRange, SSTableReadsListener listener)
    {
        return new TrieTableScanner(this, columnFilter, dataRange, Iterators.singletonIterator(dataRange.keyRange()), listener);
    }

    // Scanners

    @Override
    public ISSTableScanner getScanner()
    {
        PartitionPosition minimum = getPartitioner().getMinimumToken().minKeyBound();
        return getScanner(Iterators.singletonIterator(new Bounds<>(minimum, minimum)));
    }

    @Override
    public ISSTableScanner getScanner(Collection<Range<Token>> ranges)
    {
        if (ranges == null)
            return getScanner();

        List<Range<Token>> normalized = Range.normalize(ranges);
        return getScanner(Iterators.transform(normalized.iterator(), Range::makeRowRange));
    }

    @Override
    public ISSTableScanner getScanner(Iterator<AbstractBounds<PartitionPosition>> boundsIterator)
    {
        return new TrieTableScanner(this, null, null, boundsIterator, SSTableReadsListener.NOOP_LISTENER);
    }

    // Keys and estimates

    /// An index entry of this format only has a position, which is an estimate at best (see the class description).
    static final class IndexEntry extends AbstractRowIndexEntry
    {
        IndexEntry(long position)
        {
            super(position);
        }

        @Override
        public SSTableFormat<?, ?> getSSTableFormat()
        {
            return TrieFormat.getInstance();
        }

        @Override
        public void serializeForCache(DataOutputPlus out)
        {
            throw new UnsupportedOperationException("Trie sstables do not use the key cache");
        }

        @Override
        public long unsharedHeapSize()
        {
            return 0;
        }
    }

    /// Where the given position lies between the first and the last key of the sstable by its token, as a share of
    /// the distance between them: 0 for one at or before the first, 1 for one after the last.
    private double shareBefore(PartitionPosition position)
    {
        if (position.compareTo(getFirst()) <= 0)
            return 0;
        if (position.compareTo(getLast()) > 0)
            return 1;
        // The size of a range of tokens is only what we want when the range does not wrap around.
        Token firstToken = getFirst().getToken();
        Token lastToken = getLast().getToken();
        Token token = position.getToken();
        if (token.compareTo(firstToken) <= 0)
            return 0;
        if (token.compareTo(lastToken) >= 0)
            return 1;
        try
        {
            double all = firstToken.size(lastToken);
            double before = firstToken.size(token);
            return all > 0 ? Math.min(before / all, 1) : 0;
        }
        catch (UnsupportedOperationException e)
        {
            // a partitioner whose tokens have no sizes
            return 0.5;
        }
    }

    /// The estimate that stands for the position of a key in the data file.
    private long approximatePosition(PartitionPosition key)
    {
        long length = uncompressedLength();
        return Math.min((long) (shareBefore(key) * length), length - 1);
    }

    @Override
    protected AbstractRowIndexEntry getRowIndexEntry(PartitionPosition key, Operator operator, boolean updateStats, SSTableReadsListener listener)
    {
        if (operator == EQ)
        {
            assert key instanceof DecoratedKey : "Looking for the exact position of " + key;
            return getPartition((DecoratedKey) key, listener, updateStats) != null ? new IndexEntry(approximatePosition(key)) : null;
        }

        if (operator != GE && operator != GT)
            throw new IllegalArgumentException("Invalid op: " + operator);

        DecoratedKey found = firstKeyFrom(key, operator == GE);
        if (found == null)
        {
            notifySkipped(SkippingReason.INDEX_ENTRY_NOT_FOUND, listener, operator, updateStats);
            return null;
        }

        IndexEntry entry = new IndexEntry(approximatePosition(found));
        notifySelected(SelectionReason.INDEX_ENTRY_FOUND, listener, operator, updateStats, entry);
        return entry;
    }

    @Override
    public DecoratedKey firstKeyBeyond(PartitionPosition token)
    {
        return firstKeyFrom(token, false);
    }

    @Override
    public long estimatedKeys()
    {
        return sstableMetadata.estimatedPartitionSize.count();
    }

    @Override
    public long estimatedKeysForRanges(Collection<Range<Token>> ranges)
    {
        double share = 0;
        for (Range<Token> range : Range.normalize(ranges))
        {
            double from = shareBefore(range.left.maxKeyBound());
            double to = range.right.isMinimum() ? 1 : shareBefore(range.right.maxKeyBound());
            if (to > from)
                share += to - from;
        }
        return Math.round(estimatedKeys() * Math.min(share, 1));
    }

    @Override
    public boolean isEstimationInformative()
    {
        return true;
    }

    @Override
    public Iterable<DecoratedKey> getKeySamples(Range<Token> range)
    {
        // As for BTI, sampling the keys would take a walk of the data. Users have alternatives for an empty list.
        return Collections.emptyList();
    }

    /// The keys of the sstable in order. What it gives as positions are the numbers of the keys in that order.
    @Override
    public KeyReader keyReader() throws IOException
    {
        PartitionPosition minimum = getPartitioner().getMinimumToken().minKeyBound();
        Bounds<PartitionPosition> all = new Bounds<>(minimum, minimum);
        return new KeyReader()
        {
            private KeyIterator keys;
            private DecoratedKey key;
            private long index;

            {
                reset();
            }

            @Override
            public ByteBuffer key()
            {
                return key.getKey();
            }

            @Override
            public long keyPositionForSecondaryIndex()
            {
                return index;
            }

            @Override
            public long dataPosition()
            {
                return index;
            }

            @Override
            public boolean advance()
            {
                if (key == null)
                    return false;
                ++index;
                key = keys.hasNext() ? keys.next() : null;
                return key != null;
            }

            @Override
            public boolean isExhausted()
            {
                return key == null;
            }

            @Override
            public void reset()
            {
                close();
                DeletionAwareTrie<Object, TrieTombstoneMarker> subtrie = subtrie(all);
                keys = subtrie != null ? new KeyIterator(subtrie) : null;
                index = 0;
                key = keys != null && keys.hasNext() ? keys.next() : null;
            }

            @Override
            public void close()
            {
                if (keys != null)
                    keys.close();
                keys = null;
                key = null;
            }
        };
    }

    @Override
    protected long computeExpectedBloomFilterMemorySize()
    {
        double chance = metadata().params.bloomFilterFpChance;
        return QuotientFilter.supports(getPartitioner()) && FilterComponent.shouldUseBloomFilter(chance)
               ? QuotientFilterBuilder.offHeapSize(estimatedKeys(), chance)
               : FilterFactory.getFilterOffHeapSize(estimatedKeys(), chance);
    }

    // Clones

    @Override
    public TrieTableReader cloneAndReplace(IFilter filter)
    {
        TrieTableReader replacement = unbuildTo(new Builder(descriptor).setFilter(filter), true).build(owner().orElse(null), true, true);
        replacement.approximateBloomFilterMemorySize = approximateBloomFilterMemorySize;
        return replacement;
    }

    @Override
    public TrieTableReader cloneWithRestoredStart(DecoratedKey restoredStart)
    {
        return runWithLock(ignored -> cloneAndReplace(restoredStart, OpenReason.NORMAL));
    }

    @Override
    public TrieTableReader cloneWithNewStart(DecoratedKey newStart)
    {
        return runWithLock(ignored -> {
            assert openReason != OpenReason.EARLY : "Cannot open early an early-open SSTable";
            return cloneAndReplace(newStart, OpenReason.MOVED_START);
        });
    }

    private TrieTableReader cloneAndReplace(DecoratedKey newFirst, OpenReason reason)
    {
        TrieTableReader replacement = unbuildTo(new Builder(descriptor), true).setFirst(newFirst)
                                                                              .setOpenReason(reason)
                                                                              .build(owner().orElse(null), true, true);
        replacement.approximateBloomFilterMemorySize = approximateBloomFilterMemorySize;
        return replacement;
    }

    @Override
    public void releaseInMemoryComponents()
    {
        // nothing but the bloom filter is in memory
    }

    // What needs a data file of rows

    private UnsupportedOperationException noRows(String what)
    {
        return new UnsupportedOperationException(what + " is not supported for trie sstables, whose data file is not a sequence of rows: " + descriptor);
    }

    @Override
    public UnfilteredRowIterator simpleIterator(FileDataInput file, DecoratedKey key, long dataPosition, boolean tombstoneOnly)
    {
        throw noRows("Reading a partition at a position");
    }

    @Override
    public FileDataInput getFileDataInput(long position)
    {
        throw noRows("Reading the data file at a position");
    }

    @Override
    public RandomAccessReader openDataReader(RateLimiter limiter, ReadPattern accessPattern)
    {
        throw noRows("Reading the data file directly");
    }

    @Override
    public RandomAccessReader openDataReader(ReadPattern accessPattern)
    {
        throw noRows("Reading the data file directly");
    }

    @Override
    public RandomAccessReader openDataReaderForScan()
    {
        throw noRows("Reading the data file directly");
    }

    @Override
    public RandomAccessReader openDataReaderForScan(RateLimiter limiter)
    {
        throw noRows("Reading the data file directly");
    }

    @Override
    public void trySkipFileCacheBefore(DecoratedKey key)
    {
        // The data that precedes a key in the order of the keys is not what precedes it in the file.
    }

    @Override
    public IKeyFetcher openKeyFetcher(boolean isForSASI)
    {
        throw noRows("Fetching keys by position");
    }

    @Override
    public IVerifier getVerifier(ColumnFamilyStore cfs, OutputHandler outputHandler, boolean isOffline, IVerifier.Options options)
    {
        throw noRows("Verification");
    }

    public static class Builder extends SSTableReaderWithFilter.Builder<TrieTableReader, Builder>
    {
        private UnaryOperator<RebuffererFactory> dataSourceWrapper;

        public Builder(Descriptor descriptor)
        {
            super(descriptor);
        }

        /// Makes the reader read the data file through what the given function makes of the file's source of
        /// buffers. The copies made of the reader do not inherit this.
        Builder wrapDataSource(UnaryOperator<RebuffererFactory> wrapper)
        {
            this.dataSourceWrapper = wrapper;
            return this;
        }

        @Override
        protected TrieTableReader buildInternal(Owner owner)
        {
            return new TrieTableReader(this, owner);
        }
    }
}
