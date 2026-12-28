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

package org.apache.cassandra.db.compaction;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongPredicate;
import java.util.function.Supplier;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.RateLimiter;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.AbstractCompactionController;
import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionPurger;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.partitions.PartitionTrieSections;
import org.apache.cassandra.db.partitions.PartitionUpdateTrieView;
import org.apache.cassandra.db.partitions.StoredPurger;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.TrieTombstonePurger;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.WrappingUnfilteredRowIterator;
import org.apache.cassandra.db.tries.BasicDeletionAwareTrie;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.TransitionMap;
import org.apache.cassandra.db.tries.Trie;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.format.PartitionTrieSource;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.Throwables;

/// The content of the sources of a compaction as tries, merged and purged: what a compaction that is done with tries
/// writes. It is the counterpart of [CompactionIterator] and [CompactionCursor], and produces the same partitions as
/// they do from the same sources.
///
/// The sstables that hold their content as a trie give it as one ([PartitionTrieSource]). The ones of the other
/// formats are read as rows, which are presented in the form of a trie as they are read ([PartitionUpdateTrieView]).
/// This is for the compactions that have sources of both kinds, where it saves making rows of the tries; when no
/// source is a trie, the other kinds of compaction read the sources faster, and [CompactionTask] does not use this.
///
/// The tries of the sources are merged into one view ([BasicDeletionAwareTrie#merge]), in which the versions of a row
/// are reconciled as they are in a trie memtable, and the deletions of each source are applied to the data of the
/// others. The merge is one of basic cursors, i.e. it walks each source once, forward, with its deletions among its
/// live data, and so does what consumes it. What is no longer needed is purged on the way, by the rules that the other
/// kinds of compaction apply ([org.apache.cassandra.db.partitions.PurgeFunction],
/// [org.apache.cassandra.db.rows.Row#purge]): tombstones and expired data that are older than `gc_grace_seconds` and
/// that no sstable outside the compaction could have older data for, with expired cells that have to stay turned
/// into tombstones. The result is given as [PartitionTrieSections], of which each output sstable takes the run of
/// partitions that it is to hold as one trie (see [org.apache.cassandra.db.compaction.writers.CompactionAwareWriter#append(PartitionTrieSections)]).
///
/// Nothing is made of the partitions, rows or cells on the way other than what the merge and the purge have to
/// change: the content objects go from the readers of the sources to the writer as they are.
///
/// ### What is copied
///
/// Where the merge has something that only one source has, and nothing has to be done to it, the result is that
/// source's branch as it is. A source that is a trie sstable has it in the form that the result is written in, and
/// the writer of the result can then copy the bytes in place of walking the branch (see "Copying stored branches" in
/// `OnDiskTrie.md` and [PartitionTrieSource#partitionTrie(Range, boolean)]). This is done for the sources that number
/// their columns as the result does ([#canTakeStored]). What is copied can be a part of a partition, e.g. a
/// run of rows that the other sources have nothing among, or any number of whole partitions; the latter only if the
/// writer has no use for their keys, and if no writer switch can fall among them. A writer of trie sstables needs
/// their keys for its filter, unless this can be made of the filters of the sources. The deletions in a partition
/// that is copied go with it.
///
/// Where several of these sources have something, e.g. new versions of the same rows, the writer merges the bytes that
/// they have stored, which takes choosing between the serialized versions of a row's liveness or of a cell and copying
/// the one that wins ([org.apache.cassandra.db.partitions.PartitionTriePayloads], "Merging stored branches" in
/// `OnDiskTrie.md`). It does so under the same conditions, except that different versions of a counter are always
/// walked. The deletions of the partitions are merged and applied in the same way, where the timestamps that an sstable
/// has according to its statistics tell what they delete as a whole and what they do not apply to.
///
/// The least local deletion time that an sstable has tells whether anything of it may have to be purged now. If not, as
/// all of its tombstones and expiring data are too young, what is said above is all that is done with its branches. If so,
/// what it has goes through the merge also where no other source has anything, and the purge is a part of that
/// ([org.apache.cassandra.db.partitions.StoredPurger]). An sstable that may need this is walked if the table has counters
/// or a row cache, from which the partitions that nothing is left of have to be removed.
///
/// A partition that takes more than a page is walked down to what can be copied or merged. Where it has deletions of more
/// than single cells in any of the sources, this is what a deletion does not begin or end in the middle of, i.e. the walk
/// also goes to the ends of deleted ranges that have more in them than fits a page. What several sources have of such a
/// partition is always walked if the table has counters.
///
/// What is copied or merged like this is not walked, and its statistics in the result are made from the ones of its
/// sstables, except for what had to be looked at for the purge
/// (see [org.apache.cassandra.io.sstable.format.SSTableWriter#append(PartitionTrieSections, PartitionTrieSections.SectionEnd)]).
/// The partitions and rows that are merged or looked at are among the ones that the compaction reports, but the ones that
/// are copied are not counted, and neither are the versions of a row of which a deletion leaves nothing. The progress of
/// the compaction, its rate limit and the requests to stop it are dealt with when a partition is started or ended; when
/// partitions are taken whole, one is walked every now and then for this.
///
/// ### Columns
///
/// A trie sstable keys the columns of its rows by their indexes among the columns of its header, and the result does
/// so by the header that the writers of a compaction make for it ([SerializationHeader#make]), which lists the
/// columns of all sources. A source that lists fewer columns is presented with its indexes replaced by the ones of the
/// result as it is walked ([TrieBackedPartition#withRemappedColumnIndexes]); no row is rebuilt for this. The rows of
/// the sources that are not tries are given the indexes of the result when they are presented as a trie.
///
/// ### What it requires
///
/// See [#reasonNotApplicable]. The sources that are tries must have no data of columns that the table no longer has,
/// or has changed: such data is left out by the conversion to rows, which this does not do for them. The other kinds
/// of compaction take care of such sstables.
///
/// The features that a compaction with cursors does not have are not here either: tombstone sources (garbage
/// collection), indexes that are told of what a compaction removes, and strict liveness. The purging of the
/// Paxos table is not implemented.
public class CompactionTrie implements AutoCloseable
{
    private static final long NANOS_TO_UPDATE_PROGRESS = 100_000_000L;

    /// Told of the partitions as the walk leaves them. The ones that are taken in stored form are not walked.
    public interface PartitionListener
    {
        /// @param written whether anything is left of the partition, i.e. whether it is written
        void partitionDone(DecoratedKey key, boolean written);
    }

    private final OperationType type;
    private final AbstractCompactionController controller;
    private final RateLimiter limiter;
    private final long nowInSec;
    /// See [AbstractCompactionController#purgeableBefore].
    private final long purgeableBefore;
    private final PartitionListener listener;

    /// The sources that are tries.
    private final List<PartitionTrieSource> sources;
    /// The ones of them whose branches the result can take in the form that they are stored in, see [#canTakeStored].
    private final List<SSTableReader> storedSources;
    /// For each of the sources, the estimate of the data that precedes what is compacted of it.
    private final long[] dataBeforeStart;
    /// The total of what is compacted of them.
    private final long totalBytesOfTries;
    /// The scanners of the sources that are not tries.
    private final List<ISSTableScanner> scanners;
    private final long totalBytes;
    /// The size of what is compacted on disk, where the sources that are not tries can be compressed.
    private final long totalBytesOnDisk;
    private final Sections sections;

    /// The number of partitions and rows of the result that were merged from as many sources as the index plus one.
    /// What is counted as merged at index 0 is completed when the histograms are asked for.
    private final long[] mergedPartitionsHistogram;
    private final long[] mergedRowsHistogram;
    private long partitions;
    private long rows;

    private volatile long bytesRead;
    private long bytesReadWhenLimited;
    private long lastProgressUpdateNanos;

    /// @param sstables the sources, which this must be applicable to (see [#reasonNotApplicable])
    /// @param tokenRange the range of tokens to compact, null for all
    public CompactionTrie(OperationType type,
                          Collection<SSTableReader> sstables,
                          Range<Token> tokenRange,
                          AbstractCompactionController controller,
                          RateLimiter limiter,
                          long nowInSec,
                          PartitionListener listener)
    {
        this.type = type;
        this.controller = controller;
        this.limiter = limiter;
        this.nowInSec = nowInSec;
        this.purgeableBefore = controller.purgeableBefore();
        this.listener = listener;
        this.mergedPartitionsHistogram = new long[Math.max(sstables.size(), 1)];
        this.mergedRowsHistogram = new long[Math.max(sstables.size(), 1)];

        TableMetadata metadata = controller.realm.metadata();
        RegularAndStaticColumns columns = columns(sstables, metadata);

        this.sources = new ArrayList<>(sstables.size());
        this.storedSources = new ArrayList<>(sstables.size());
        this.dataBeforeStart = new long[sstables.size()];
        this.scanners = new ArrayList<>();
        List<BasicDeletionAwareTrie<Object, TrieTombstoneMarker>> tries = new ArrayList<>(sstables.size());
        long totalOfTries = 0;
        long totalScanned = 0;
        long totalScannedOnDisk = 0;
        try
        {
            for (SSTableReader sstable : sstables)
            {
                if (sstable instanceof PartitionTrieSource)
                {
                    PartitionTrieSource source = (PartitionTrieSource) sstable;

                    long start = tokenRange != null ? source.estimatedDataBefore(tokenRange.left.maxKeyBound()) : 0;
                    long end = tokenRange != null && !tokenRange.right.isMinimum() ? source.estimatedDataBefore(tokenRange.right.maxKeyBound())
                                                                                  : sstable.uncompressedLength();
                    dataBeforeStart[sources.size()] = start;
                    totalOfTries += Math.max(end - start, 0);
                    sources.add(source);

                    boolean storedBranches = canTakeStored(sstable, columns);
                    DeletionAwareTrie<Object, TrieTombstoneMarker> trie = source.partitionTrie(tokenRange, storedBranches);
                    if (trie != null)
                    {
                        tries.add(withColumnsOfResult(trie, sstable.header.columns(), columns));
                        if (storedBranches)
                            storedSources.add(sstable);
                    }
                }
                else
                {
                    ISSTableScanner scanner = sstable.getScanner(tokenRange);
                    scanners.add(scanner);
                    totalScanned += scanner.getLengthInBytes();
                    totalScannedOnDisk += scanner.getCompressedLengthInBytes();
                    tries.add(PartitionUpdateTrieView.of(new ScannedPartitions(scanner), columns));
                }
            }
        }
        catch (Throwable t)
        {
            throw Throwables.throwAsUncheckedException(closeScanners(t));
        }
        this.totalBytesOfTries = totalOfTries;
        this.totalBytes = totalOfTries + totalScanned;
        this.totalBytesOnDisk = totalOfTries + totalScannedOnDisk;

        BasicDeletionAwareTrie<Object, TrieTombstoneMarker> merged;
        if (tries.isEmpty())
            merged = DeletionAwareTrie.empty(TrieBackedPartition.BYTE_COMPARABLE_VERSION);
        else
            merged = BasicDeletionAwareTrie.merge(tries, new LiveResolver(), DELETION_RESOLVER, CompactionTrie::applyDeletion);

        this.sections = new Sections(merged, metadata, columns);
    }

    /// Whether the purge may change something of what has no local deletion time before the given one and no TTL greater
    /// than the given one: drop a tombstone, or turn expired data into one. (The local deletion time of data that expires
    /// is when it does.)
    private boolean mayPurge(long minLocalDeletionTime, int maxTTL)
    {
        return minLocalDeletionTime < purgeableBefore || minLocalDeletionTime <= nowInSec && maxTTL != Cell.NO_TTL;
    }

    /// Whether what the given source has can go to the result in the form that the source stores it in, i.e. without
    /// being walked, where the format of the two is one that can do this (see
    /// [PartitionTrieSource#partitionTrie(Range, boolean)]). This takes a source
    /// - that numbers its columns as the result does, as the numbers are in the keys of the cells;
    /// - that the purge changes nothing of, or for which the consumer can do what the walk would (see `Sections`): the
    ///   versions of a counter cannot be merged in this form if some are deleted, and the partitions that nothing is left
    ///   of have to be removed from the row cache, if there is one, which takes their keys.
    ///
    /// What only one source has is copied if the purge does not change anything of the source. What several sources for
    /// which this holds have is merged in the form that they store it in, and what is to be purged is left out by this.
    /// What a source for which it does not hold also has something of, or a deletion of one applies to, is walked.
    private boolean canTakeStored(SSTableReader sstable, RegularAndStaticColumns columns)
    {
        if (!CassandraRelevantProperties.TRIE_COMPACTION_COPIES_STORED_BRANCHES.getBoolean() || !sstable.header.columns().equals(columns))
            return false;
        StatsMetadata statistics = sstable.getSSTableMetadata();
        TableMetadata metadata = metadata();
        return !mayPurge(statistics.minLocalDeletionTime, statistics.maxTTL)
               || !metadata.isCounter() && !metadata.params.caching.cacheRows();
    }

    /// The partitions of a source that is not a trie, for the view that presents them as one
    /// ([PartitionUpdateTrieView]), which reads each to its end before it asks for the next.
    private static final class ScannedPartitions implements UnfilteredPartitionIterator
    {
        private final ISSTableScanner scanner;
        /// The partition that was returned last, until the next one is asked for.
        private UnfilteredRowIterator current;

        ScannedPartitions(ISSTableScanner scanner)
        {
            this.scanner = scanner;
        }

        @Override
        public TableMetadata metadata()
        {
            return scanner.metadata();
        }

        private void closeCurrent()
        {
            if (current == null)
                return;
            current.close();
            current = null;
        }

        @Override
        public boolean hasNext()
        {
            closeCurrent();
            return scanner.hasNext();
        }

        @Override
        public UnfilteredRowIterator next()
        {
            closeCurrent();
            current = scanner.next();
            return new WithoutStatistics(current);
        }

        @Override
        public void close()
        {
            closeCurrent();
            scanner.close();
        }
    }

    /// A partition whose statistics are given as not collected: the view decides by them whether a partition can have
    /// deletions, and the ones of an sstable are only as good as what was recorded when it was written.
    private static final class WithoutStatistics implements WrappingUnfilteredRowIterator
    {
        private final UnfilteredRowIterator partition;

        WithoutStatistics(UnfilteredRowIterator partition)
        {
            this.partition = partition;
        }

        @Override
        public UnfilteredRowIterator wrapped()
        {
            return partition;
        }

        @Override
        public EncodingStats stats()
        {
            return EncodingStats.NOT_COLLECTED;
        }
    }

    private Throwable closeScanners(Throwable accumulate)
    {
        return Throwables.close(accumulate, scanners);
    }

    /// The columns of the result of a compaction of the given sstables, by whose indexes it keys them. These are the
    /// columns of the header that the writer of the compaction makes for the sstables it compacts.
    public static RegularAndStaticColumns columns(Collection<SSTableReader> sstables, TableMetadata metadata)
    {
        return SerializationHeader.make(metadata, sstables).columns();
    }

    /// A map that leaves all transitions in place, for the rows whose columns have the indexes that the result gives
    /// them. Unlike the ones made for a list of columns, it also applies to indexes that take more than one byte.
    private static final TransitionMap NO_REMAPPING;
    static
    {
        int[] identity = new int[0x100];
        for (int i = 0; i < identity.length; ++i)
            identity[i] = i;
        NO_REMAPPING = TransitionMap.of(identity);
    }

    /// What replaces the indexes of the given columns of a source, which are all static or all regular, with the ones
    /// that they have among the columns of the result. Null if there is no such map
    /// (see [TrieBackedRow#columnIndexRemapping]).
    private static TransitionMap remapping(Columns sourceColumns, Columns resultColumns)
    {
        if (sourceColumns.equals(resultColumns))
            return NO_REMAPPING;
        return TrieBackedRow.columnIndexRemapping(sourceColumns,
                                                  TrieBackedRow.columnIdsMap(sourceColumns),
                                                  TrieBackedRow.columnIdsMap(resultColumns));
    }

    /// The trie of a source that lists the given columns, presented with the indexes that the result gives them.
    private static DeletionAwareTrie<Object, TrieTombstoneMarker> withColumnsOfResult(DeletionAwareTrie<Object, TrieTombstoneMarker> trie,
                                                                                      RegularAndStaticColumns sourceColumns,
                                                                                      RegularAndStaticColumns resultColumns)
    {
        return TrieBackedPartition.withRemappedColumnIndexes(trie,
                                                             remapping(sourceColumns.statics, resultColumns.statics),
                                                             remapping(sourceColumns.regulars, resultColumns.regulars));
    }

    /// Why a compaction of the given sstables of the given table cannot be done with tries, null if it can. This is
    /// about the sstables only; what else can be in the way is for the caller to check.
    public static String reasonNotApplicable(Collection<SSTableReader> sstables, TableMetadata metadata)
    {
        for (SSTableReader sstable : sstables)
            if (sstable.header == null)
                return "sstables without header";

        RegularAndStaticColumns columns = columns(sstables, metadata);
        for (SSTableReader sstable : sstables)
        {
            // What is read as rows has the columns that the table has for them, and is given the indexes of the result.
            if (!(sstable instanceof PartitionTrieSource))
                continue;

            RegularAndStaticColumns sourceColumns = sstable.header.columns();
            for (ColumnMetadata column : sourceColumns)
                if (!column.equals(metadata.getColumn(column.name)))
                    return "tries with dropped or changed columns";

            if (remapping(sourceColumns.statics, columns.statics) == null || remapping(sourceColumns.regulars, columns.regulars) == null)
                return "tries with columns that cannot be renumbered";
        }
        return null;
    }

    /// The partitions of the result, to be given to the writer of the compaction. Closed together with this object.
    public PartitionTrieSections partitions()
    {
        return sections;
    }

    @Override
    public void close()
    {
        Throwable failure = null;
        try
        {
            sections.close();
        }
        catch (Throwable t)
        {
            failure = t;
        }
        // The walk closes the scanners that it has started with; one that was not started has them still open.
        Throwables.maybeFail(closeScanners(failure));
    }

    /// See [CompactionCursor#createOperation].
    public TableOperation createOperation(TableOperation.Progress progress)
    {
        return new AbstractTableOperation()
        {
            @Override
            public Progress getProgress()
            {
                return progress;
            }

            @Override
            public boolean isGlobal()
            {
                return false;
            }
        };
    }

    public TableMetadata metadata()
    {
        return controller.realm.metadata();
    }

    /// An estimate of how much of the data of the sources precedes the partition that the walk is in. This can be
    /// called from other threads.
    long bytesRead()
    {
        return bytesRead;
    }

    long totalBytes()
    {
        return totalBytes;
    }

    long totalSourcePartitions()
    {
        return Arrays.stream(mergedPartitionsHistogram()).reduce(0L, Long::sum);
    }

    long totalSourceRows()
    {
        return Arrays.stream(mergedRowsHistogram()).reduce(0L, Long::sum);
    }

    long[] mergedPartitionsHistogram()
    {
        return completed(mergedPartitionsHistogram, partitions);
    }

    long[] mergedRowsHistogram()
    {
        return completed(mergedRowsHistogram, rows);
    }

    /// The resolvers are only asked about what more than one source has; the rest is what came from one.
    private static long[] completed(long[] histogram, long total)
    {
        long[] completed = histogram.clone();
        long merged = 0;
        for (int i = 1; i < completed.length; ++i)
            merged += completed[i];
        completed[0] = Math.max(total - merged, 0);
        return completed;
    }

    private void updateProgress(PartitionPosition position)
    {
        long read = 0;
        for (int i = 0; i < sources.size(); ++i)
            read += Math.max(sources.get(i).estimatedDataBefore(position) - dataBeforeStart[i], 0);
        read = Math.min(read, totalBytesOfTries);
        for (ISSTableScanner scanner : scanners)
            read += scanner.getBytesScanned();
        bytesRead = read;

        // The data files of tries are not compressed; the ones of the other sources can be.
        double compressionRatio = totalBytes > 0 ? (double) totalBytesOnDisk / totalBytes : 1.0;
        if (CompactionManager.instance.compactionRateLimiterAcquire(limiter, read, bytesReadWhenLimited, compressionRatio))
            bytesReadWhenLimited = read;
    }

    /// Merges what the sources have at the same place in a partition.
    private final class LiveResolver implements Trie.CollectionMergeResolver<Object>
    {
        @Override
        public Object resolve(Object c1, Object c2)
        {
            if (count(c1, 2))
                return TrieBackedPartition.PARTITION_MARKER;
            return TrieBackedRow.mergeData(c1, c2);
        }

        @Override
        public Object resolve(Collection<Object> contents)
        {
            Iterator<Object> it = contents.iterator();
            Object merged = it.next();
            if (count(merged, contents.size()))
                return TrieBackedPartition.PARTITION_MARKER;
            while (it.hasNext())
                merged = TrieBackedRow.mergeData(merged, it.next());
            return merged;
        }

        /// Returns true if the content is the marker of a partition, which is all there is to merging it.
        private boolean count(Object content, int versions)
        {
            if (content instanceof TrieBackedPartition.PartitionMarker)
            {
                ++mergedPartitionsHistogram[versions - 1];
                return true;
            }
            // The liveness of a row is what marks it.
            if (content instanceof LivenessInfo)
                ++mergedRowsHistogram[versions - 1];
            return false;
        }
    }

    private static final Trie.CollectionMergeResolver<TrieTombstoneMarker> DELETION_RESOLVER = new Trie.CollectionMergeResolver<>()
    {
        @Override
        public TrieTombstoneMarker resolve(TrieTombstoneMarker c1, TrieTombstoneMarker c2)
        {
            return c1.mergeWith(c2);
        }

        @Override
        public TrieTombstoneMarker resolve(Collection<TrieTombstoneMarker> contents)
        {
            return TrieTombstoneMarker.merge(contents);
        }
    };

    /// Applies a deletion of one source to what another has.
    private static Object applyDeletion(TrieTombstoneMarker deletion, Object content)
    {
        // The deletion of a partition is at its root, where the marker of the partition is.
        if (content instanceof TrieBackedPartition.PartitionMarker)
            return content;
        return TrieBackedRow.deleteData(deletion, content);
    }

    /// The walk of the merged trie, which purges what it passes.
    private final class Sections extends PartitionTrieSections
    {
        private final long gcBefore = controller.gcBefore;
        private final boolean onlyPurgeRepairedTombstones = controller.realm.onlyPurgeRepairedTombstones();
        private final long oldestUnrepairedTombstone = controller.compactingRepaired() ? Long.MAX_VALUE : Integer.MIN_VALUE;

        private DecoratedKey currentKey;
        private boolean ignoreGcGraceSeconds;
        /// Tells whether data with a given timestamp can be purged from the current partition, i.e. whether no sstable
        /// outside the compaction can have older data of the partition. Looked up when first needed.
        private LongPredicate purgeEvaluator;

        private final DeletionPurger purger = (timestamp, localDeletionTime) ->
                                              !(onlyPurgeRepairedTombstones && localDeletionTime >= oldestUnrepairedTombstone)
                                              && (localDeletionTime < gcBefore || ignoreGcGraceSeconds)
                                              && purgeEvaluator().test(timestamp);
        private final TrieTombstonePurger tombstonePurger = new TrieTombstonePurger(purger);

        /// Counts the times that whole partitions could be presented as they are stored, to look at the clock only
        /// once in a number of them.
        private int storedPartitionsOffered;
        /// Set when it is time for a partition to be walked, until one is.
        private boolean walkNextPartition;
        /// The number of times that something was taken as it is stored: with whole partitions in it, and as a part
        /// of a partition.
        private long storedPartitionsTaken;
        private long storedInPartitionsTaken;
        /// The number of partitions and rows that were merged or looked at in the form that they are stored in, and of the
        /// partitions among them of which something was left.
        private long storedRowsMerged;
        private long storedPartitionsWritten;
        private final StoredPurge storedPurge = new StoredPurge();

        Sections(BasicDeletionAwareTrie<Object, TrieTombstoneMarker> merged, TableMetadata metadata, RegularAndStaticColumns columns)
        {
            super(merged, metadata.partitioner, columns, TrieBackedPartition.BYTE_COMPARABLE_VERSION);
        }

        /// Whether tombstones are purged from the partition before their time. This can be asked for while the compaction is
        /// running, and is then ignored: the sources that are not examined because of `purgeableBefore` would keep theirs,
        /// inside of others that the walk purges.
        private boolean ignoresGcGrace(DecoratedKey key)
        {
            return purgeableBefore > gcBefore && controller.realm.shouldIgnoreGcGraceForKey(key);
        }

        private LongPredicate purgeEvaluator()
        {
            if (purgeEvaluator == null)
                purgeEvaluator = controller.getPurgeEvaluator(currentKey);
            return purgeEvaluator;
        }

        @Override
        protected void partitionStarted(DecoratedKey key)
        {
            ++partitions;
            walkNextPartition = false;
            currentKey = key;
            purgeEvaluator = null;
            ignoreGcGraceSeconds = ignoresGcGrace(key);
            tombstonePurger.startPartition();

            long now = Clock.Global.nanoTime();
            if (now - lastProgressUpdateNanos > NANOS_TO_UPDATE_PROGRESS)
            {
                lastProgressUpdateNanos = now;
                updateProgress(key);
            }
        }

        @Override
        protected void partitionEnded(DecoratedKey key, boolean hasData)
        {
            // As for the partitions that the other kinds of compaction find empty after the purge.
            if (!hasData && type == OperationType.COMPACTION)
                controller.realm.invalidateCachedPartition(key);
            listener.partitionDone(key, hasData);
        }

        @Override
        protected boolean presentsStored(boolean insidePartition)
        {
            if (storedSources.isEmpty())
                return false;
            if (insidePartition)
                return true;

            // The progress of the compaction, the limit on its rate and the requests to stop it are all dealt with
            // when a partition starts or ends, which the ones that are taken as they are stored do not. When none
            // has for a while, the next one is walked.
            if (walkNextPartition)
                return false;
            if ((++storedPartitionsOffered & 31) != 0 || Clock.Global.nanoTime() - lastProgressUpdateNanos <= NANOS_TO_UPDATE_PROGRESS)
                return true;
            walkNextPartition = true;
            return false;
        }

        @Override
        protected void storedTaken(boolean insidePartition, byte[] path, int length)
        {
            if (insidePartition)
                ++storedInPartitionsTaken;
            else
                ++storedPartitionsTaken;
        }

        @Override
        public void storedMerged(long[] partitionsByVersions, long[] rowsByVersions, long partitionsLeftOut)
        {
            long mergedPartitions = addMerged(partitionsByVersions, mergedPartitionsHistogram);
            partitions += mergedPartitions;
            storedPartitionsWritten += mergedPartitions - partitionsLeftOut;
            long mergedRows = addMerged(rowsByVersions, mergedRowsHistogram);
            rows += mergedRows;
            storedRowsMerged += mergedRows;
        }

        /// Adds the numbers by versions to the given histogram, and returns their sum. What there is only one version of
        /// is not merged, and is in the histogram as what the others leave of the total (see [#completed]).
        private long addMerged(long[] byVersions, long[] histogram)
        {
            long total = byVersions[1];
            for (int versions = 2; versions < byVersions.length && versions <= histogram.length; ++versions)
            {
                histogram[versions - 1] += byVersions[versions];
                total += byVersions[versions];
            }
            return total;
        }

        @Override
        public StoredPurger storedPurger()
        {
            return storedPurge;
        }

        /// The purge of what the consumer takes in the form that it is stored in, by the rules of [#purger].
        private final class StoredPurge implements StoredPurger
        {
            /// Tells what can be purged from any partition, null if this was not looked up for the branch.
            private LongPredicate evaluatorForAll;
            /// Gives the path of the partition, null for the one that the walk is in.
            private Supplier<byte[]> path;
            /// What was looked up for the partition, null and invalid if nothing was.
            private DecoratedKey key;
            private boolean ignoresGcGrace;
            private LongPredicate evaluator;

            @Override
            public long nowInSec()
            {
                return nowInSec;
            }

            @Override
            public boolean mayChange(long minLocalDeletionTime, int maxTTL)
            {
                return mayPurge(minLocalDeletionTime, maxTTL);
            }

            @Override
            public void startBranch()
            {
                path = null;
                evaluatorForAll = null;
            }

            @Override
            public void startPartition(Supplier<byte[]> path)
            {
                this.path = path;
                key = null;
                evaluator = null;
            }

            @Override
            public boolean shouldPurge(long timestamp, long localDeletionTime)
            {
                if (path == null)
                    return purger.shouldPurge(timestamp, localDeletionTime);
                if (localDeletionTime >= purgeableBefore)
                    return false;
                if (localDeletionTime >= gcBefore)
                {
                    lookUpKey();
                    if (!ignoresGcGrace)
                        return false;
                }

                // Often there is no older data in any partition, which can be told without making the key of this one. As the
                // memtables can get some at any time, what is found is kept, for both ends of a deletion to be treated alike.
                if (evaluatorForAll == null)
                    evaluatorForAll = controller.getPurgeEvaluatorForAllPartitions();
                if (evaluatorForAll.test(timestamp))
                    return true;
                if (evaluator == null)
                {
                    lookUpKey();
                    evaluator = controller.getPurgeEvaluatorInAnyOrder(key);
                }
                return evaluator.test(timestamp);
            }

            private void lookUpKey()
            {
                if (key != null)
                    return;
                byte[] bytes = path.get();
                key = key(bytes, bytes.length);
                ignoresGcGrace = ignoresGcGrace(key);
            }

            @Override
            public TrieTombstoneMarker.Covering remaining(TrieTombstoneMarker.Kind kind)
            {
                return tombstonePurger.remaining(kind);
            }
        }

        @Override
        public Collection<SSTableReader> storedSources()
        {
            return storedSources;
        }

        @Override
        protected Object mapLive(Object content)
        {
            if (content instanceof CellData)
                return ((CellData<?, ?>) content).purge(purger, nowInSec);

            if (content instanceof LivenessInfo)
            {
                ++rows;
                LivenessInfo liveness = (LivenessInfo) content;
                return purger.shouldPurge(liveness, nowInSec) ? LivenessInfo.EMPTY : liveness;
            }

            // the marker of a complex column
            return content;
        }

        @Override
        protected TrieTombstoneMarker mapMarker(TrieTombstoneMarker marker)
        {
            return tombstonePurger.purge(marker);
        }
    }

    /// The number of partitions of the result that were not walked, but merged or looked at in the form that they are
    /// stored in. The listener is not told of these.
    long storedPartitionsWritten()
    {
        return sections.storedPartitionsWritten;
    }

    /// Called when the walk is complete.
    public void complete()
    {
        bytesRead = totalBytes;
        STORED_TAKEN_WITH_PARTITIONS.addAndGet(sections.storedPartitionsTaken);
        STORED_TAKEN_IN_PARTITIONS.addAndGet(sections.storedInPartitionsTaken);
        STORED_ROWS_MERGED.addAndGet(sections.storedRowsMerged);
    }

    /// The number of times that the compactions of this node have copied something in the form that a source stores
    /// it in, in place of walking it: with whole partitions in it, and as a part of a partition (see [#canTakeStored]).
    @VisibleForTesting
    public static final AtomicLong STORED_TAKEN_WITH_PARTITIONS = new AtomicLong();
    @VisibleForTesting
    public static final AtomicLong STORED_TAKEN_IN_PARTITIONS = new AtomicLong();
    /// The number of rows that they have merged, or looked at for the purge, in that form.
    @VisibleForTesting
    public static final AtomicLong STORED_ROWS_MERGED = new AtomicLong();
}
