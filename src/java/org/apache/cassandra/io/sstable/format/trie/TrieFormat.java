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
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.memtable.Flushing;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.GaugeProvider;
import org.apache.cassandra.io.sstable.IScrubber;
import org.apache.cassandra.io.sstable.MetricsProviders;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.SSTableMultiWriter;
import org.apache.cassandra.io.sstable.filter.BloomFilterMetrics;
import org.apache.cassandra.io.sstable.format.AbstractSSTableFormat;
import org.apache.cassandra.io.sstable.format.FilterComponent;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableReaderLoadingBuilder;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.io.sstable.format.StatsComponent;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.metadata.MetadataType;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/// The trie sstable format: an sstable whose data file is the serialized form of a trie that holds the content of the
/// sstable the way a trie memtable holds the content of a table (see `TrieMemtable.md` and `OnDiskTrie.md`), i.e. a
/// deletion-aware trie keyed by partition key, clustering, column and cell path, written with the page-aware node
/// writer ([org.apache.cassandra.db.tries.OnDiskNodeWriterPageAware]).
///
/// This is the minimal version of the format: it has what it takes to be written and read through the interfaces
/// that the row formats are written and read through, and nothing that those do not need.
/// - It is written by an ordinary [SSTableWriter], from the rows that the writers of sstables append: they are
///   converted to the form of a trie on the fly ([org.apache.cassandra.db.partitions.PartitionUpdateTrieView]) and
///   walked into the data file (see [TrieTableWriter]).
/// - Where the data is a trie already, it is written as one: a flush gives the writer the trie of the memtable, and
///   a compaction that has sstables of this format among its sources merges the tries of its sources and gives the
///   writers the result ([org.apache.cassandra.db.compaction.CompactionTrie], which also says what can be in the
///   way of that). Other compactions read and write rows.
/// - It is read through the row interfaces of [SSTableReader], with partitions presented by
///   [org.apache.cassandra.db.partitions.TrieBackedPartition] over tails of the trie, which copies each row out of
///   the trie as the row is returned (see [TrieTableReader]).
/// - The data file is the on-disk trie as it stands, with the payloads that the serialized form of a partition update
///   has ([org.apache.cassandra.db.partitions.PartitionTriePayloads]), numbering the columns by their position
///   among the columns of the sstable's serialization header. The times of a payload are encoded against the
///   payloads above it and not against the statistics of the sstable, so the branch of a partition does not depend
///   on the sstable that it is in. The file has no metadata of its own, not even per partition, and is neither
///   compressed nor encrypted.
/// - It has no positions in the sense the row formats have. Whatever needs them for more than an estimate, or reads
///   the data file directly, is not supported: streaming an sstable of this format out, storage-attached and SASI
///   indexes, scrub and verify, compaction by sstable cursors (which falls back to iterators when one of its sources
///   is of this format), and the garbage collection of overlapping tombstones.
///
/// The format is never the one a node selects by default, and is not registered when a storage compatibility mode is
/// in effect ([org.apache.cassandra.utils.StorageCompatibilityMode#allowsSstableFormat]): no earlier release reads it.
///
/// ### Components
///
/// - Data: the trie. Its root is the last thing in the file.
/// - Statistics, Filter, Digest, CRC and TOC, as in the other formats. The filter is a bloom filter of the tokens of
///   the partitions if the tokens of the partitioner are longs ([TokenFilter]), and one of their keys otherwise.
/// - Tokens, where the filter is one of tokens: the tokens of the partitions in their order ([StoredTokens]). The
///   filter of what a compaction writes is made of the tokens of its sources, so that the partitions which it takes
///   from them in the form that they are stored in need not show their keys. A filter that is missing or damaged
///   when an sstable is opened is made again of them, unless filters are loaded lazily, and so is one for another
///   chance of a false positive than the table asks for if the node is set to recreate those.
///
/// There is no index component: the trie is its own index.
public class TrieFormat extends AbstractSSTableFormat<TrieTableReader, TrieTableWriter>
{
    private static final Logger logger = LoggerFactory.getLogger(TrieFormat.class);

    public static final String NAME = "trie";

    private final Version latestVersion = new TrieVersion(this, TrieVersion.current_version);
    static final TrieTableReaderFactory readerFactory = new TrieTableReaderFactory();
    static final TrieTableWriterFactory writerFactory = new TrieTableWriterFactory();

    public static class Components extends SSTableFormat.Components
    {
        public static class Types extends SSTableFormat.Components.Types
        {
            /// The tokens of the partitions, which the filters of what compactions write are made of, see
            /// [StoredTokens].
            public static final Component.Type TOKENS = Component.Type.createSingleton("TOKENS", "Tokens.db", true, TrieFormat.class);
        }

        public static final Component TOKENS = Types.TOKENS.getSingleton();

        private static final Set<Component> REQUIRED_COMPONENTS = ImmutableSet.of(DATA, STATS);

        private static final Set<Component> PRIMARY_COMPONENTS = ImmutableSet.of(DATA);

        private static final Set<Component> MUTABLE_COMPONENTS = ImmutableSet.of(STATS);

        private static final Set<Component> UPLOAD_COMPONENTS = ImmutableSet.of(DATA, TOKENS, STATS);

        private static final Set<Component> BATCH_COMPONENTS = ImmutableSet.of(DATA, FILTER, TOKENS, STATS);

        private static final Set<Component> ALL_COMPONENTS = ImmutableSet.of(DATA,
                                                                             STATS,
                                                                             FILTER,
                                                                             TOKENS,
                                                                             DIGEST,
                                                                             DIGEST_CRC32C,
                                                                             DIGEST_CRC64NVME,
                                                                             CRC,
                                                                             TOC);

        private static final Set<Component> GENERATED_ON_LOAD_COMPONENTS = ImmutableSet.of(FILTER);
    }

    public TrieFormat(Map<String, String> options)
    {
        super(NAME, options);
    }

    public static boolean is(SSTableFormat<?, ?> format)
    {
        return format.name().equals(NAME);
    }

    /// What reads the filter component of the sstables of tables with the given partitioner: a filter of tokens
    /// ([TokenFilter]) where the format uses these, and a filter of keys as in the other formats otherwise.
    static FilterComponent.Loader filterLoader(IPartitioner partitioner)
    {
        return TokenFilter.isUsedWith(partitioner) ? TokenFilter::loadComponent : FilterComponent::load;
    }

    public static TrieFormat getInstance()
    {
        return (TrieFormat) Objects.requireNonNull(DatabaseDescriptor.getSSTableFormats().get(NAME), "Unknown SSTable format: " + NAME);
    }

    @Override
    public Version getLatestVersion()
    {
        return latestVersion;
    }

    /// Identifies the form in which the data file of an sstable of the given version of this format, whose header
    /// lists the given columns, stores its content: the bytes of a branch of one such file are the same branch in
    /// another whose form is equal, which lets a writer copy them (see [TrieTableReader#partitionTrie]
    /// and [org.apache.cassandra.db.partitions.PartitionTriePayloads#serializers(Object)]).
    static Object storedForm(Version version, RegularAndStaticColumns columns)
    {
        return List.of(version.version, columns);
    }

    @Override
    public Version getVersion(String version)
    {
        return new TrieVersion(this, version);
    }

    @Override
    public TrieTableWriterFactory getWriterFactory()
    {
        return writerFactory;
    }

    @Override
    public TrieTableReaderFactory getReaderFactory()
    {
        return readerFactory;
    }

    @Override
    public Set<Component> requiredComponents()
    {
        return Components.REQUIRED_COMPONENTS;
    }

    @Override
    public Set<Component> primaryComponents()
    {
        return Components.PRIMARY_COMPONENTS;
    }

    @Override
    public Set<Component> batchComponents()
    {
        return Components.BATCH_COMPONENTS;
    }

    @Override
    public Set<Component> uploadComponents()
    {
        return Components.UPLOAD_COMPONENTS;
    }

    @Override
    public Set<Component> mutableComponents()
    {
        return Components.MUTABLE_COMPONENTS;
    }

    @Override
    public Set<Component> allComponents()
    {
        return Components.ALL_COMPONENTS;
    }

    @Override
    public Set<Component> generatedOnLoadComponents()
    {
        return Components.GENERATED_ON_LOAD_COMPONENTS;
    }

    @Override
    public SSTableFormat.KeyCacheValueSerializer<TrieTableReader, ?> getKeyCacheValueSerializer()
    {
        throw new AssertionError("Trie sstables do not use the key cache");
    }

    @Override
    public boolean supportsCursorCompaction()
    {
        // The cursors read a data file that is made of rows.
        return false;
    }

    @Override
    public boolean supportsTrieCompaction()
    {
        // See TrieTableReader#partitionTrie and TrieTableWriter#append(PartitionTrieSections, Predicate).
        return true;
    }

    @Override
    public boolean supportsStreaming()
    {
        // What is sent of an sstable is sections of its data file, for the receiver to read as partitions.
        return false;
    }

    @Override
    public IScrubber getScrubber(ColumnFamilyStore cfs, LifecycleTransaction transaction, OutputHandler outputHandler, IScrubber.Options options)
    {
        throw new UnsupportedOperationException("Scrubbing is not supported for trie sstables");
    }

    @Override
    public MetricsProviders getFormatSpecificMetricsProviders()
    {
        return TrieTableSpecificMetricsProviders.instance;
    }

    @Override
    public void deleteOrphanedComponents(Descriptor descriptor, Set<Component> components)
    {
        File dataFile = descriptor.fileFor(SSTableFormat.Components.DATA);
        if (components.contains(SSTableFormat.Components.DATA) && dataFile.length() > 0)
            return;

        // without the data file the other components are of no use
        logger.warn("Removing orphans for {}: {}", descriptor, components);
        for (Component component : components)
        {
            File file = descriptor.fileFor(component);
            if (file.exists())
                file.delete();
        }
    }

    @Override
    public void delete(Descriptor desc)
    {
        try
        {
            logger.debug("Deleting sstable: {}", desc);
            List<Component> components = Lists.newArrayList(Sets.intersection(allComponents(), desc.discoverComponents()));
            if (components.remove(SSTableFormat.Components.DATA))
                components.add(0, SSTableFormat.Components.DATA); // DATA component should be first

            for (Component component : components)
            {
                logger.trace("Deleting component {} of {}", component, desc);
                desc.fileFor(component).deleteIfExists();
            }
        }
        catch (Throwable t)
        {
            JVMStabilityInspector.inspectThrowable(t);
        }
    }

    static class TrieTableReaderFactory implements SSTableReaderFactory<TrieTableReader, TrieTableReader.Builder>
    {
        @Override
        public SSTableReader.Builder<TrieTableReader, TrieTableReader.Builder> builder(Descriptor descriptor)
        {
            return new TrieTableReader.Builder(descriptor);
        }

        @Override
        public SSTableReaderLoadingBuilder<TrieTableReader, TrieTableReader.Builder> loadingBuilder(Descriptor descriptor, TableMetadataRef tableMetadataRef, Set<Component> components)
        {
            return new TrieTableReaderLoadingBuilder(new SSTable.Builder<>(descriptor).setTableMetadataRef(tableMetadataRef)
                                                                                      .setComponents(components));
        }

        @Override
        public Pair<DecoratedKey, DecoratedKey> readKeyRange(Descriptor descriptor, IPartitioner partitioner) throws IOException
        {
            // The first and last key are in the statistics.
            if (!descriptor.fileFor(Components.STATS).exists())
                return null;
            StatsMetadata stats = StatsComponent.load(descriptor, MetadataType.STATS).statsMetadata();
            if (stats == null || stats.firstKey == null || stats.lastKey == null)
                return null;
            return Pair.create(partitioner.decorateKey(stats.firstKey), partitioner.decorateKey(stats.lastKey));
        }

        @Override
        public Class<TrieTableReader> getReaderClass()
        {
            return TrieTableReader.class;
        }
    }

    static class TrieTableWriterFactory implements SSTableWriterFactory<TrieTableWriter, TrieTableWriter.Builder>
    {
        @Override
        public TrieTableWriter.Builder builder(Descriptor descriptor)
        {
            return new TrieTableWriter.Builder(descriptor);
        }

        @Override
        public long estimateSize(SSTableWriter.SSTableSizeParameters parameters)
        {
            return (long) ((parameters.partitionKeysSize() // keys, as paths of the trie
                            + parameters.dataSize()) // data
                           * 1.2); // trie nodes, padding and the bloom filter
        }

        /// The writers of this format write what a memtable holds as one trie
        /// ([TrieTableWriter#append(Memtable.FlushablePartitionSet, java.util.function.BooleanSupplier)]). If the
        /// memtable gives its content as a trie, that trie is the data file as it is, which takes sstables whose
        /// columns are numbered like the ones of the trie: by their position among all the columns of the
        /// memtable's table rather than among the ones that have been written.
        @Override
        public SSTableMultiWriter createFlushWriter(ColumnFamilyStore cfs,
                                                    Memtable.FlushablePartitionSet<?> flushSet,
                                                    LifecycleTransaction txn,
                                                    Descriptor descriptor)
        {
            RegularAndStaticColumns columns = flushSet instanceof Memtable.TrieFlushablePartitionSet
                                              ? flushSet.metadata().regularAndStaticColumns()
                                              : flushSet.columns();
            return Flushing.createFlushWriter(cfs, flushSet, txn, descriptor, columns);
        }
    }

    static class TrieVersion extends Version
    {
        public static final String current_version = "aa";
        public static final String earliest_supported_version = "aa";

        // aa: the on-disk trie of CNDB-18906 in the page-aware layout, with the payloads of the serialized form of a
        //     partition update and no metadata; statistics as in bti-da

        private final boolean isLatestVersion;

        TrieVersion(TrieFormat format, String version)
        {
            super(format, version);
            isLatestVersion = version.compareTo(current_version) == 0;
        }

        @Override
        public boolean isLatestVersion()
        {
            return isLatestVersion;
        }

        @Override
        public int correspondingMessagingVersion()
        {
            return MessagingService.VERSION_50;
        }

        @Override
        public boolean hasCommitLogLowerBound()
        {
            return true;
        }

        @Override
        public boolean hasCommitLogIntervals()
        {
            return true;
        }

        @Override
        public boolean hasMaxCompressedLength()
        {
            return true;
        }

        @Override
        public boolean hasPendingRepair()
        {
            return true;
        }

        @Override
        public boolean hasIsTransient()
        {
            return true;
        }

        @Override
        public boolean hasMetadataChecksum()
        {
            return true;
        }

        @Override
        public boolean hasUIntDeletionTime()
        {
            return true;
        }

        @Override
        public boolean hasOldBfFormat()
        {
            return false;
        }

        @Override
        public boolean hasAccurateMinMax()
        {
            return false;
        }

        @Override
        public boolean hasLegacyMinMax()
        {
            return false;
        }

        @Override
        public boolean hasOriginatingHostId()
        {
            return true;
        }

        @Override
        public boolean hasImprovedMinMax()
        {
            return true;
        }

        @Override
        public boolean hasTokenSpaceCoverage()
        {
            return true;
        }

        @Override
        public boolean hasPartitionLevelDeletionsPresenceMarker()
        {
            return true;
        }

        @Override
        public boolean hasMisplacedPartitionLevelDeletionsPresenceMarker()
        {
            return false;
        }

        @Override
        public boolean hasKeyRange()
        {
            return true;
        }

        @Override
        public boolean indicesAreEncrypted()
        {
            return false;
        }

        @Override
        public boolean metadataIsEncrypted()
        {
            return false;
        }

        @Override
        public boolean isCompatible()
        {
            return version.compareTo(earliest_supported_version) >= 0 && version.charAt(0) <= current_version.charAt(0);
        }

        @Override
        public boolean isCompatibleForStreaming()
        {
            return isCompatible() && version.charAt(0) == current_version.charAt(0);
        }

        @Override
        public boolean hasZeroCopyMetadata()
        {
            return false;
        }

        @Override
        public boolean hasIncrementalNodeSyncMetadata()
        {
            return false;
        }

        @Override
        public boolean hasMaxColumnValueLengths()
        {
            return false;
        }

        @Override
        public ByteComparable.Version getByteComparableVersion()
        {
            return ByteComparable.Version.OSS50;
        }

        @Override
        public boolean hasImplicitlyFrozenTuples()
        {
            return true;
        }
    }

    private static class TrieTableSpecificMetricsProviders implements MetricsProviders
    {
        private static final TrieTableSpecificMetricsProviders instance = new TrieTableSpecificMetricsProviders();

        private final Iterable<GaugeProvider<?>> gaugeProviders = BloomFilterMetrics.instance.getGaugeProviders();

        @Override
        public Iterable<GaugeProvider<?>> getGaugeProviders()
        {
            return gaugeProviders;
        }
    }

    @SuppressWarnings("unused")
    public static class TrieFormatFactory implements Factory
    {
        @Override
        public String name()
        {
            return NAME;
        }

        @Override
        public SSTableFormat<?, ?> getInstance(Map<String, String> options)
        {
            return new TrieFormat(options);
        }
    }
}
