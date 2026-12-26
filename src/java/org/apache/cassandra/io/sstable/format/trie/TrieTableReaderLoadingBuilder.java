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

import java.io.IOError;
import java.io.IOException;
import java.util.Collections;
import java.util.Optional;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.IOOptions;
import org.apache.cassandra.io.sstable.KeyReader;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.format.FilterComponent;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReaderLoadingBuilder;
import org.apache.cassandra.io.sstable.format.StatsComponent;
import org.apache.cassandra.io.sstable.metadata.MetadataType;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.io.sstable.metadata.ValidationMetadata;
import org.apache.cassandra.io.storage.StorageProvider;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileOutputStreamPlus;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.metrics.TableMetrics;
import org.apache.cassandra.utils.FilterFactory;
import org.apache.cassandra.utils.IFilter;
import org.apache.cassandra.utils.QuotientFilterBuilder;
import org.apache.cassandra.utils.QuotientFilterMerger;
import org.apache.cassandra.utils.Throwables;

import static com.google.common.base.Preconditions.checkArgument;
import static org.apache.cassandra.config.CassandraRelevantProperties.BF_RECREATE_ON_FP_CHANCE_CHANGE;

/// Opens an existing sstable of the trie format: the statistics with the serialization header, the bloom filter and
/// the data file. The first and last key come from the statistics.
public class TrieTableReaderLoadingBuilder extends SSTableReaderLoadingBuilder<TrieTableReader, TrieTableReader.Builder>
{
    private static final Logger logger = LoggerFactory.getLogger(TrieTableReaderLoadingBuilder.class);

    public TrieTableReaderLoadingBuilder(SSTable.Builder<?, ?> builder)
    {
        super(builder);
    }

    /// The builder of the handle the data file is read through. The file is read by following pointers between
    /// pages, of the size the page-aware trie writer packs nodes into, in the access mode of data files.
    static FileHandle.Builder dataFileBuilder(Descriptor descriptor, IOOptions ioOptions, ChunkCache chunkCache)
    {
        return StorageProvider.instance.fileHandleBuilderFor(descriptor, Components.DATA)
                                       .bufferSize(PageAware.PAGE_SIZE)
                                       .withChunkCache(chunkCache)
                                       .mmapped(ioOptions.defaultDiskAccessMode);
    }

    @Override
    public KeyReader buildKeyReader(TableMetrics tableMetrics) throws IOException
    {
        // A reader of the keys needs all that a reader of the sstable has but the bloom filter.
        throw new UnsupportedOperationException("The keys of a trie sstable are read through its reader");
    }

    /// Whether the filter of the sstable is not loaded because the table now asks for another chance of a false positive
    /// than it was made for, and the node is set to recreate such filters.
    private boolean needsNewFilter(ValidationMetadata validationMetadata)
    {
        return BF_RECREATE_ON_FP_CHANCE_CHANGE.getBoolean()
               && !FilterComponent.isFPChanceDiffNegligible(tableMetadataRef.getLocal().params.bloomFilterFpChance,
                                                            validationMetadata.bloomFilterFPChance);
    }

    /// Makes the filter of the sstable for the chance of a false positive that the table asks for now, of the one that
    /// it has, and saves it. Returns null if that is not possible.
    private IFilter filterForNewChance(ValidationMetadata validationMetadata, DecoratedKey first, DecoratedKey last)
    {
        double chance = tableMetadataRef.getLocal().params.bloomFilterFpChance;
        File file = descriptor.fileFor(Components.FILTER);
        QuotientFilterMerger current = QuotientFilterMerger.open(Collections.singletonList(file));
        if (current == null)
            return null;

        try (QuotientFilterBuilder filter = FilterFactory.getQuotientFilterForWrite(chance, OperationType.UNKNOWN, current))
        {
            filter.add(first);
            filter.add(last);
            // If there was no memory for all of it, compactions still need the filter that there is.
            if (!filter.isMergeable())
                return null;

            // The file that is replaced is all that there is to make the filter of.
            File newFile = descriptor.tmpFileFor(Components.FILTER);
            try (FileOutputStreamPlus out = newFile.newOutputStream(File.WriteMode.OVERWRITE))
            {
                filter.serialize(out, descriptor.version.hasOldBfFormat());
                out.sync();
            }
            newFile.move(file);
            StatsComponent.load(descriptor, MetadataType.values())
                          .with(validationMetadata.withBloomFilterFPChance(chance))
                          .save(descriptor);
            return filter.sharedCopy();
        }
        catch (IOException | RuntimeException | IOError e)
        {
            logger.warn("The filter of {} could not be made again for a chance of {}", descriptor, chance, e);
            return null;
        }
    }

    /// Loads the filter of the sstable, made for another chance than the table asks for now, which is better than none.
    private IFilter existingFilter()
    {
        try
        {
            return FilterComponent.load(descriptor);
        }
        catch (IOException e)
        {
            logger.warn("The filter of {} cannot be loaded, reads will not be filtered", descriptor, e);
            return null;
        }
    }

    @Override
    protected void openComponents(TrieTableReader.Builder builder, SSTable.Owner owner, boolean validate, boolean online) throws IOException
    {
        try
        {
            StatsComponent statsComponent = StatsComponent.load(descriptor, MetadataType.STATS, MetadataType.VALIDATION, MetadataType.HEADER, MetadataType.COMPACTION);
            builder.setSerializationHeader(statsComponent.serializationHeader(descriptor, builder.getTableMetadataRef().getLocal(), !online));
            checkArgument(!online || builder.getSerializationHeader() != null);

            StatsMetadata statsMetadata = statsComponent.statsMetadata();
            builder.setStatsMetadata(statsMetadata);
            builder.setCompactionMetadata(Optional.ofNullable(statsComponent.compactionMetadata()));
            ValidationMetadata validationMetadata = statsComponent.validationMetadata();
            validatePartitioner(builder.getTableMetadataRef().getLocal(), validationMetadata);

            IPartitioner partitioner = tableMetadataRef.getLocal().partitioner;
            DecoratedKey first = partitioner.decorateKey(statsMetadata.firstKey);
            DecoratedKey last = partitioner.decorateKey(statsMetadata.lastKey);
            builder.setFirst(first);
            builder.setLast(last);

            IFilter filter = online ? FilterComponent.maybeLoadBloomFilter(descriptor, components, tableMetadataRef.get(), validationMetadata) : null;
            if (filter == null && online && validationMetadata != null && needsNewFilter(validationMetadata))
            {
                filter = filterForNewChance(validationMetadata, first, last);
                if (filter == null)
                    filter = existingFilter();
            }
            builder.setFilter(filter != null ? filter : FilterFactory.AlwaysPresent);

            builder.setDataFile(dataFileBuilder(descriptor, ioOptions, chunkCache).complete());
        }
        catch (IOException | RuntimeException | Error ex)
        {
            // in case of failure, close only those components which have been opened in this try-catch block
            Throwables.closeNonNullAndAddSuppressed(ex, builder.getDataFile(), builder.getFilter());
            throw ex;
        }
    }
}
