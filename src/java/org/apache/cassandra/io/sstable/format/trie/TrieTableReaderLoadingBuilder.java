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
import java.util.Optional;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.io.FSError;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.IOOptions;
import org.apache.cassandra.io.sstable.KeyReader;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.format.FilterComponent;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReaderLoadingBuilder;
import org.apache.cassandra.io.sstable.format.StatsComponent;
import org.apache.cassandra.io.sstable.format.TOCComponent;
import org.apache.cassandra.io.sstable.metadata.MetadataType;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.io.sstable.metadata.ValidationMetadata;
import org.apache.cassandra.io.storage.StorageProvider;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.metrics.TableMetrics;
import org.apache.cassandra.utils.FilterFactory;
import org.apache.cassandra.utils.IFilter;
import org.apache.cassandra.utils.Throwables;

import static com.google.common.base.Preconditions.checkArgument;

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

    /// Makes the filter of the sstable of the tokens that it keeps, and saves it; null if the table has no filter,
    /// the sstable has not kept its tokens, or they cannot be read. An sstable whose filter cannot be saved is
    /// opened with it all the same.
    private IFilter filterOfStoredTokens(ValidationMetadata validationMetadata)
    {
        double chance = tableMetadataRef.getLocal().params.bloomFilterFpChance;
        File tokens = descriptor.fileFor(TrieFormat.Components.TOKENS);
        if (!FilterComponent.shouldUseBloomFilter(chance) || !tokens.exists())
            return null;

        IFilter filter;
        try
        {
            filter = TokenFilter.ofStoredTokens(tokens, chance);
        }
        catch (IOException | RuntimeException | FSError e)
        {
            logger.warn("The bloom filter of {} could not be made of its tokens, reads will not be filtered", descriptor, e);
            return null;
        }

        try
        {
            FilterComponent.save(filter, descriptor, true);
            if (validationMetadata != null && validationMetadata.bloomFilterFPChance != chance)
            {
                StatsComponent.load(descriptor, MetadataType.values())
                              .with(validationMetadata.withBloomFilterFPChance(chance))
                              .save(descriptor);
            }
            if (descriptor.fileFor(Components.FILTER).exists())
                TOCComponent.maybeAdd(descriptor, Components.FILTER);
        }
        catch (IOException | RuntimeException | IOError e)
        {
            logger.warn("The bloom filter of {} was made of its tokens and could not be saved", descriptor, e);
        }
        return filter;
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
            // A filter of tokens that is missing or cannot be loaded is made again of the tokens that the sstable
            // keeps, as is one that is not loaded because the table now asks for another chance than it was made
            // for (see FilterComponent.maybeLoadBloomFilter for when that is). One of keys is not.
            IFilter filter = online ? FilterComponent.maybeLoadBloomFilter(descriptor, components, tableMetadataRef.get(), validationMetadata,
                                                                           TrieFormat.filterLoader(partitioner))
                                    : null;
            if (filter == null && online && TokenFilter.isUsedWith(partitioner))
                filter = filterOfStoredTokens(validationMetadata);
            builder.setFilter(filter != null ? filter : FilterFactory.AlwaysPresent);

            builder.setFirst(partitioner.decorateKey(statsMetadata.firstKey));
            builder.setLast(partitioner.decorateKey(statsMetadata.lastKey));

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
