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

package org.apache.cassandra.db.partitions;

import java.util.Iterator;

import org.agrona.collections.Object2IntHashMap;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.tries.EntryStreamTrie;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;

import static org.apache.cassandra.db.partitions.TrieBackedPartition.BYTE_COMPARABLE_VERSION;
import static org.apache.cassandra.db.partitions.TrieBackedPartition.PARTITION_MARKER;
import static org.apache.cassandra.db.tries.EntryStreamTrie.EXHAUSTED;
import static org.apache.cassandra.db.tries.EntryStreamTrie.HAS_CONTENT;
import static org.apache.cassandra.db.tries.EntryStreamTrie.HAS_DELETION;
import static org.apache.cassandra.db.tries.EntryStreamTrie.IS_DELETION_ROOT;
import static org.apache.cassandra.db.tries.EntryStreamTrie.IS_ON_RETURN_PATH;

/// Adapter for [UnfilteredPartitionIterator] to be used as the source of a trie.
/// Converts legacy data to the trie format on the fly.
///
/// Even though the stream we are given is supposed to have no self-deletions, it _can_ actually contain some
/// (e.g. cells deleted by a column deletion). As sorting this out does not cost us much, we always filter out
/// self-deletions.
///
/// The stream can also be asked to present deleted cells as deletions. In this mode a cell that is not live at the
/// given time (a tombstone, or an expiring cell that has expired) is not presented as content, but as a point deletion
/// at the cell's path in the deletion branch (see [TrieTombstoneMarker#cellDeletion]), which walks over the live data
/// do not see. This is for content that is to be stored as it is given (i.e. sstables). It is not used for writes to
/// memtables: these cannot move a cell when it expires, and thus have to deal with deleted cells in the live branch
/// anyway.
///
/// The resulting cursor may have some unproductive markers (e.g. row-level markers) when it is not easy
/// or possible to check in advance if relevant child content is present (e.g. because of self-deletion, because
/// all the cells of a row or complex column are presented as deletions, or because none of the cells of a complex
/// column are).
class PartitionIteratorTrieStream implements EntryStreamTrie.EntryStream<Object, TrieTombstoneMarker>
{
    private enum Stage
    {
        GET_PARTITION,
        GET_FIRST_UNFILTERED,
        GET_UNFILTERED,
        GET_COLUMN,
        GET_COMPLEX_CELL
    }

    final TableMetadata metadata;
    final ClusteringComparator comparator;
    final UnfilteredPartitionIterator source;
    /// The time used to decide if a row may have deletions and, if [#deletedCellsAsDeletions] is set, which cells are
    /// deleted.
    final long nowInSeconds;
    /// Whether cells that are not live at [#nowInSeconds] are presented as deletions.
    final boolean deletedCellsAsDeletions;
    final Object2IntHashMap<ColumnIdentifier> columnIdsStatic;
    final Object2IntHashMap<ColumnIdentifier> columnIdsRegular;
    Object2IntHashMap<ColumnIdentifier> columnIds;

    /// Position of the end of the partition key in the composite trie key (i.e. length of the current partition key).
    /// Used to reset the path length when moving to another row in the same partition.
    int partitionKeyEndLength;
    UnfilteredRowIterator rowIterator;
    TrieTombstoneMarker.Covering partitionDeletion;
    boolean partitionHasDeletions;

    /// Position of the end of the clustering key in the composite trie key (i.e. length of partition key plus length of
    /// clustering key). Used to reset the path length when moving to another column in the row.
    int clusteringKeyEndLength;
    TrieTombstoneMarker.Covering rowDeletion;
    Iterator<ColumnData> columns;
    boolean rowHasDeletions;
    /// True if the cells of the current row must be checked for liveness to present the deleted ones as deletions.
    boolean rowMayHaveDeletedCells;

    /// Position of the end of the column key in the composite trie key (i.e. length of partition key plus length of
    /// clustering key plus length of column id). Used to reset the path length when moving to another complex cell.
    int columnKeyEndLength;
    TrieTombstoneMarker.Covering columnDeletion;
    /// Whether the current complex column has been given a column marker in the deletion branch, which we must then
    /// also issue on the return path.
    boolean columnHasMarker;
    Iterator<Cell<?>> complexCells;

    /// Content selected to be presented by [#content].
    Object currentContent;
    /// Marker selected to be presented by [#deletion].
    TrieTombstoneMarker currentMarker;

    /// The deletion that is active on the row level (partition deletion or current active range tombstone).
    TrieTombstoneMarker.Covering activeRowLevelDeletion;

    Stage nextStage;

    /// @param nowInSeconds The time for which to check if a row has deletions (see [Row#hasDeletion]). If
    ///                     `deletedCellsAsDeletions` is set, this must be the current time, as it also decides which
    ///                     cells are deleted. Otherwise the value only makes a difference to the unproductive markers
    ///                     that are presented: a row with content that expires by the given time is given row markers
    ///                     in the deletion branch even if it has no deletions (`CellData.MAX_DELETION_TIME - 1` does
    ///                     so for all rows with expiring content).
    /// @param deletedCellsAsDeletions Whether to present the cells that are not live at `nowInSeconds` as deletions.
    PartitionIteratorTrieStream(UnfilteredPartitionIterator source, long nowInSeconds, boolean deletedCellsAsDeletions)
    {
        this.metadata = source.metadata();
        this.comparator = metadata.comparator;
        this.nowInSeconds = nowInSeconds;
        this.deletedCellsAsDeletions = deletedCellsAsDeletions;
        this.columnIdsStatic = metadata.hasStaticColumns() ? TrieBackedRow.columnIdsMap(metadata.staticColumns()) : null;
        this.columnIdsRegular = TrieBackedRow.columnIdsMap(metadata.regularColumns());

        this.source = source;

        nextStage = Stage.GET_PARTITION;
        currentContent = null;
        currentMarker = null;
    }

    @Override
    public void close()
    {
        source.close();
    }

    @Override
    public Object content()
    {
        return currentContent;
    }

    @Override
    public TrieTombstoneMarker deletion()
    {
        return currentMarker;
    }


    @Override
    public int advance(EntryStreamTrie.BytesReceiver receiver)
    {
        while (true)
        {
            switch (nextStage)
            {
                case GET_COMPLEX_CELL:
                    if (complexCells.hasNext())
                        return issueComplexCell(complexCells.next(), receiver);

                    // no more cells, end the column
                    if (columnHasMarker)
                    {
                        receiver.resetPathLength(columnKeyEndLength);
                        return issueBoundary(columnDeletion, rowDeletion, TrieTombstoneMarker.LevelMarker.COLUMN, IS_ON_RETURN_PATH, Stage.GET_COLUMN);
                    }
                    // else fall through to get the next
                case GET_COLUMN:
                    if (columns.hasNext())
                        return enterColumn(columns.next(), receiver);
                    // no more columns, end the row
                    if (rowHasDeletions)
                    {
                        // always add a row-level marker in the deletion branch
                        receiver.resetPathLength(clusteringKeyEndLength);
                        return issueBoundary(rowDeletion, activeRowLevelDeletion, TrieTombstoneMarker.LevelMarker.ROW, IS_ON_RETURN_PATH, Stage.GET_UNFILTERED);
                    }
                    // else fall through
                case GET_UNFILTERED:
                    if (rowIterator.hasNext())
                        return enterUnfiltered(rowIterator.next(), receiver);
                    // no more unfiltereds, end the partition
                    if (partitionDeletion != null)
                    {
                        receiver.resetPathLength(partitionKeyEndLength);
                        return issueBoundary(partitionDeletion, null, null, IS_ON_RETURN_PATH, Stage.GET_PARTITION);
                    }
                    // else fall through to get the next partition
                case GET_PARTITION:
                    if (source.hasNext())
                        return enterPartition(receiver);
                    // otherwise we are done; we could mark our state as exhausted, but we needn't bother as we won't be
                    // called again
                    return EXHAUSTED;
                case GET_FIRST_UNFILTERED:
                    Row staticRow = rowIterator.staticRow();
                    if (!staticRow.isEmpty())
                        return enterUnfiltered(staticRow, receiver);
                    nextStage = Stage.GET_UNFILTERED;
            }
        }
    }

    int enterPartition(EntryStreamTrie.BytesReceiver receiver)
    {
        rowIterator = source.next();
        DeletionTime deletion = rowIterator.partitionLevelDeletion();
        receiver.resetPathLength(0);
        partitionKeyEndLength = receiver.addPathBytes(rowIterator.partitionKey().asComparableBytes(BYTE_COMPARABLE_VERSION));
        int features = HAS_CONTENT;
        currentContent = PARTITION_MARKER;

        // The statistics only tell us if something in the source has a local deletion time. That can be a deletion,
        // but also a cell or liveness that is still to expire, which needs no deletion branch. They cannot tell the
        // two apart (in particular, comparing with the current time does not: a deletion made by a node whose clock
        // is ahead of ours has a local deletion time in our future), thus we root a deletion branch whenever there
        // is a local deletion time, and leave it empty if the rows turn out to have no deletions.
        // Updates made without collecting statistics have NO_STATS, which does not tell if they have deletions.
        EncodingStats stats = rowIterator.stats();
        long minLocalDeletionTime = stats.getMinLocalDeletionTime();
        boolean partitionHasDeletions = minLocalDeletionTime < CellData.MAX_DELETION_TIME ||
                                        minLocalDeletionTime == CellData.INVALID_DELETION_TIME ||
                                        stats == EncodingStats.NO_STATS;
        if (partitionHasDeletions)
            features |= IS_DELETION_ROOT;
        this.partitionHasDeletions = partitionHasDeletions;

        if (!deletion.isLive())
        {
            verifyInDeletionBranch(deletion);
            activeRowLevelDeletion = partitionDeletion = TrieTombstoneMarker.covering(deletion, TrieTombstoneMarker.Kind.PARTITION);
            currentMarker = makeBoundary(null, partitionDeletion, null);
            features |= HAS_DELETION;
        }
        else
        {
            activeRowLevelDeletion = partitionDeletion = null;
            currentMarker = null;
        }
        nextStage = Stage.GET_FIRST_UNFILTERED;
        return features;
    }

    private void verifyInDeletionBranch(Object deletion)
    {
        if (!partitionHasDeletions)
            throw new IllegalStateException("Deletion reported in a partition without deletions: " + deletion);
    }

    int enterUnfiltered(Unfiltered unfiltered, EntryStreamTrie.BytesReceiver receiver)
    {
        receiver.resetPathLength(partitionKeyEndLength);
        clusteringKeyEndLength = receiver.addPathBytes(comparator.asByteComparable(unfiltered.clustering()).asComparableBytes(BYTE_COMPARABLE_VERSION));
        if (unfiltered.isRow())
            return enterRow((Row) unfiltered);
        else
            return processRangeTombstone((RangeTombstoneMarker) unfiltered);
    }

    private int enterRow(Row row)
    {
        // This is true if the row has a row or complex column deletion or a cell tombstone, as well as if it has
        // expiring content with expiration time up to nowInSeconds. Thus, if it is false, all cells of the row are
        // live at nowInSeconds.
        rowHasDeletions = row.hasDeletion(nowInSeconds);
        rowMayHaveDeletedCells = deletedCellsAsDeletions && rowHasDeletions;
        columnIds = row.isStatic() ? columnIdsStatic : columnIdsRegular;
        columns = row.iterator();
        int features = 0;
        if (rowHasDeletions)
        {
            verifyInDeletionBranch(row);
            Row.Deletion deletion = row.deletion();
            if (supersedes(deletion.time(), activeRowLevelDeletion))
                rowDeletion = TrieTombstoneMarker.covering(deletion.time(), TrieTombstoneMarker.Kind.ROW);
            else
                rowDeletion = activeRowLevelDeletion;

            currentMarker = makeBoundary(activeRowLevelDeletion, rowDeletion, TrieTombstoneMarker.LevelMarker.ROW);
            features |= HAS_DELETION;
        }
        else
        {
            currentMarker = null;
            rowDeletion = activeRowLevelDeletion;
        }
        var liveness = row.primaryKeyLivenessInfo();
        if (rowDeletion != null && rowDeletion.deletes(liveness))
            liveness = LivenessInfo.EMPTY;
        if (!liveness.isEmpty() || columns.hasNext())
        {
            currentContent = liveness;
            features |= HAS_CONTENT;
        }
        else
            currentContent = null;

        nextStage = Stage.GET_COLUMN;
        return features;
    }

    private int enterColumn(ColumnData columnData, EntryStreamTrie.BytesReceiver receiver)
    {
        ColumnMetadata column = columnData.column();
        receiver.resetPathLength(clusteringKeyEndLength);
        columnKeyEndLength = receiver.addPathBytes(TrieBackedRow.columnKeyAsByteSource(columnIds, column));
        if (!column.isComplex())
            return issueCell((Cell<?>) columnData, rowDeletion, Stage.GET_COLUMN);
        else
            return enterComplexColumn((ComplexColumnData) columnData);
    }

    private int enterComplexColumn(ComplexColumnData complexColumnData)
    {
        complexCells = complexColumnData.iterator();
        int features = 0;
        if (complexCells.hasNext())
        {
            features |= HAS_CONTENT;
            currentContent = TrieBackedRow.COMPLEX_COLUMN_MARKER;
        }
        else
            currentContent = null;

        DeletionTime deletion = complexColumnData.complexDeletion();
        if (supersedes(deletion, rowDeletion))
        {
            assert rowHasDeletions;
            columnDeletion = TrieTombstoneMarker.covering(deletion, TrieTombstoneMarker.Kind.COLUMN);
            columnHasMarker = true;
        }
        else
        {
            columnDeletion = rowDeletion;
            // The column also needs a marker in the deletion branch if any of its cells are presented as deletions.
            // We don't know that in advance, and thus the marker may turn out to be unproductive.
            columnHasMarker = rowMayHaveDeletedCells && complexCells.hasNext();
        }

        if (columnHasMarker)
        {
            currentMarker = makeBoundary(rowDeletion, columnDeletion, TrieTombstoneMarker.LevelMarker.COLUMN);
            features |= HAS_DELETION;
        }
        else
            currentMarker = null;

        nextStage = Stage.GET_COMPLEX_CELL;
        return features;
    }

    private int issueComplexCell(Cell<?> cell, EntryStreamTrie.BytesReceiver receiver)
    {
        receiver.resetPathLength(columnKeyEndLength);
        receiver.addPathBytes(TrieBackedRow.cellPathKey(cell.column(), cell.path(), BYTE_COMPARABLE_VERSION));
        return issueCell(cell, columnDeletion, Stage.GET_COMPLEX_CELL);
    }

    private int issueCell(Cell<?> cell, TrieTombstoneMarker.Covering applicableDeletion, Stage moveToStage)
    {
        if (applicableDeletion != null && applicableDeletion.deletes(cell))
            return 0;
        nextStage = moveToStage;
        if (rowMayHaveDeletedCells && !cell.isLive(nowInSeconds))
        {
            // Present the cell as a deletion of the cell's position. We are inside a row that has deletions, i.e. we
            // have issued a row marker in the deletion branch and will close it after the row's columns. The cell is
            // a leaf, thus the applicable deletion continues after it.
            currentContent = null;
            currentMarker = TrieTombstoneMarker.cellDeletion(cell.timestamp(),
                                                             TrieTombstoneMarker.cellDeletionTime(cell),
                                                             applicableDeletion);
            return HAS_DELETION;
        }
        currentContent = cell;
        currentMarker = null;
        return HAS_CONTENT;
    }

    private TrieTombstoneMarker makeBoundary(TrieTombstoneMarker.Covering before, TrieTombstoneMarker.Covering after, TrieTombstoneMarker.LevelMarker levelMarkerIfAny)
    {
        if (before == after && levelMarkerIfAny == null)
            return null;
        return TrieTombstoneMarker.make(before, after, levelMarkerIfAny);
    }

    private int issueBoundary(TrieTombstoneMarker.Covering prev, TrieTombstoneMarker.Covering next, TrieTombstoneMarker.LevelMarker levelMarkerIfAny, int returnPathBit, Stage moveToStage)
    {
        currentContent = null;
        currentMarker = makeBoundary(prev, next, levelMarkerIfAny);
        nextStage = moveToStage;
        return HAS_DELETION | returnPathBit;
    }

    private int processRangeTombstone(RangeTombstoneMarker marker)
    {
        verifyInDeletionBranch(marker);

        if (activeRowLevelDeletion != partitionDeletion)
            assert activeRowLevelDeletion.equals(marker.closeDeletionTime(false)) : "Mismatched range markers. Expected " + activeRowLevelDeletion + " got " + marker.closeDeletionTime(false);

        TrieTombstoneMarker.Covering prevRange = activeRowLevelDeletion;
        DeletionTime newRange = marker.isOpen(false) ? marker.openDeletionTime(false) : null;
        if (supersedes(newRange, partitionDeletion))
            activeRowLevelDeletion = TrieTombstoneMarker.covering(marker.openDeletionTime(false), TrieTombstoneMarker.Kind.RANGE);
        else
            activeRowLevelDeletion = partitionDeletion;
        // prevRange and activeRowLevelDeletion may now become the same. If so, the call below will report null.
        return issueBoundary(prevRange, activeRowLevelDeletion, null, 0, Stage.GET_UNFILTERED);
    }

    private static boolean supersedes(DeletionTime a, DeletionTime b)
    {
        if (a == null || a.isLive())
            return false;
        if (b == null)
            return true;
        return a.supersedes(b);
    }
}
