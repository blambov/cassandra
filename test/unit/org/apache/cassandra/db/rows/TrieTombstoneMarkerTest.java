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

package org.apache.cassandra.db.rows;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.quicktheories.core.Gen;

import static org.junit.Assert.*;
import static org.quicktheories.QuickTheory.qt;
import static org.quicktheories.generators.SourceDSL.integers;

/**
 * Unit tests for TrieTombstoneMarker and its implementations (Covering, Boundary, Point).
 */
public class TrieTombstoneMarkerTest
{
    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    // Test data generators
    private static final int MAX_TIMESTAMP = 1000000;
    private static final int MAX_LOCAL_DELETION_TIME = 100000;

    private Gen<DeletionTime> deletionTimeGen()
    {
        return integers().between(1, MAX_TIMESTAMP)
                        .zip(integers().between(1, MAX_LOCAL_DELETION_TIME),
                             (ts, ldt) -> DeletionTime.build(ts, ldt));
    }

    private Gen<DeletionTime> deletionTimeOrLiveGen()
    {
        return integers().between(0, MAX_TIMESTAMP)
                        .zip(integers().between(0, MAX_LOCAL_DELETION_TIME),
                             (ts, ldt) -> ts == 0 ? DeletionTime.LIVE : DeletionTime.build(ts, ldt));
    }

    // TODO: Test level markers

    // ========== Covering Marker Tests ==========

    @Test
    public void testCoveringCreation()
    {
        DeletionTime dt = DeletionTime.build(100, 50);
        TrieTombstoneMarker.Covering marker = TrieTombstoneMarker.covering(dt, TrieTombstoneMarker.Kind.RANGE);

        assertNotNull(marker);
        assertFalse(marker.isBoundary());
        assertEquals(marker, marker.precedingState(Direction.FORWARD));
        assertEquals(marker, marker.succedingState(Direction.FORWARD));
        assertEquals(TrieTombstoneMarker.Kind.RANGE, marker.deletionKind());
        assertEquals(dt, marker);
    }

    @Test
    public void testCoveringIsNotBoundary()
    {
        TrieTombstoneMarker covering = TrieTombstoneMarker.covering(DeletionTime.build(100, 50), TrieTombstoneMarker.Kind.RANGE);
        assertFalse("Covering marker should not be a boundary", covering.isBoundary());
    }

    @Test
    public void testCoveringPrecedingState()
    {
        TrieTombstoneMarker covering = TrieTombstoneMarker.covering(DeletionTime.build(100, 50), TrieTombstoneMarker.Kind.RANGE);
        
        // Covering markers return themselves as preceding state in both directions
        assertEquals(covering, covering.precedingState(Direction.FORWARD));
        assertEquals(covering, covering.precedingState(Direction.REVERSE));
        // Covering markers return themselves as succeding state in both directions
        assertEquals(covering, covering.succedingState(Direction.FORWARD));
        assertEquals(covering, covering.succedingState(Direction.REVERSE));
    }

    @Test
    public void testCoveringCannotConvertToRangeTombstoneMarker()
    {
        TrieTombstoneMarker covering = TrieTombstoneMarker.covering(DeletionTime.build(100, 50), TrieTombstoneMarker.Kind.RANGE);
        ClusteringComparator comparator = new ClusteringComparator(Int32Type.instance);
        
        try
        {
            covering.toRangeTombstoneMarker(ByteComparable.EMPTY,
                                           ByteComparable.Version.OSS50,
                                           comparator);
            fail("Covering marker should not be convertible to RangeTombstoneMarker");
        }
        catch (AssertionError e)
        {
            // Expected
        }
    }

    @Test
    public void testCoveringMergeWithCovering()
    {
        qt().forAll(deletionTimeGen(), deletionTimeGen())
            .checkAssert((dt1, dt2) -> {
                TrieTombstoneMarker m1 = TrieTombstoneMarker.covering(dt1, TrieTombstoneMarker.Kind.RANGE);
                TrieTombstoneMarker m2 = TrieTombstoneMarker.covering(dt2, TrieTombstoneMarker.Kind.RANGE);
                
                TrieTombstoneMarker merged = m1.mergeWith(m2);
                
                assertNotNull(merged);
                assertFalse(merged.isBoundary());
                
                // Should keep the higher deletion time
                DeletionTime expected = dt1.supersedes(dt2) ? dt1 : dt2;
                assertEquals(expected, merged);
            });
    }

    @Test
    public void testCoveringDropShadowed()
    {
        qt().forAll(deletionTimeGen(), deletionTimeGen())
            .checkAssert((dt1, dt2) -> {
                TrieTombstoneMarker marker = TrieTombstoneMarker.covering(dt1, TrieTombstoneMarker.Kind.RANGE);
                TrieTombstoneMarker deletion = TrieTombstoneMarker.covering(dt2, TrieTombstoneMarker.Kind.RANGE);
                
                TrieTombstoneMarker result = marker.dropShadowed(deletion);
                
                if (dt1.supersedes(dt2))
                {
                    // Marker survives if it supersedes the deletion
                    assertNotNull(result);
                    assertEquals(dt1, result);
                }
                else
                {
                    // Marker is dropped if deletion supersedes it
                    assertNull(result);
                }
            });
    }

    // ========== Boundary Marker Tests ==========

    @Test
    public void testBoundaryCreation()
    {
        DeletionTime left = DeletionTime.build(100, 50);
        DeletionTime right = DeletionTime.build(200, 60);
        
        TrieTombstoneMarker.Covering leftCov = TrieTombstoneMarker.covering(left, TrieTombstoneMarker.Kind.RANGE);
        TrieTombstoneMarker.Covering rightCov = TrieTombstoneMarker.covering(right, TrieTombstoneMarker.Kind.RANGE);
        
        TrieTombstoneMarker boundary = TrieTombstoneMarker.make(leftCov, rightCov, null);
        
        assertNotNull(boundary);
        assertTrue(boundary.isBoundary());
    }

    @Test
    public void testBoundaryWithEqualSidesBecomeCovering()
    {
        DeletionTime dt = DeletionTime.build(100, 50);
        TrieTombstoneMarker.Covering cov = TrieTombstoneMarker.covering(dt, TrieTombstoneMarker.Kind.RANGE);
        
        TrieTombstoneMarker result = TrieTombstoneMarker.make(cov, cov, null);
        
        assertNotNull(result);
        assertFalse("Equal sides should result in covering marker", result.isBoundary());
        assertEquals(dt, result);
    }

    @Test
    public void testBoundaryPrecedingState()
    {
        DeletionTime left = DeletionTime.build(100, 50);
        DeletionTime right = DeletionTime.build(200, 60);
        
        TrieTombstoneMarker.Covering leftCov = TrieTombstoneMarker.covering(left, TrieTombstoneMarker.Kind.RANGE);
        TrieTombstoneMarker.Covering rightCov = TrieTombstoneMarker.covering(right, TrieTombstoneMarker.Kind.RANGE);
        TrieTombstoneMarker boundary = TrieTombstoneMarker.make(leftCov, rightCov, null);
        
        assertEquals(leftCov, boundary.precedingState(Direction.FORWARD));
        assertEquals(rightCov, boundary.precedingState(Direction.REVERSE));

        assertEquals(rightCov, boundary.succedingState(Direction.FORWARD));
        assertEquals(leftCov, boundary.succedingState(Direction.REVERSE));
    }

    @Test
    public void testBoundaryMergeWithBoundary()
    {
        qt().forAll(deletionTimeOrLiveGen(), deletionTimeOrLiveGen(),
                   deletionTimeOrLiveGen(), deletionTimeOrLiveGen())
            .assuming((dt1, dt2, dt3, dt4) -> 
                !dt1.equals(dt2) && !dt3.equals(dt4)) // Ensure we have boundaries
            .checkAssert((dt1, dt2, dt3, dt4) -> {
                TrieTombstoneMarker.Covering left1 = dt1.isLive() ? null : TrieTombstoneMarker.covering(dt1, TrieTombstoneMarker.Kind.RANGE);
                TrieTombstoneMarker.Covering right1 = dt2.isLive() ? null : TrieTombstoneMarker.covering(dt2, TrieTombstoneMarker.Kind.RANGE);
                TrieTombstoneMarker.Covering left2 = dt3.isLive() ? null : TrieTombstoneMarker.covering(dt3, TrieTombstoneMarker.Kind.RANGE);
                TrieTombstoneMarker.Covering right2 = dt4.isLive() ? null : TrieTombstoneMarker.covering(dt4, TrieTombstoneMarker.Kind.RANGE);
                
                TrieTombstoneMarker b1 = TrieTombstoneMarker.make(left1, right1, null);
                TrieTombstoneMarker b2 = TrieTombstoneMarker.make(left2, right2, null);
                
                TrieTombstoneMarker merged = b1.mergeWith(b2);
                
                assertNotNull(merged);

                DeletionTime leftMax = DeletionTime.merge(left1, left2);
                DeletionTime rightMax = DeletionTime.merge(right1, right2);
                assertEquals(leftMax, merged.leftDeletion());
                assertEquals(rightMax, merged.rightDeletion());
            });
    }

    @Test
    public void testBoundaryRestrict()
    {
        DeletionTime left = DeletionTime.build(100, 50);
        DeletionTime right = DeletionTime.build(200, 60);
        
        TrieTombstoneMarker.Covering leftCov = TrieTombstoneMarker.covering(left, TrieTombstoneMarker.Kind.RANGE);
        TrieTombstoneMarker.Covering rightCov = TrieTombstoneMarker.covering(right, TrieTombstoneMarker.Kind.RANGE);
        TrieTombstoneMarker boundary = TrieTombstoneMarker.make(leftCov, rightCov, null);
        
        // Restrict to before only
        TrieTombstoneMarker beforeOnly = boundary.restrict(true, false);
        assertNotNull(beforeOnly);
        assertTrue(beforeOnly.isBoundary());
        assertEquals(leftCov, beforeOnly.leftDeletion());
        assertEquals(null, beforeOnly.rightDeletion());

        // Restrict to after only
        TrieTombstoneMarker afterOnly = boundary.restrict(false, true);
        assertNotNull(afterOnly);
        assertTrue(afterOnly.isBoundary());
        assertEquals(null, afterOnly.leftDeletion());
        assertEquals(rightCov, afterOnly.rightDeletion());

        // Restrict to both (should return same)
        TrieTombstoneMarker both = boundary.restrict(true, true);
        assertSame(boundary, both);
        
        // Restrict to neither (should return null)
        TrieTombstoneMarker neither = boundary.restrict(false, false);
        assertNull(neither);
    }

    // ========== Level Marker Tests ==========

    @Test
    public void testLevelMarkers()
    {
        TrieTombstoneMarker.Covering rowDeletion = TrieTombstoneMarker.covering(DeletionTime.build(100, 50), TrieTombstoneMarker.Kind.ROW);
        TrieTombstoneMarker.Covering columnDeletion = TrieTombstoneMarker.covering(DeletionTime.build(150, 55), TrieTombstoneMarker.Kind.COLUMN);

        for (TrieTombstoneMarker.LevelMarker level : TrieTombstoneMarker.LevelMarker.values())
        {
            // on its own
            assertTrue(level.isBoundary());
            assertSame(level, level.levelMarker());
            assertNull(level.leftDeletion());
            assertNull(level.rightDeletion());
            assertSame(level, TrieTombstoneMarker.make(null, null, level));
            assertSame(level, level.mergeWith(level));
            for (TrieTombstoneMarker.LevelMarker other : TrieTombstoneMarker.LevelMarker.values())
                assertEquals(level == other, level.hasLevelMarker(other));

            // as part of a boundary
            TrieTombstoneMarker boundary = TrieTombstoneMarker.make(rowDeletion, columnDeletion, level);
            assertTrue(boundary.isBoundary());
            assertSame(level, boundary.levelMarker());
            assertTrue(boundary.hasLevelMarker(level));
            assertEquals(rowDeletion, boundary.leftDeletion());
            assertEquals(columnDeletion, boundary.rightDeletion());
            // it survives what removes the deletions
            assertSame(level, boundary.map(dt -> null));
            assertSame(level, boundary.restrict(false, false));

            // added to a covering deletion, in either order
            for (TrieTombstoneMarker merged : new TrieTombstoneMarker[] { level.mergeWith(rowDeletion), rowDeletion.mergeWith(level) })
            {
                assertSame(level, merged.levelMarker());
                assertEquals(rowDeletion, merged.leftDeletion());
                assertEquals(rowDeletion, merged.rightDeletion());
            }
        }

        // Markers do not have a level marker unless they are given one, and a position cannot have both.
        assertNull(rowDeletion.levelMarker());
        assertNull(TrieTombstoneMarker.make(rowDeletion, columnDeletion, null).levelMarker());
        assertNull(TrieTombstoneMarker.point(DeletionTime.build(150, 55), TrieTombstoneMarker.Kind.ROW).levelMarker());
        try
        {
            TrieTombstoneMarker.LevelMarker.ROW.mergeWith(TrieTombstoneMarker.LevelMarker.COLUMN);
            fail("Different level markers should not merge");
        }
        catch (AssertionError e)
        {
            // Expected
        }
        // Nor can a point deletion be at the root of a row or complex column.
        try
        {
            TrieTombstoneMarker.point(DeletionTime.build(150, 55), TrieTombstoneMarker.Kind.ROW).mergeWith(TrieTombstoneMarker.LevelMarker.COLUMN);
            fail("A point deletion should not merge with a level marker");
        }
        catch (AssertionError e)
        {
            // Expected
        }
    }

    /// A level marker inside a deletion that does not change at it has the same state on both sides, also when it is
    /// made from states that are of different kinds (as happens when a complex deletion is mapped to the same time as
    /// the row's). The marker must not be taken as one that introduces a deletion.
    @Test
    public void testLevelMarkerInsideUnchangedDeletion()
    {
        TrieTombstoneMarker.Covering rowDeletion = TrieTombstoneMarker.covering(DeletionTime.build(100, 50), TrieTombstoneMarker.Kind.ROW);
        TrieTombstoneMarker.Covering columnDeletion = TrieTombstoneMarker.covering(DeletionTime.build(150, 55), TrieTombstoneMarker.Kind.COLUMN);
        TrieTombstoneMarker.Covering sameAsRow = TrieTombstoneMarker.covering(DeletionTime.build(100, 50), TrieTombstoneMarker.Kind.COLUMN);

        for (TrieTombstoneMarker marker : new TrieTombstoneMarker[] {
            TrieTombstoneMarker.make(rowDeletion, sameAsRow, TrieTombstoneMarker.LevelMarker.COLUMN),
            TrieTombstoneMarker.make(sameAsRow, rowDeletion, TrieTombstoneMarker.LevelMarker.COLUMN),
            TrieTombstoneMarker.make(rowDeletion, columnDeletion, TrieTombstoneMarker.LevelMarker.COLUMN).map(dt -> DeletionTime.build(200, 60)) })
        {
            assertTrue(marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.COLUMN));
            assertSame(marker.leftDeletion(), marker.rightDeletion());
            // the broader of the kinds, as when deletions are combined
            assertEquals(TrieTombstoneMarker.Kind.ROW, marker.rightDeletion().deletionKind());
            assertFalse(TrieBackedRow.shouldPreserveContentWithoutChildren(marker));
        }

        // One that does introduce a deletion is kept.
        TrieTombstoneMarker introducing = TrieTombstoneMarker.make(rowDeletion, columnDeletion, TrieTombstoneMarker.LevelMarker.COLUMN);
        assertEquals(TrieTombstoneMarker.Kind.COLUMN, introducing.rightDeletion().deletionKind());
        assertTrue(TrieBackedRow.shouldPreserveContentWithoutChildren(introducing));
        // On their own, level markers are only worth keeping for what is under them.
        for (TrieTombstoneMarker.LevelMarker level : TrieTombstoneMarker.LevelMarker.values())
            assertFalse(TrieBackedRow.shouldPreserveContentWithoutChildren(level));
    }

    // ========== Deleted Cell Tests ==========

    @Test
    public void testCellDeletionCreation()
    {
        TrieTombstoneMarker.Covering enclosing = TrieTombstoneMarker.covering(DeletionTime.build(100, 50), TrieTombstoneMarker.Kind.ROW);
        for (TrieTombstoneMarker.Covering sides : new TrieTombstoneMarker.Covering[] { null, enclosing })
        {
            TrieTombstoneMarker marker = TrieTombstoneMarker.cellDeletion(150, 55, sides);
            assertTrue(marker.isBoundary());
            assertEquals(DeletionTime.build(150, 55), marker.cellDeletion());
            assertEquals(TrieTombstoneMarker.Kind.CELL, marker.cellDeletion().deletionKind());
            assertSame(marker.cellDeletion(), marker.pointDeletion());
            assertSame(marker.cellDeletion(), marker.applicableToPointForward());
            assertSame(marker.cellDeletion(), marker.applicableToPointReverse());
            // The deletion that encloses the cell continues on both sides.
            assertSame(sides, marker.leftDeletion());
            assertSame(sides, marker.rightDeletion());
            assertSame(sides, marker.precedingState(Direction.FORWARD));
            assertSame(sides, marker.precedingState(Direction.REVERSE));
            assertFalse(marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.ROW));
            assertNull(marker.withoutPointDeletion());
        }

        // Other markers do not store deleted cells.
        assertNull(enclosing.cellDeletion());
        assertNull(TrieTombstoneMarker.point(DeletionTime.build(150, 55), TrieTombstoneMarker.Kind.ROW).cellDeletion());
        assertNull(TrieTombstoneMarker.make(null, enclosing, TrieTombstoneMarker.LevelMarker.ROW).cellDeletion());
        assertNull(TrieTombstoneMarker.LevelMarker.ROW.cellDeletion());
        assertSame(enclosing, enclosing.withoutPointDeletion());
    }

    @Test
    public void testCellDeletionTime()
    {
        ColumnMetadata column = ColumnMetadata.regularColumn("ks", "tbl", "v", Int32Type.instance);
        // A tombstone has the time of its deletion.
        assertEquals(1000, TrieTombstoneMarker.cellDeletionTime(BufferCell.tombstone(column, 5, 1000)));
        // An expired cell becomes a tombstone made when the cell was written, as it does when purged.
        Cell<?> expiring = BufferCell.expiring(column, 5, 100, 1000, ByteBufferUtil.bytes(1));
        assertEquals(1100, expiring.localDeletionTime());
        assertEquals(1000, TrieTombstoneMarker.cellDeletionTime(expiring));
        assertEquals(expiring.purge((timestamp, localDeletionTime) -> false, 1100).localDeletionTime(),
                     TrieTombstoneMarker.cellDeletionTime(expiring));
    }

    /// A deleted cell is shadowed like a live one: by any deletion whose timestamp is not lower, whatever the local
    /// deletion times.
    @Test
    public void testCellDeletionMergeWithCovering()
    {
        qt().forAll(deletionTimeGen(), deletionTimeGen())
            .checkAssert((cellDt, coveringDt) -> {
                TrieTombstoneMarker cell = TrieTombstoneMarker.cellDeletion(cellDt.markedForDeleteAt(), cellDt.localDeletionTime(), null);
                TrieTombstoneMarker.Covering covering = TrieTombstoneMarker.covering(coveringDt, TrieTombstoneMarker.Kind.ROW);
                boolean survives = cellDt.markedForDeleteAt() > coveringDt.markedForDeleteAt();

                for (TrieTombstoneMarker merged : new TrieTombstoneMarker[] { cell.mergeWith(covering), covering.mergeWith(cell) })
                {
                    if (survives)
                    {
                        assertEquals(cellDt, merged.cellDeletion());
                        assertEquals(coveringDt, merged.leftDeletion());
                        assertEquals(coveringDt, merged.rightDeletion());
                    }
                    else
                    {
                        // Only the covering deletion remains, which is not a boundary to be reported.
                        assertFalse(merged.isBoundary());
                        assertEquals(coveringDt, merged);
                    }
                }

                TrieTombstoneMarker dropped = cell.dropShadowed(covering);
                if (survives)
                    assertEquals(cell, dropped);
                else
                    assertNull(dropped);
            });
    }

    @Test
    public void testCellDeletionMergeWithCellDeletion()
    {
        qt().forAll(deletionTimeGen(), deletionTimeGen(), deletionTimeGen())
            .checkAssert((dt1, dt2, enclosingDt) -> {
                TrieTombstoneMarker.Covering enclosing = TrieTombstoneMarker.covering(enclosingDt, TrieTombstoneMarker.Kind.COLUMN);
                TrieTombstoneMarker c1 = TrieTombstoneMarker.cellDeletion(dt1.markedForDeleteAt(), dt1.localDeletionTime(), null);
                TrieTombstoneMarker c2 = TrieTombstoneMarker.cellDeletion(dt2.markedForDeleteAt(), dt2.localDeletionTime(), null);
                DeletionTime higher = dt1.supersedes(dt2) ? dt1 : dt2;

                // As between two tombstones of a cell, the higher timestamp wins, then the higher local deletion time.
                assertEquals(higher, c1.mergeWith(c2).cellDeletion());
                assertEquals(higher, c2.mergeWith(c1).cellDeletion());

                // One of the two can be under a deletion that shadows the other. Nothing shadowed may remain.
                if (dt2.markedForDeleteAt() > enclosingDt.markedForDeleteAt())
                {
                    TrieTombstoneMarker c2Enclosed = TrieTombstoneMarker.cellDeletion(dt2.markedForDeleteAt(), dt2.localDeletionTime(), enclosing);
                    for (TrieTombstoneMarker merged : new TrieTombstoneMarker[] { c1.mergeWith(c2Enclosed), c2Enclosed.mergeWith(c1) })
                    {
                        assertEquals(higher, merged.cellDeletion());
                        assertEquals(enclosingDt, merged.leftDeletion());
                        assertEquals(enclosingDt, merged.rightDeletion());
                    }
                }
            });
    }

    @Test
    public void testCellDeletionMergeWithCellDeletionUnderDeletion()
    {
        TrieTombstoneMarker.Covering enclosing = TrieTombstoneMarker.covering(DeletionTime.build(100, 50), TrieTombstoneMarker.Kind.ROW);
        // Survives the deletion that encloses it.
        TrieTombstoneMarker enclosed = TrieTombstoneMarker.cellDeletion(120, 50, enclosing);
        // Does not survive that deletion, and is itself superseded by the other.
        TrieTombstoneMarker shadowed = TrieTombstoneMarker.cellDeletion(100, 60, null);
        for (TrieTombstoneMarker merged : new TrieTombstoneMarker[] { enclosed.mergeWith(shadowed), shadowed.mergeWith(enclosed) })
        {
            assertEquals(DeletionTime.build(120, 50), merged.cellDeletion());
            assertEquals(enclosing, merged.leftDeletion());
            assertEquals(enclosing, merged.rightDeletion());
        }

        // When both are under deletions that they survive, the result is under the higher of the deletions, which the
        // higher of the cells survives.
        TrieTombstoneMarker.Covering newer = TrieTombstoneMarker.covering(DeletionTime.build(130, 50), TrieTombstoneMarker.Kind.ROW);
        TrieTombstoneMarker underNewer = TrieTombstoneMarker.cellDeletion(140, 50, newer);
        for (TrieTombstoneMarker merged : new TrieTombstoneMarker[] { enclosed.mergeWith(underNewer), underNewer.mergeWith(enclosed) })
        {
            assertEquals(DeletionTime.build(140, 50), merged.cellDeletion());
            assertEquals(newer, merged.leftDeletion());
            assertEquals(newer, merged.rightDeletion());
        }
    }

    /// Purging and other mappings of deletion times apply to deleted cells as they do to other deletions.
    @Test
    public void testCellDeletionMap()
    {
        TrieTombstoneMarker.Covering enclosing = TrieTombstoneMarker.covering(DeletionTime.build(100, 50), TrieTombstoneMarker.Kind.ROW);
        TrieTombstoneMarker cell = TrieTombstoneMarker.cellDeletion(150, 55, enclosing);

        assertSame(cell, cell.map(dt -> dt));
        // The deleted cell is purged, the enclosing deletion remains.
        TrieTombstoneMarker mapped = cell.map(dt -> dt.markedForDeleteAt() == 150 ? null : dt);
        assertNull(mapped.cellDeletion());
        assertFalse(mapped.isBoundary());
        assertEquals(enclosing, mapped);
        // The enclosing deletion is purged, the deleted cell remains.
        mapped = cell.map(dt -> dt.markedForDeleteAt() == 100 ? null : dt);
        assertEquals(DeletionTime.build(150, 55), mapped.cellDeletion());
        assertEquals(TrieTombstoneMarker.Kind.CELL, mapped.cellDeletion().deletionKind());
        assertNull(mapped.leftDeletion());
        assertNull(mapped.rightDeletion());
        // Both are purged.
        assertNull(cell.map(dt -> null));
    }

    // ========== Point Marker Tests ==========

    @Test
    public void testPointCreation()
    {
        DeletionTime pointDt = DeletionTime.build(150, 55);
        TrieTombstoneMarker point = TrieTombstoneMarker.point(pointDt, TrieTombstoneMarker.Kind.ROW);
        
        assertNotNull(point);
        assertTrue(point.isBoundary());
        assertEquals(TrieTombstoneMarker.Kind.ROW, point.applicableToPointForward().deletionKind());
        assertEquals(pointDt, point.applicableToPointForward());
    }

    @Test
    public void testPointWithCoveringDeletion()
    {
        DeletionTime pointDt = DeletionTime.build(150, 55);
        DeletionTime coveringDt = DeletionTime.build(100, 50);
        
        TrieTombstoneMarker.Covering pointCov = TrieTombstoneMarker.covering(pointDt, TrieTombstoneMarker.Kind.ROW);
        TrieTombstoneMarker.Covering coveringCov = TrieTombstoneMarker.covering(coveringDt, TrieTombstoneMarker.Kind.RANGE);
        
        TrieTombstoneMarker point = new TrieTombstoneMarker.Point(pointCov, coveringCov);
        
        assertNotNull(point);
        assertEquals(TrieTombstoneMarker.Kind.ROW, point.applicableToPointForward().deletionKind());
        assertEquals(pointDt, point.applicableToPointForward());
    }

    @Test
    public void testPointMergeWithCovering()
    {
        DeletionTime pointDt = DeletionTime.build(150, 55);
        DeletionTime coveringDt = DeletionTime.build(100, 50);
        
        TrieTombstoneMarker point = TrieTombstoneMarker.point(pointDt, TrieTombstoneMarker.Kind.ROW);
        TrieTombstoneMarker covering = TrieTombstoneMarker.covering(coveringDt, TrieTombstoneMarker.Kind.RANGE);
        
        TrieTombstoneMarker merged = point.mergeWith(covering);
        
        assertNotNull(merged);
        assertEquals(TrieTombstoneMarker.Kind.ROW, merged.applicableToPointForward().deletionKind());
        assertEquals(pointDt, merged.applicableToPointForward());
        
        // Point should survive if it supersedes covering
        if (pointDt.supersedes(coveringDt))
        {
            assertEquals(pointDt, merged.pointDeletion());
        }
    }

    @Test
    public void testPointMergeWithPoint()
    {
        qt().forAll(deletionTimeGen(), deletionTimeGen())
            .checkAssert((dt1, dt2) -> {
                TrieTombstoneMarker p1 = TrieTombstoneMarker.point(dt1, TrieTombstoneMarker.Kind.ROW);
                TrieTombstoneMarker p2 = TrieTombstoneMarker.point(dt2, TrieTombstoneMarker.Kind.ROW);
                
                TrieTombstoneMarker merged = p1.mergeWith(p2);
                
                assertNotNull(merged);
                assertEquals(TrieTombstoneMarker.Kind.ROW, merged.applicableToPointForward().deletionKind());

                // Should keep the higher deletion time
                DeletionTime expected = dt1.supersedes(dt2) ? dt1 : dt2;
                assertEquals(expected, merged.applicableToPointForward());
            });
    }

    @Test
    public void testPointDropShadowed()
    {
        qt().forAll(deletionTimeGen(), deletionTimeGen())
            .checkAssert((pointDt, deletionDt) -> {
                TrieTombstoneMarker point = TrieTombstoneMarker.point(pointDt, TrieTombstoneMarker.Kind.ROW);
                TrieTombstoneMarker deletion = TrieTombstoneMarker.covering(deletionDt, TrieTombstoneMarker.Kind.RANGE);
                
                TrieTombstoneMarker result = point.dropShadowed(deletion);
                
                if (pointDt.supersedes(deletionDt))
                {
                    // Point survives if it supersedes the deletion
                    assertNotNull(result);
                    assertEquals(TrieTombstoneMarker.Kind.ROW, result.applicableToPointForward().deletionKind());
                    assertEquals(pointDt, result.applicableToPointForward());
                }
                else
                {
                    // Point is dropped if deletion supersedes it
                    assertNull(result);
                }
            });
    }

    // ========== Collection Merge Tests ==========

    @Test
    public void testMergeCollection()
    {
        DeletionTime dt1 = DeletionTime.build(100, 50);
        DeletionTime dt2 = DeletionTime.build(200, 60);
        DeletionTime dt3 = DeletionTime.build(150, 55);
        
        List<TrieTombstoneMarker> markers = Arrays.asList(
            TrieTombstoneMarker.covering(dt1, TrieTombstoneMarker.Kind.RANGE),
            TrieTombstoneMarker.covering(dt2, TrieTombstoneMarker.Kind.RANGE),
            TrieTombstoneMarker.covering(dt3, TrieTombstoneMarker.Kind.RANGE)
        );
        
        TrieTombstoneMarker merged = TrieTombstoneMarker.merge(markers);
        
        assertNotNull(merged);
        // Should have the highest deletion time
        assertEquals(dt2, merged);
    }

    @Test
    public void testMergeEmptyCollection()
    {
        TrieTombstoneMarker merged = TrieTombstoneMarker.merge(Arrays.asList());
        assertNull(merged);
    }

    // ========== Timestamp Update Tests ==========

    @Test
    public void testCoveringWithUpdatedTimestamp()
    {
        DeletionTime original = DeletionTime.build(100, 50);
        TrieTombstoneMarker marker = TrieTombstoneMarker.covering(original, TrieTombstoneMarker.Kind.RANGE);
        
        long newTimestamp = 200;
        TrieTombstoneMarker updated = marker.withUpdatedTimestamp(newTimestamp);
        
        assertNotNull(updated);
        assertEquals(newTimestamp, updated.applicableToPointForward().markedForDeleteAt());
        assertEquals(original.localDeletionTime(), updated.applicableToPointForward().localDeletionTime());
    }

    @Test
    public void testPointWithUpdatedTimestamp()
    {
        DeletionTime pointDt = DeletionTime.build(150, 55);
        TrieTombstoneMarker point = TrieTombstoneMarker.point(pointDt, TrieTombstoneMarker.Kind.ROW);
        
        long newTimestamp = 250;
        TrieTombstoneMarker updated = point.withUpdatedTimestamp(newTimestamp);
        
        if (updated != null)
        {
            assertEquals(newTimestamp, updated.pointDeletion().markedForDeleteAt());
            assertEquals(pointDt.localDeletionTime(), updated.pointDeletion().localDeletionTime());
        }
    }

    // ========== Map Function Tests ==========

    @Test
    public void testCoveringMap()
    {
        DeletionTime original = DeletionTime.build(100, 50);
        TrieTombstoneMarker marker = TrieTombstoneMarker.covering(original, TrieTombstoneMarker.Kind.RANGE);
        
        // Map to a higher timestamp
        TrieTombstoneMarker mapped = marker.map(dt -> DeletionTime.build(dt.markedForDeleteAt() + 100, dt.localDeletionTime()));
        
        assertNotNull(mapped);
        assertEquals(200, mapped.applicableToPointForward().markedForDeleteAt());
    }

    @Test
    public void testCoveringMapToLive()
    {
        DeletionTime original = DeletionTime.build(100, 50);
        TrieTombstoneMarker marker = TrieTombstoneMarker.covering(original, TrieTombstoneMarker.Kind.RANGE);
        
        // Map to LIVE
        TrieTombstoneMarker mapped = marker.map(dt -> DeletionTime.LIVE);
        
        assertNull("Mapping to LIVE should return null", mapped);
    }

    @Test
    public void testPointMap()
    {
        DeletionTime pointDt = DeletionTime.build(150, 55);
        TrieTombstoneMarker point = TrieTombstoneMarker.point(pointDt, TrieTombstoneMarker.Kind.ROW);
        
        // Map to a higher timestamp
        TrieTombstoneMarker mapped = point.map(dt -> DeletionTime.build(dt.markedForDeleteAt() + 100, dt.localDeletionTime()));
        
        if (mapped != null)
        {
            assertNotNull(mapped.pointDeletion());
            assertEquals(250, mapped.pointDeletion().markedForDeleteAt());
        }
    }

    // ========== Memory Size Tests ==========

    @Test
    public void testCoveringMemorySize()
    {
        TrieTombstoneMarker covering = TrieTombstoneMarker.covering(DeletionTime.build(100, 50), TrieTombstoneMarker.Kind.RANGE);
        long size = covering.unsharedHeapSize();
        
        assertTrue("Covering marker should have positive heap size", size > 0);
    }

    @Test
    public void testBoundaryMemorySize()
    {
        DeletionTime left = DeletionTime.build(100, 50);
        DeletionTime right = DeletionTime.build(200, 60);
        
        TrieTombstoneMarker.Covering leftCov = TrieTombstoneMarker.covering(left, TrieTombstoneMarker.Kind.RANGE);
        TrieTombstoneMarker.Covering rightCov = TrieTombstoneMarker.covering(right, TrieTombstoneMarker.Kind.RANGE);
        TrieTombstoneMarker boundary = TrieTombstoneMarker.make(leftCov, rightCov, null);
        
        long size = boundary.unsharedHeapSize();
        
        assertTrue("Boundary marker should have positive heap size", size > 0);
        assertTrue("Boundary should be larger than covering", size >
                                                              TrieTombstoneMarker.covering(left, TrieTombstoneMarker.Kind.RANGE).unsharedHeapSize());
    }

    @Test
    public void testPointMemorySize()
    {
        TrieTombstoneMarker point = TrieTombstoneMarker.point(DeletionTime.build(150, 55), TrieTombstoneMarker.Kind.ROW);
        long size = point.unsharedHeapSize();
        
        assertTrue("Point marker should have positive heap size", size > 0);
    }

    // ========== Property-Based Tests ==========

    @Test
    public void testMergeIsCommutative()
    {
        qt().forAll(deletionTimeGen(), deletionTimeGen())
            .checkAssert((dt1, dt2) -> {
                TrieTombstoneMarker m1 = TrieTombstoneMarker.covering(dt1, TrieTombstoneMarker.Kind.RANGE);
                TrieTombstoneMarker m2 = TrieTombstoneMarker.covering(dt2, TrieTombstoneMarker.Kind.RANGE);
                
                TrieTombstoneMarker merged1 = m1.mergeWith(m2);
                TrieTombstoneMarker merged2 = m2.mergeWith(m1);
                
                assertEquals("Merge should be commutative", 
                           merged1, merged2);
            });
    }

    @Test
    public void testMergeWithEqualDeletionTimesIsCommutativeIncludingKind()
    {
        DeletionTime tied = DeletionTime.build(6, 100);
        DeletionTime newer = DeletionTime.build(10, 100);
        List<TrieTombstoneMarker> markers = new ArrayList<>();
        for (TrieTombstoneMarker.Kind kind : TrieTombstoneMarker.Kind.values())
        {
            TrieTombstoneMarker.Covering c = TrieTombstoneMarker.covering(tied, kind);
            TrieTombstoneMarker.Covering n = TrieTombstoneMarker.covering(newer, kind);
            markers.add(c);
            markers.add(TrieTombstoneMarker.make(null, c, null));
            markers.add(TrieTombstoneMarker.make(c, null, null));
            markers.add(TrieTombstoneMarker.make(n, c, null));
            markers.add(TrieTombstoneMarker.make(c, n, null));
            markers.add(new TrieTombstoneMarker.Point(TrieTombstoneMarker.covering(newer, TrieTombstoneMarker.Kind.ROW), c));
            markers.add(new TrieTombstoneMarker.Point(TrieTombstoneMarker.covering(tied, TrieTombstoneMarker.Kind.ROW), c, null));
        }

        for (TrieTombstoneMarker a : markers)
        {
            for (TrieTombstoneMarker b : markers)
            {
                TrieTombstoneMarker ab = a.mergeWith(b);
                TrieTombstoneMarker ba = b.mergeWith(a);
                // toString includes the kind of each side, equals does not
                assertEquals(a + " merged with " + b, String.valueOf(ab), String.valueOf(ba));
            }
        }

        // The broader deletion wins the tie
        TrieTombstoneMarker.Covering partition = TrieTombstoneMarker.covering(tied, TrieTombstoneMarker.Kind.PARTITION);
        TrieTombstoneMarker.Covering range = TrieTombstoneMarker.covering(tied, TrieTombstoneMarker.Kind.RANGE);
        assertSame(partition, TrieTombstoneMarker.combine(partition, range));
        assertSame(partition, TrieTombstoneMarker.combine(range, partition));
        assertSame(partition, range.mergeWith(partition));
        assertSame(partition, partition.mergeWith(range));
    }

    @Test
    public void testMergeIsAssociative()
    {
        qt().forAll(deletionTimeGen(), deletionTimeGen(), deletionTimeGen())
            .checkAssert((dt1, dt2, dt3) -> {
                TrieTombstoneMarker m1 = TrieTombstoneMarker.covering(dt1, TrieTombstoneMarker.Kind.RANGE);
                TrieTombstoneMarker m2 = TrieTombstoneMarker.covering(dt2, TrieTombstoneMarker.Kind.RANGE);
                TrieTombstoneMarker m3 = TrieTombstoneMarker.covering(dt3, TrieTombstoneMarker.Kind.RANGE);
                
                TrieTombstoneMarker merged1 = m1.mergeWith(m2).mergeWith(m3);
                TrieTombstoneMarker merged2 = m1.mergeWith(m2.mergeWith(m3));
                
                assertEquals("Merge should be associative", 
                           merged1, merged2);
            });
    }

    @Test
    public void testDropShadowedIsIdempotent()
    {
        qt().forAll(deletionTimeGen(), deletionTimeGen())
            .checkAssert((markerDt, deletionDt) -> {
                TrieTombstoneMarker marker = TrieTombstoneMarker.covering(markerDt, TrieTombstoneMarker.Kind.RANGE);
                TrieTombstoneMarker deletion = TrieTombstoneMarker.covering(deletionDt, TrieTombstoneMarker.Kind.RANGE);
                
                TrieTombstoneMarker dropped1 = marker.dropShadowed(deletion);
                TrieTombstoneMarker dropped2 = dropped1 != null ? dropped1.dropShadowed(deletion) : null;
                
                assertEquals("dropShadowed should be idempotent", dropped1, dropped2);
            });
    }
}
