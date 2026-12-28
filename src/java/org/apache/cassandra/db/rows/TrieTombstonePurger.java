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

package org.apache.cassandra.db.rows;

import java.util.Arrays;

import org.apache.cassandra.db.DeletionPurger;

/// Purges the deletions of a partition, whose markers it must be given in the order of a forward walk.
///
/// At every place the markers have the strongest deletion that applies there, and not the ones that it is inside of,
/// which can be of any broader [kind][TrieTombstoneMarker.Kind]. If only the strongest can be purged, e.g. because it was
/// written with a timestamp that is ahead of the clock, what it is inside of must stay in effect there, as it does where
/// the deletions of a partition, of its ranges, its rows and their columns are purged each by itself. A deletion that is
/// purged is thus replaced with what is left of the closest one of a broader kind.
///
/// (Of several ranges that overlap only the strongest is known, here as well as in the merge of [RangeTombstoneMarker]s.)
public final class TrieTombstonePurger
{
    private static final int KINDS = TrieTombstoneMarker.Kind.values().length;

    private final DeletionPurger purger;

    /// What is left of the deletions that apply after the last marker, for each kind of the ones of that kind and all
    /// broader ones.
    private final TrieTombstoneMarker.Covering[] remaining = new TrieTombstoneMarker.Covering[KINDS];

    public TrieTombstonePurger(DeletionPurger purger)
    {
        this.purger = purger;
    }

    /// To be called before the first marker of a partition.
    public void startPartition()
    {
        Arrays.fill(remaining, null);
    }

    /// What is left of the deletions of the given kind and all broader ones that apply after the last marker, null if that is
    /// nothing.
    public TrieTombstoneMarker.Covering remaining(TrieTombstoneMarker.Kind kind)
    {
        return remaining[kind.ordinal()];
    }

    /// Returns what is left of the next marker of the partition, null if that is nothing.
    public TrieTombstoneMarker purge(TrieTombstoneMarker marker)
    {
        // What applies before a marker is what applies after the one that precedes it.
        TrieTombstoneMarker.Covering left = remaining[KINDS - 1];
        TrieTombstoneMarker.Covering right = purgeRight(marker.rightDeletion());

        TrieTombstoneMarker.Covering point = marker.pointDeletion();
        if (point != null && !purger.shouldPurge(point))
            return new TrieTombstoneMarker.Point(point, left, right);

        TrieTombstoneMarker.LevelMarker level = marker.hasLevelMarker(TrieTombstoneMarker.LevelMarker.ROW) ? TrieTombstoneMarker.LevelMarker.ROW : null;
        TrieTombstoneMarker purged = TrieTombstoneMarker.make(left, right, level);
        return purged != null && purged.isBoundary() ? purged : null;
    }

    private TrieTombstoneMarker.Covering purgeRight(TrieTombstoneMarker.Covering deletion)
    {
        TrieTombstoneMarker.Covering left = deletion;
        int kind = 0;
        if (deletion != null)
        {
            kind = deletion.deletionKind().ordinal();
            if (purger.shouldPurge(deletion))
                left = kind > 0 ? remaining[kind - 1] : null;
        }
        Arrays.fill(remaining, kind, KINDS, left);
        return left;
    }
}
