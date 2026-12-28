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

package org.apache.cassandra.db.tries;

import java.util.Arrays;

/// What the stored tries that a deletion-aware cursor is made of have at its position, which is inside a deletion branch:
/// the ones that have something at the position, and the ones that have a deletion which applies there (see
/// [BasicDeletionAwareCursor#storedUnits]). The ones that have the position in their live trie come first.
///
/// This is filled for one position after the other, and makes no new objects for this.
final class StoredUnits
{
    /// What one of the tries has.
    static final class Source
    {
        /// The cursor of the live trie, if this has the position, and the one of the deletion branch, if that has it. They
        /// are positioned there, and give the stored form of the position with everything below it
        /// ([OnDiskCursor#storedUnitStart(int)]).
        OnDiskCursor<?> live;
        OnDiskCursor<?> deletions;
        /// The form that the live content of the trie is stored in, see [OnDiskContentForm#storedFormat]. Null if this is
        /// not known, which can only be so for a trie that has nothing at the position.
        Object storedFormat;
        /// The deletion of the trie that applies where the position begins, null if there is none.
        Object covering;

        private void set(OnDiskCursor<?> live, OnDiskCursor<?> deletions, Object storedFormat, Object covering)
        {
            this.live = live;
            this.deletions = deletions;
            this.storedFormat = storedFormat;
            this.covering = covering;
        }
    }

    private Source[] sources = new Source[4];
    private int count;
    private int liveCount;

    void add(OnDiskCursor<?> live, OnDiskCursor<?> deletions, Object storedFormat, Object covering)
    {
        if (count == sources.length)
            sources = Arrays.copyOf(sources, count * 2);
        Source source = sources[count];
        if (source == null)
            source = new Source();
        source.set(live, deletions, storedFormat, covering);
        if (live != null)
        {
            sources[count] = sources[liveCount];
            sources[liveCount++] = source;
        }
        else
            sources[count] = source;
        ++count;
    }

    int count()
    {
        return count;
    }

    /// The number of the tries that have the position in their live trie, which are the first ones.
    int liveCount()
    {
        return liveCount;
    }

    Source get(int index)
    {
        return sources[index];
    }

    void clear()
    {
        for (int i = 0; i < count; ++i)
            sources[i].set(null, null, null, null);
        count = 0;
        liveCount = 0;
    }
}
