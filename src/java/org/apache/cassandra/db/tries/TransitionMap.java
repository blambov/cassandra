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

import com.google.common.base.Preconditions;

/// The transitions to present in place of the ones that lead to the children of a node, used to remap the
/// transitions below some of the nodes of a trie (see [Trie#remapTransitionsBelow]): the transition `t` is presented
/// as `get(t)`.
///
/// A map covers the transitions from 0 to `size() - 1` and is strictly ascending, so that the children it is applied
/// to remain in the same order. This also makes it _growing_, i.e. `get(t) >= t` for all the transitions it covers: a
/// map can make space between the children of a node, but cannot remove any.
public final class TransitionMap
{
    /// The transition to present for each transition, strictly ascending. Not to be modified.
    final int[] map;

    private TransitionMap(int[] map)
    {
        this.map = map;
    }

    /// Creates a map that replaces each transition `t` below `map.length` with `map[t]`.
    ///
    /// @param map the replacements, which must be strictly ascending values between 0 and 255. The array is copied.
    /// @throws IllegalArgumentException if the given replacements are not such
    public static TransitionMap of(int... map)
    {
        Preconditions.checkArgument(map.length <= 0x100, "A transition map cannot have more than 256 entries, got %s", map.length);
        int prev = -1;
        for (int i = 0; i < map.length; ++i)
        {
            int next = map[i];
            Preconditions.checkArgument(next > prev,
                                        "A transition map must be strictly ascending and non-negative, got %s at index %s after %s",
                                        next, i, prev);
            prev = next;
        }
        Preconditions.checkArgument(prev <= 0xFF, "The values of a transition map must fit in a byte, got %s", prev);
        return new TransitionMap(map.clone());
    }

    /// The number of transitions that this map covers, which are the ones below it.
    public int size()
    {
        return map.length;
    }

    /// The transition that replaces the given one, which must be one that the map covers.
    public int get(int transition)
    {
        return map[transition];
    }

    /// Returns true if the map leaves all the transitions that it covers in place.
    public boolean isIdentity()
    {
        // As the map is strictly ascending, it is enough to check that the last transition does not move.
        return map.length == 0 || map[map.length - 1] == map.length - 1;
    }

    @Override
    public boolean equals(Object other)
    {
        return other instanceof TransitionMap && Arrays.equals(map, ((TransitionMap) other).map);
    }

    @Override
    public int hashCode()
    {
        return Arrays.hashCode(map);
    }

    @Override
    public String toString()
    {
        return Arrays.toString(map);
    }
}
