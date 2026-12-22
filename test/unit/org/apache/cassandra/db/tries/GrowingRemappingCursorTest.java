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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.Random;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

import org.agrona.DirectBuffer;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

import static org.apache.cassandra.db.tries.TrieUtil.VERSION;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/// Tests of the remapping of transitions below selected nodes ([Trie#remapTransitionsBelow] and its range and
/// deletion-aware versions), which are implemented by [GrowingRemappingCursor].
///
/// The tests use tries shaped like the data that the remapping is meant for: "rows", whose keys end with a byte that
/// nothing else in a row key uses, with "columns" given by the byte that follows the row key, which can be leaves or
/// have further children. The rows are identified by their content (live tries) or by markers placed on both sides of
/// their branch (range tries and deletion branches). There are two kinds of rows, each with its own map for its
/// columns, which have the same content and markers and differ only in the byte that ends their keys.
///
/// A remapped trie must be the same, in every way in which a cursor can be asked to present it, as the trie built from
/// the same data after replacing the column byte of every key. The latter is the oracle of the randomized tests, which
/// compare the two through walks, random sequences of the cursor operations (including skips and tails), and after
/// applying further transformations (intersections and merges, which drive the cursors by skipping).
public class GrowingRemappingCursorTest
{
    /// The byte that ends a row key. Not used anywhere else in a row key, but can appear below the row.
    static final int ROW_END = 0x40;
    /// The byte that ends the key of a row of another kind, which has its own numbering of columns and thus needs a
    /// map of its own (as the static row of a partition does). The two kinds are the same in everything else, and
    /// can only be told apart by the transition that leads to the row.
    static final int OTHER_ROW_END = 0x18;
    static final int[] ROW_KEY_BYTES = { 0x10, 0x11, 0x12 };

    static final Predicate<String> IS_ROW = content -> content.startsWith("row");
    static final Predicate<State> IS_ROW_MARKER = state -> state.rowMarker;

    /// The maps for the two kinds of rows, and the selectors that apply them.
    static class Maps
    {
        final TransitionMap rows;
        final TransitionMap otherRows;

        Maps(TransitionMap rows, TransitionMap otherRows)
        {
            this.rows = rows;
            this.otherRows = otherRows;
        }

        /// The given map for all rows.
        static Maps of(int... map)
        {
            TransitionMap transitionMap = TransitionMap.of(map);
            return new Maps(transitionMap, transitionMap);
        }

        TransitionMap forRowEnd(int rowEnd)
        {
            return rowEnd == OTHER_ROW_END ? otherRows : rows;
        }

        TransitionMap forRow(byte[] row)
        {
            return forRowEnd(row[row.length - 1] & 0xFF);
        }

        TransitionMapSelector<String> selector()
        {
            return (content, position) -> IS_ROW.test(content) ? forRowEnd(TransitionMapSelector.incomingTransition(position)) : null;
        }

        TransitionMapSelector<State> markerSelector()
        {
            return (state, position) -> IS_ROW_MARKER.test(state) ? forRowEnd(TransitionMapSelector.incomingTransition(position)) : null;
        }
    }

    static final int RANDOM_ITERATIONS = 150;

    /// The number of levels of tails to compare in the random walks over tries that are merges of range tries with
    /// markers or of deletion-aware tries, which is none; this also stops the walks from asking for deletion branches
    /// in the direction opposite to the walk's, which such merges make as tails. The cursors of these merges do not
    /// support the tails that the random walks take: a point range trie (which we use for the markers) does not give a
    /// valid tail for its own position in the direction opposite to its own, and a merge of deletion-aware tries
    /// whose deletion branches can be nested does not give a valid tail inside a deletion branch. Neither involves
    /// the remapping.
    static final int MERGE_TAIL_LEVELS = 0;

    @BeforeClass
    public static void enableVerification()
    {
        CassandraRelevantProperties.TRIE_DEBUG.setBoolean(true);
    }

    // Range state

    /// Range state for these tests: a deletion-like value on each side (negative for none), and a flag that makes it a
    /// "row marker", the counterpart of the level markers that identify rows in deletion branches. Unlike the other
    /// test range states this one does not hold its position, which is what the remapping changes.
    static class State implements RangeState<State>
    {
        static final State ROW_MARKER = new State(-1, -1, true);

        final int left;
        final int right;
        final boolean rowMarker;
        final State leftState;
        final State rightState;

        private State(int left, int right, boolean rowMarker)
        {
            this.left = left;
            this.right = right;
            this.rowMarker = rowMarker;
            if (left == right && !rowMarker)
            {
                leftState = rightState = this;
            }
            else
            {
                leftState = left >= 0 ? new State(left, left, false) : null;
                rightState = right >= 0 ? new State(right, right, false) : null;
            }
        }

        static State make(int left, int right, boolean rowMarker)
        {
            if (left < 0 && right < 0)
                return rowMarker ? ROW_MARKER : null;
            return new State(left, right, rowMarker);
        }

        static State covering(int value)
        {
            return new State(value, value, false);
        }

        static State combine(State a, State b)
        {
            if (a == null)
                return b;
            if (b == null)
                return a;
            return make(Math.max(a.left, b.left), Math.max(a.right, b.right), a.rowMarker || b.rowMarker);
        }

        static State combineCollection(Collection<State> states)
        {
            State result = null;
            for (State state : states)
                result = combine(result, state);
            return result;
        }

        @Override
        public boolean isBoundary()
        {
            return left != right || rowMarker;
        }

        @Override
        public State precedingState(Direction direction)
        {
            return direction.select(leftState, rightState);
        }

        @Override
        public State succedingState(Direction direction)
        {
            return direction.select(rightState, leftState);
        }

        @Override
        public State restrict(boolean applicableBefore, boolean applicableAfter)
        {
            assert isBoundary();
            // Like level markers, the row marker stays whatever the coverage.
            return make(applicableBefore ? left : -1, applicableAfter ? right : -1, rowMarker);
        }

        @Override
        public State asBoundary(Direction direction)
        {
            assert !isBoundary();
            return direction.isForward() ? make(-1, right, false) : make(left, -1, false);
        }

        @Override
        public boolean equals(Object o)
        {
            if (!(o instanceof State))
                return false;
            State that = (State) o;
            return left == that.left && right == that.right && rowMarker == that.rowMarker;
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(left, right, rowMarker);
        }

        @Override
        public String toString()
        {
            return (left >= 0 ? left + "<" : "") + (rowMarker ? "ROW" : "|") + (right >= 0 ? "<" + right : "")
                   + (isBoundary() ? "" : " covering");
        }
    }

    // Keys

    static ByteComparable.Preencoded key(byte[] bytes)
    {
        return ByteComparable.preencoded(VERSION, bytes);
    }

    static byte[] bytes(int... values)
    {
        byte[] result = new byte[values.length];
        for (int i = 0; i < values.length; ++i)
            result[i] = (byte) values[i];
        return result;
    }

    static byte[] concat(byte[] prefix, int... more)
    {
        byte[] result = Arrays.copyOf(prefix, prefix.length + more.length);
        for (int i = 0; i < more.length; ++i)
            result[prefix.length + i] = (byte) more[i];
        return result;
    }

    static boolean startsWith(byte[] key, byte[] prefix)
    {
        return key.length >= prefix.length && Arrays.equals(key, 0, prefix.length, prefix, 0, prefix.length);
    }

    static byte[] withoutPrefix(byte[] key, byte[] prefix)
    {
        assertTrue(startsWith(key, prefix));
        return Arrays.copyOfRange(key, prefix.length, key.length);
    }

    static boolean isRowEnd(byte b)
    {
        return (b & 0xFF) == ROW_END || (b & 0xFF) == OTHER_ROW_END;
    }

    /// The oracle of the remapping: what the given key of the source must become. The byte that follows the row key
    /// is the one that selects the column, and the last byte of the row key says which map applies.
    static byte[] remap(byte[] key, Maps maps)
    {
        int column = 0;
        while (column < key.length && !isRowEnd(key[column]))
            ++column;
        ++column;
        if (column >= key.length)
            return key;
        byte[] result = key.clone();
        result[column] = (byte) maps.forRowEnd(key[column - 1] & 0xFF).get(key[column] & 0xFF);
        return result;
    }

    static NavigableSet<byte[]> newKeySet()
    {
        return new TreeSet<>(Arrays::compareUnsigned);
    }

    static <V> NavigableMap<byte[], V> newKeyMap()
    {
        return new TreeMap<>(Arrays::compareUnsigned);
    }

    // Data generation

    /// A range of the given value between two bounds.
    static class Range
    {
        final byte[] left;
        final boolean leftInclusive;
        final byte[] right;
        final boolean rightInclusive;
        final int value;

        Range(byte[] left, boolean leftInclusive, byte[] right, boolean rightInclusive, int value)
        {
            this.left = left;
            this.leftInclusive = leftInclusive;
            this.right = right;
            this.rightInclusive = rightInclusive;
            this.value = value;
        }
    }

    /// A position that a range can start or end at: before or after the branch of a key.
    static class Bound
    {
        final byte[] key;
        final boolean afterBranch;

        Bound(byte[] key, boolean afterBranch)
        {
            this.key = key;
            this.afterBranch = afterBranch;
        }

        /// The order in which a forward walk goes through the positions, where the one after the branch of a key
        /// follows everything that the key is a prefix of.
        static int compareInWalkOrder(Bound a, Bound b)
        {
            int common = Arrays.mismatch(a.key, b.key);
            if (common < 0)
                return Boolean.compare(a.afterBranch, b.afterBranch);
            if (common == a.key.length)
                return a.afterBranch ? 1 : -1;
            if (common == b.key.length)
                return b.afterBranch ? -1 : 1;
            return Integer.compare(a.key[common] & 0xFF, b.key[common] & 0xFF);
        }
    }

    /// The description of a range trie: some ranges, and the rows that have a marker. Rows without one cannot have
    /// range bounds inside them.
    static class Ranges
    {
        final List<Range> ranges = new ArrayList<>();
        final NavigableSet<byte[]> markedRows = newKeySet();

        boolean isEmpty()
        {
            return ranges.isEmpty() && markedRows.isEmpty();
        }

        Ranges remap(Maps maps)
        {
            Ranges result = new Ranges();
            for (Range range : ranges)
                result.ranges.add(new Range(GrowingRemappingCursorTest.remap(range.left, maps), range.leftInclusive,
                                            GrowingRemappingCursorTest.remap(range.right, maps), range.rightInclusive,
                                            range.value));
            result.markedRows.addAll(markedRows);
            return result;
        }

        void collectKeys(Collection<byte[]> keys)
        {
            for (Range range : ranges)
            {
                keys.add(range.left);
                keys.add(range.right);
            }
            keys.addAll(markedRows);
        }

        /// The trie of these ranges with their keys taken relative to the given prefix, which all of them must start
        /// with. Made as a merge of one trie per range or marker.
        RangeTrie<State> trie(byte[] prefix)
        {
            List<RangeTrie<State>> parts = new ArrayList<>();
            for (Range range : ranges)
                parts.add(RangeTrie.range(key(withoutPrefix(range.left, prefix)), range.leftInclusive,
                                          key(withoutPrefix(range.right, prefix)), range.rightInclusive,
                                          VERSION,
                                          State.covering(range.value)));
            for (byte[] row : markedRows)
            {
                ByteComparable rowKey = key(withoutPrefix(row, prefix));
                parts.add(RangeTrie.point(rowKey, VERSION, true, State.ROW_MARKER));
                parts.add(RangeTrie.point(rowKey, VERSION, false, State.ROW_MARKER));
            }
            assertFalse(parts.isEmpty());
            return RangeTrie.merge(parts, State::combineCollection);
        }
    }

    static class Generator
    {
        final Random rand;
        final Maps maps;
        final List<byte[]> rows;
        int counter;

        Generator(long seed)
        {
            rand = new Random(seed);
            maps = new Maps(randomMap(), randomMap());
            rows = randomRows();
        }

        /// A strictly ascending map for a random number of columns. Mostly dense, like the ones that make space for a
        /// few new columns, but sometimes anything, including reaching the highest transition.
        TransitionMap randomMap()
        {
            int columns = 1 + rand.nextInt(12);
            int limit = rand.nextInt(4) == 0 ? 256 : columns + rand.nextInt(5);
            NavigableSet<Integer> values = new TreeSet<>();
            while (values.size() < columns)
                values.add(rand.nextInt(limit));
            int[] map = values.stream().mapToInt(Integer::intValue).toArray();
            if (rand.nextInt(8) == 0)
                map[columns - 1] = 0xFF;
            return TransitionMap.of(map);
        }

        /// Row keys: up to two bytes and the byte that ends rows of one of the two kinds. No row key is a prefix of
        /// another.
        List<byte[]> randomRows()
        {
            NavigableSet<byte[]> rows = newKeySet();
            int count = 1 + rand.nextInt(6);
            for (int i = 0; i < count; ++i)
            {
                byte[] row = new byte[1 + rand.nextInt(3)];
                for (int j = 0; j < row.length - 1; ++j)
                    row[j] = (byte) ROW_KEY_BYTES[rand.nextInt(ROW_KEY_BYTES.length)];
                row[row.length - 1] = (byte) (rand.nextInt(3) == 0 ? OTHER_ROW_END : ROW_END);
                rows.add(row);
            }
            return new ArrayList<>(rows);
        }

        /// A column of the given row, which is one of those that the map for its kind covers.
        int randomColumn(byte[] row)
        {
            int columns = maps.forRow(row).size();
            // Make sure the first and last columns are well represented.
            switch (rand.nextInt(6))
            {
                case 0:
                    return 0;
                case 1:
                    return columns - 1;
                default:
                    return rand.nextInt(columns);
            }
        }

        byte[] randomSuffix(byte[] prefix)
        {
            int length = 1 + rand.nextInt(3);
            byte[] result = Arrays.copyOf(prefix, prefix.length + length);
            for (int i = prefix.length; i < result.length; ++i)
                result[i] = (byte) rand.nextInt(256);
            return result;
        }

        String value(String kind)
        {
            return kind + (++counter);
        }

        /// The entries of a live trie: content above the rows, a row content for each of the given rows and the
        /// columns of the row below that, which are a mixture of leaves, nodes with content and children, and nodes
        /// with only children. Some have content that looks like a row's inside the row, which must not be taken to be
        /// one.
        NavigableMap<byte[], String> randomLiveEntries(Collection<byte[]> liveRows)
        {
            NavigableMap<byte[], String> entries = newKeyMap();
            if (rand.nextBoolean())
                entries.put(new byte[0], value("top"));
            for (byte[] row : liveRows)
            {
                for (int length = 1; length < row.length; ++length)
                    if (rand.nextInt(3) == 0)
                        entries.put(Arrays.copyOf(row, length), value("meta"));

                entries.put(row, value("row"));
                int columns = rand.nextInt(Math.min(maps.forRow(row).size(), 5) + 1);
                for (int i = 0; i < columns; ++i)
                {
                    byte[] column = concat(row, randomColumn(row));
                    switch (rand.nextInt(5))
                    {
                        case 0:
                        case 1:
                            entries.put(column, value("cell"));
                            break;
                        case 2:
                            entries.put(column, value("column"));
                            // fall through
                        case 3:
                            for (int cells = 1 + rand.nextInt(3); cells > 0; --cells)
                                entries.put(randomSuffix(column), value("cell"));
                            break;
                        default:
                            byte[] nested = concat(column, rand.nextInt(256));
                            entries.put(nested, value("row-like"));
                            entries.put(concat(nested, randomColumn(row)), value("cell"));
                            break;
                    }
                }
            }
            return entries;
        }

        /// Keys that range bounds can be placed on inside the given scope (a prefix of the keys, which is a prefix of a
        /// row key, a row key, or the key of a column): positions above the rows and the roots of the rows, when the
        /// scope has them, and columns and positions inside them for the rows that can have bounds inside (the others
        /// are not going to be identified as rows).
        NavigableSet<byte[]> randomBoundKeys(byte[] scope, Collection<byte[]> rowsWithBounds)
        {
            NavigableSet<byte[]> keys = newKeySet();
            boolean scopeIsAboveRows = true;
            for (byte b : scope)
                scopeIsAboveRows &= !isRowEnd(b);

            if (scopeIsAboveRows)
            {
                for (byte[] row : rows)
                {
                    if (!startsWith(row, scope))
                        continue;
                    if (rand.nextBoolean())
                        keys.add(row);
                    for (int length = scope.length + 1; length < row.length; ++length)
                        if (rand.nextInt(3) == 0)
                            keys.add(Arrays.copyOf(row, length));
                }
                if (rand.nextBoolean())
                    keys.add(concat(scope, 0x05));    // before all rows
                if (rand.nextBoolean())
                    keys.add(concat(scope, 0x13));    // between the rows
                if (rand.nextBoolean())
                    keys.add(concat(scope, 0x77));    // after all rows
            }
            else if (rand.nextBoolean())
                keys.add(scope);

            for (byte[] row : rowsWithBounds)
            {
                if (!startsWith(row, scope) && !startsWith(scope, row))
                    continue;
                for (int i = rand.nextInt(4); i > 0; --i)
                {
                    // A column of the row, the one of the scope if it is inside the row.
                    byte[] column = scope.length > row.length ? scope : concat(row, randomColumn(row));
                    if (rand.nextBoolean())
                        keys.add(column);
                    keys.add(randomSuffix(column));
                }
            }
            return keys;
        }

        /// Ranges between some random bounds in the given scope. A bound is a position before or after the branch of a
        /// key (which is what the inclusivity of a range bound selects), and a range is valid when its left bound
        /// precedes the right in the order of a walk.
        Ranges randomRanges(byte[] scope, Collection<byte[]> markedRows)
        {
            Ranges result = new Ranges();
            for (byte[] row : markedRows)
                if (startsWith(row, scope))
                    result.markedRows.add(row);

            List<Bound> bounds = new ArrayList<>();
            for (byte[] key : randomBoundKeys(scope, markedRows))
            {
                bounds.add(new Bound(key, false));
                bounds.add(new Bound(key, true));
            }
            bounds.sort(Bound::compareInWalkOrder);
            if (bounds.isEmpty())
                return result;
            for (int i = 1 + rand.nextInt(4); i > 0; --i)
            {
                int left = rand.nextInt(bounds.size() - 1);
                int right = left + 1 + rand.nextInt(Math.min(bounds.size() - left - 1, 6));
                result.ranges.add(new Range(bounds.get(left).key, !bounds.get(left).afterBranch,
                                            bounds.get(right).key, bounds.get(right).afterBranch,
                                            1 + rand.nextInt(20)));
            }
            return result;
        }

        List<byte[]> randomSubset(List<byte[]> list, int oneIn)
        {
            List<byte[]> result = new ArrayList<>();
            for (byte[] item : list)
                if (rand.nextInt(oneIn) != 0)
                    result.add(item);
            return result;
        }
    }

    // Trie construction

    static NavigableMap<byte[], String> remap(NavigableMap<byte[], String> entries, Maps maps)
    {
        NavigableMap<byte[], String> result = newKeyMap();
        for (Map.Entry<byte[], String> entry : entries.entrySet())
            assertNull(result.put(remap(entry.getKey(), maps), entry.getValue()));
        return result;
    }

    static InMemoryTrie<String> plainTrie(NavigableMap<byte[], String> entries)
    {
        return plainTrie(entries, InMemoryTrie.shortLived(VERSION));
    }

    static InMemoryTrie<String> plainTrie(NavigableMap<byte[], String> entries, InMemoryTrie<String> trie)
    {
        try
        {
            for (Map.Entry<byte[], String> entry : entries.entrySet())
                trie.putRecursive(key(entry.getKey()), entry.getValue(), (existing, update) -> update);
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new AssertionError(e);
        }
        return trie;
    }

    static InMemoryRangeTrie<State> inMemory(RangeTrie<State> source)
    {
        InMemoryRangeTrie<State> trie = InMemoryRangeTrie.shortLived(VERSION);
        try
        {
            trie.apply(source, State::combine, x -> false);
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new AssertionError(e);
        }
        return trie;
    }

    static String keepExisting(String existing, State deletion)
    {
        return existing;
    }

    static String keepIncoming(State deletion, String incoming)
    {
        return incoming;
    }

    static String takeUpdate(String existing, String update)
    {
        return update;
    }

    static InMemoryDeletionAwareTrie<String, State> inMemory(DeletionAwareTrie<String, State> source)
    {
        InMemoryDeletionAwareTrie<String, State> trie = InMemoryDeletionAwareTrie.shortLived(VERSION);
        try
        {
            trie.mutator(GrowingRemappingCursorTest::takeUpdate,
                         State::combine,
                         GrowingRemappingCursorTest::keepExisting,
                         GrowingRemappingCursorTest::keepIncoming,
                         true,
                         x -> false)
                .apply(source);
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new AssertionError(e);
        }
        return trie;
    }

    /// The deletion-aware trie with the given live entries and deletion branches, each given by its root and the
    /// ranges in it, as a merge of a trie for each.
    static DeletionAwareTrie<String, State> deletionAwareTrie(NavigableMap<byte[], String> live, NavigableMap<byte[], Ranges> branches)
    {
        List<DeletionAwareTrie<String, State>> parts = new ArrayList<>();
        parts.add(DeletionAwareTrie.wrap(plainTrie(live)));
        for (Map.Entry<byte[], Ranges> branch : branches.entrySet())
            parts.add(DeletionAwareTrie.deletionBranch(key(branch.getKey()), VERSION, branch.getValue().trie(branch.getKey())));
        return DeletionAwareTrie.merge(parts,
                                       Trie.throwingResolver(),
                                       State::combineCollection,
                                       GrowingRemappingCursorTest::keepIncoming,
                                       true);
    }

    static NavigableMap<byte[], Ranges> remapBranches(NavigableMap<byte[], Ranges> branches, Maps maps)
    {
        NavigableMap<byte[], Ranges> result = newKeyMap();
        for (Map.Entry<byte[], Ranges> branch : branches.entrySet())
            assertNull(result.put(remap(branch.getKey(), maps), branch.getValue().remap(maps)));
        return result;
    }

    // Comparisons

    interface PositionCheck<C extends Cursor<?>>
    {
        /// Called for every position that the two cursors of a walk reach, to check what the cursors have for it
        /// beyond the position itself and the content.
        void check(Random rand, C expected, C actual, long position);
    }

    static class TransitionsCollector implements Cursor.TransitionsReceiver
    {
        final List<Integer> transitions = new ArrayList<>();

        @Override
        public void addPathByte(int nextByte)
        {
            transitions.add(nextByte);
        }

        @Override
        public void addPathBytes(DirectBuffer buffer, int pos, int count)
        {
            for (int i = 0; i < count; ++i)
                transitions.add(buffer.getByte(pos + i) & 0xFF);
        }
    }

    private static <C extends Cursor<?>> long assertSamePosition(Random rand, C expected, C actual, long expectedPosition, long actualPosition, String operation, PositionCheck<C> check)
    {
        if (expectedPosition != actualPosition)
            fail(String.format("After %s expected %s (%016x) but got %s (%016x)",
                               operation,
                               Cursor.toString(expectedPosition), expectedPosition,
                               Cursor.toString(actualPosition), actualPosition));
        assertEquals(actualPosition, actual.encodedPosition());
        if (!Cursor.isExhausted(actualPosition))
        {
            assertEquals("Content after " + operation + " at " + Cursor.toString(actualPosition), expected.content(), actual.content());
            check.check(rand, expected, actual, actualPosition);
        }
        return actualPosition;
    }

    /// Performs the same random sequence of operations on the two cursors, which include all the ways of advancing and
    /// skipping as well as taking tails, and checks that they go through the same positions with the same content. The
    /// tails are compared in the same way, to the given depth. Closes the cursors.
    @SuppressWarnings("unchecked") // a cursor's tail is a cursor of the same kind
    static <C extends Cursor<?>> void assertRandomWalksEqual(Random rand, C expected, C actual, int tailLevels, PositionCheck<C> check)
    {
        try (Cursor<?> closeExpected = expected; Cursor<?> closeActual = actual)
        {
            Direction direction = actual.direction();
            int[] path = new int[16];
            long position = assertSamePosition(rand, expected, actual, expected.encodedPosition(), actual.encodedPosition(), "start", check);
            while (!Cursor.isExhausted(position))
            {
                int depth = Cursor.depth(position);
                if (depth > path.length)
                    path = Arrays.copyOf(path, Math.max(depth, path.length * 2));
                if (depth > 0)
                    path[depth - 1] = Cursor.incomingTransition(position);
                boolean onReturnPath = Cursor.isOnReturnPath(position);

                String operation;
                long expectedPosition;
                long actualPosition;
                int choice = rand.nextInt(100);
                if (choice < 10)
                {
                    operation = "advanceMultiple";
                    TransitionsCollector received = new TransitionsCollector();
                    actualPosition = actual.advanceMultiple(received);
                    // The expected cursor is of another kind and can choose to take a different number of steps. Take
                    // it to the same place by single steps, checking that the positions that the tested cursor skipped
                    // are the ones it reported and have no content.
                    if (Cursor.ascended(actualPosition, position))
                        assertTrue(received.transitions.isEmpty());
                    else
                    {
                        assertEquals(depth + received.transitions.size() + 1, Cursor.depth(actualPosition));
                        long skipped = position;
                        for (int transition : received.transitions)
                        {
                            skipped = Cursor.positionForDescentWithByte(skipped, transition);
                            long expectedSkipped = expected.advance();
                            assertEquals("Position skipped by advanceMultiple", 0, Cursor.compare(skipped, expectedSkipped));
                            assertFalse(Cursor.isOnReturnPath(expectedSkipped));
                            assertNull("Content skipped by advanceMultiple", expected.content());
                            int skippedDepth = Cursor.depth(skipped);
                            if (skippedDepth > path.length)
                                path = Arrays.copyOf(path, Math.max(skippedDepth, path.length * 2));
                            path[skippedDepth - 1] = transition;
                        }
                    }
                    expectedPosition = expected.advance();
                }
                else if (choice < 14)
                {
                    operation = "skipTo past the branch";
                    long target = Cursor.positionForSkippingBranch(position);
                    expectedPosition = expected.skipTo(target);
                    actualPosition = actual.skipTo(target);
                }
                else if (choice < 30 && !onReturnPath)
                {
                    // To a child, often among the smaller transitions where the remapped ones usually are.
                    int transition = rand.nextBoolean() ? rand.nextInt(256) : rand.nextInt(20);
                    long target = Cursor.encode(depth + 1, transition, direction);
                    if (rand.nextInt(4) == 0)
                        target |= Cursor.ON_RETURN_PATH_BIT;
                    operation = "skipTo child " + Cursor.toString(target);
                    expectedPosition = expected.skipTo(target);
                    actualPosition = actual.skipTo(target);
                }
                else if (choice < 42 && depth > 0)
                {
                    // To a later transition at one of the depths the walk has gone through, mostly a close one.
                    int targetDepth = 1 + rand.nextInt(depth);
                    int visited = path[targetDepth - 1];
                    int remaining = direction.select(0xFF - visited, visited);
                    long target;
                    if (remaining == 0 || rand.nextInt(8) == 0)
                        target = Cursor.positionForSkippingBranch(Cursor.encode(targetDepth, visited, direction));
                    else
                    {
                        int step = 1 + rand.nextInt(rand.nextBoolean() ? Math.min(remaining, 4) : remaining);
                        target = Cursor.encode(targetDepth, visited + direction.increase * step, direction);
                        if (rand.nextInt(4) == 0)
                            target |= Cursor.ON_RETURN_PATH_BIT;
                    }
                    operation = "skipTo later " + Cursor.toString(target);
                    expectedPosition = expected.skipTo(target);
                    actualPosition = actual.skipTo(target);
                }
                else if (choice < 46 && !onReturnPath)
                {
                    operation = "skipTo own return path";
                    long target = (position & ~Cursor.FLAGS_MASK) | Cursor.ON_RETURN_PATH_BIT;
                    expectedPosition = expected.skipTo(target);
                    actualPosition = actual.skipTo(target);
                }
                else if (choice < 52 && !onReturnPath && tailLevels > 0)
                {
                    Direction tailDirection = rand.nextBoolean() ? direction : direction.opposite();
                    boolean close = rand.nextInt(4) == 0;
                    if (close)
                    {
                        // Tails can be taken from closed cursors.
                        expected.close();
                        actual.close();
                    }
                    assertRandomWalksEqual(rand,
                                           (C) expected.tailCursor(tailDirection),
                                           (C) actual.tailCursor(tailDirection),
                                           tailLevels - 1,
                                           check);
                    if (close)
                        return;
                    continue;
                }
                else
                {
                    operation = "advance";
                    expectedPosition = expected.advance();
                    actualPosition = actual.advance();
                }
                position = assertSamePosition(rand, expected, actual, expectedPosition, actualPosition,
                                              operation + " from " + Cursor.toString(position), check);
            }
        }
    }

    static final PositionCheck<Cursor<String>> NO_CHECK = (rand, expected, actual, position) -> {};

    static void checkRangePosition(Random rand, RangeCursor<State> expected, RangeCursor<State> actual, long position)
    {
        assertEquals("State at " + Cursor.toString(position), expected.state(), actual.state());
        assertEquals("Preceding state at " + Cursor.toString(position), expected.precedingState(), actual.precedingState());
        if (rand.nextInt(16) == 0)
        {
            Direction direction = rand.nextBoolean() ? Direction.FORWARD : Direction.REVERSE;
            try (RangeCursor<State> expectedPreceding = expected.precedingStateCursor(direction);
                 RangeCursor<State> actualPreceding = actual.precedingStateCursor(direction))
            {
                assertEquals(expectedPreceding != null, actualPreceding != null);
                if (expectedPreceding != null)
                    TrieUtil.assertCursorWalksEqual(expectedPreceding, actualPreceding);
            }
        }
    }

    static void checkDeletionAwarePosition(Random rand, DeletionAwareCursor<String, State> expected, DeletionAwareCursor<String, State> actual, long position, int tailLevels)
    {
        if ((position & Cursor.MAY_HAVE_DELETION_BRANCH_BIT) == 0)
            return;
        // A merge can make the branch as a tail of the one it tracks, see MERGE_TAIL_LEVELS.
        Direction direction = tailLevels > 0 && rand.nextBoolean() ? Cursor.direction(position).opposite() : Cursor.direction(position);
        RangeCursor<State> expectedBranch = expected.deletionBranchCursor(direction);
        RangeCursor<State> actualBranch = actual.deletionBranchCursor(direction);
        if (expectedBranch == null || actualBranch == null)
        {
            if (expectedBranch != null)
                expectedBranch.close();
            if (actualBranch != null)
                actualBranch.close();
            assertEquals("Deletion branch at " + Cursor.toString(position), expectedBranch != null, actualBranch != null);
            return;
        }
        GrowingRemappingCursorTest.<RangeCursor<State>>assertRandomWalksEqual(rand, expectedBranch, actualBranch, tailLevels,
                                                                              GrowingRemappingCursorTest::checkRangePosition);
    }

    static List<String> entries(BaseTrie<?, ?, ?> trie, Direction direction)
    {
        List<String> result = new ArrayList<>();
        for (Map.Entry<ByteComparable.Preencoded, ?> entry : trie.entrySet(direction))
            result.add(entry.getKey().byteComparableAsString(VERSION) + "=" + entry.getValue());
        return result;
    }

    static void assertPlainTriesEqual(Random rand, Trie<String> expected, Trie<String> actual)
    {
        if (expected == null || actual == null)
        {
            assertSame(expected, actual);
            return;
        }
        TrieUtil.assertTriesEqual(expected, actual);
        for (Direction direction : Direction.values())
        {
            assertEquals(entries(expected, direction), entries(actual, direction));
            for (int i = 0; i < 3; ++i)
                GrowingRemappingCursorTest.<Cursor<String>>assertRandomWalksEqual(rand, expected.cursor(direction), actual.cursor(direction), 2, NO_CHECK);
        }
    }

    static void assertRangeTriesEqual(Random rand, RangeTrie<State> expected, RangeTrie<State> actual)
    {
        assertRangeTriesEqual(rand, expected, actual, 2);
    }

    /// @param tailLevels how deep to go in comparing tails of tails in the random walks, 0 to not take any tails
    static void assertRangeTriesEqual(Random rand, RangeTrie<State> expected, RangeTrie<State> actual, int tailLevels)
    {
        if (expected == null || actual == null)
        {
            assertSame(expected, actual);
            return;
        }
        TrieUtil.assertTriesEqual(expected, actual);
        for (Direction direction : Direction.values())
        {
            assertEquals(entries(expected, direction), entries(actual, direction));
            for (int i = 0; i < 3; ++i)
                GrowingRemappingCursorTest.<RangeCursor<State>>assertRandomWalksEqual(rand, expected.cursor(direction), actual.cursor(direction), tailLevels,
                                                                                      GrowingRemappingCursorTest::checkRangePosition);
        }
    }

    static String describe(String content, State deletion)
    {
        return content + "/" + deletion;
    }

    static void assertDeletionAwareTriesEqual(Random rand, DeletionAwareTrie<String, State> expected, DeletionAwareTrie<String, State> actual)
    {
        assertDeletionAwareTriesEqual(rand, expected, actual, 2);
    }

    /// @param tailLevels how deep to go in comparing tails of tails in the random walks, 0 to not take any tails
    static void assertDeletionAwareTriesEqual(Random rand, DeletionAwareTrie<String, State> expected, DeletionAwareTrie<String, State> actual, int tailLevels)
    {
        if (expected == null || actual == null)
        {
            assertSame(expected, actual);
            return;
        }
        TrieUtil.assertTriesEqual(expected, actual);
        TrieUtil.assertTriesEqual(expected.mergedTrie(GrowingRemappingCursorTest::describe), actual.mergedTrie(GrowingRemappingCursorTest::describe));
        TrieUtil.assertTriesEqual(expected.deletionOnlyTrie(), actual.deletionOnlyTrie());
        for (Direction direction : Direction.values())
        {
            assertEquals(entries(expected, direction), entries(actual, direction));
            PositionCheck<DeletionAwareCursor<String, State>> check =
                (r, expectedCursor, actualCursor, position) -> checkDeletionAwarePosition(r, expectedCursor, actualCursor, position, Math.min(tailLevels, 1));
            for (int i = 0; i < 3; ++i)
                GrowingRemappingCursorTest.<DeletionAwareCursor<String, State>>assertRandomWalksEqual(rand, expected.cursor(direction), actual.cursor(direction), tailLevels, check);
        }
    }

    /// All the prefixes of the given keys, including the keys themselves.
    static List<byte[]> prefixes(Collection<byte[]> keys)
    {
        NavigableSet<byte[]> result = newKeySet();
        for (byte[] key : keys)
            for (int length = 0; length <= key.length; ++length)
                result.add(Arrays.copyOf(key, length));
        return new ArrayList<>(result);
    }

    /// A set made of ranges between some of the given keys, or keys close to them. None of the bounds is a prefix of
    /// another, so that they are in order whatever their inclusivity.
    static TrieSet randomSet(Random rand, List<byte[]> keys)
    {
        NavigableSet<byte[]> bounds = newKeySet();
        for (int count = 2 * (1 + rand.nextInt(3)); count > 0; --count)
        {
            byte[] bound = keys.get(rand.nextInt(keys.size())).clone();
            if (bound.length > 0 && rand.nextInt(3) == 0)
                bound[bound.length - 1] += rand.nextBoolean() ? 1 : -1;
            bounds.add(bound);
        }
        // A prefix of a key sorts before it; drop the longer keys.
        List<byte[]> prefixFree = new ArrayList<>();
        for (byte[] bound : bounds)
            if (prefixFree.stream().noneMatch(prefix -> startsWith(bound, prefix)))
                prefixFree.add(bound);
        if (prefixFree.size() % 2 != 0)
            prefixFree.remove(prefixFree.size() - 1);
        return TrieSet.ranges(VERSION, rand.nextBoolean(), rand.nextBoolean(),
                              prefixFree.stream().map(GrowingRemappingCursorTest::key).toArray(ByteComparable[]::new));
    }

    interface SeededTest
    {
        void run(long seed) throws Exception;
    }

    static void forRandomSeeds(SeededTest test) throws Exception
    {
        for (long seed = 0; seed < RANDOM_ITERATIONS; ++seed)
        {
            try
            {
                test.run(seed);
            }
            catch (Throwable t)
            {
                throw new AssertionError("Failed with seed " + seed, t);
            }
        }
    }

    // Plain tries

    /// The case this is made for: three columns, the last of which moves up by one to make space for a new one.
    @Test
    public void testMakeSpaceForColumn()
    {
        NavigableMap<byte[], String> entries = newKeyMap();
        entries.put(bytes(), "partition");
        entries.put(bytes(0x10, ROW_END), "row 1");
        entries.put(bytes(0x10, ROW_END, 0), "a");
        entries.put(bytes(0x10, ROW_END, 1), "b");
        entries.put(bytes(0x10, ROW_END, 2), "c");
        entries.put(bytes(0x10, ROW_END, 2, 2), "c[2]");
        entries.put(bytes(0x11, ROW_END), "row 2");
        entries.put(bytes(0x11, ROW_END, 2, 0x77), "c[77]");
        entries.put(bytes(0x12, 2), "not in a row");

        Trie<String> remapped = plainTrie(entries).remapTransitionsBelow(IS_ROW, TransitionMap.of(0, 1, 3));

        assertEquals(Arrays.asList("=partition",
                                   "1040=row 1",
                                   "104000=a",
                                   "104001=b",
                                   "104003=c",
                                   "10400302=c[2]",
                                   "1140=row 2",
                                   "11400377=c[77]",
                                   "1202=not in a row"),
                     entries(remapped, Direction.FORWARD));
        assertEquals(Arrays.asList("=partition",
                                   "1202=not in a row",
                                   "1140=row 2",
                                   "11400377=c[77]",
                                   "1040=row 1",
                                   "104003=c",
                                   "10400302=c[2]",
                                   "104001=b",
                                   "104000=a"),
                     entries(remapped, Direction.REVERSE));

        assertEquals("c", remapped.get(key(bytes(0x10, ROW_END, 3))));
        assertNull(remapped.get(key(bytes(0x10, ROW_END, 2))));
        assertEquals("c[2]", remapped.get(key(bytes(0x10, ROW_END, 3, 2))));
        assertEquals("b", remapped.get(key(bytes(0x10, ROW_END, 1))));
        assertEquals("not in a row", remapped.get(key(bytes(0x12, 2))));

        TrieUtil.assertTriesEqual(plainTrie(remap(entries, Maps.of(0, 1, 3))), remapped);
    }

    /// Rows of two kinds, which have the same content at their roots and are told apart by the last byte of their
    /// keys, each with its own map.
    @Test
    public void testMapSelectedByPosition()
    {
        NavigableMap<byte[], String> entries = newKeyMap();
        entries.put(bytes(), "partition");
        entries.put(bytes(OTHER_ROW_END), "row");
        entries.put(bytes(OTHER_ROW_END, 0), "s");
        entries.put(bytes(OTHER_ROW_END, 1, 9), "t[9]");
        entries.put(bytes(0x10, ROW_END), "row");
        entries.put(bytes(0x10, ROW_END, 0), "a");
        entries.put(bytes(0x10, ROW_END, 1), "b");
        entries.put(bytes(0x11, OTHER_ROW_END), "row");
        entries.put(bytes(0x11, OTHER_ROW_END, 1), "t");
        entries.put(bytes(0x11, ROW_END), "row");
        entries.put(bytes(0x11, ROW_END, 2), "c");

        Maps maps = new Maps(TransitionMap.of(0, 1, 3), TransitionMap.of(4, 6));
        Trie<String> remapped = plainTrie(entries).remapTransitionsBelow(maps.selector());
        assertEquals(Arrays.asList("=partition",
                                   "1040=row",
                                   "104000=a",
                                   "104001=b",
                                   "1118=row",
                                   "111806=t",
                                   "1140=row",
                                   "114003=c",
                                   "18=row",
                                   "1804=s",
                                   "180609=t[9]"),
                     entries(remapped, Direction.FORWARD));
        assertEquals("t[9]", remapped.get(key(bytes(OTHER_ROW_END, 6, 9))));
        assertEquals("c", remapped.get(key(bytes(0x11, ROW_END, 3))));
        TrieUtil.assertTriesEqual(plainTrie(remap(entries, maps)), remapped);

        // A tail that starts at a row has no transition that leads to its root, and uses the map of the row.
        assertEquals(Arrays.asList("=row", "06=t"), entries(remapped.tailTrie(key(bytes(0x11, OTHER_ROW_END))), Direction.FORWARD));
        assertEquals(Arrays.asList("=row", "03=c"), entries(remapped.tailTrie(key(bytes(0x11, ROW_END))), Direction.REVERSE));

        // The root of a trie is given to the selector with a transition of 0.
        entries.clear();
        entries.put(bytes(), "row");
        entries.put(bytes(1), "cell");
        TransitionMap map = TransitionMap.of(2, 3);
        assertEquals(Arrays.asList("=row", "03=cell"),
                     entries(plainTrie(entries).remapTransitionsBelow((content, position) -> {
                                 assertEquals(0, TransitionMapSelector.incomingTransition(position));
                                 return IS_ROW.test(content) ? map : null;
                             }),
                             Direction.FORWARD));
    }

    @Test
    public void testRandomPlainTries() throws Exception
    {
        forRandomSeeds(seed -> {
            Generator generator = new Generator(seed);
            Random rand = generator.rand;
            NavigableMap<byte[], String> entries = generator.randomLiveEntries(generator.rows);
            NavigableMap<byte[], String> remappedEntries = remap(entries, generator.maps);

            Trie<String> source = plainTrie(entries);
            Trie<String> expected = plainTrie(remappedEntries);
            Trie<String> remapped = source.remapTransitionsBelow(generator.maps.selector());
            assertPlainTriesEqual(rand, expected, remapped);

            for (Map.Entry<byte[], String> entry : remappedEntries.entrySet())
                assertEquals(entry.getValue(), remapped.get(key(entry.getKey())));

            List<byte[]> prefixes = prefixes(remappedEntries.keySet());
            for (byte[] prefix : prefixes)
                assertPlainTriesEqual(rand, expected.tailTrie(key(prefix)), remapped.tailTrie(key(prefix)));

            for (int i = 0; i < 5; ++i)
            {
                TrieSet set = randomSet(rand, prefixes);
                assertPlainTriesEqual(rand, expected.intersect(set), remapped.intersect(set));
            }

            // Merging with something else, which sits at and between the positions that we present.
            Generator other = new Generator(seed + 1000 * RANDOM_ITERATIONS);
            Trie<String> otherTrie = plainTrie(remap(other.randomLiveEntries(other.rows), other.maps));
            assertPlainTriesEqual(rand,
                                  expected.mergeWith(otherTrie, (x, y) -> x + "+" + y),
                                  remapped.mergeWith(otherTrie, (x, y) -> x + "+" + y));

            // The source can be something other than an in-memory trie, e.g. a merge.
            NavigableMap<byte[], String> first = newKeyMap();
            NavigableMap<byte[], String> second = newKeyMap();
            for (Map.Entry<byte[], String> entry : entries.entrySet())
                (rand.nextBoolean() ? first : second).put(entry.getKey(), entry.getValue());
            assertPlainTriesEqual(rand,
                                  expected,
                                  Trie.mergeDistinct(plainTrie(first), plainTrie(second)).remapTransitionsBelow(generator.maps.selector()));

            // Consumers of basic cursors
            InMemoryTrie<String> copy = InMemoryTrie.shortLived(VERSION);
            copy.apply(remapped, (existing, update) -> update, x -> false);
            TrieUtil.assertTriesEqual(expected, copy);
        });
    }

    /// An ordered trie presents the content of a node after its branch when walked in reverse, thus only its forward
    /// walks can be remapped. The reverse tails of the latter must still be, because the remapping root is known when
    /// they are taken.
    @Test
    public void testOrderedTries() throws Exception
    {
        forRandomSeeds(seed -> {
            Generator generator = new Generator(seed);
            NavigableMap<byte[], String> entries = generator.randomLiveEntries(generator.rows);
            Trie<String> expected = plainTrie(remap(entries, generator.maps), InMemoryTrie.shortLivedOrdered(VERSION));
            Trie<String> remapped = plainTrie(entries, InMemoryTrie.shortLivedOrdered(VERSION)).remapTransitionsBelow(generator.maps.selector());
            try (Cursor<String> expectedCursor = expected.cursor(Direction.FORWARD);
                 Cursor<String> remappedCursor = remapped.cursor(Direction.FORWARD))
            {
                TrieUtil.assertCursorWalksEqual(expectedCursor, remappedCursor);
            }
            assertEquals(entries(expected, Direction.FORWARD), entries(remapped, Direction.FORWARD));

            for (byte[] row : generator.rows)
                for (Direction tailDirection : Direction.values())
                    try (Cursor<String> expectedCursor = expected.cursor(Direction.FORWARD);
                         Cursor<String> remappedCursor = remapped.cursor(Direction.FORWARD))
                    {
                        assertTrue(expectedCursor.descendAlong(key(row).getPreencodedBytes()));
                        assertTrue(remappedCursor.descendAlong(key(row).getPreencodedBytes()));
                        try (Cursor<String> expectedTail = expectedCursor.tailCursor(tailDirection);
                             Cursor<String> remappedTail = remappedCursor.tailCursor(tailDirection))
                        {
                            TrieUtil.assertCursorWalksEqual(expectedTail, remappedTail);
                        }
                    }
        });
    }

    /// Content that satisfies the predicate inside the branch of a remapping root does not start another remapping.
    @Test
    public void testRemappingRootsAreNotNested()
    {
        NavigableMap<byte[], String> entries = newKeyMap();
        entries.put(bytes(ROW_END), "row");
        entries.put(bytes(ROW_END, 1), "row inside");
        entries.put(bytes(ROW_END, 1, 1), "cell");
        entries.put(bytes(ROW_END, 1, 1, 1), "row deeper");
        entries.put(bytes(ROW_END, 1, 1, 1, 1), "cell");

        Trie<String> remapped = plainTrie(entries).remapTransitionsBelow(IS_ROW, TransitionMap.of(0, 5));
        assertEquals(Arrays.asList("40=row", "4005=row inside", "400501=cell", "40050101=row deeper", "4005010101=cell"),
                     entries(remapped, Direction.FORWARD));
        // The tails taken inside the row are not remapped either,
        assertEquals(Arrays.asList("=row inside", "01=cell", "0101=row deeper", "010101=cell"),
                     entries(remapped.tailTrie(key(bytes(ROW_END, 5))), Direction.FORWARD));
        assertEquals(Arrays.asList("=row deeper", "01=cell"),
                     entries(remapped.tailTrie(key(bytes(ROW_END, 5, 1, 1))), Direction.FORWARD));
        // but the one of the row is.
        assertEquals(Arrays.asList("=row", "05=row inside", "0501=cell", "050101=row deeper", "05010101=cell"),
                     entries(remapped.tailTrie(key(bytes(ROW_END))), Direction.FORWARD));
    }

    @Test
    public void testInvalidMaps()
    {
        assertThrows(IllegalArgumentException.class, () -> TransitionMap.of(1, 1));
        assertThrows(IllegalArgumentException.class, () -> TransitionMap.of(0, 2, 1));
        assertThrows(IllegalArgumentException.class, () -> TransitionMap.of(-1, 0));
        assertThrows(IllegalArgumentException.class, () -> TransitionMap.of(0, 256));
        int[] tooLong = new int[257];
        Arrays.setAll(tooLong, i -> i);
        assertThrows(IllegalArgumentException.class, () -> TransitionMap.of(tooLong));

        Trie<String> trie = Trie.empty(VERSION);
        assertThrows(NullPointerException.class, () -> trie.remapTransitionsBelow(IS_ROW, null));
        RangeTrie<State> rangeTrie = RangeTrie.branch(ByteComparable.EMPTY, VERSION, State.covering(1));
        assertThrows(NullPointerException.class, () -> rangeTrie.remapTransitionsBelow(IS_ROW_MARKER, null));
        DeletionAwareTrie<String, State> deletionAwareTrie = DeletionAwareTrie.empty(VERSION);
        assertThrows(NullPointerException.class, () -> deletionAwareTrie.remapTransitionsBelow(IS_ROW, IS_ROW_MARKER, null));

        // Valid edge cases: nothing to map, everything in place, and the highest transition.
        assertEquals(0, TransitionMap.of().size());
        assertTrue(TransitionMap.of().isIdentity());
        assertEquals(0, entries(trie.remapTransitionsBelow(IS_ROW, TransitionMap.of()), Direction.FORWARD).size());
        TransitionMap identity = TransitionMap.of(Arrays.copyOf(tooLong, 256));
        assertTrue(identity.isIdentity());
        assertEquals(256, identity.size());
        NavigableMap<byte[], String> entries = newKeyMap();
        entries.put(bytes(ROW_END), "row");
        entries.put(bytes(ROW_END, 0), "first");
        entries.put(bytes(ROW_END, 255), "last");
        TrieUtil.assertTriesEqual(plainTrie(entries), plainTrie(entries).remapTransitionsBelow(IS_ROW, identity));
        entries.remove(bytes(ROW_END, 255));
        entries.put(bytes(ROW_END, 1), "last");
        TransitionMap highest = TransitionMap.of(254, 255);
        assertFalse(highest.isIdentity());
        assertEquals(255, highest.get(1));
        assertEquals(Arrays.asList("40=row", "40fe=first", "40ff=last"),
                     entries(plainTrie(entries).remapTransitionsBelow(IS_ROW, highest), Direction.FORWARD));
    }

    @Test
    public void testMapIsCopied()
    {
        NavigableMap<byte[], String> entries = newKeyMap();
        entries.put(bytes(ROW_END), "row");
        entries.put(bytes(ROW_END, 0), "cell");
        int[] map = { 7 };
        Trie<String> remapped = plainTrie(entries).remapTransitionsBelow(IS_ROW, TransitionMap.of(map));
        map[0] = 9;
        assertEquals(Arrays.asList("40=row", "4007=cell"), entries(remapped, Direction.FORWARD));
    }

    /// A remapping root with a transition that the map does not cover cannot be presented.
    @Test
    public void testTransitionNotCoveredByMap()
    {
        NavigableMap<byte[], String> entries = newKeyMap();
        entries.put(bytes(ROW_END), "row");
        entries.put(bytes(ROW_END, 0), "covered");
        entries.put(bytes(ROW_END, 2), "not covered");
        Trie<String> remapped = plainTrie(entries).remapTransitionsBelow(IS_ROW, TransitionMap.of(1, 2));
        for (Direction direction : Direction.values())
        {
            try (Cursor<String> cursor = remapped.cursor(direction))
            {
                assertThrows(IllegalStateException.class, () -> {
                    while (!Cursor.isExhausted(cursor.advance())) {}
                });
            }
            // also when skipping, whether to something that the map has or beyond it
            try (Cursor<String> cursor = remapped.cursor(direction))
            {
                cursor.advance();
                assertThrows(IllegalStateException.class, () -> cursor.skipTo(Cursor.encode(2, direction.select(2, 255), direction)));
            }
        }
        assertEquals("covered", remapped.get(key(bytes(ROW_END, 1))));
    }

    /// A trie whose cursors count how many are open, to check that the remapping cursors close their sources.
    static <T> Trie<T> countingOpenCursors(Trie<T> trie, AtomicInteger open)
    {
        return direction -> countingOpenCursors(trie.cursor(direction), open);
    }

    static <T> Cursor<T> countingOpenCursors(Cursor<T> cursor, AtomicInteger open)
    {
        open.incrementAndGet();
        return new Cursor<>()
        {
            boolean closed;

            @Override
            public long skipTo(long encodedSkipPosition)
            {
                return cursor.skipTo(encodedSkipPosition);
            }

            @Override
            public Cursor<T> tailCursor(Direction direction)
            {
                return countingOpenCursors(cursor.tailCursor(direction), open);
            }

            @Override
            public void close()
            {
                if (!closed)
                    open.decrementAndGet();
                closed = true;
                cursor.close();
            }

            @Override
            public long encodedPosition()
            {
                return cursor.encodedPosition();
            }

            @Override
            public T content()
            {
                return cursor.content();
            }

            @Override
            public ByteComparable.Version byteComparableVersion()
            {
                return cursor.byteComparableVersion();
            }

            @Override
            public long advance()
            {
                return cursor.advance();
            }
        };
    }

    @Test
    public void testSourceCursorsAreClosed()
    {
        NavigableMap<byte[], String> entries = newKeyMap();
        entries.put(bytes(0x10), "top");
        entries.put(bytes(0x10, ROW_END), "row");
        entries.put(bytes(0x10, ROW_END, 0), "column");
        entries.put(bytes(0x10, ROW_END, 0, 0), "cell");
        AtomicInteger open = new AtomicInteger();
        Trie<String> remapped = countingOpenCursors(plainTrie(entries), open).remapTransitionsBelow(IS_ROW, TransitionMap.of(4));

        assertEquals(4, entries(remapped, Direction.FORWARD).size());
        assertEquals(0, open.get());
        assertEquals("cell", remapped.get(key(bytes(0x10, ROW_END, 4, 0))));
        assertEquals(0, open.get());

        // Tails above, at and below a remapping root, the last of which is the source's own.
        try (Cursor<String> cursor = remapped.cursor(Direction.FORWARD))
        {
            for (int depth = 1; depth <= 3; ++depth)
            {
                cursor.advance();
                try (Cursor<String> tail = cursor.tailCursor(Direction.REVERSE))
                {
                    assertEquals(2, open.get());
                    tail.advance();
                }
                assertEquals(1, open.get());
            }
        }
        assertEquals(0, open.get());

        // If the check of the root fails, there is no cursor to close and the source must not be left open.
        Trie<String> failing = countingOpenCursors(plainTrie(entries), open).remapTransitionsBelow(content -> {
            throw new IllegalStateException("Failing predicate");
        }, TransitionMap.of(4));
        entries.put(bytes(), "root");
        Trie<String> failingAtRoot = countingOpenCursors(plainTrie(entries), open).remapTransitionsBelow(content -> {
            throw new IllegalStateException("Failing predicate");
        }, TransitionMap.of(4));
        assertThrows(IllegalStateException.class, () -> failingAtRoot.cursor(Direction.FORWARD));
        assertEquals(0, open.get());
        // If it fails later, the cursor exists and is the caller's to close.
        try (Cursor<String> cursor = failing.cursor(Direction.FORWARD))
        {
            assertEquals(1, open.get());
            assertThrows(IllegalStateException.class, cursor::advance);
        }
        assertEquals(0, open.get());
    }

    // Range tries

    @Test
    public void testRangeTrieExample()
    {
        Ranges ranges = new Ranges();
        ranges.markedRows.add(bytes(0x10, ROW_END));
        // a range from the second column of the row to its end, one inside the third column and one outside of the row
        ranges.ranges.add(new Range(bytes(0x10, ROW_END, 1), true, bytes(0x10, ROW_END), true, 5));
        ranges.ranges.add(new Range(bytes(0x10, ROW_END, 2, 0x20), true, bytes(0x10, ROW_END, 2, 0x30), false, 7));
        ranges.ranges.add(new Range(bytes(0x11, 2), true, bytes(0x11, 2), true, 9));

        RangeTrie<State> remapped = inMemory(ranges.trie(bytes())).remapTransitionsBelow(IS_ROW_MARKER, TransitionMap.of(0, 1, 3));
        assertEquals(Arrays.asList("1040=ROW",
                                   "104001=|<5",
                                   "10400320=5<|<7",
                                   "10400330=7<|<5",
                                   "1040=5<ROW",
                                   "1102=|<9",
                                   "1102=9<|"),
                     entries(remapped, Direction.FORWARD));
        TrieUtil.assertTriesEqual(inMemory(ranges.remap(Maps.of(0, 1, 3)).trie(bytes())), remapped);

        // The deletion that applies in a place that had no column, and in one that the remapping moved
        assertEquals(State.covering(5), remapped.applicableRange(key(bytes(0x10, ROW_END, 2))));
        assertEquals(State.covering(7), remapped.applicableRange(key(bytes(0x10, ROW_END, 3, 0x25))));
        assertNull(remapped.applicableRange(key(bytes(0x10, ROW_END, 0))));
    }

    @Test
    public void testRandomRangeTries() throws Exception
    {
        forRandomSeeds(seed -> {
            Generator generator = new Generator(seed);
            Random rand = generator.rand;
            Ranges ranges = generator.randomRanges(bytes(), generator.randomSubset(generator.rows, 4));
            if (ranges.isEmpty())
                return;
            Ranges remappedRanges = ranges.remap(generator.maps);

            RangeTrie<State> source = inMemory(ranges.trie(bytes()));
            RangeTrie<State> expected = inMemory(remappedRanges.trie(bytes()));
            RangeTrie<State> remapped = source.remapTransitionsBelow(generator.maps.markerSelector());
            assertRangeTriesEqual(rand, expected, remapped);

            // The source as the merge that describes it, which can present positions that the in-memory tries do not
            // have (e.g. where two ranges of the same value touch) and is thus compared with the merge of the expected.
            // Tails are not compared, see MERGE_TAIL_LEVELS.
            assertRangeTriesEqual(rand,
                                  remappedRanges.trie(bytes()),
                                  ranges.trie(bytes()).remapTransitionsBelow(generator.maps.markerSelector()),
                                  MERGE_TAIL_LEVELS);

            List<byte[]> keys = new ArrayList<>();
            remappedRanges.collectKeys(keys);
            List<byte[]> prefixes = prefixes(keys);
            for (byte[] prefix : prefixes)
            {
                assertEquals(expected.applicableRange(key(prefix)), remapped.applicableRange(key(prefix)));
                assertRangeTriesEqual(rand, expected.tailTrie(key(prefix)), remapped.tailTrie(key(prefix)));
            }

            for (int i = 0; i < 5; ++i)
            {
                TrieSet set = randomSet(rand, prefixes);
                assertRangeTriesEqual(rand, expected.intersect(set), remapped.intersect(set));
            }

            Generator other = new Generator(seed + 1000 * RANDOM_ITERATIONS);
            Ranges otherRanges = other.randomRanges(bytes(), other.randomSubset(other.rows, 4));
            if (!otherRanges.isEmpty())
            {
                RangeTrie<State> otherTrie = inMemory(otherRanges.remap(other.maps).trie(bytes()));
                assertRangeTriesEqual(rand,
                                      expected.mergeWith(otherTrie, State::combine),
                                      remapped.mergeWith(otherTrie, State::combine));
            }

            // Consumers of basic cursors
            TrieUtil.assertTriesEqual(expected, inMemory(remapped));
        });
    }

    // Deletion-aware tries

    /// Where the deletion branches of a test trie are rooted.
    enum DeletionRoots
    {
        /// One branch at the root of the trie
        TRIE_ROOT,
        /// One branch for each key that starts with a different byte, i.e. above the rows unless the row key is a
        /// single byte
        FIRST_BYTE,
        /// One branch per row, at its root
        ROW,
        /// One branch per column of a row, i.e. below the remapped transition
        COLUMN
    }

    static class DeletionAwareData
    {
        final Generator generator;
        final NavigableMap<byte[], String> live;
        final NavigableMap<byte[], Ranges> branches = newKeyMap();

        DeletionAwareData(long seed, DeletionRoots roots)
        {
            generator = new Generator(seed);
            Random rand = generator.rand;
            // Rows can have live data, deletions or both. A row that has deletion data must be marked as one in the
            // deletion branch, unless the branch starts below the remapped transition, where it is the live trie that
            // tells the path to the branch is in a row.
            List<byte[]> liveRows = roots == DeletionRoots.COLUMN ? generator.rows : generator.randomSubset(generator.rows, 4);
            List<byte[]> deletedRows = generator.randomSubset(generator.rows, 4);
            live = generator.randomLiveEntries(liveRows);

            switch (roots)
            {
                case TRIE_ROOT:
                    addBranch(bytes(), deletedRows, deletedRows);
                    break;
                case FIRST_BYTE:
                    for (int first : new int[]{ 0x10, 0x11, 0x12, ROW_END, OTHER_ROW_END })
                        addBranch(bytes(first), deletedRows, deletedRows);
                    break;
                case ROW:
                    for (byte[] row : deletedRows)
                    {
                        // If the root of the branch is known to be a row from the live trie, the marker is not needed.
                        boolean marked = !liveRows.contains(row) || rand.nextInt(3) != 0;
                        addBranch(row, List.of(row), marked ? List.of(row) : List.of());
                    }
                    break;
                case COLUMN:
                    for (byte[] row : deletedRows)
                        for (int column = 0; column < generator.maps.forRow(row).size(); ++column)
                            if (rand.nextInt(4) == 0)
                                addBranch(concat(row, column), List.of(row), List.of());
                    break;
            }
        }

        /// Adds a deletion branch at the given root with bounds in the given rows, of which the last argument gives
        /// the ones to have a marker.
        void addBranch(byte[] root, List<byte[]> rowsWithBounds, List<byte[]> markedRows)
        {
            Ranges ranges = generator.randomRanges(root, rowsWithBounds);
            ranges.markedRows.clear();
            for (byte[] row : markedRows)
                if (startsWith(row, root))
                    ranges.markedRows.add(row);
            if (!ranges.isEmpty())
                branches.put(root, ranges);
        }

        DeletionAwareTrie<String, State> source()
        {
            return deletionAwareTrie(live, branches);
        }

        DeletionAwareTrie<String, State> expected()
        {
            return deletionAwareTrie(remap(live, generator.maps), remapBranches(branches, generator.maps));
        }

        List<byte[]> remappedKeys()
        {
            List<byte[]> keys = new ArrayList<>(remap(live, generator.maps).keySet());
            for (Ranges ranges : remapBranches(branches, generator.maps).values())
                ranges.collectKeys(keys);
            return keys;
        }
    }

    static DeletionAwareTrie<String, State> merge(DeletionAwareTrie<String, State> left, DeletionAwareTrie<String, State> right)
    {
        return left.mergeWith(right, (x, y) -> x + "+" + y, State::combine, GrowingRemappingCursorTest::keepIncoming, false);
    }

    void testRandomDeletionAwareTries(DeletionRoots roots) throws Exception
    {
        forRandomSeeds(seed -> {
            DeletionAwareData data = new DeletionAwareData(seed, roots);
            Random rand = data.generator.rand;
            Maps maps = data.generator.maps;

            DeletionAwareTrie<String, State> source = inMemory(data.source());
            DeletionAwareTrie<String, State> expected = inMemory(data.expected());
            DeletionAwareTrie<String, State> remapped = source.remapTransitionsBelow(maps.selector(), maps.markerSelector());
            assertDeletionAwareTriesEqual(rand, expected, remapped);

            // The source as the merge that describes it, which can present positions that the in-memory tries do not
            // have (e.g. where two ranges of the same value touch) and is thus compared with the merge of the expected.
            // Tails are not compared, see MERGE_TAIL_LEVELS.
            assertDeletionAwareTriesEqual(rand, data.expected(), data.source().remapTransitionsBelow(maps.selector(), maps.markerSelector()), MERGE_TAIL_LEVELS);

            List<byte[]> prefixes = prefixes(data.remappedKeys());
            for (byte[] prefix : prefixes)
            {
                assertEquals(expected.applicableDeletion(key(prefix)), remapped.applicableDeletion(key(prefix)));
                assertEquals(expected.get(key(prefix)), remapped.get(key(prefix)));
                for (boolean includeCoveringDeletions : new boolean[]{ true, false })
                    assertDeletionAwareTriesEqual(rand,
                                                  expected.tailTrie(key(prefix), includeCoveringDeletions),
                                                  remapped.tailTrie(key(prefix), includeCoveringDeletions));
            }

            for (int i = 0; i < 5; ++i)
            {
                TrieSet set = randomSet(rand, prefixes);
                assertDeletionAwareTriesEqual(rand, expected.intersect(set), remapped.intersect(set));
            }

            DeletionAwareData other = new DeletionAwareData(seed + 1000 * RANDOM_ITERATIONS, DeletionRoots.values()[rand.nextInt(DeletionRoots.values().length)]);
            DeletionAwareTrie<String, State> otherTrie = inMemory(other.expected());
            assertDeletionAwareTriesEqual(rand, merge(expected, otherTrie), merge(remapped, otherTrie), MERGE_TAIL_LEVELS);
            assertDeletionAwareTriesEqual(rand, merge(otherTrie, expected), merge(otherTrie, remapped), MERGE_TAIL_LEVELS);

            // Consumers of basic cursors
            try (BasicDeletionAwareCursor<String, State> expectedCursor = expected.basicCursor();
                 BasicDeletionAwareCursor<String, State> remappedCursor = remapped.basicCursor())
            {
                long position = remappedCursor.encodedPosition();
                assertEquals(expectedCursor.encodedPosition(), position);
                while (!Cursor.isExhausted(position))
                {
                    assertEquals(expectedCursor.content(), remappedCursor.content());
                    assertEquals(expectedCursor.deletion(), remappedCursor.deletion());
                    position = remappedCursor.advance();
                    assertEquals(expectedCursor.advance(), position);
                }
            }
            TrieUtil.assertTriesEqual(expected, inMemory(remapped));
        });
    }

    @Test
    public void testRandomDeletionAwareTriesWithDeletionsAtRoot() throws Exception
    {
        testRandomDeletionAwareTries(DeletionRoots.TRIE_ROOT);
    }

    @Test
    public void testRandomDeletionAwareTriesWithDeletionsAboveRows() throws Exception
    {
        testRandomDeletionAwareTries(DeletionRoots.FIRST_BYTE);
    }

    @Test
    public void testRandomDeletionAwareTriesWithDeletionsInRows() throws Exception
    {
        testRandomDeletionAwareTries(DeletionRoots.ROW);
    }

    @Test
    public void testRandomDeletionAwareTriesWithDeletionsInColumns() throws Exception
    {
        testRandomDeletionAwareTries(DeletionRoots.COLUMN);
    }

    /// The row shapes of the intended usage: one with live data and deletions, one with only deletions, which is only
    /// known to be a row from its marker, and one with only live data, whose deletion branch has nothing to remap.
    @Test
    public void testDeletionAwareExample()
    {
        NavigableMap<byte[], String> live = newKeyMap();
        live.put(bytes(), "partition");
        live.put(bytes(0x10, ROW_END), "row 1");
        live.put(bytes(0x10, ROW_END, 0), "a");
        live.put(bytes(0x10, ROW_END, 2, 0x20), "c[20]");
        live.put(bytes(0x12, ROW_END), "row 3");
        live.put(bytes(0x12, ROW_END, 2), "c");

        Ranges ranges = new Ranges();
        ranges.markedRows.add(bytes(0x10, ROW_END));
        ranges.markedRows.add(bytes(0x11, ROW_END));
        ranges.ranges.add(new Range(bytes(0x10, ROW_END, 2), true, bytes(0x10, ROW_END, 2), true, 5));
        ranges.ranges.add(new Range(bytes(0x11, ROW_END, 1), true, bytes(0x11, ROW_END, 2, 0x30), false, 7));
        NavigableMap<byte[], Ranges> branches = newKeyMap();
        branches.put(bytes(), ranges);

        Maps maps = Maps.of(0, 1, 3);
        DeletionAwareTrie<String, State> remapped = inMemory(deletionAwareTrie(live, branches)).remapTransitionsBelow(IS_ROW, IS_ROW_MARKER, maps.rows);

        assertEquals(Arrays.asList("=partition",
                                   "1040=row 1",
                                   "104000=a",
                                   "10400320=c[20]",
                                   "1240=row 3",
                                   "124003=c"),
                     entries(remapped, Direction.FORWARD));
        assertEquals(Arrays.asList("1040=ROW",
                                   "104003=|<5",
                                   "104003=5<|",
                                   "1040=ROW",
                                   "1140=ROW",
                                   "114001=|<7",
                                   "11400330=7<|",
                                   "1140=ROW"),
                     entries(remapped.deletionBranchAtRoot(), Direction.FORWARD));
        assertEquals(State.covering(5), remapped.applicableDeletion(key(bytes(0x10, ROW_END, 3, 0x20))));
        assertEquals(State.covering(7), remapped.applicableDeletion(key(bytes(0x11, ROW_END, 2))));
        assertNull(remapped.applicableDeletion(key(bytes(0x12, ROW_END, 3))));

        TrieUtil.assertTriesEqual(inMemory(deletionAwareTrie(remap(live, maps), remapBranches(branches, maps))), remapped);

        // The tail of a row, with the part of the deletion branch that applies to it.
        DeletionAwareTrie<String, State> rowTail = remapped.tailTrie(key(bytes(0x10, ROW_END)));
        assertEquals(Arrays.asList("=row 1", "00=a", "0320=c[20]"), entries(rowTail, Direction.FORWARD));
        assertEquals(Arrays.asList("=ROW", "03=|<5", "03=5<|", "=ROW"), entries(rowTail.deletionBranchAtRoot(), Direction.FORWARD));
    }

    /// The root of a deletion branch has no transition that leads to it. When a branch starts at a row, the kind of
    /// the row is given by the position of the node that the branch is attached to, here for rows that have no live
    /// data to say what they are.
    @Test
    public void testDeletionBranchRootSelectedByPositionInLiveTrie()
    {
        NavigableMap<byte[], String> live = newKeyMap();
        live.put(bytes(), "partition");
        NavigableMap<byte[], Ranges> branches = newKeyMap();
        for (int rowEnd : new int[]{ ROW_END, OTHER_ROW_END })
        {
            byte[] row = bytes(0x10, rowEnd);
            Ranges ranges = new Ranges();
            ranges.markedRows.add(row);
            ranges.ranges.add(new Range(concat(row, 1), true, concat(row, 1), true, 5));
            branches.put(row, ranges);
        }

        Maps maps = new Maps(TransitionMap.of(0, 3), TransitionMap.of(4, 6));
        for (DeletionAwareTrie<String, State> source : Arrays.asList(inMemory(deletionAwareTrie(live, branches)), deletionAwareTrie(live, branches)))
        {
            DeletionAwareTrie<String, State> remapped = source.remapTransitionsBelow(maps.selector(), maps.markerSelector());
            assertEquals(Arrays.asList("1018=ROW", "101806=|<5", "101806=5<|", "1018=ROW",
                                       "1040=ROW", "104003=|<5", "104003=5<|", "1040=ROW"),
                         entries(remapped.deletionOnlyTrie(), Direction.FORWARD));
            assertEquals(State.covering(5), remapped.applicableDeletion(key(bytes(0x10, OTHER_ROW_END, 6, 0))));
            assertEquals(State.covering(5), remapped.applicableDeletion(key(bytes(0x10, ROW_END, 3, 0))));
            assertNull(remapped.applicableDeletion(key(bytes(0x10, ROW_END, 1, 0))));
            assertEquals(Arrays.asList("=ROW", "06=|<5", "06=5<|", "=ROW"),
                         entries(remapped.tailTrie(key(bytes(0x10, OTHER_ROW_END))).deletionBranchAtRoot(), Direction.FORWARD));
        }
        TrieUtil.assertTriesEqual(inMemory(deletionAwareTrie(live, remapBranches(branches, maps))),
                                  inMemory(deletionAwareTrie(live, branches)).remapTransitionsBelow(maps.selector(), maps.markerSelector()));
    }

    /// The root of a deletion branch that is attached to a remapping root of the live trie is a remapping root of
    /// the branch, even when the branch has nothing that says so.
    @Test
    public void testDeletionBranchAtLiveRemappingRoot()
    {
        NavigableMap<byte[], String> live = newKeyMap();
        live.put(bytes(0x10, ROW_END), "row");
        live.put(bytes(0x10, ROW_END, 0), "a");

        Ranges ranges = new Ranges();
        ranges.ranges.add(new Range(bytes(0x10, ROW_END, 1), true, bytes(0x10, ROW_END, 1), true, 5));
        NavigableMap<byte[], Ranges> branches = newKeyMap();
        branches.put(bytes(0x10, ROW_END), ranges);

        DeletionAwareTrie<String, State> remapped = inMemory(deletionAwareTrie(live, branches)).remapTransitionsBelow(IS_ROW, IS_ROW_MARKER, TransitionMap.of(2, 4));
        assertEquals(Arrays.asList("1040=row", "104002=a"), entries(remapped, Direction.FORWARD));
        assertEquals(State.covering(5), remapped.applicableDeletion(key(bytes(0x10, ROW_END, 4, 0))));
        assertNull(remapped.applicableDeletion(key(bytes(0x10, ROW_END, 1, 0))));
        DeletionAwareTrie<String, State> rowTail = remapped.tailTrie(key(bytes(0x10, ROW_END)));
        assertNotNull(rowTail);
        assertEquals(Arrays.asList("04=|<5", "04=5<|"), entries(rowTail.deletionBranchAtRoot(), Direction.FORWARD));
        assertEquals(Arrays.asList("04=5<|", "04=|<5"), entries(rowTail.deletionBranchAtRoot(), Direction.REVERSE));
    }
}
