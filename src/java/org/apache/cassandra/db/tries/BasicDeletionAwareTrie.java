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

import java.util.Collection;
import java.util.function.BiFunction;

/// A deletion-aware trie that can only be walked in order, i.e. a source of [BasicDeletionAwareCursor]s, which present
/// the live content and the deletions in one walk. See [BasicTrie].
///
/// @param <T> The content type for live data in the trie
/// @param <D> The deletion marker type
public interface BasicDeletionAwareTrie<T, D extends RangeState<D>>
{
    /// Returns a cursor positioned at the root of the trie that walks it forward.
    BasicDeletionAwareCursor<T, D> basicCursor();

    interface DeletionAwareWalker<T, D extends RangeState<D>, R> extends BasicCursor.Walker<T, R>
    {
        /// Called when a deletion is found.
        void deletion(D deletion);
    }

    /// Process the trie with the given [DeletionAwareWalker]. Live and deletion branches are reported together,
    /// the [BasicCursor.Walker#content] and [DeletionAwareWalker#deletion] methods are separately called for live data
    /// and deletions.
    default <R> R process(DeletionAwareWalker<T, D, R> walker)
    {
        try (BasicDeletionAwareCursor<T, D> cursor = basicCursor())
        {
            return cursor.process(walker);
        }
    }

    default String dumpAsBasic()
    {
        return process(new TrieDumper.DeletionAwareBasic<>(Object::toString, Object::toString));
    }

    /// Constructs a view of the merge of multiple basic deletion-aware tries, which applies the deletions of each
    /// source to the live data of the others, and combines the deletions of all of them. The view is live, i.e. any
    /// write to any of the sources will be reflected in it.
    ///
    /// This does what [DeletionAwareTrie#merge(Collection, Trie.CollectionMergeResolver, Trie.CollectionMergeResolver, BiFunction, boolean)]
    /// does, in one walk of each source, and is the preferable way to merge tries when the result is only to be walked
    /// in order, e.g. to be written. The sources do not need to place their deletion branches at the same points.
    ///
    /// @param sources the tries to merge (must not be empty)
    /// @param liveResolver resolver for the live content of the sources. Only called if more than one source has
    ///                     content for a position, with arguments presented in arbitrary order.
    /// @param deletionResolver resolver for the deletions of the sources. Called with all the states that apply to
    ///                         a position where at least one of the sources has a deletion boundary, i.e. the
    ///                         boundaries and the deletions of other sources that cover the position, and with the
    ///                         deletions of the sources that cover some live content, if there are more than one.
    /// @param deleter function that applies a deletion to the live content of a position that it covers. Its first
    ///                argument is as returned by the deletion resolver; it may be a boundary at the same position.
    static <T, D extends RangeState<D>>
    BasicDeletionAwareTrie<T, D> merge(Collection<? extends BasicDeletionAwareTrie<T, D>> sources,
                                       Trie.CollectionMergeResolver<T> liveResolver,
                                       Trie.CollectionMergeResolver<D> deletionResolver,
                                       BiFunction<D, T, T> deleter)
    {
        switch (sources.size())
        {
            case 0:
                throw new AssertionError("Cannot merge empty collection of tries");
            case 1:
                return sources.iterator().next();
            default:
                return () -> new BasicCollectionMergeCursor.DeletionAware<>(liveResolver,
                                                                            deletionResolver,
                                                                            deleter,
                                                                            sources,
                                                                            BasicDeletionAwareTrie::basicCursor);
        }
    }
}
