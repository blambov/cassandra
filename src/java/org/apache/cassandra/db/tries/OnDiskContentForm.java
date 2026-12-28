/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.db.tries;

/// What the serializers and the deserializers of the content of on-disk tries say about the form that the content
/// is stored in ([OnDiskTrieWriter.DataSerializer], [OnDiskCursor.DataDeserializer]).
public interface OnDiskContentForm
{
    /// Identifies the form in which the content of a trie is stored, if the stored branches of the trie can be
    /// copied into another trie as they are, in place of being walked and their content serialized again (see
    /// [BasicCursor#storedBranch] and "Copying stored branches" in [OnDiskTrie.md](./OnDiskTrie.md)). A writer takes
    /// the stored branches of the tries whose deserializer gives an object that is equal to the one of its
    /// serializer. For two that are equal
    /// - the same content, with the same context (see [OnDiskCursor.DataDeserializer#contextSize]), must be the same
    ///   bytes, and
    /// - everything that the meaning of a branch depends on other than its bytes and its context must be the same.
    ///
    /// If the trie has alternate branches, they are copied with the branches that they are in, so this is also about
    /// their content, which has a serializer and a deserializer of its own.
    ///
    /// Null, the default, if branches are not to be copied: from the trie, for a deserializer, and into the trie
    /// that is being written, for a serializer. The content of a branch that is copied is not seen by the
    /// serializer.
    default Object storedFormat()
    {
        return null;
    }
}
