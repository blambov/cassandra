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

package org.apache.cassandra.db.tries;

import java.io.IOException;
import java.util.function.Predicate;

import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.SequentialWriter;

/// Serializes a plain or range trie in the on-disk trie format; see [OnDiskBaseTrieWriter] and
/// [OnDiskTrie.md](./OnDiskTrie.md). The writer is told what it writes with an [OnDiskCursor.ContentStyle], as the
/// readers are, and content goes in the descent- or ascent-side slot of its node according to that style and the path
/// the walk presents it on. The layout of the result is determined by the [OnDiskNodeWriter] the nodes are given to.
///
/// A plain trie, ordered or not, has at most one content per node, which it presents before the node's branch in
/// forward walks (see "Stopping on the ascent path" in [Trie.md](./Trie.md)). Walked in reverse, an unordered one
/// still presents all of its content on the descent path, and an ordered one all of it on the return path. Content
/// on the other path means that what is given is not a plain trie of the given style: it has content
/// after a branch, which only range tries can have (the merged view of a deletion-aware trie, for example, is a [Trie]
/// that does), or it is ordered differently. Either way the writer rejects it with an [IllegalArgumentException], as
/// the file would not read back as the trie it was written from. The check is made when the walk reaches the content,
/// so part of the trie may have been written by then.
///
/// A trie is normally walked in reverse, which gives nodes whose first child is the closest to them. It can also be
/// walked forward, which is the only way for a basic trie; what this means for the result is determined by the node
/// writer (see [OnDiskNodeWriter.Type#childOrder]), and the readers must be given the order of children that it
/// reports.
public class OnDiskTrieWriter<T> extends OnDiskBaseTrieWriter<T>
{
    public interface DataSerializer<T> extends OnDiskContentForm
    {
        /// Writes `value` to `out`. The writer takes the content's length from how far `out` moved.
        ///
        /// Note: Implementations cannot assume that `out` is the file the trie is written to. In particular, its
        /// position will likely be different from the position where the content ends up in the file.
        void serialize(DataOutputPlus out, T value) throws IOException;

        /// Tells the serializer that the walk of the trie that is being written has reached the given content.
        ///
        /// This is for serializers that write content in a form that depends on the content above it in the trie,
        /// e.g. as the difference from it, or on the content below it. Such a serializer has state, serves one
        /// writer, and can rely on the following:
        /// - This is called for all content, in the order of the walk, as the walk reaches it.
        /// - When the walk has left the node of the content, the content is given to [#serialize], or to
        ///   [#dropped] if the writer leaves it out. The nodes that the walk leaves at one time are dealt with
        ///   deepest first, so that this happens to all the content below a node before the node's own.
        ///
        /// Of the content that has been reached, what is neither serialized nor dropped yet is thus the content on
        /// the path to the position of the walk, and the latest of it is the closest. (In a range trie a node can
        /// have content on both sides of its branch; the two are serialized in no particular order.)
        ///
        /// The readers of what such a serializer writes are given what they need by the cursors, see
        /// [OnDiskCursor.DataDeserializer#contextSize].
        default void reached(T value)
        {
        }

        /// Tells the serializer that content given to [#reached] is not written, in place of serializing it. Such
        /// content is thus not above anything for the readers, and nothing that is written can depend on it. This
        /// includes the content of the alternate branch of its node, which a node can have without having children.
        default void dropped(T value)
        {
        }

        /// Tells the serializer that the walk of a trie whose content it will be given is starting. A serializer
        /// can serve several tries, one after the other, e.g. the deletion branches of a deletion-aware trie.
        ///
        /// For an alternate branch this is called when the walk of the trie that the branch is in is at the node
        /// that the branch belongs to, after the content of that node, if it has any, was given to the serializer
        /// of that trie with [#reached], and before any content below the node is. This is the point where the
        /// readers of the branch take the context for its content (see [OnDiskCursor.DataDeserializer#contextSize]),
        /// and what a serializer of the branch that shares state with the serializer of the other trie must go by.
        default void started()
        {
        }

        /// Called before a stored branch is taken for a position, when all content at or above the position has
        /// been [#reached], if the content of the branch was written with a context: the values of `context` from
        /// `offset` are the context that the branch was written with, i.e. the one its reader had below the
        /// position. Returns whether the readers of the trie that is being written will have the same context
        /// there, which is what the branch needs to be read as it was. The serializer can bring this about with
        /// what it is still to write of the content above. If it cannot, everything below a position is taken only if
        /// [#contextContent] gives content that does, and a child of a position only if the [#storedBranchMerger] can
        /// write it for the context that there will be.
        default boolean hasContext(long[] context, int offset)
        {
            return false;
        }

        /// As [#hasContext], for the alternate branch of the position, whose content was written with the same context:
        /// returns whether the readers of the trie that is being written will have one for the alternate branch of the
        /// position that means the same to its content. Called before [#hasContext] when a stored branch is taken for
        /// a position together with the position's alternate branch.
        default boolean hasAlternateBranchContext(long[] context, int offset)
        {
            return false;
        }

        /// Content that gives the given context to what is below it and is nothing else, i.e. for which the
        /// deserializer changes the context and returns null. The writer places it at a position that has no content
        /// when the branch that it takes for the position needs it (see [#hasContext]), and gives it to [#reached]
        /// and [#serialize] like any other content. Null, the default, if there is no such content.
        default T contextContent(long[] context, int offset)
        {
            return null;
        }

        /// Tells the serializer that something was taken in the form that the trie of the cursor `source` stores it
        /// in, i.e. that content which it is not given is written at or below the position that the walk is at.
        /// The first `pathLength` bytes of `path`, which must not be changed or kept, are the path of what was taken:
        /// - with a negative `node`, everything below the position of the walk, which is everything below the
        ///   position of `source`; the path is the one of that position;
        /// - otherwise a child of the position of the walk with everything below it and its own content, which
        ///   `source` has stored as the node that ends at `node`; the path is the one of the child.
        ///
        /// `length` is the number of bytes that were copied. The cursor must not be moved.
        ///
        /// What is below a position is told when the walk is there, i.e. in the order of the walk. The children of
        /// a position are all told when the walk reaches the position, in no particular order and before any
        /// content of its other children is given, which can be before or after them in the order of the trie.
        default void storedTaken(OnDiskCursor<?> source, long node, byte[] path, int pathLength, long length)
        {
        }

        /// What merges the branches that several stored tries have for one child of a position, and writes the branch
        /// that one of them has for the context that there is in the result (see [#hasContext]), if this can be done in
        /// the form that this serializer writes, i.e. without the content passing through the serializer. Null, the
        /// default, if it cannot: such branches are then walked. The merger serves this serializer's writer only. It can
        /// leave out what it is given; the serializer is then told nothing ([#storedMerged]) of a child of which nothing
        /// is left.
        default StoredBranchMerger storedBranchMerger()
        {
            return null;
        }

        /// Whether what a trie has whose content is stored in the given form, which is equal to the one that this
        /// serializer writes ([OnDiskContentForm#storedFormat]), can only be taken by giving it to the [#storedBranchMerger],
        /// even where no other trie has something, e.g. because some of it may have to be left out. This is asked once for
        /// every trie. False by default.
        default boolean needsMerger(Object storedFormat)
        {
            return false;
        }

        /// Whether the alternate branches of all tries whose content is stored in the form of this serializer
        /// ([OnDiskContentForm#storedFormat]) begin at the same positions, i.e. whether none of them has one above or below a
        /// position at which another has one (see [DeletionAwareTrie.MergeResolver#deletionsAtFixedPoints]). If this is not
        /// known, which is the default, nothing is taken in its stored form where the walk is inside an alternate branch: it
        /// could have alternate branches of its own, which would not be in the place where they have to be.
        default boolean alternateBranchesAtFixedPoints()
        {
            return false;
        }

        /// Called before branches of stored tries are merged for the children of a position (see
        /// [#storedBranchMerger]), when all content at or above the position has been [#reached], if the content
        /// depends on a context: puts the context that the readers of the trie that is being written will have below
        /// the position in `contexts`, starting at `offset`. If the serializer can still choose it, with what it is to
        /// write of the content above, it must be the one that `contexts` has at `preferred`.
        default void contextBelow(long[] contexts, int preferred, int offset)
        {
            throw new UnsupportedOperationException();
        }

        /// As [#contextBelow], where the walk is inside an alternate branch and what is merged is what the two tries have at
        /// its position and below it, where the serializer has been given nothing at the position: the context is the one
        /// that the content of the position will be read with, and the one that the alternate branch is read with. Called for
        /// the serializer of the trie that the alternate branch belongs to.
        default void contextInAlternateBranch(long[] contexts, int preferred, int offset)
        {
            throw new UnsupportedOperationException();
        }

        /// Tells the serializer that a child of the position that the walk is at was made by the
        /// [#storedBranchMerger], with everything below it and its own content, of what the sources of the trie have
        /// stored for it. The first `pathLength` bytes of `path`, which must not be changed or kept, are the path of
        /// the child, and `length` is the size of the result. This is called when the ones of the other children that
        /// are taken in their stored form are told ([#storedTaken]).
        ///
        /// Inside an alternate branch this is called for the position that the walk is at, and for each of the two tries that
        /// has something there, with its own path.
        default void storedMerged(byte[] path, int pathLength, long length)
        {
        }
    }

    /// Create a writer of tries of the given content style that writes each node as soon as it is complete.
    public OnDiskTrieWriter(DataOutputPlus out, DataSerializer<T> dataSerializer, OnDiskCursor.ContentStyle contentStyle)
    {
        this(new OnDiskNodeWriterImmediate<>(out, dataSerializer), contentStyle);
    }

    /// Create a writer of tries of the given content style that gives their nodes to the given node writer.
    public OnDiskTrieWriter(OnDiskNodeWriter<T> nodeWriter, OnDiskCursor.ContentStyle contentStyle)
    {
        this(nodeWriter, contentStyle, null);
    }

    /// Create a writer of tries of the given content style that gives their nodes to the given node writer, and
    /// leaves out the content that makes no sense without children when it turns out to have none: what
    /// `shouldPreserveWithoutChildren` rejects of the content of a node without children is not written, and neither
    /// is a node that is left with nothing, nor the path that leads only to it. The predicate can be null to write
    /// all content.
    public OnDiskTrieWriter(OnDiskNodeWriter<T> nodeWriter,
                            OnDiskCursor.ContentStyle contentStyle,
                            Predicate<? super T> shouldPreserveWithoutChildren)
    {
        super(nodeWriter, checkStyle(contentStyle), shouldPreserveWithoutChildren);
    }

    private static OnDiskCursor.ContentStyle checkStyle(OnDiskCursor.ContentStyle contentStyle)
    {
        if (contentStyle == OnDiskCursor.ContentStyle.ALTERNATE_BRANCH)
            throw new IllegalArgumentException("Deletion-aware tries must be written by OnDiskDeletionAwareTrieWriter");
        return contentStyle;
    }

    /// The style for a plain trie, ordered or not.
    static OnDiskCursor.ContentStyle plainStyle(boolean isOrdered)
    {
        return isOrdered ? OnDiskCursor.ContentStyle.ORDERED : OnDiskCursor.ContentStyle.UNORDERED;
    }

    /// Attach the given content, presented at the given position of the walk, to the node the walk is at.
    void content(T content, long position)
    {
        boolean onReturnPath = Cursor.isOnReturnPath(position);
        // A plain trie presents its content on the descent path, except for an ordered one in a reverse walk, which
        // presents it on the return path. Content on the other path is after its node's branch, or the trie is not
        // ordered as given.
        if (contentStyle != OnDiskCursor.ContentStyle.RANGE && onReturnPath != swapAscentAndDescentSides)
        {
            String style = contentStyle == OnDiskCursor.ContentStyle.ORDERED ? "ordered" : "unordered";
            throw new IllegalArgumentException("A trie written as a plain " + style + " one presents content on the "
                                               + "wrong side of a branch at " + Cursor.toString(position).trim());
        }
        if (onReturnPath)
            ascentContent(content);
        else
            descentContent(content);
    }

    /// Write the trie the given fresh cursor walks, in the direction of the cursor. A writer can write several tries
    /// this way, one after the other.
    ///
    /// Returns the position of the root of the trie, which is where the output is left, or 0 if the trie is empty.
    /// A writer of nested tries (see [OnDiskNodeWriter#nested]) also returns 0 for a trie whose root is not placed
    /// yet; [#hasRoot] tells the two apart.
    long writeFrom(BasicCursor<T> c) throws IOException
    {
        long position = c.encodedPosition();
        start(Cursor.direction(position));

        do
        {
            T content = BasicCursor.content(c, position);
            if (content != null)
                content(content, position);
            position = step(c, position);
        }
        while (!Cursor.isExhausted(position));
        return rootPosition;
    }

    /// Serialize a plain trie into `out`, writing each node as soon as it is complete. Returns the position of the
    /// root, which is the position of `out` when this returns, or 0 if the trie is empty; a non-empty trie always
    /// writes at least one byte, so its root is never 0. The value can be given to the readers as is: they take a root
    /// of 0 as the empty trie.
    public static <T> long write(Trie<T> trie, boolean isOrdered, DataSerializer<T> serializer, DataOutputPlus out) throws IOException
    {
        return write(trie, isOrdered, serializer, out, OnDiskNodeWriter.Type.IMMEDIATE);
    }

    /// Serialize a plain trie into `out` with the layout the given type of node writer produces. Returns the position
    /// of the root as above.
    public static <T> long write(Trie<T> trie, boolean isOrdered, DataSerializer<T> serializer, DataOutputPlus out, OnDiskNodeWriter.Type nodeWriterType) throws IOException
    {
        return write(trie, isOrdered, serializer, out, nodeWriterType, Direction.REVERSE);
    }

    /// Serialize a plain trie into `out` from a walk in the given direction, with the layout the given type of node
    /// writer produces. The readers of the result must be given the order of children that
    /// [OnDiskNodeWriter.Type#childOrder] gives for the direction. Returns the position of the root as above.
    public static <T> long write(Trie<T> trie, boolean isOrdered, DataSerializer<T> serializer, DataOutputPlus out, OnDiskNodeWriter.Type nodeWriterType, Direction walkDirection) throws IOException
    {
        return write(trie, plainStyle(isOrdered), serializer, out, nodeWriterType, walkDirection);
    }

    /// Serialize a plain trie that can only be walked in order into `out`, with the layout the given type of node
    /// writer produces. A basic trie is walked forward, and the readers of the result must be given the order of
    /// children that [OnDiskNodeWriter.Type#childOrder] gives for that direction. Returns the position of the root
    /// as above.
    public static <T> long write(BasicTrie<T> trie, boolean isOrdered, DataSerializer<T> serializer, DataOutputPlus out, OnDiskNodeWriter.Type nodeWriterType) throws IOException
    {
        return write(trie.basicCursor(), plainStyle(isOrdered), serializer, out, nodeWriterType);
    }

    /// Serialize a range trie into `out`, writing each node as soon as it is complete. Returns the position of the
    /// root as above.
    public static <S extends RangeState<S>> long write(RangeTrie<S> trie, DataSerializer<S> serializer, DataOutputPlus out) throws IOException
    {
        return write(trie, serializer, out, OnDiskNodeWriter.Type.IMMEDIATE);
    }

    /// Serialize a range trie into `out` with the layout the given type of node writer produces. Returns the position
    /// of the root as above.
    public static <S extends RangeState<S>> long write(RangeTrie<S> trie, DataSerializer<S> serializer, DataOutputPlus out, OnDiskNodeWriter.Type nodeWriterType) throws IOException
    {
        return write(trie, serializer, out, nodeWriterType, Direction.REVERSE);
    }

    /// Serialize a range trie into `out` from a walk in the given direction, as the plain trie version above.
    public static <S extends RangeState<S>> long write(RangeTrie<S> trie, DataSerializer<S> serializer, DataOutputPlus out, OnDiskNodeWriter.Type nodeWriterType, Direction walkDirection) throws IOException
    {
        return write(trie, OnDiskCursor.ContentStyle.RANGE, serializer, out, nodeWriterType, walkDirection);
    }

    /// Serialize a range trie that can only be walked in order into `out`, from a forward walk, as the plain trie
    /// version above.
    public static <S extends RangeState<S>> long write(BasicRangeTrie<S> trie, DataSerializer<S> serializer, DataOutputPlus out, OnDiskNodeWriter.Type nodeWriterType) throws IOException
    {
        return write(trie.basicCursor(), OnDiskCursor.ContentStyle.RANGE, serializer, out, nodeWriterType);
    }

    /// Serialize a trie of the given content style into `out` with the layout the given type of node writer produces.
    /// Returns the position of the root as above.
    public static <T> long write(BaseTrie<T, ?, ?> trie, OnDiskCursor.ContentStyle contentStyle, DataSerializer<T> serializer, DataOutputPlus out, OnDiskNodeWriter.Type nodeWriterType) throws IOException
    {
        return write(trie, contentStyle, serializer, out, nodeWriterType, Direction.REVERSE);
    }

    /// Serialize a trie of the given content style into `out` from a walk in the given direction, as the plain trie
    /// version above.
    public static <T> long write(BaseTrie<T, ?, ?> trie, OnDiskCursor.ContentStyle contentStyle, DataSerializer<T> serializer, DataOutputPlus out, OnDiskNodeWriter.Type nodeWriterType, Direction walkDirection) throws IOException
    {
        return write(trie.cursor(walkDirection), contentStyle, serializer, out, nodeWriterType);
    }

    /// Serialize the trie that the given fresh cursor walks, in the direction of the cursor, and close the cursor.
    private static <T> long write(BasicCursor<T> cursor, OnDiskCursor.ContentStyle contentStyle, DataSerializer<T> serializer, DataOutputPlus out, OnDiskNodeWriter.Type nodeWriterType) throws IOException
    {
        try (cursor)
        {
            // An empty trie leaves the stream untouched and has no root.
            return new OnDiskTrieWriter<>(nodeWriterType.create(out, serializer), contentStyle).writeFrom(cursor);
        }
    }

    public static <T> File write(Trie<T> trie, boolean isOrdered, DataSerializer<T> serializer, File file) throws IOException
    {
        return write(trie, isOrdered, serializer, file, OnDiskNodeWriter.Type.IMMEDIATE);
    }

    public static <T> File write(Trie<T> trie, boolean isOrdered, DataSerializer<T> serializer, File file, OnDiskNodeWriter.Type nodeWriterType) throws IOException
    {
        return write(trie, isOrdered, serializer, file, nodeWriterType, Direction.REVERSE);
    }

    public static <T> File write(Trie<T> trie, boolean isOrdered, DataSerializer<T> serializer, File file, OnDiskNodeWriter.Type nodeWriterType, Direction walkDirection) throws IOException
    {
        return write(trie, plainStyle(isOrdered), serializer, file, nodeWriterType, walkDirection);
    }

    public static <S extends RangeState<S>> File write(RangeTrie<S> trie, DataSerializer<S> serializer, File file) throws IOException
    {
        return write(trie, serializer, file, OnDiskNodeWriter.Type.IMMEDIATE);
    }

    public static <S extends RangeState<S>> File write(RangeTrie<S> trie, DataSerializer<S> serializer, File file, OnDiskNodeWriter.Type nodeWriterType) throws IOException
    {
        return write(trie, serializer, file, nodeWriterType, Direction.REVERSE);
    }

    public static <S extends RangeState<S>> File write(RangeTrie<S> trie, DataSerializer<S> serializer, File file, OnDiskNodeWriter.Type nodeWriterType, Direction walkDirection) throws IOException
    {
        return write(trie, OnDiskCursor.ContentStyle.RANGE, serializer, file, nodeWriterType, walkDirection);
    }

    public static <T> File write(BaseTrie<T, ?, ?> trie, OnDiskCursor.ContentStyle contentStyle, DataSerializer<T> serializer, File file, OnDiskNodeWriter.Type nodeWriterType) throws IOException
    {
        return write(trie, contentStyle, serializer, file, nodeWriterType, Direction.REVERSE);
    }

    public static <T> File write(BaseTrie<T, ?, ?> trie, OnDiskCursor.ContentStyle contentStyle, DataSerializer<T> serializer, File file, OnDiskNodeWriter.Type nodeWriterType, Direction walkDirection) throws IOException
    {
        try (SequentialWriter writer = new SequentialWriter(file))
        {
            write(trie, contentStyle, serializer, writer, nodeWriterType, walkDirection);
            writer.finish();
            return file;
        }
    }
}
