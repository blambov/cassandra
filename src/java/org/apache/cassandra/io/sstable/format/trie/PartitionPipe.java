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

import java.util.NoSuchElementException;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.AbstractUnfilteredRowIterator;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.concurrent.BlockingQueues;
import org.apache.cassandra.utils.concurrent.UncheckedInterruptedException;

/// A pipe of partitions between two threads. What one thread pushes into it, in the form in which an sstable writer
/// is given its content -- the key and deletion of a partition, then its static row if it has one, its rows and range
/// tombstone markers in order, and then the end of the partition -- another thread pulls out of it as an
/// [UnfilteredPartitionIterator].
///
/// This lets everything that is appended to an sstable writer be presented as one source to something that walks its
/// source from start to end, as the writer of an on-disk trie does (see [TrieTableWriter]).
///
/// The partitions that come out have no statistics ([EncodingStats#NOT_COLLECTED]): what a partition holds is not known
/// when it starts. The rows and markers are the objects that were pushed, so they must remain valid until the reader
/// is done with them, which can be after the next ones have been pushed.
///
/// One thread at a time may push and one may pull. The pushing thread waits while the pipe is full, and the pulling
/// one while it is empty. Each side can end the exchange:
/// - The pushing side calls [#end] after the last partition, or [#abort] to give up, after which the reader's next
///   pull throws [AbortedException].
/// - The pulling side calls [#close] when it stops reading, at the end or because it failed. What is pushed after
///   that is dropped, so that the pushing side is never left waiting; it is up to the users of the pipe to tell the
///   pushing side why the reader stopped.
final class PartitionPipe implements UnfilteredPartitionIterator
{
    /// Thrown to the reader of a pipe whose writer has given up.
    static final class AbortedException extends RuntimeException
    {
        AbortedException()
        {
            super("The writer of the partitions has aborted");
        }
    }

    /// The number of rows and markers that can be waiting for the reader.
    private static final int CAPACITY = 256;

    /// How often a writer that waits for room checks whether the reader is still there.
    private static final long CLOSED_CHECK_INTERVAL_MILLIS = 100;

    private static Object marker(String name)
    {
        return new Object()
        {
            @Override
            public String toString()
            {
                return name;
            }
        };
    }

    private static final Object END_OF_PARTITION = marker("END_OF_PARTITION");
    private static final Object END = marker("END");
    private static final Object ABORT = marker("ABORT");

    private static final class PartitionStart
    {
        final DecoratedKey key;
        final DeletionTime partitionLevelDeletion;

        PartitionStart(DecoratedKey key, DeletionTime partitionLevelDeletion)
        {
            this.key = key;
            this.partitionLevelDeletion = partitionLevelDeletion;
        }
    }

    private final TableMetadata metadata;
    private final RegularAndStaticColumns columns;
    /// Run by the reader every time it has taken everything of a partition and is about to wait for the next.
    private final Runnable onPartitionRead;

    /// What is on its way: a [PartitionStart], the [Unfiltered]s of the partition, [#END_OF_PARTITION], and so on until
    /// [#END]; or [#ABORT].
    private final BlockingQueue<Object> queue = BlockingQueues.newBlockingQueue(CAPACITY);

    /// Set by the reader when it stops reading.
    private volatile boolean closed;

    // The state of the reader, which only its thread uses.

    /// What the reader has taken from the queue and not consumed yet.
    private Object head;
    /// The partition that the reader is in, null if it is between partitions.
    private Partition current;

    /// @param columns        the columns that the partitions report having, which the content pushed must be within
    /// @param onPartitionRead run by the reading thread each time it has taken all of a partition, before it waits
    ///                       for another
    PartitionPipe(TableMetadata metadata, RegularAndStaticColumns columns, Runnable onPartitionRead)
    {
        this.metadata = metadata;
        this.columns = columns;
        this.onPartitionRead = onPartitionRead;
    }

    // The writer's side

    /// Starts a partition. What follows must be its content, by [#add], and then [#endPartition].
    void startPartition(DecoratedKey key, DeletionTime partitionLevelDeletion)
    {
        put(new PartitionStart(key, partitionLevelDeletion));
    }

    /// Adds a row or range tombstone marker to the partition that was started. The static row, if the partition has
    /// one that is not empty, must be the first thing added.
    void add(Unfiltered unfiltered)
    {
        put(unfiltered);
    }

    void endPartition()
    {
        put(END_OF_PARTITION);
    }

    /// Tells the reader that there are no more partitions. To be called between partitions, and to be the last call.
    void end()
    {
        put(END);
    }

    /// Makes the reader's next pull throw [AbortedException], whatever was pushed and not taken yet. Can be called at
    /// any point, and must be the last call.
    void abort()
    {
        queue.clear();
        // There is room now, and only this thread adds.
        boolean added = queue.offer(ABORT);
        assert added;
    }

    private void put(Object item)
    {
        try
        {
            while (!closed)
            {
                if (queue.offer(item, CLOSED_CHECK_INTERVAL_MILLIS, TimeUnit.MILLISECONDS))
                    return;
            }
            // The reader is gone, and nothing more will be taken.
        }
        catch (InterruptedException e)
        {
            throw new UncheckedInterruptedException(e);
        }
    }

    // The reader's side

    /// What is next in the pipe, waiting for it if necessary. It remains there until [#head] is cleared.
    private Object nextInPipe()
    {
        if (head == null)
        {
            try
            {
                head = queue.take();
            }
            catch (InterruptedException e)
            {
                throw new UncheckedInterruptedException(e);
            }
        }
        // Stays at the head, so that every further pull throws too.
        if (head == ABORT)
            throw new AbortedException();
        return head;
    }

    @Override
    public TableMetadata metadata()
    {
        return metadata;
    }

    @Override
    public boolean hasNext()
    {
        if (current != null)
            current.close();    // moves past what was not read of it

        if (head == null)
            onPartitionRead.run();
        // END stays at the head.
        return nextInPipe() != END;
    }

    @Override
    public UnfilteredRowIterator next()
    {
        if (!hasNext())
            throw new NoSuchElementException();

        PartitionStart start = (PartitionStart) head;
        head = null;

        // The static row, if there is one, is what follows.
        Row staticRow = Rows.EMPTY_STATIC_ROW;
        Object first = nextInPipe();
        if (first instanceof Row && ((Row) first).isStatic())
        {
            staticRow = (Row) first;
            head = null;
        }
        return current = new Partition(start, staticRow);
    }

    /// Stops reading. Can be called by the reading thread at any point; nothing can be pulled afterwards.
    @Override
    public void close()
    {
        closed = true;
    }

    private final class Partition extends AbstractUnfilteredRowIterator
    {
        Partition(PartitionStart start, Row staticRow)
        {
            super(PartitionPipe.this.metadata,
                  start.key,
                  start.partitionLevelDeletion,
                  PartitionPipe.this.columns,
                  staticRow,
                  false,
                  EncodingStats.NOT_COLLECTED);
        }

        @Override
        protected Unfiltered computeNext()
        {
            if (current != this)
                return endOfData();

            Object next = nextInPipe();
            head = null;
            if (next == END_OF_PARTITION)
            {
                current = null;
                return endOfData();
            }
            return (Unfiltered) next;
        }

        /// Moves the pipe to the end of this partition, if it is not there already.
        @Override
        public void close()
        {
            while (current == this)
            {
                Object next = nextInPipe();
                head = null;
                if (next == END_OF_PARTITION)
                    current = null;
            }
        }
    }
}
