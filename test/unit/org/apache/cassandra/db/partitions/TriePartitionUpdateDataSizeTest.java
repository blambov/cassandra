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

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.schema.TableMetadata;

import static org.apache.cassandra.utils.ByteBufferUtil.bytes;
import static org.junit.Assert.assertEquals;

public class TriePartitionUpdateDataSizeTest extends CQLTester
{
    /// Adding a row in parts must result in the same size as adding it in one piece.
    @Test
    public void testRowAddedInParts()
    {
        createTable("CREATE TABLE %s (k int, c int, a int, b int, PRIMARY KEY(k, c))");
        TableMetadata metadata = currentTableMetadata();
        DecoratedKey key = metadata.partitioner.decorateKey(bytes(1));

        TriePartitionUpdate.Builder whole = new TriePartitionUpdate.Builder(metadata, key, metadata.regularAndStaticColumns());
        whole.add(makeRow(metadata, 1, "a", "b"));
        whole.add(makeRow(metadata, 2, "a", "b"));

        TriePartitionUpdate.Builder parts = new TriePartitionUpdate.Builder(metadata, key, metadata.regularAndStaticColumns());
        parts.add(makeRow(metadata, 1, "a", "b"));
        parts.add(makeRow(metadata, 2, "a"));
        parts.add(makeRow(metadata, 2, "b"));

        TriePartitionUpdate expected = whole.build();
        TriePartitionUpdate update = parts.build();
        assertEquals(expected, update);
        assertEquals(expected.dataSize(), update.dataSize());
    }

    private static Row makeRow(TableMetadata metadata, int clustering, String... columns)
    {
        Row.Builder builder = BTreeRow.sortedBuilder();
        builder.newRow(Clustering.make(bytes(clustering)));
        builder.addPrimaryKeyLivenessInfo(LivenessInfo.create(10));
        for (String column : columns)
            builder.addCell(BufferCell.live(metadata.getColumn(bytes(column)), 10, bytes(3)));
        return builder.build();
    }
}
