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

package org.apache.cassandra.db.partitions;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.CounterMutation;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.context.CounterContext;

public class TriePartitionUpdateCounterTest extends CQLTester
{
    /// The leader of a counter write finds each counter cell it rewrites by the index of its column among the columns
    /// of the table, which is how the trie keys it, and not among the columns that the update has.
    @Test
    public void testUpdateOfOneOfSeveralCounters()
    {
        createTable("CREATE TABLE %s (k text, c int, a counter, b counter, sa counter static, sb counter static, PRIMARY KEY(k, c))");

        for (int i = 0; i < 2; ++i)
        {
            apply("b", 1);
            apply("sb");
        }

        assertRows(execute("SELECT a, b, sa, sb FROM %s WHERE k = 'key0' AND c = 1"), row(null, 10L, null, 10L));
    }

    private void apply(String column, Object... clustering)
    {
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(currentTableMetadata(), "key0");
        builder.timestamp(2000).row(clustering).add(column, CounterContext.instance().createUpdate(5L));
        new CounterMutation(new Mutation(TriePartitionUpdate.asTrieUpdate(builder.build())), ConsistencyLevel.ONE).applyCounterMutation();
    }
}
