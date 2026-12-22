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

package org.apache.cassandra.test.microbench.instance;

import java.util.concurrent.TimeUnit;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

/// Reads all of the table in one query, to measure how fast the partitions and rows of what holds it (the sstables
/// with `flush=YES`, the memtable with `flush=INMEM`) are walked. The table has `rowsPerPartition` rows in each of its
/// partitions.
///
/// One operation is one walk of the whole table, by one thread. It takes longer than an iteration's time for any table
/// of interest, so an iteration is one operation and there are fewer of them than in the other read benchmarks.
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(value = 1)
@Threads(1)
@State(Scope.Benchmark)
public class ReadAllBench extends ReadBenchBase
{
    @Override
    public Object[] writeArguments(long i)
    {
        return new Object[] { i % partitions, i, i };
    }

    @Override
    long getDiffToNext()
    {
        return partitions;
    }

    @Benchmark
    public Object countAll() throws Throwable
    {
        long rows = execute("SELECT count(*) FROM " + table).one().getLong("count");
        if (deletionCount == 0 && rows != count)
            throw new AssertionError("Counted " + rows + " rows of " + count);
        return rows;
    }
}
