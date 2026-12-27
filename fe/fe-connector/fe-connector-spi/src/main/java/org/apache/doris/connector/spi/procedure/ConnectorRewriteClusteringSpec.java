// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.doris.connector.spi.procedure;

import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Engine-neutral spatial clustering specification for one distributed {@link ConnectorRewriteGroup}
 * (such as Z-ORDER or Hilbert spatial clustering during table compaction).
 *
 * <p>When attached to a rewrite group, the rewrite planner projects:</p>
 * <ol>
 *   <li>Per-column normalized bucket {@code r_i = rewrite_range_bucket(col_i, splitPoints_i)};</li>
 *   <li>Space-filling curve key {@code space_key = rewrite_zorder_key(r_1..r_k)} or
 *       {@code rewrite_hilbert_key(hilbertBits, r_1..r_k)};</li>
 *   <li>Writer range bucket {@code writer_bucket = rewrite_range_bucket(space_key, writerSplitKeys)};</li>
 * </ol>
 * <p>and enforces {@code HASH_PARTITIONED(writer_bucket)} followed by local sort
 * {@code (writer_bucket ASC, space_key ASC)} before the table sink.</p>
 */
public final class ConnectorRewriteClusteringSpec {

    /** Space-filling curve encoding algorithm. */
    public enum Algorithm {
        ZORDER,
        HILBERT
    }

    /** Sorted quantile boundary split points for one clustering column. */
    public static final class ColumnInput {
        private final String columnName;
        private final List<ConnectorLiteral> splitPoints;

        public ColumnInput(String columnName, List<ConnectorLiteral> splitPoints) {
            this.columnName = Objects.requireNonNull(columnName, "columnName is null");
            this.splitPoints = Collections.unmodifiableList(
                    new ArrayList<>(Objects.requireNonNull(splitPoints, "splitPoints is null")));
        }

        public String getColumnName() {
            return columnName;
        }

        public List<ConnectorLiteral> getSplitPoints() {
            return splitPoints;
        }
    }

    private final Algorithm algorithm;
    private final List<ColumnInput> columns;
    private final int hilbertBits;
    private final List<byte[]> writerSplitKeys;
    private final String writerBucketColumnName;
    private final String spaceKeyColumnName;

    /**
     * Creates an immutable rewrite clustering specification.
     */
    public ConnectorRewriteClusteringSpec(
            Algorithm algorithm,
            List<ColumnInput> columns,
            int hilbertBits,
            List<byte[]> writerSplitKeys,
            String writerBucketColumnName,
            String spaceKeyColumnName) {
        this.algorithm = Objects.requireNonNull(algorithm, "algorithm is null");
        this.columns = Collections.unmodifiableList(
                new ArrayList<>(Objects.requireNonNull(columns, "columns is null")));
        if (this.columns.isEmpty()) {
            throw new IllegalArgumentException("columns must not be empty");
        }
        this.hilbertBits = hilbertBits;
        List<byte[]> copiedSplits = new ArrayList<>(
                Objects.requireNonNull(writerSplitKeys, "writerSplitKeys is null").size());
        for (byte[] key : writerSplitKeys) {
            copiedSplits.add(Arrays.copyOf(Objects.requireNonNull(key, "writerSplitKey is null"), key.length));
        }
        this.writerSplitKeys = Collections.unmodifiableList(copiedSplits);
        this.writerBucketColumnName = Objects.requireNonNull(writerBucketColumnName,
                "writerBucketColumnName is null");
        this.spaceKeyColumnName = Objects.requireNonNull(spaceKeyColumnName, "spaceKeyColumnName is null");
    }

    public Algorithm getAlgorithm() {
        return algorithm;
    }

    public List<ColumnInput> getColumns() {
        return columns;
    }

    public int getHilbertBits() {
        return hilbertBits;
    }

    public List<byte[]> getWriterSplitKeys() {
        return writerSplitKeys;
    }

    public String getWriterBucketColumnName() {
        return writerBucketColumnName;
    }

    public String getSpaceKeyColumnName() {
        return spaceKeyColumnName;
    }
}
