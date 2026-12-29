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

package org.apache.doris.connector.deltalake;

import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.write.ConnectorIdentityColumn;
import org.apache.doris.thrift.TDeltaLakeCommitData;

import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.PriorityQueue;

/** Identity sequence state is part of the schema. Never reserve values in a separate transaction. */
final class DeltaLakeIdentity {
    static final String PREFIX = "delta.identity.";
    static final String START = PREFIX + "start";
    static final String STEP = PREFIX + "step";
    static final String EXPLICIT = PREFIX + "allowExplicitInsert";
    static final String WATERMARK = PREFIX + "highWaterMark";

    private DeltaLakeIdentity() {
    }

    static FieldMetadata create(String name, ConnectorIdentityColumn identity) {
        if (identity.getHighWaterMark().isPresent()) {
            throw new DorisConnectorException("Cannot supply a Delta identity watermark for " + name);
        }
        return FieldMetadata.builder().putLong(START, identity.getStart()).putLong(STEP, identity.getStep())
                .putBoolean(EXPLICIT, identity.allowsExplicitInsert()).build();
    }

    static boolean present(StructField field) {
        return field.getMetadata().getEntries().keySet().stream().anyMatch(key -> key.startsWith(PREFIX));
    }

    static ConnectorIdentityColumn read(StructField field) {
        FieldMetadata metadata = field.getMetadata();
        if (!(field.getDataType() instanceof LongType) || !(metadata.get(START) instanceof Long start)
                || !(metadata.get(STEP) instanceof Long step) || step == 0
                || !(metadata.get(EXPLICIT) instanceof Boolean explicit)
                || metadata.contains(DeltaLakeWriteRules.GENERATION)
                || metadata.contains(DeltaLakeColumnDefaults.KEY)) {
            throw new DorisConnectorException("Invalid Delta identityColumns definition on " + field.getName());
        }
        OptionalLong watermark = OptionalLong.empty();
        if (metadata.contains(WATERMARK)) {
            if (!(metadata.get(WATERMARK) instanceof Long high)) {
                throw new DorisConnectorException("Invalid Delta identityColumns watermark on " + field.getName());
            }
            BigInteger delta = BigInteger.valueOf(high).subtract(BigInteger.valueOf(start));
            if (delta.signum() * Long.signum(step) < 0 || delta.remainder(BigInteger.valueOf(step)).signum() != 0) {
                throw new DorisConnectorException("Misaligned Delta identityColumns watermark on " + field.getName());
            }
            watermark = OptionalLong.of(high);
        }
        return new ConnectorIdentityColumn(start, step, explicit, watermark);
    }

    static Map<String, ConnectorIdentityColumn> columns(StructType schema) {
        Map<String, ConnectorIdentityColumn> result = new LinkedHashMap<>();
        for (StructField field : schema.fields()) {
            if (present(field)) {
                result.put(field.getName(), read(field));
            }
        }
        return result;
    }

    static long lastValue(ConnectorIdentityColumn identity, long rows) {
        if (rows < 1) {
            throw new IllegalArgumentException("Expected a nonempty identity range");
        }
        var watermark = identity.getHighWaterMark();
        BigInteger base = BigInteger.valueOf(watermark.orElse(identity.getStart()));
        BigInteger count = BigInteger.valueOf(watermark.isPresent() ? rows : rows - 1);
        try {
            return base.add(BigInteger.valueOf(identity.getStep()).multiply(count)).longValueExact();
        } catch (ArithmeticException overflow) {
            throw new DorisConnectorException("Delta identityColumns BIGINT overflow", overflow);
        }
    }

    static StructType advance(StructType schema, DeltaLakeWriteSchema binding,
            Collection<TDeltaLakeCommitData> files) {
        long rows = 0;
        for (TDeltaLakeCommitData file : files) {
            if (!file.isSetReferencedDataFilePath()) {
                // MERGE reports already reconcile both halves of every UPDATE. Only INSERT consumes IDs.
                if (file.getUpdatedRows() < 0 || file.getUpdatedRows() > file.getRowCount()) {
                    throw new DorisConnectorException("Invalid Delta identity update count");
                }
                rows = Math.addExact(rows, file.getRowCount() - file.getUpdatedRows());
            }
        }
        if (rows == 0) {
            return schema;
        }
        List<StructField> fields = new ArrayList<>(schema.fields());
        for (String name : binding.generatedIdentities()) {
            int index = schema.indexOf(name);
            StructField field = schema.at(index);
            ConnectorIdentityColumn identity = read(field);
            long first = lastValue(identity, 1);
            long last = lastValue(identity, rows);
            verifyRange(binding.physicalTopLevelName(name), files, Math.min(first, last), Math.max(first, last),
                    identity.getStep(), rows);
            fields.set(index, field.withNewMetadata(FieldMetadata.builder().fromMetadata(field.getMetadata())
                    .putLong(WATERMARK, last).build()));
        }
        return new StructType(fields);
    }

    // RESTORE may put older rows back, but a value allocated after the target snapshot must not be reused.
    static StructType restore(StructType latest, StructType target) {
        var current = columns(latest);
        if (!current.keySet().equals(columns(target).keySet())) {
            throw new DorisConnectorException("Cannot RESTORE across a change in Delta identityColumns");
        }
        if (current.isEmpty()) {
            return target;
        }
        List<StructField> fields = new ArrayList<>(target.fields());
        for (var entry : current.entrySet()) {
            String name = entry.getKey();
            ConnectorIdentityColumn head = entry.getValue();
            StructField field = target.get(name);
            ConnectorIdentityColumn old = read(field);
            if (head.getStep() != old.getStep() || head.getStart() != old.getStart()
                    || head.allowsExplicitInsert() != old.allowsExplicitInsert()
                    || !java.util.Objects.equals(latest.get(name).getMetadata().get("delta.columnMapping.id"),
                            field.getMetadata().get("delta.columnMapping.id"))) {
                throw new DorisConnectorException("Identity definition changed during RESTORE: " + name);
            }
            if (head.getHighWaterMark().isPresent()) {
                long value = head.getHighWaterMark().getAsLong();
                long previous = old.getHighWaterMark().orElse(value);
                long high = head.getStep() > 0 ? Math.max(value, previous) : Math.min(value, previous);
                fields.set(target.indexOf(name), field.withNewMetadata(FieldMetadata.builder()
                        .fromMetadata(field.getMetadata()).putLong(WATERMARK, high).build()));
            }
        }
        return new StructType(fields);
    }

    // Dense generated ordinals may be interleaved across writers and rolled files. Each footer
    // limits the positions its inserted rows can occupy. Updated rows affect the bounds but
    // cannot consume a position. Validate feasibility without enumerating the inserted rows.
    private record Span(long first, long last, long count) {
    }

    private static void verifyRange(String path, Collection<TDeltaLakeCommitData> files, long low, long high,
            long step, long rows) {
        BigInteger stride = BigInteger.valueOf(step).abs();
        List<Span> spans = new ArrayList<>();
        for (TDeltaLakeCommitData file : files) {
            if (file.isSetReferencedDataFilePath() || file.getUpdatedRows() == file.getRowCount()) {
                continue;
            }
            var stats = file.getColumnStats();
            if (stats == null || !stats.isSetMinValues() || !stats.getMinValues().containsKey(path)
                    || !stats.isSetMaxValues() || !stats.getMaxValues().containsKey(path)
                    || !stats.isSetNullCounts() || !stats.getNullCounts().containsKey(path)) {
                throw new DorisConnectorException("Missing Delta identity bounds for " + path);
            }
            long lower = Long.parseLong(stats.getMinValues().get(path));
            long upper = Long.parseLong(stats.getMaxValues().get(path));
            long nulls = stats.getNullCounts().get(path);
            long inserts = file.getRowCount() - file.getUpdatedRows();
            if (nulls < 0 || nulls > file.getUpdatedRows() || lower > upper || lower > high || upper < low) {
                throw invalidRange(path);
            }
            // BigInteger is needed even with valid BIGINT endpoints (MAX_VALUE - MIN_VALUE).
            BigInteger base = BigInteger.valueOf(low);
            BigInteger[] start = BigInteger.valueOf(Math.max(low, lower)).subtract(base).divideAndRemainder(stride);
            BigInteger[] end = BigInteger.valueOf(Math.min(high, upper)).subtract(base).divideAndRemainder(stride);
            long first = start[0].longValueExact() + (start[1].signum() == 0 ? 0 : 1);
            long last = end[0].longValueExact();
            if (last - first + 1 < inserts) {
                throw invalidRange(path);
            }
            if (file.getUpdatedRows() == 0) {
                // Both endpoints in an insert-only file are actual generated values. Reserve
                // them separately so two reports claiming the same endpoint cannot both pass.
                if (lower < low || upper > high || start[1].signum() != 0 || end[1].signum() != 0
                        || inserts == 1 && lower != upper) {
                    throw invalidRange(path);
                }
                spans.add(new Span(first, first, 1));
                if (inserts > 1) {
                    spans.add(new Span(last, last, 1));
                }
                first++;
                last--;
                inserts -= 2;
            }
            if (inserts > 0) {
                spans.add(new Span(first, last, inserts));
            }
        }
        // Earliest deadline first. Consume a run up to the next start or the end of this
        // span's demand, so cost is O(files log files) even for very large inserts.
        spans.sort(Comparator.comparingLong(Span::first));
        var ready = new PriorityQueue<>(Comparator.comparingLong(Span::last));
        int index = 0;
        long next = 0;
        while (next < rows) {
            while (index < spans.size() && spans.get(index).first() <= next) {
                ready.add(spans.get(index++));
            }
            Span current = ready.poll();
            if (current == null || current.last() < next) {
                throw invalidRange(path);
            }
            long boundary = index < spans.size() ? spans.get(index).first() : rows;
            long used = Math.min(boundary - next, current.count());
            if (used > current.last() - next + 1) {
                throw invalidRange(path);
            }
            next += used;
            if (used < current.count()) {
                ready.add(new Span(next, current.last(), current.count() - used));
            }
        }
    }

    private static DorisConnectorException invalidRange(String path) {
        return new DorisConnectorException("Delta identity range does not match written rows for " + path);
    }
}
