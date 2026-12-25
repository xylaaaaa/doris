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

import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.procedure.ConnectorRewriteClusteringSpec;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.delta.kernel.Snapshot;
import io.delta.kernel.clustering.ClusteringColumnInfo;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.engine.FileReadResult;
import io.delta.kernel.internal.util.Utils;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Validates clustering columns, samples candidate files, and builds deterministic quantile
 * {@link ConnectorRewriteClusteringSpec} boundaries matching BE {@code delta_range_bucket}
 * and {@code delta_zorder_key} total ordering.
 */
final class DeltaClusteringSampler {
    static final int MAX_COLUMN_BUCKETS = 1000;
    static final int DEFAULT_HILBERT_BITS = 10;
    static final int MAX_SAMPLE_FILES = 16;
    static final int MAX_SAMPLE_ROWS = 10_000;
    static final int MAX_WRITER_BUCKETS = 1024;
    static final String WRITER_BUCKET_COLUMN = "__DORIS_DELTA_WRITER_BUCKET__";
    static final String SPACE_KEY_COLUMN = "__DORIS_DELTA_SPACE_KEY__";

    private static final ObjectMapper STATS_JSON = new ObjectMapper();
    private static final byte[] PARQUET_MAGIC = {'P', 'A', 'R', '1'};

    private DeltaClusteringSampler() {
    }

    record ResolvedColumn(
            String logicalName,
            String physicalName,
            DataType deltaType,
            ConnectorType connectorType) {
    }

    static List<ResolvedColumn> resolveZOrderColumns(
            Snapshot snapshot,
            List<String> requestedColumns,
            boolean mapTimestampTz,
            boolean mapVarbinary) {
        DeltaLakeWriteSchema writeSchema = DeltaLakeWriteSchema.from(snapshot);
        StructType schema = snapshot.getSchema();
        Map<String, StructField> fieldsByName = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (StructField field : schema.fields()) {
            fieldsByName.put(field.getName(), field);
        }
        Set<String> partitions = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        partitions.addAll(snapshot.getPartitionColumnNames());

        List<ResolvedColumn> resolved = new ArrayList<>(requestedColumns.size());
        for (String rawName : requestedColumns) {
            StructField field = fieldsByName.get(rawName);
            if (field == null) {
                throw new DorisConnectorException("Unknown Delta OPTIMIZE zorder_by column: " + rawName);
            }
            if (partitions.contains(field.getName())) {
                throw new DorisConnectorException(
                        "Cannot ZORDER BY partition column '" + field.getName() + "'");
            }
            DataType type = field.getDataType();
            if (!isSupportedClusteringScalar(type)) {
                throw new DorisConnectorException(
                        "Unsupported Delta OPTIMIZE zorder_by column type for '" + field.getName()
                                + "': " + type);
            }
            if (!writeSchema.hasDataSkippingBounds(field.getName())) {
                throw new DorisConnectorException(
                        "Cannot ZORDER BY column '" + field.getName()
                                + "' because Delta data skipping min/max statistics are not collected on it");
            }
            resolved.add(new ResolvedColumn(
                    field.getName(),
                    writeSchema.physicalTopLevelName(field.getName()),
                    type,
                    DeltaLakeTypeMapping.toConnectorType(type, mapTimestampTz, mapVarbinary)));
        }
        return List.copyOf(resolved);
    }

    static List<ResolvedColumn> resolveLiquidColumns(
            Snapshot snapshot,
            List<ClusteringColumnInfo> liquidColumns,
            boolean mapTimestampTz,
            boolean mapVarbinary) {
        DeltaLakeWriteSchema writeSchema = DeltaLakeWriteSchema.from(snapshot);
        List<ResolvedColumn> resolved = new ArrayList<>(liquidColumns.size());
        for (ClusteringColumnInfo info : liquidColumns) {
            String[] logicalPath = info.getLogicalColumn().getNames();
            String[] physicalPath = info.getPhysicalColumn().getNames();
            if (logicalPath.length != 1 || physicalPath.length != 1) {
                throw new DorisConnectorException(
                        "Nested struct Liquid Clustering columns are not supported yet: "
                                + info.getLogicalColumn());
            }
            String logicalName = logicalPath[0];
            DataType type = info.getDataType();
            if (!isSupportedClusteringScalar(type)) {
                throw new DorisConnectorException(
                        "Unsupported Liquid Clustering column type for '" + logicalName + "': " + type);
            }
            if (!writeSchema.hasDataSkippingBounds(logicalName)) {
                throw new DorisConnectorException(
                        "Cannot OPTIMIZE Liquid Clustering column '" + logicalName
                                + "' because Delta data skipping min/max statistics are not collected on it");
            }
            resolved.add(new ResolvedColumn(
                    logicalName,
                    physicalPath[0],
                    type,
                    DeltaLakeTypeMapping.toConnectorType(type, mapTimestampTz, mapVarbinary)));
        }
        return List.copyOf(resolved);
    }

    static boolean isSupportedClusteringScalar(DataType type) {
        if (type instanceof StringType str) {
            return str.isUTF8BinaryCollated();
        }
        return type instanceof BooleanType
                || type instanceof ByteType
                || type instanceof ShortType
                || type instanceof IntegerType
                || type instanceof LongType
                || type instanceof FloatType
                || type instanceof DoubleType
                || type instanceof DecimalType
                || type instanceof DateType
                || type instanceof TimestampType
                || type instanceof TimestampNTZType;
    }

    static ConnectorRewriteClusteringSpec buildSpec(
            Engine engine,
            DeltaLakeFileIO fileIO,
            String tablePath,
            List<DeltaKernelCompat.OptimizeSourceFile> groupFiles,
            long groupTotalBytes,
            long targetFileSizeBytes,
            ConnectorRewriteClusteringSpec.Algorithm algorithm,
            List<ResolvedColumn> columns,
            boolean mapTimestampTz,
            ZoneId sessionZone) throws IOException {
        int dims = columns.size();
        List<List<Object>> perColSamples = new ArrayList<>(dims);
        for (int d = 0; d < dims; ++d) {
            perColSamples.add(new ArrayList<>());
        }
        List<Object[]> jointRows = new ArrayList<>();

        // 1. Always harvest min/max boundary anchors from file-level Delta stats JSON.
        for (DeltaKernelCompat.OptimizeSourceFile file : groupFiles) {
            if (file.statsJson().isPresent()) {
                harvestStatsAnchors(file.statsJson().get(), columns, perColSamples, jointRows);
            }
        }

        // 2. Bounded empirical Parquet sample (up to MAX_SAMPLE_FILES files & MAX_SAMPLE_ROWS rows).
        sampleParquetRows(engine, fileIO, tablePath, groupFiles, columns, perColSamples, jointRows);

        // 3. Sort, deduplicate, and select up to (MAX_COLUMN_BUCKETS - 1) strictly ascending split points per column.
        List<List<Object>> canonicalSplitsByCol = new ArrayList<>(dims);
        List<ConnectorRewriteClusteringSpec.ColumnInput> columnInputs = new ArrayList<>(dims);
        for (int d = 0; d < dims; ++d) {
            ResolvedColumn col = columns.get(d);
            Comparator<Object> cmp = (a, b) -> compareCanonical(col.deltaType(), a, b);
            List<Object> distinct = sortAndDeduplicate(perColSamples.get(d), cmp);
            List<Object> chosenCanonical = selectQuantileSplits(distinct, MAX_COLUMN_BUCKETS);
            canonicalSplitsByCol.add(chosenCanonical);

            List<ConnectorLiteral> literals = new ArrayList<>(chosenCanonical.size());
            for (Object canonical : chosenCanonical) {
                literals.add(toConnectorLiteral(col, canonical, mapTimestampTz, sessionZone));
            }
            columnInputs.add(new ConnectorRewriteClusteringSpec.ColumnInput(col.logicalName(), literals));
        }

        // 4. Compute M - 1 global space_key split points when M = ceil(groupTotalBytes / targetFileSizeBytes) > 1.
        int targetOutputFiles = (int) Math.max(1L, Math.min((long) MAX_WRITER_BUCKETS,
                (groupTotalBytes + targetFileSizeBytes - 1L) / targetFileSizeBytes));
        List<byte[]> writerSplitKeys = List.of();
        if (targetOutputFiles > 1 && !jointRows.isEmpty()) {
            List<byte[]> sampledSpaceKeys = new ArrayList<>(jointRows.size());
            int[] coords = new int[dims];
            for (Object[] row : jointRows) {
                for (int d = 0; d < dims; ++d) {
                    coords[d] = row[d] == null
                            ? 0
                            : upperBound(canonicalSplitsByCol.get(d), row[d], columns.get(d).deltaType());
                }
                if (algorithm == ConnectorRewriteClusteringSpec.Algorithm.ZORDER) {
                    sampledSpaceKeys.add(zorderInterleave(coords));
                } else if (algorithm == ConnectorRewriteClusteringSpec.Algorithm.HILBERT) {
                    sampledSpaceKeys.add(hilbertEncode(DEFAULT_HILBERT_BITS, coords));
                } else {
                    throw new DorisConnectorException("Unsupported clustering algorithm: " + algorithm);
                }
            }
            List<byte[]> distinctKeys = sortAndDeduplicate(sampledSpaceKeys, Arrays::compareUnsigned);
            writerSplitKeys = selectQuantileSplits(distinctKeys, targetOutputFiles);
        }

        return new ConnectorRewriteClusteringSpec(
                algorithm,
                columnInputs,
                DEFAULT_HILBERT_BITS,
                writerSplitKeys,
                WRITER_BUCKET_COLUMN,
                SPACE_KEY_COLUMN);
    }

    static byte[] zorderInterleave(int[] coords) {
        int dims = coords.length;
        byte[] out = new byte[dims * 2];
        int outBitPos = 0;
        for (int bit = 15; bit >= 0; --bit) {
            for (int d = 0; d < dims; ++d) {
                int raw = coords[d];
                int clamped = raw <= 0 ? 0 : Math.min(raw, 65535);
                if (((clamped >>> bit) & 1) != 0) {
                    out[outBitPos >>> 3] |= (byte) (1 << (7 - (outBitPos & 7)));
                }
                ++outBitPos;
            }
        }
        return out;
    }

    static byte[] hilbertEncode(int numBits, int[] coords) {
        int dims = coords.length;
        int maxCoord = (1 << numBits) - 1;
        if (dims == 1) {
            int raw = coords[0];
            int v = raw <= 0 ? 0 : Math.min(raw, maxCoord);
            return new byte[] {
                    (byte) ((v >>> 24) & 0xFF),
                    (byte) ((v >>> 16) & 0xFF),
                    (byte) ((v >>> 8) & 0xFF),
                    (byte) (v & 0xFF)
            };
        }

        int[] x = new int[dims];
        for (int d = 0; d < dims; ++d) {
            int raw = coords[d];
            x[d] = raw <= 0 ? 0 : Math.min(raw, maxCoord);
        }

        if (numBits > 1) {
            int m = 1 << (numBits - 1);
            for (int q = m; q > 1; q >>>= 1) {
                int p = q - 1;
                for (int i = 0; i < dims; ++i) {
                    if ((x[i] & q) != 0) {
                        x[0] ^= p;
                    } else {
                        int t = (x[0] ^ x[i]) & p;
                        x[0] ^= t;
                        x[i] ^= t;
                    }
                }
            }
            for (int i = 1; i < dims; ++i) {
                x[i] ^= x[i - 1];
            }
            int t = 0;
            for (int q = m; q > 1; q >>>= 1) {
                if ((x[dims - 1] & q) != 0) {
                    t ^= (q - 1);
                }
            }
            for (int i = 0; i < dims; ++i) {
                x[i] ^= t;
            }
        }

        int totalBits = numBits * dims;
        if (totalBits <= 64) {
            long index = 0L;
            for (int b = numBits - 1; b >= 0; --b) {
                for (int d = 0; d < dims; ++d) {
                    index = (index << 1) | ((x[d] >>> b) & 1L);
                }
            }
            byte[] out = new byte[8];
            for (int byteIdx = 7; byteIdx >= 0; --byteIdx) {
                out[byteIdx] = (byte) (index & 0xFFL);
                index >>>= 8;
            }
            return out;
        }

        int outBytes = (totalBits + 7) >>> 3;
        byte[] out = new byte[outBytes];
        int outBitPos = outBytes * 8 - totalBits;
        for (int b = numBits - 1; b >= 0; --b) {
            for (int d = 0; d < dims; ++d) {
                if (((x[d] >>> b) & 1) != 0) {
                    out[outBitPos >>> 3] |= (byte) (1 << (7 - (outBitPos & 7)));
                }
                ++outBitPos;
            }
        }
        return out;
    }

    private static <T> List<T> sortAndDeduplicate(List<T> items, Comparator<T> cmp) {
        if (items.isEmpty()) {
            return List.of();
        }
        List<T> sorted = new ArrayList<>(items);
        sorted.sort(cmp);
        List<T> distinct = new ArrayList<>(sorted.size());
        T prev = sorted.get(0);
        distinct.add(prev);
        for (int i = 1; i < sorted.size(); ++i) {
            T cur = sorted.get(i);
            if (cmp.compare(prev, cur) < 0) {
                distinct.add(cur);
                prev = cur;
            }
        }
        return distinct;
    }

    private static <T> List<T> selectQuantileSplits(List<T> distinct, int maxBuckets) {
        int u = distinct.size();
        if (u <= 1 || maxBuckets <= 1) {
            return List.of();
        }
        int buckets = Math.min(maxBuckets, u);
        List<T> splits = new ArrayList<>(buckets - 1);
        for (int s = 1; s < buckets; ++s) {
            int idx = (int) (((long) s * (long) u) / (long) buckets);
            splits.add(distinct.get(idx));
        }
        return splits;
    }

    private static int upperBound(List<Object> splits, Object value, DataType type) {
        int lo = 0;
        int hi = splits.size();
        while (lo < hi) {
            int mid = (lo + hi) >>> 1;
            if (compareCanonical(type, value, splits.get(mid)) < 0) {
                hi = mid;
            } else {
                lo = mid + 1;
            }
        }
        return lo;
    }

    static int compareCanonical(DataType type, Object a, Object b) {
        if (type instanceof BooleanType) {
            return Boolean.compare((Boolean) a, (Boolean) b);
        }
        if (type instanceof ByteType || type instanceof ShortType
                || type instanceof IntegerType || type instanceof LongType
                || type instanceof TimestampType || type instanceof TimestampNTZType) {
            return Long.compare((Long) a, (Long) b);
        }
        if (type instanceof DateType) {
            return Integer.compare((Integer) a, (Integer) b);
        }
        if (type instanceof FloatType || type instanceof DoubleType) {
            return Double.compare((Double) a, (Double) b);
        }
        if (type instanceof DecimalType) {
            return ((BigDecimal) a).compareTo((BigDecimal) b);
        }
        if (type instanceof StringType) {
            return Arrays.compareUnsigned(
                    ((String) a).getBytes(StandardCharsets.UTF_8),
                    ((String) b).getBytes(StandardCharsets.UTF_8));
        }
        throw new DorisConnectorException("Unsupported clustering comparison type: " + type);
    }

    private static ConnectorLiteral toConnectorLiteral(
            ResolvedColumn col,
            Object canonical,
            boolean mapTimestampTz,
            ZoneId sessionZone) {
        DataType type = col.deltaType();
        if (type instanceof BooleanType) {
            return ConnectorLiteral.ofBoolean((Boolean) canonical);
        }
        if (type instanceof ByteType || type instanceof ShortType || type instanceof IntegerType) {
            return new ConnectorLiteral(col.connectorType(), ((Long) canonical).intValue());
        }
        if (type instanceof LongType) {
            return ConnectorLiteral.ofLong((Long) canonical);
        }
        if (type instanceof FloatType || type instanceof DoubleType) {
            return new ConnectorLiteral(col.connectorType(), (Double) canonical);
        }
        if (type instanceof DecimalType dec) {
            return ConnectorLiteral.ofDecimal((BigDecimal) canonical, dec.getPrecision(), dec.getScale());
        }
        if (type instanceof DateType) {
            return ConnectorLiteral.ofDate(LocalDate.ofEpochDay((Integer) canonical));
        }
        if (type instanceof TimestampType) {
            long micros = (Long) canonical;
            Instant instant = microsToInstant(micros);
            ZoneId targetZone = mapTimestampTz ? ZoneOffset.UTC : sessionZone;
            return new ConnectorLiteral(col.connectorType(), LocalDateTime.ofInstant(instant, targetZone));
        }
        if (type instanceof TimestampNTZType) {
            long micros = (Long) canonical;
            return new ConnectorLiteral(col.connectorType(),
                    LocalDateTime.ofInstant(microsToInstant(micros), ZoneOffset.UTC));
        }
        if (type instanceof StringType) {
            return ConnectorLiteral.ofString((String) canonical);
        }
        throw new DorisConnectorException("Unsupported clustering literal type: " + type);
    }

    private static Instant microsToInstant(long epochMicros) {
        long secs = Math.floorDiv(epochMicros, 1_000_000L);
        long nanos = Math.floorMod(epochMicros, 1_000_000L) * 1_000L;
        return Instant.ofEpochSecond(secs, nanos);
    }

    private static long instantToMicros(Instant instant) {
        return Math.addExact(Math.multiplyExact(instant.getEpochSecond(), 1_000_000L),
                instant.getNano() / 1_000L);
    }

    private static void harvestStatsAnchors(
            String statsJson,
            List<ResolvedColumn> columns,
            List<List<Object>> perColSamples,
            List<Object[]> jointRows) throws IOException {
        JsonNode root = STATS_JSON.readTree(statsJson);
        JsonNode minValues = root.get("minValues");
        JsonNode maxValues = root.get("maxValues");
        int dims = columns.size();
        Object[] minRow = new Object[dims];
        Object[] maxRow = new Object[dims];
        boolean hasMin = false;
        boolean hasMax = false;
        for (int d = 0; d < dims; ++d) {
            ResolvedColumn col = columns.get(d);
            Object minVal = extractJsonStatValue(minValues == null ? null : minValues.get(col.physicalName()),
                    col.deltaType());
            if (minVal != null) {
                perColSamples.get(d).add(minVal);
                minRow[d] = minVal;
                hasMin = true;
            }
            Object maxVal = extractJsonStatValue(maxValues == null ? null : maxValues.get(col.physicalName()),
                    col.deltaType());
            if (maxVal != null) {
                perColSamples.get(d).add(maxVal);
                maxRow[d] = maxVal;
                hasMax = true;
            }
        }
        if (hasMin) {
            jointRows.add(minRow);
        }
        if (hasMax) {
            jointRows.add(maxRow);
        }
    }

    private static Object extractJsonStatValue(JsonNode node, DataType type) {
        if (node == null || node.isNull()) {
            return null;
        }
        if (type instanceof BooleanType) {
            return node.asBoolean();
        }
        if (type instanceof ByteType || type instanceof ShortType
                || type instanceof IntegerType || type instanceof LongType) {
            return node.asLong();
        }
        if (type instanceof FloatType || type instanceof DoubleType) {
            double v = node.asDouble();
            if (!Double.isFinite(v)) {
                return null;
            }
            return v == 0.0 ? 0.0 : v;
        }
        if (type instanceof DecimalType dec) {
            return new BigDecimal(node.asText()).setScale(dec.getScale(), RoundingMode.HALF_UP);
        }
        if (type instanceof DateType) {
            return Math.toIntExact(LocalDate.parse(node.asText()).toEpochDay());
        }
        if (type instanceof TimestampType) {
            return instantToMicros(OffsetDateTime.parse(node.asText()).toInstant());
        }
        if (type instanceof TimestampNTZType) {
            return instantToMicros(LocalDateTime.parse(node.asText()).toInstant(ZoneOffset.UTC));
        }
        if (type instanceof StringType) {
            return node.asText();
        }
        return null;
    }

    private static void sampleParquetRows(
            Engine engine,
            DeltaLakeFileIO fileIO,
            String tablePath,
            List<DeltaKernelCompat.OptimizeSourceFile> groupFiles,
            List<ResolvedColumn> columns,
            List<List<Object>> perColSamples,
            List<Object[]> jointRows) throws IOException {
        if (groupFiles.isEmpty() || fileIO == null) {
            return;
        }
        StructType readSchema = new StructType();
        for (ResolvedColumn col : columns) {
            readSchema = readSchema.add(col.physicalName(), col.deltaType(), true);
        }
        int totalFiles = groupFiles.size();
        int filesToSample = Math.min(totalFiles, MAX_SAMPLE_FILES);
        int perFileRowCap = Math.max(1, MAX_SAMPLE_ROWS / filesToSample);
        int sampledRows = 0;

        for (int s = 0; s < filesToSample && sampledRows < MAX_SAMPLE_ROWS; ++s) {
            int fileIdx = (int) (((long) s * (long) totalFiles) / (long) filesToSample);
            DeltaKernelCompat.OptimizeSourceFile src = groupFiles.get(fileIdx);
            String fullPath = DeltaKernelCompat.dataPath(tablePath, src.rawPath());
            var status = fileIO.getFileStatus(fullPath);
            if (!isReadableParquetFile(fileIO, fullPath, status.getSize())) {
                continue;
            }
            FileStatus kernelStatus = FileStatus.of(fullPath, status.getSize(), status.getModificationTime());
            int fileRowsRead = 0;
            try (CloseableIterator<FileReadResult> batches = engine.getParquetHandler().readParquetFiles(
                    Utils.singletonCloseableIterator(kernelStatus), readSchema, Optional.empty())) {
                while (batches.hasNext() && fileRowsRead < perFileRowCap && sampledRows < MAX_SAMPLE_ROWS) {
                    ColumnarBatch batch = batches.next().getData();
                    int batchSize = batch.getSize();
                    int dims = columns.size();
                    ColumnVector[] vectors = new ColumnVector[dims];
                    for (int d = 0; d < dims; ++d) {
                        vectors[d] = batch.getColumnVector(d);
                    }
                    int stride = Math.max(1, batchSize / Math.max(1, perFileRowCap - fileRowsRead));
                    for (int r = 0; r < batchSize && fileRowsRead < perFileRowCap
                            && sampledRows < MAX_SAMPLE_ROWS; r += stride) {
                        Object[] row = new Object[dims];
                        for (int d = 0; d < dims; ++d) {
                            Object val = extractVectorValue(vectors[d], r, columns.get(d).deltaType());
                            row[d] = val;
                            if (val != null) {
                                perColSamples.get(d).add(val);
                            }
                        }
                        jointRows.add(row);
                        ++fileRowsRead;
                        ++sampledRows;
                    }
                }
            }
        }
    }

    private static boolean isReadableParquetFile(DeltaLakeFileIO fileIO, String fullPath, long length)
            throws IOException {
        if (length < 12L) {
            return false;
        }
        byte[] head = new byte[4];
        try (var in = fileIO.newInputFile(fullPath, length).newStream()) {
            int read = 0;
            while (read < 4) {
                int n = in.read(head, read, 4 - read);
                if (n < 0) {
                    return false;
                }
                read += n;
            }
        }
        return Arrays.equals(head, PARQUET_MAGIC);
    }

    private static Object extractVectorValue(ColumnVector vec, int row, DataType type) {
        if (vec.isNullAt(row)) {
            return null;
        }
        if (type instanceof BooleanType) {
            return vec.getBoolean(row);
        }
        if (type instanceof ByteType) {
            return (long) vec.getByte(row);
        }
        if (type instanceof ShortType) {
            return (long) vec.getShort(row);
        }
        if (type instanceof IntegerType) {
            return (long) vec.getInt(row);
        }
        if (type instanceof LongType || type instanceof TimestampType || type instanceof TimestampNTZType) {
            return vec.getLong(row);
        }
        if (type instanceof DateType) {
            return vec.getInt(row);
        }
        if (type instanceof FloatType) {
            double v = vec.getFloat(row);
            return Double.isFinite(v) ? (v == 0.0 ? 0.0 : v) : null;
        }
        if (type instanceof DoubleType) {
            double v = vec.getDouble(row);
            return Double.isFinite(v) ? (v == 0.0 ? 0.0 : v) : null;
        }
        if (type instanceof DecimalType dec) {
            return vec.getDecimal(row).setScale(dec.getScale(), RoundingMode.HALF_UP);
        }
        if (type instanceof StringType) {
            return vec.getString(row);
        }
        return null;
    }
}
