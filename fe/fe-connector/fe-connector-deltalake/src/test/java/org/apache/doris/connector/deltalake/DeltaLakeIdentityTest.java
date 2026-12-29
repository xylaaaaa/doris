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

import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.ddl.ConnectorCreateTableRequest;
import org.apache.doris.connector.spi.write.ConnectorIdentityColumn;
import org.apache.doris.thrift.TDeltaLakeColumnStats;
import org.apache.doris.thrift.TDeltaLakeCommitData;
import org.apache.doris.thrift.TDeltaLakeTableSink;

import io.delta.kernel.Snapshot;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.defaults.internal.data.DefaultColumnarBatch;
import io.delta.kernel.internal.util.Utils;
import io.delta.kernel.internal.util.VectorUtils;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

class DeltaLakeIdentityTest extends DeltaLakeWriteTestBase {
    private Snapshot createIdentity(long start, long step, String mode) {
        var identity = new ConnectorIdentityColumn(start, step, false, OptionalLong.empty());
        var request = ConnectorCreateTableRequest.builder().dbName("db").tableName("t")
                .columns(List.of(new ConnectorColumn("id", ConnectorType.of("BIGINT"), "", false, null)))
                .identityColumns(Map.of("id", identity))
                .properties(Map.of("delta.columnMapping.mode", mode, "delta.dataSkippingNumIndexedCols", "0"))
                .build();
        DeltaLakeDdl.createTable(runtime.engine, location, request);
        return latest();
    }

    private DeltaLakeConnectorTransaction writer(Snapshot base, String query) {
        var transaction = new DeltaLakeConnectorTransaction(1, runtime, query);
        transaction.beginWrite(base, DeltaLakeWriteSchema.from(base, Set.of("id")), location, null,
                invalidations::incrementAndGet);
        return transaction;
    }

    private TDeltaLakeCommitData output(Snapshot base, String query, int seq, long first, long last) throws Exception {
        String physical = DeltaLakeWriteSchema.from(base).physicalTopLevelName("id");
        String relative = (DeltaKernelCompat.hasColumnMapping(base) ? "ab/" : "") + name(query, seq);
        Path file = table.resolve(relative);
        Files.createDirectories(file.getParent());
        var data = new DefaultColumnarBatch(2, new StructType().add(physical, LongType.LONG),
                new ColumnVector[] {VectorUtils.buildColumnVector(List.of(first, last), LongType.LONG)});
        runtime.engine.getParquetHandler().writeParquetFileAtomically(location + "/" + relative,
                Utils.singletonCloseableIterator(new FilteredColumnarBatch(data, Optional.empty())));
        return new TDeltaLakeCommitData().setFilePath(location + "/" + relative)
                .setFileSize(Files.size(file)).setRowCount(2).setModificationTime(1)
                .setPartitionValues(List.of()).setPartitionNullMask(List.of())
                .setColumnStats(new TDeltaLakeColumnStats().setNullCounts(Map.of(physical, 0L))
                        .setMinValues(Map.of(physical, Long.toString(Math.min(first, last))))
                        .setMaxValues(Map.of(physical, Long.toString(Math.max(first, last)))));
    }

    private OptionalLong watermark(Snapshot snapshot) {
        return DeltaLakeIdentity.read(snapshot.getSchema().get("id")).getHighWaterMark();
    }

    @ParameterizedTest
    @CsvSource({"10,3,none", "-1,-7,name"})
    void commitsFileAndWatermarkTogetherAndDoesNotRebaseAStaleAllocation(long start, long step, String mode)
            throws Exception {
        Snapshot base = createIdentity(start, step, mode);
        Assertions.assertTrue(base.getProtocol().getMinWriterVersion() >= 6);
        Assertions.assertEquals(OptionalLong.empty(), watermark(base));
        DeltaLakeWriteSchema schema = DeltaLakeWriteSchema.from(base, Set.of("id"));
        TDeltaLakeTableSink sink = new TDeltaLakeTableSink();
        schema.configure(sink);
        Assertions.assertTrue(sink.isCollectColumnStats());
        Assertions.assertEquals(List.of(schema.physicalTopLevelName("id")), sink.getStatsMinMaxPaths());
        try (var first = writer(base, "a-b"); var second = writer(base, "c-d")) {
            first.addCommitData(serialize(output(base, "a-b", 1, start, start + step)));
            second.addCommitData(serialize(output(base, "c-d", 2, start, start + step)));
            first.commit();
            Assertions.assertEquals(1, actions(1, "add").size());
            Assertions.assertEquals(1, actions(1, "metaData").size());
            var stats = JSON.readTree(actions(1, "add").get(0).get("stats").asText());
            Assertions.assertFalse(stats.path("minValues").has(schema.physicalTopLevelName("id")));
            Assertions.assertEquals(OptionalLong.of(start + step), watermark(latest()));
            Assertions.assertThrows(DorisConnectorException.class, second::commit);
            second.rollback();
        }
        Snapshot winner = latest();
        Assertions.assertEquals(1, winner.getVersion());
        try (var retry = writer(winner, "e-f")) {
            retry.addCommitData(serialize(output(winner, "e-f", 3, start + 2 * step, start + 3 * step)));
            retry.commit();
        }
        Assertions.assertEquals(OptionalLong.of(start + 3 * step), watermark(latest()));
        var restored = DeltaKernelCompat.restoreMetadata(latest(), base, latest().getProtocol());
        Assertions.assertEquals(watermark(latest()), DeltaLakeIdentity.read(restored.getSchema().get("id"))
                .getHighWaterMark());
    }

    @Test
    void rejectsMissingBoundsAndRepeatedAllocationBeforePublishing() throws Exception {
        Snapshot base = createIdentity(1, 1, "none");
        try (var tx = writer(base, QUERY)) {
            var data = output(base, QUERY, 1, 1, 2);
            data.unsetColumnStats();
            tx.addCommitData(serialize(data));
            Assertions.assertThrows(DorisConnectorException.class, tx::commit);
        }
        try (var tx = writer(base, "c-d")) {
            tx.addCommitData(serialize(output(base, "c-d", 2, 1, 1)));
            Assertions.assertThrows(DorisConnectorException.class, tx::commit);
        }
        Assertions.assertEquals(0, latest().getVersion());
        Assertions.assertEquals(OptionalLong.empty(), watermark(latest()));
    }

    @Test
    void countsOnlyNewMergeInsertsAndSkipsCopiedRows() {
        Snapshot base = createIdentity(10, 3, "none");
        var binding = DeltaLakeWriteSchema.from(base, Set.of("id"));
        var mixed = report(5, 3, 1, 13, 0);
        var survivors = new TDeltaLakeCommitData().setRowCount(100).setReferencedDataFilePath("old.parquet");
        StructType schema = DeltaLakeIdentity.advance(base.getSchema(), binding, List.of(mixed, survivors));
        Assertions.assertEquals(OptionalLong.of(13), DeltaLakeIdentity.read(schema.get("id")).getHighWaterMark());
        Assertions.assertSame(base.getSchema(), DeltaLakeIdentity.advance(base.getSchema(), binding, List.of(survivors)));
    }

    private static TDeltaLakeCommitData report(long rows, long updates, long min, long max, long nulls) {
        return new TDeltaLakeCommitData().setRowCount(rows).setUpdatedRows(updates)
                .setColumnStats(new TDeltaLakeColumnStats().setNullCounts(Map.of("id", nulls))
                        .setMinValues(Map.of("id", Long.toString(min)))
                        .setMaxValues(Map.of("id", Long.toString(max))));
    }

    @Test
    void checksMixedMergeBoundsAndInterleavedFilesWithoutAssumingFileOrder() {
        Snapshot base = createIdentity(10, 3, "none");
        var binding = DeltaLakeWriteSchema.from(base, Set.of("id"));
        // An insert-only writer emitted 10, 16, 25. The other writer updated two old rows
        // and inserted 13, 19, 22. These overlapping ranges admit the six dense ordinals.
        var pure = report(3, 0, 10, 25, 0);
        var mixed = report(5, 2, -20, 22, 0);
        var updated = DeltaLakeIdentity.advance(base.getSchema(), binding, List.of(mixed, pure));
        Assertions.assertEquals(OptionalLong.of(25), DeltaLakeIdentity.read(updated.get("id")).getHighWaterMark());
        for (var invalid : List.of(
                new TDeltaLakeCommitData().setRowCount(5).setUpdatedRows(2),
                report(5, 2, 1, 9, 0), report(5, 2, 1, 25, 3),
                report(5, 2, 2, 16, 0), report(5, 2, 11, 17, 0),
                report(3, 0, 11, 22, 0), report(3, 0, 13, 25, 0))) {
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> DeltaLakeIdentity.advance(base.getSchema(), binding, List.of(invalid, pure)));
        }
    }

    @Test
    void supportsNegativeStrideLargerThanSignedBigintMagnitude() {
        Snapshot base = createIdentity(Long.MAX_VALUE, Long.MIN_VALUE, "none");
        var binding = DeltaLakeWriteSchema.from(base, Set.of("id"));
        var updated = DeltaLakeIdentity.advance(base.getSchema(), binding,
                List.of(report(1, 0, -1, -1, 0), report(1, 0, Long.MAX_VALUE, Long.MAX_VALUE, 0)));
        Assertions.assertEquals(OptionalLong.of(-1), DeltaLakeIdentity.read(updated.get("id")).getHighWaterMark());
    }

    @Test
    void rejectsOverflowZeroStepsAndMisalignedRemoteWatermarks() {
        for (long step : List.of(-1L, 1L)) {
            long end = step > 0 ? Long.MAX_VALUE : Long.MIN_VALUE;
            var identity = new ConnectorIdentityColumn(end, step, true, OptionalLong.empty());
            Assertions.assertEquals(end, DeltaLakeIdentity.lastValue(identity, 1));
            Assertions.assertThrows(DorisConnectorException.class, () -> DeltaLakeIdentity.lastValue(identity, 2));
        }
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> new ConnectorIdentityColumn(0, 0, false, OptionalLong.empty()));
        FieldMetadata invalid = FieldMetadata.builder().putLong("delta.identity.start", -1)
                .putLong("delta.identity.step", -3).putLong("delta.identity.highWaterMark", -5)
                .putBoolean("delta.identity.allowExplicitInsert", false).build();
        Assertions.assertThrows(DorisConnectorException.class,
                () -> DeltaLakeIdentity.read(new StructField("id", LongType.LONG, false, invalid)));
    }
}
