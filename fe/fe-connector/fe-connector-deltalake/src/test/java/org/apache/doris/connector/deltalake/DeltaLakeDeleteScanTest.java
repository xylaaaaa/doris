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
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.connector.spi.scan.ConnectorColumnCategory;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TTableFormatFileDesc;

import io.delta.kernel.expressions.Column;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.Collections;
import java.util.List;
import java.util.Map;

class DeltaLakeDeleteScanTest extends DeltaLakeWriteTestBase {
    private DeltaLakeConnector connector() {
        return new DeltaLakeConnector(Map.of("warehouse", warehouse.toString()), new RecordingConnectorContext());
    }

    private DeltaLakeTableHandle tableWithLogPath() throws Exception {
        table = warehouse.resolve("db/t");
        location = table.toUri().toString();
        create();
        log(1, Map.of("add", Map.of("path", "dir%20with%20spaces/part%2520.parquet", "size", 25,
                "partitionValues", Map.of(), "stats", "{\"numRecords\":10}",
                "modificationTime", 1L, "dataChange", true)));
        return new DeltaLakeTableHandle("db", "t", latest());
    }

    @Test
    void onlyTheTargetCarriesLocatorsAndPlanningCleanupKeepsTheCandidates() throws Exception {
        var table = tableWithLogPath();
        var session = new TestingConnectorSession("a-b",
                Map.of("enable_external_scan_task_reuse", "true", "file_split_size", "10"));
        try (var c = connector(); var metadata = c.getMetadata(session)) {
            var provider = c.getWritePlanProvider();
            Assertions.assertTrue(provider.getSyntheticWriteColumns(session, table).isEmpty());
            Assertions.assertEquals(1, metadata.getColumnHandles(session, table).size());
            metadata.validateRowLevelDmlMode(session, table, WriteOperation.DELETE);
            var locator = metadata.getColumnHandles(session, table).get(DeltaLakeDeleteScan.ROW_ID);
            Assertions.assertSame(DeltaLakeDeleteScan.Locator.INSTANCE, locator);
            Assertions.assertFalse(provider.getSyntheticWriteColumns(session, table).get(0).isVisible());
            var state = DeltaLakeStatementScope.deleteScan(session, table, runtime);
            Assertions.assertNotNull(state);
            Assertions.assertThrows(DorisConnectorException.class, state::candidates);
            var scan = c.getScanPlanProvider(table);
            Assertions.assertEquals(ConnectorColumnCategory.SYNTHESIZED,
                    scan.classifyColumn(DeltaLakeDeleteScan.ROW_ID));
            var request = ConnectorScanRequest.builder(table, List.of(locator)).build();
            var ranges = scan.planScan(session, request);
            Assertions.assertEquals(3, ranges.size());
            String path = "dir%20with%20spaces/part%2520.parquet";
            for (var range : ranges) {
                Assertions.assertEquals("deltalake_delete", range.getTableFormatType());
                var format = new TTableFormatFileDesc();
                range.populateRangeParams(format, new TFileRangeDesc());
                Assertions.assertEquals(path, format.getDeltalakeParams().getOriginalFilePath());
            }
            Assertions.assertFalse(state.hasAdditionalRead());
            var source = ConnectorScanRequest.builder(table, List.of()).build();
            var sourceRanges = scan.planScan(session, source);
            Assertions.assertTrue(state.hasAdditionalRead());
            Assertions.assertEquals("deltalake", sourceRanges.get(0).getTableFormatType());
            Assertions.assertSame(sourceRanges, scan.planScan(session, source));
            Assertions.assertEquals("deltalake_delete", scan.planScan(session, request).get(0).getTableFormatType());
            session.getStatementScope().endPlanning();
            Assertions.assertEquals(1, state.candidates().size());
            var file = state.candidates().get(path);
            Assertions.assertEquals(10, file.getNumRecords());
            Assertions.assertEquals(25, file.getFileSize());
            Assertions.assertEquals(ranges.get(0).getPath().orElseThrow(), file.getPhysicalFilePath());
            Assertions.assertNull(DeltaLakeStatementScope.deleteScan(session, table.withTimeTravel(true), runtime));
            Assertions.assertNull(DeltaLakeStatementScope.deleteScan(new TestingConnectorSession("c-d"), table,
                    runtime));
        }
    }

    @Test
    void keepsTheOldVectorOffsetPhysicalRowRangeAndNullPartition() throws Exception {
        table = warehouse.resolve("db/t");
        location = table.toUri().toString();
        DeltaKernelCompat.createTable(runtime.engine, location, DATA.add("p", StringType.STRING),
                DataLayoutSpec.partitioned(List.of(new Column("p"))),
                Map.of("delta.enableDeletionVectors", "true", "delta.enableRowTracking", "true"), null);
        var vector = Map.of("storageType", "u", "pathOrInlineDv", "2RR=M^:7.0Y&r)@lC-O@",
                "offset", 40, "sizeInBytes", 36, "cardinality", 2);
        log(1, Map.of("add", Map.of("path", "data.parquet", "size", 30, "modificationTime", 1L,
                        "dataChange", true, "partitionValues", Collections.singletonMap("p", null),
                        "deletionVector", vector, "baseRowId", 100, "defaultRowCommitVersion", 1,
                        "stats", "{\"numRecords\":10,\"tightBounds\":false}")),
                Map.of("domainMetadata", Map.of("domain", "delta.rowTracking", "removed", false,
                        "configuration", "{\"rowIdHighWaterMark\":109}")));
        var session = new TestingConnectorSession("a-b");
        var handle = new DeltaLakeTableHandle("db", "t", latest());
        try (var c = connector(); var metadata = c.getMetadata(session)) {
            metadata.validateRowLevelDmlMode(session, handle, WriteOperation.DELETE);
            c.getScanPlanProvider(handle).planScan(session, ConnectorScanRequest.builder(handle,
                    List.of(DeltaLakeDeleteScan.Locator.INSTANCE)).build());
            var scan = DeltaLakeStatementScope.deleteScan(session, handle, runtime);
            var file = scan.candidates().get("data.parquet");
            Assertions.assertEquals(10, file.getNumRecords());
            Assertions.assertEquals(100, file.getBaseRowId());
            Assertions.assertEquals(1, file.getDefaultRowCommitVersion());
            Assertions.assertEquals(List.of(""), file.getPartitionValues());
            Assertions.assertEquals(List.of(true), file.getPartitionNullMask());
            Assertions.assertEquals(40, file.getExistingDeletionVector().getOffset());
            Assertions.assertEquals(2, file.getExistingDeletionVector().getCardinality());
            Assertions.assertTrue(file.getExistingDeletionVector().getPath().endsWith(
                    "deletion_vector_082f9e5a-d2cf-4fb8-bd54-dfb442c1fca5.bin"));
        }
    }

    @ParameterizedTest
    @EnumSource(value = WriteOperation.class, names = {"DELETE", "UPDATE", "MERGE"})
    void onlyChangesThatCanWritePostimagesNeedStableIds(WriteOperation operation) throws Exception {
        table = warehouse.resolve("db/t");
        location = table.toUri().toString();
        DeltaKernelCompat.createTable(runtime.engine, location, DATA, DataLayoutSpec.noDataLayout(),
                Map.of("delta.enableRowTracking", "true"), null);
        long baseId = 1L << 40;
        log(1, Map.of("add", Map.of("path", "data.parquet", "size", 25, "modificationTime", 1L,
                        "dataChange", true, "partitionValues", Map.of(), "baseRowId", baseId,
                        "defaultRowCommitVersion", 1L, "stats", "{\"numRecords\":10}")),
                Map.of("domainMetadata", Map.of("domain", "delta.rowTracking", "removed", false,
                        "configuration", "{\"rowIdHighWaterMark\":" + (baseId + 9) + "}")));
        var session = new TestingConnectorSession("a-b", Map.of("file_split_size", "10"));
        var base = latest();
        var handle = new DeltaLakeTableHandle("db", "t", base);
        var scan = DeltaLakeStatementScope.beginRowChange(session, handle, runtime, base, operation);
        try (var c = connector()) {
            boolean tracked = operation != WriteOperation.DELETE;
            var locator = c.getWritePlanProvider().getSyntheticWriteColumns(session, handle).get(0);
            Assertions.assertEquals(tracked ? List.of("file_path", "row_position", "row_id")
                    : List.of("file_path", "row_position"), locator.getType().getFieldNames());
            var provider = c.getScanPlanProvider(handle);
            var ranges = provider.planScan(session, ConnectorScanRequest.builder(handle,
                    List.of(DeltaLakeDeleteScan.Locator.INSTANCE)).build());
            Assertions.assertEquals(3, ranges.size());
            for (var split : ranges) {
                var format = new TTableFormatFileDesc();
                split.populateRangeParams(format, new TFileRangeDesc());
                var file = format.getDeltalakeParams();
                Assertions.assertEquals(tracked ? "deltalake_merge" : "deltalake_delete",
                        split.getTableFormatType());
                Assertions.assertEquals(tracked, file.isSetBaseRowId());
                Assertions.assertEquals(tracked, file.isSetMaterializedRowIdColumnName());
                if (tracked) {
                    Assertions.assertEquals(baseId, file.getBaseRowId());
                    String name = base.getTableProperties().get("delta.rowTracking.materializedRowIdColumnName");
                    Assertions.assertEquals(name, file.getMaterializedRowIdColumnName());
                }
            }
            Assertions.assertEquals(1, scan.candidates().size());
            var source = provider.planScan(session, ConnectorScanRequest.builder(handle, List.of()).build());
            Assertions.assertEquals("deltalake", source.get(0).getTableFormatType());
            Assertions.assertTrue(scan.hasAdditionalRead());
            var other = tracked ? WriteOperation.DELETE : WriteOperation.UPDATE;
            Assertions.assertThrows(DorisConnectorException.class, () ->
                    DeltaLakeStatementScope.beginRowChange(session, handle, runtime, base, other));
        }
    }

    @ParameterizedTest
    @EnumSource(value = WriteOperation.class, names = {"UPDATE", "MERGE"})
    void trackedChangesCannotUseAnUnassignedRowRange(WriteOperation operation) throws Exception {
        table = warehouse.resolve("db/t");
        location = table.toUri().toString();
        DeltaKernelCompat.createTable(runtime.engine, location, DATA, DataLayoutSpec.noDataLayout(),
                Map.of("delta.enableRowTracking", "true"), null);
        log(1, Map.of("add", Map.of("path", "missing.parquet", "size", 10, "partitionValues", Map.of(),
                "modificationTime", 1L, "dataChange", true, "stats", "{\"numRecords\":1}")));
        var session = new TestingConnectorSession("a-b");
        var base = latest();
        var handle = new DeltaLakeTableHandle("db", "t", base);
        var scan = DeltaLakeStatementScope.beginRowChange(session, handle, runtime, base, operation);
        Assertions.assertThrows(DorisConnectorException.class, () -> scan.candidates(false));
        if (operation == WriteOperation.MERGE) {
            Assertions.assertEquals(Map.of(), scan.candidates(true));
        } else {
            Assertions.assertThrows(DorisConnectorException.class, () -> scan.candidates(true));
        }
        try (var c = connector()) {
            var request = ConnectorScanRequest.builder(handle, List.of(DeltaLakeDeleteScan.Locator.INSTANCE)).build();
            var error = Assertions.assertThrows(DorisConnectorException.class,
                    () -> c.getScanPlanProvider(handle).planScan(session, request));
            Assertions.assertTrue(error.getMessage().contains("missing.parquet"), error.getMessage());
            Assertions.assertThrows(DorisConnectorException.class, scan::candidates);
            Assertions.assertThrows(DorisConnectorException.class, () -> scan.candidates(true));
        }
    }

    @Test
    void emptyScanIsDistinctFromAnUnboundOrInvalidTarget() throws Exception {
        var table = tableWithLogPath();
        var session = new TestingConnectorSession("a-b");
        var scanRequest = ConnectorScanRequest.builder(table, List.of(DeltaLakeDeleteScan.Locator.INSTANCE));
        try (var c = connector(); var metadata = c.getMetadata(session)) {
            var scan = c.getScanPlanProvider(table);
            Assertions.assertThrows(DorisConnectorException.class, () -> scan.planScan(session, scanRequest.build()));
            metadata.validateRowLevelDmlMode(session, table, WriteOperation.DELETE);
            Assertions.assertThrows(DorisConnectorException.class, () -> scan.streamSplits(session, scanRequest.build()));
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> scan.planScan(session, scanRequest.countPushdown(true).build()));
            Assertions.assertTrue(scan.planScan(session, scanRequest.countPushdown(false)
                    .partitionsPrunedToEmpty(true).build()).isEmpty());
            var target = DeltaLakeStatementScope.deleteScan(session, table, runtime);
            Assertions.assertTrue(target.candidates().isEmpty());
            Assertions.assertEquals(1, scan.planScan(session,
                    scanRequest.partitionsPrunedToEmpty(false).build()).size());
            Assertions.assertEquals(1, target.candidates().size());
            var file = target.candidates().values().iterator().next();
            var conflicting = Map.of(file.getOriginalFilePath(), file.deepCopy().setFileSize(file.getFileSize() + 1));
            Assertions.assertThrows(DorisConnectorException.class, () -> target.complete(conflicting, null));
            Assertions.assertEquals(25, target.candidates().get(file.getOriginalFilePath()).getFileSize());
            for (var invalid : List.of(table.asSystemTable(DeltaLakeTableKind.FILES), table.withTimeTravel(true))) {
                Assertions.assertThrows(DorisConnectorException.class,
                        () -> metadata.validateRowLevelDmlMode(session, invalid, WriteOperation.DELETE));
            }
        }
    }

    @Test
    void appendOnlyFailsEvenOnEmptyTables() throws Exception {
        table = warehouse.resolve("db/t");
        location = table.toUri().toString();
        DeltaKernelCompat.createTable(runtime.engine, location, DATA, DataLayoutSpec.noDataLayout(),
                Map.of("delta.appendOnly", "true"), null);
        var session = new TestingConnectorSession("a-b");
        var handle = new DeltaLakeTableHandle("db", "t", latest());
        try (var c = connector(); var metadata = c.getMetadata(session)) {
            var error = Assertions.assertThrows(DorisConnectorException.class,
                    () -> metadata.validateRowLevelDmlMode(session, handle, WriteOperation.DELETE));
            Assertions.assertTrue(error.getMessage().contains("appendOnly"), error.getMessage());
        }
    }

    @Test
    void neverDeleteFromAPhysicalColumnNamedLikeTheLocator() {
        var schema = new StructType().add(DeltaLakeDeleteScan.ROW_ID, IntegerType.INTEGER);
        DeltaKernelCompat.createTable(runtime.engine, location, schema, DataLayoutSpec.noDataLayout(), Map.of(), null);
        var error = Assertions.assertThrows(DorisConnectorException.class, () ->
                DeltaKernelCompat.validateRowChange(latest(), DeltaLakeCatalogType.FILESYSTEM,
                        WriteOperation.DELETE));
        Assertions.assertTrue(error.getMessage().contains("row locator"));
    }
}
