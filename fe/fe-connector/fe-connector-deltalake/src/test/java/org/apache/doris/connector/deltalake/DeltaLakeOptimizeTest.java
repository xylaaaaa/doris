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

import org.apache.doris.connector.cache.CatalogMetaCache;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.procedure.ConnectorProcedureResult;
import org.apache.doris.connector.spi.procedure.ConnectorRewriteClusteringSpec;
import org.apache.doris.connector.spi.procedure.ConnectorRewriteGroup;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison.Operator;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.pushdown.ConnectorPredicate;
import org.apache.doris.thrift.TDeltaLakeCommitData;

import com.fasterxml.jackson.databind.JsonNode;
import io.delta.kernel.Snapshot;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.internal.deletionvectors.Base85Codec;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

class DeltaLakeOptimizeTest extends DeltaLakeWriteTestBase {

    private static final StructType PART_SCHEMA = new StructType()
            .add("id", IntegerType.INTEGER)
            .add("pt", StringType.STRING);

    private Snapshot setupOptimizeTable(StructType schema, DataLayoutSpec layout, Map<String, String> properties) {
        table = warehouse.resolve("db/t");
        location = new org.apache.hadoop.fs.Path("file", null, table.toAbsolutePath().toString()).toString();
        DeltaKernelCompat.createTable(runtime.engine, location, schema, layout, properties, null);
        return latest();
    }

    private DeltaLakeProcedureOps newOps() {
        var props = DeltaLakeCatalogProperties.of(Map.of("warehouse", warehouse.toString()));
        return new DeltaLakeProcedureOps(runtime, props, null);
    }

    private static TestingConnectorSession newSession(String queryId) {
        return new TestingConnectorSession(queryId) {
            @Override
            public long allocateTransactionId() {
                return 1L;
            }
        };
    }

    private Map<String, Object> addFileEntry(String path, long size, Map<String, String> partitions,
            long numRecords, Long baseRowId, Long defaultCommitVersion) throws Exception {
        Path disk = table.resolve(path);
        Files.createDirectories(disk.getParent());
        if (!Files.exists(disk)) {
            Files.write(disk, new byte[(int) Math.min(size, 64L)]);
        }
        Map<String, Object> entry = new HashMap<>();
        entry.put("path", path);
        entry.put("size", size);
        entry.put("partitionValues", partitions);
        entry.put("dataChange", true);
        entry.put("modificationTime", 1_700_000_000_000L);
        entry.put("stats", "{\"numRecords\":" + numRecords + ",\"tightBounds\":true}");
        if (baseRowId != null) {
            entry.put("baseRowId", baseRowId);
        }
        if (defaultCommitVersion != null) {
            entry.put("defaultRowCommitVersion", defaultCommitVersion);
        }
        return entry;
    }

    @Test
    void plansBinPackGroupsSkipsLoneNoDvSmallFileAndRewritesSingleHighDvFile() throws Exception {
        setupOptimizeTable(PART_SCHEMA, DataLayoutSpec.partitioned(List.of(new Column("pt"))),
                Map.of("delta.enableDeletionVectors", "true"));

        // Partition p1: two 10 MiB small files -> packed into 1 group (20 MiB).
        // Partition p2: one lone 10 MiB small file without DV -> skipped (idempotent!).
        // Partition p3: one 140 MiB large file with 10% DV (> 5%) -> selected as 1 single-file DV purge group!
        // Partition p4: one 140 MiB large file with 2% DV (<= 5%) -> skipped!
        long tenMb = 10L << 20;
        long largeMb = 140L << 20;
        var p1a = addFileEntry("pt=p1/f1.parquet", tenMb, Map.of("pt", "p1"), 100L, null, null);
        var p1b = addFileEntry("pt=p1/f2.parquet", tenMb, Map.of("pt", "p1"), 150L, null, null);
        var p2Lone = addFileEntry("pt=p2/f3.parquet", tenMb, Map.of("pt", "p2"), 80L, null, null);
        var p3HighDv = addFileEntry("pt=p3/f4.parquet", largeMb, Map.of("pt", "p3"), 1000L, null, null);
        p3HighDv.put("deletionVector", Map.of("storageType", "u",
                "pathOrInlineDv", Base85Codec.encodeUUID(UUID.randomUUID()),
                "offset", 1, "sizeInBytes", 12, "cardinality", 100));
        var p4LowDv = addFileEntry("pt=p4/f5.parquet", largeMb, Map.of("pt", "p4"), 1000L, null, null);
        p4LowDv.put("deletionVector", Map.of("storageType", "u",
                "pathOrInlineDv", Base85Codec.encodeUUID(UUID.randomUUID()),
                "offset", 1, "sizeInBytes", 12, "cardinality", 20));

        log(1, Map.of("add", p1a), Map.of("add", p1b), Map.of("add", p2Lone),
                Map.of("add", p3HighDv), Map.of("add", p4LowDv));

        var ops = newOps();
        var handle = new DeltaLakeTableHandle("db", "t", latest());

        // Dry run returns 2 preview rows (p1 2-file bin + p3 1-file high-DV bin).
        var drySession = new TestingConnectorSession("dry-1");
        List<ConnectorRewriteGroup> dryGroups = ops.planRewrite(
                drySession, handle, "optimize", Map.of("dry_run", "true"), null, List.of());
        Assertions.assertTrue(dryGroups.isEmpty());
        ConnectorProcedureResult preview = ops.buildSessionRewriteResult(
                drySession, handle, "optimize", null, null).orElseThrow();
        Assertions.assertEquals(6, preview.getResultSchema().size());
        Assertions.assertEquals(2, preview.getRows().size());
        Assertions.assertEquals(List.of("group-0", "{pt=p1}", "BIN_PACK", "2",
                Long.toString(2 * tenMb), "0"), preview.getRows().get(0));
        Assertions.assertEquals(List.of("group-1", "{pt=p3}", "BIN_PACK", "1",
                Long.toString(largeMb), "1"), preview.getRows().get(1));

        // WHERE predicate on partition column scopes strictly to pt = 'p3'; non-partition WHERE fails closed.
        var whereP3 = new ConnectorPredicate(new ConnectorComparison(Operator.EQ,
                new ConnectorColumnRef("pt", ConnectorType.of("STRING")),
                ConnectorLiteral.ofString("p3")));
        var scopedSession = new TestingConnectorSession("scoped-1");
        List<ConnectorRewriteGroup> scopedGroups = ops.planRewrite(
                scopedSession, handle, "optimize", Map.of(), whereP3, List.of());
        Assertions.assertEquals(1, scopedGroups.size());
        Assertions.assertEquals(Set.of("pt=p3/f4.parquet"), scopedGroups.get(0).getDataFilePaths());

        var badDataWhere = new ConnectorPredicate(new ConnectorComparison(Operator.EQ,
                new ConnectorColumnRef("id", ConnectorType.of("INT")),
                ConnectorLiteral.ofInt(1)));
        Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                () -> ops.planRewrite(new TestingConnectorSession("bad-where"), handle, "optimize",
                        Map.of(), badDataWhere, List.of()))
                .getMessage().contains("partition columns"));
    }

    @Test
    void commitsAtomicMultiGroupOptimizeOnAppendOnlyRowTrackingCdfTableAndRebasesAcrossConcurrentInsert()
            throws Exception {
        setupOptimizeTable(PART_SCHEMA, DataLayoutSpec.partitioned(List.of(new Column("pt"))),
                Map.of("delta.appendOnly", "true",
                        "delta.enableChangeDataFeed", "true",
                        "delta.enableDeletionVectors", "true",
                        "delta.enableRowTracking", "true"));

        var f1 = addFileEntry("pt=p1/f1.parquet", 1024L, Map.of("pt", "p1"), 3L, 0L, 1L);
        f1.put("deletionVector", Map.of("storageType", "u",
                "pathOrInlineDv", Base85Codec.encodeUUID(UUID.randomUUID()),
                "offset", 1, "sizeInBytes", 8, "cardinality", 1));
        var f2 = addFileEntry("pt=p1/f2.parquet", 1024L, Map.of("pt", "p1"), 2L, 3L, 1L);
        var f3 = addFileEntry("pt=p2/f3.parquet", 1024L, Map.of("pt", "p2"), 4L, 5L, 1L);
        var f4 = addFileEntry("pt=p2/f4.parquet", 1024L, Map.of("pt", "p2"), 5L, 9L, 1L);
        log(1, Map.of("add", f1), Map.of("add", f2), Map.of("add", f3), Map.of("add", f4),
                Map.of("domainMetadata", Map.of("domain", "delta.rowTracking",
                        "configuration", "{\"rowIdHighWaterMark\":13}", "removed", false)));

        var ops = newOps();
        var meta = new DeltaLakeConnectorMetadata(runtime,
                DeltaLakeCatalogProperties.of(Map.of("warehouse", warehouse.toString())),
                null, null, null, CatalogMetaCache.managed(0L, "deltalake", Map.of()));
        var session = newSession("11-22");
        var handle = new DeltaLakeTableHandle("db", "t", latest());

        List<ConnectorRewriteGroup> groups = ops.planRewrite(session, handle, "optimize", Map.of(), null, List.of());
        Assertions.assertEquals(2, groups.size());
        Assertions.assertTrue(groups.get(0).isIncludeSyntheticPassthrough());

        DeltaLakeConnectorTransaction tx = (DeltaLakeConnectorTransaction) meta.beginTransaction(session);
        Assertions.assertTrue(tx.isOptimize());
        Assertions.assertTrue(tx.optimizeRowTracking());

        // Simulate a concurrent INSERT landing at v2 AFTER planRewrite & beginTransaction!
        var concurrentInsert = addFileEntry("pt=p3/concurrent.parquet", 2048L, Map.of("pt", "p3"), 10L, 14L, 2L);
        log(2, Map.of("add", concurrentInsert),
                Map.of("domainMetadata", Map.of("domain", "delta.rowTracking",
                        "configuration", "{\"rowIdHighWaterMark\":23}", "removed", false)));

        // Group 0 ("a1-b1") writes 4 surviving rows (3 - 1 + 2 = 4) for pt=p1;
        // Group 1 ("a2-b2") writes 9 surviving rows (4 + 5 = 9) for pt=p2.
        var storage = runtime.writeStorage(handle.reference());
        var writeSchema = DeltaLakeWriteSchema.from(tx.pinnedSnapshot());
        tx.registerOptimizeGroupExecution("group-0", "a1-b1", writeSchema, storage);
        tx.registerOptimizeGroupExecution("group-1", "a2-b2", writeSchema, storage);

        TDeltaLakeCommitData out0 = data("pt=p1/" + name("a1-b1", 0), List.of("p1")).setRowCount(4);
        TDeltaLakeCommitData out1 = data("pt=p2/" + name("a2-b2", 1), List.of("p2")).setRowCount(9);
        tx.addCommitData(serialize(out0));
        tx.addCommitData(serialize(out1));

        Set<String> unionSources = new LinkedHashSet<>();
        groups.forEach(g -> unionSources.addAll(g.getDataFilePaths()));
        tx.registerRewriteSourceFiles(unionSources);
        tx.commit();

        Assertions.assertEquals(2, tx.getRewriteAddedDataFilesCount());
        var rendered = ops.buildSessionRewriteResult(session, handle, "optimize", null, tx).orElseThrow();
        List<String> row = rendered.getRows().get(0);
        // (path, added=2, removed=4, bytes_added, bytes_removed=4096, partitions=2, z_cubes=0, dvs=1, del_rows=1)
        Assertions.assertEquals("2", row.get(1));
        Assertions.assertEquals("4", row.get(2));
        Assertions.assertEquals("4096", row.get(4));
        Assertions.assertEquals("2", row.get(5));
        Assertions.assertEquals("0", row.get(6));
        Assertions.assertEquals("1", row.get(7));
        Assertions.assertEquals("1", row.get(8));

        // Verify v3 rebased cleanly on top of v2!
        Snapshot committed = latest();
        Assertions.assertEquals(3L, committed.getVersion());
        JsonNode commitInfo = actions(3, "commitInfo").get(0);
        Assertions.assertEquals("OPTIMIZE", commitInfo.path("operation").asText());
        Assertions.assertEquals("true", commitInfo.path("tags").path("delta.rowTracking.preserved").asText());
        for (JsonNode addNode : actions(3, "add")) {
            Assertions.assertFalse(addNode.path("dataChange").asBoolean());
        }
        for (JsonNode remNode : actions(3, "remove")) {
            Assertions.assertFalse(remNode.path("dataChange").asBoolean());
        }
        Assertions.assertTrue(actions(3, "cdc").isEmpty());
    }

    @Test
    void abortsAndCleansOutputFilesOnRowCountMismatchOrConcurrentSourceRemoval() throws Exception {
        setupOptimizeTable(DATA, DataLayoutSpec.noDataLayout(), Map.of());
        var f1 = addFileEntry("f1.parquet", 512L, Map.of(), 5L, null, null);
        var f2 = addFileEntry("f2.parquet", 512L, Map.of(), 7L, null, null);
        log(1, Map.of("add", f1), Map.of("add", f2));

        var ops = newOps();
        var meta = new DeltaLakeConnectorMetadata(runtime,
                DeltaLakeCatalogProperties.of(Map.of("warehouse", warehouse.toString())),
                null, null, null, CatalogMetaCache.managed(0L, "deltalake", Map.of()));

        // Case 1: Surviving row count conservation failure cleans up written Parquet file without committing.
        var s1 = newSession("21-22");
        var h1 = new DeltaLakeTableHandle("db", "t", latest());
        var g1 = ops.planRewrite(s1, h1, "optimize", Map.of(), null, List.of());
        Assertions.assertEquals(1, g1.size());
        DeltaLakeConnectorTransaction tx1 = (DeltaLakeConnectorTransaction) meta.beginTransaction(s1);
        tx1.registerOptimizeGroupExecution("group-0", "b1-b2",
                DeltaLakeWriteSchema.from(tx1.pinnedSnapshot()), runtime.writeStorage(h1.reference()));
        String badRel = name("b1-b2", 0);
        tx1.addCommitData(serialize(data(badRel, List.of()).setRowCount(11))); // expected 5 + 7 = 12!
        tx1.registerRewriteSourceFiles(g1.get(0).getDataFilePaths());
        Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class, tx1::commit)
                .getMessage().contains("row count conservation mismatch"));
        Assertions.assertFalse(Files.exists(table.resolve(badRel)));
        Assertions.assertEquals(1L, latest().getVersion());

        // Case 2: Concurrent commit removing f1 causes OCC conflict abort and cleans up written Parquet file.
        var s2 = newSession("31-32");
        var h2 = new DeltaLakeTableHandle("db", "t", latest());
        var g2 = ops.planRewrite(s2, h2, "optimize", Map.of(), null, List.of());
        DeltaLakeConnectorTransaction tx2 = (DeltaLakeConnectorTransaction) meta.beginTransaction(s2);
        tx2.registerOptimizeGroupExecution("group-0", "c1-c2",
                DeltaLakeWriteSchema.from(tx2.pinnedSnapshot()), runtime.writeStorage(h2.reference()));
        String conflictRel = name("c1-c2", 0);
        tx2.addCommitData(serialize(data(conflictRel, List.of()).setRowCount(12)));
        tx2.registerRewriteSourceFiles(g2.get(0).getDataFilePaths());

        // Concurrent DELETE removes f1 at v2 before tx2 commits!
        log(2, Map.of("remove", Map.of("path", "f1.parquet", "size", 512L, "partitionValues", Map.of(),
                "dataChange", true, "deletionTimestamp", 1_700_000_001_000L)));
        Assertions.assertThrows(DorisConnectorException.class, tx2::commit);
        Assertions.assertFalse(Files.exists(table.resolve(conflictRel)));
        Assertions.assertEquals(2L, latest().getVersion());
    }

    @Test
    void schemaMetadataIdentityMatchesWriteBindingAndOptimizesNullPartitions() throws Exception {
        setupOptimizeTable(PART_SCHEMA, DataLayoutSpec.partitioned(List.of(new Column("pt"))), Map.of());
        Map<String, String> nullPart = new HashMap<>();
        nullPart.put("pt", null);
        var f1 = addFileEntry("pt=__HIVE_DEFAULT_PARTITION__/f1.parquet", 1024L, nullPart, 4L, null, null);
        var f2 = addFileEntry("pt=__HIVE_DEFAULT_PARTITION__/f2.parquet", 1024L, nullPart, 6L, null, null);
        log(1, Map.of("add", f1), Map.of("add", f2));

        var props = DeltaLakeCatalogProperties.of(Map.of("warehouse", warehouse.toString()));
        var metaCache = CatalogMetaCache.managed(0L, "deltalake", Map.of());
        var meta = new DeltaLakeConnectorMetadata(runtime, props, null, null, null, metaCache);
        var writer = new DeltaLakeWritePlanProvider(runtime, metaCache);
        var session = newSession("41-42");
        var handle = new DeltaLakeTableHandle("db", "t", latest());

        var schema = meta.getTableSchema(session, handle);
        String schemaIdentity = schema.getWriteMetadataIdentity();
        Assertions.assertNotNull(schemaIdentity);
        Assertions.assertEquals(writer.getWriteMetadataIdentity(session, handle), schemaIdentity);
        DeltaLakeWritePlanProvider.verifyBinding(handle, latest(), schemaIdentity);
        DeltaLakeWritePlanProvider.verifyOptimizeBinding(handle, latest(), schemaIdentity);

        // Data-only v2 commit keeps the same write fingerprint so cached v1 schema identity remains valid.
        var f3 = addFileEntry("pt=__HIVE_DEFAULT_PARTITION__/f3.parquet", 1024L, nullPart, 5L, null, null);
        log(2, Map.of("add", f3));
        var h2 = new DeltaLakeTableHandle("db", "t", latest());
        DeltaLakeWritePlanProvider.verifyOptimizeBinding(h2, latest(), schemaIdentity);
        Assertions.assertThrows(DorisConnectorException.class,
                () -> DeltaLakeWritePlanProvider.verifyOptimizeBinding(h2, latest(), null));

        // Plan OPTIMIZE over NULL partition values without NPE.
        var ops = newOps();
        var groups = ops.planRewrite(session, h2, "optimize", Map.of(), null, List.of());
        Assertions.assertEquals(1, groups.size());
        Assertions.assertEquals(3, groups.get(0).getDataFilePaths().size());
    }

    @Test
    void validatesZOrderColumnConstraintsAndPlansPerPartitionQuantileSplitsAndWriterBuckets() throws Exception {
        StructType zorderSchema = new StructType()
                .add("x", IntegerType.INTEGER)
                .add("y", DoubleType.DOUBLE)
                .add("tag", StringType.STRING)
                .add("amount", new DecimalType(10, 2))
                .add("unindexed", IntegerType.INTEGER)
                .add("raw_bytes", BinaryType.BINARY)
                .add("items", new ArrayType(IntegerType.INTEGER, true))
                .add("pt", StringType.STRING);

        setupOptimizeTable(zorderSchema, DataLayoutSpec.partitioned(List.of(new Column("pt"))),
                Map.of("delta.dataSkippingNumIndexedCols", "4"));

        long eightyMb = 80L << 20;
        var p1f1 = addFileEntry("pt=p1/f1.parquet", eightyMb, Map.of("pt", "p1"), 100L, null, null);
        p1f1.put("stats", "{\"numRecords\":100,"
                + "\"minValues\":{\"x\":1,\"y\":-10.5,\"tag\":\"alpha\",\"amount\":\"1.25\"},"
                + "\"maxValues\":{\"x\":50,\"y\":0.0,\"tag\":\"gamma\",\"amount\":\"99.50\"}}");
        var p1f2 = addFileEntry("pt=p1/f2.parquet", eightyMb, Map.of("pt", "p1"), 100L, null, null);
        p1f2.put("stats", "{\"numRecords\":100,"
                + "\"minValues\":{\"x\":51,\"y\":0.5,\"tag\":\" kappa\",\"amount\":\"100.00\"},"
                + "\"maxValues\":{\"x\":200,\"y\":42.25,\"tag\":\"omega\",\"amount\":\"500.75\"}}");
        var p2f1 = addFileEntry("pt=p2/f3.parquet", 20L << 20, Map.of("pt", "p2"), 50L, null, null);
        p2f1.put("stats", "{\"numRecords\":50,"
                + "\"minValues\":{\"x\":1000,\"y\":1.0,\"tag\":\"z1\",\"amount\":\"10.00\"},"
                + "\"maxValues\":{\"x\":2000,\"y\":2.0,\"tag\":\"z9\",\"amount\":\"20.00\"}}");
        log(1, Map.of("add", p1f1), Map.of("add", p1f2), Map.of("add", p2f1));

        var ops = newOps();
        var handle = new DeltaLakeTableHandle("db", "t", latest());

        // Reject unknown column, partition column, BINARY, ARRAY, column beyond dataSkippingNumIndexedCols, and full=true.
        for (Map<String, String> badArgs : List.of(
                Map.of("zorder_by", "missing_col"),
                Map.of("zorder_by", "pt"),
                Map.of("zorder_by", "raw_bytes"),
                Map.of("zorder_by", "items"),
                Map.of("zorder_by", "unindexed"),
                Map.of("full", "true"),
                Map.of("min_cube_size_bytes", "1048576"))) {
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> ops.planRewrite(new TestingConnectorSession("bad-z"), handle,
                            "optimize", badArgs, null, List.of()),
                    badArgs.toString());
        }

        // Plan ZORDER BY (x, y, tag, amount) with target 100 MiB:
        // - pt=p1 has 160 MiB -> M = ceil(160/100) = 2 writer buckets -> 1 writerSplitKey!
        // - pt=p2 has 20 MiB (even 1 file!) -> included for ZORDER with M = 1 -> 0 writerSplitKeys!
        var session = newSession("41-42");
        List<ConnectorRewriteGroup> groups = ops.planRewrite(
                session, handle, "optimize",
                Map.of("zorder_by", "x, y, tag, amount", "target_file_size_bytes", Long.toString(100L << 20)),
                null, List.of());
        Assertions.assertEquals(2, groups.size());

        ConnectorRewriteClusteringSpec p1Spec = groups.get(0).getClusteringSpec().orElseThrow();
        Assertions.assertEquals(ConnectorRewriteClusteringSpec.Algorithm.ZORDER, p1Spec.getAlgorithm());
        Assertions.assertEquals(4, p1Spec.getColumns().size());
        Assertions.assertFalse(p1Spec.getColumns().get(0).getSplitPoints().isEmpty());
        Assertions.assertEquals(1, p1Spec.getWriterSplitKeys().size());

        ConnectorRewriteClusteringSpec p2Spec = groups.get(1).getClusteringSpec().orElseThrow();
        Assertions.assertTrue(p2Spec.getWriterSplitKeys().isEmpty());

        // Verify Z-order bit interleaving matches BE FunctionRewriteZOrderKey ((2, 1) -> 0x00, 0x00, 0x00, 0x09).
        Assertions.assertTrue(Arrays.equals(new byte[] {0, 0, 0, 9},
                DeltaClusteringSampler.zorderInterleave(new int[] {2, 1})));

        // Commit ZORDER transaction and verify commitInfo records zOrderBy parameter!
        var meta = new DeltaLakeConnectorMetadata(runtime,
                DeltaLakeCatalogProperties.of(Map.of("warehouse", warehouse.toString())),
                null, null, null, CatalogMetaCache.managed(0L, "deltalake", Map.of()));
        DeltaLakeConnectorTransaction tx = (DeltaLakeConnectorTransaction) meta.beginTransaction(session);
        Assertions.assertTrue(tx.optimizeClustered());
        var writeSchema = DeltaLakeWriteSchema.from(tx.pinnedSnapshot());
        var storage = runtime.writeStorage(handle.reference());
        tx.registerOptimizeGroupExecution("group-0", "d1-d2", writeSchema, storage);
        tx.registerOptimizeGroupExecution("group-1", "e1-e2", writeSchema, storage);
        tx.addCommitData(serialize(data("pt=p1/" + name("d1-d2", 0), List.of("p1")).setRowCount(100)));
        tx.addCommitData(serialize(data("pt=p1/" + name("d1-d2", 1), List.of("p1")).setRowCount(100)));
        tx.addCommitData(serialize(data("pt=p2/" + name("e1-e2", 2), List.of("p2")).setRowCount(50)));
        Set<String> unionSources = new LinkedHashSet<>();
        groups.forEach(g -> unionSources.addAll(g.getDataFilePaths()));
        tx.registerRewriteSourceFiles(unionSources);
        tx.commit();

        JsonNode commitInfo = actions(2, "commitInfo").get(0);
        Assertions.assertEquals("OPTIMIZE", commitInfo.path("operation").asText());
        Assertions.assertEquals("[\"x\",\"y\",\"tag\",\"amount\"]",
                commitInfo.path("operationParameters").path("zOrderBy").asText());
    }

    @Test
    void liquidClusteringIncrementalSkipsMatureAndSinglePartialZCubeAndFullReclustersWithLogicalZCubeTags()
            throws Exception {
        StructType lcSchema = new StructType()
                .add("region", StringType.STRING)
                .add("user_id", IntegerType.INTEGER)
                .add("payload", StringType.STRING);

        setupOptimizeTable(lcSchema,
                DataLayoutSpec.clustered(List.of(new Column("region"), new Column("user_id"))),
                Map.of("delta.columnMapping.mode", "name",
                        "delta.enableDeletionVectors", "true",
                        "delta.enableRowTracking", "true"));

        // Verify Hilbert curve 2D step continuity on FE matches BE Skilling encoding:
        // (0,0)->0, (1,0)->1, (1,1)->2, (0,1)->3, (0,2)->4.
        byte[] h0 = DeltaClusteringSampler.hilbertEncode(2, new int[] {0, 0});
        byte[] h1 = DeltaClusteringSampler.hilbertEncode(2, new int[] {1, 0});
        byte[] h2 = DeltaClusteringSampler.hilbertEncode(2, new int[] {1, 1});
        byte[] h3 = DeltaClusteringSampler.hilbertEncode(2, new int[] {0, 1});
        byte[] h4 = DeltaClusteringSampler.hilbertEncode(2, new int[] {0, 2});
        Assertions.assertTrue(Arrays.compareUnsigned(h0, h1) < 0);
        Assertions.assertTrue(Arrays.compareUnsigned(h1, h2) < 0);
        Assertions.assertTrue(Arrays.compareUnsigned(h2, h3) < 0);
        Assertions.assertTrue(Arrays.compareUnsigned(h3, h4) < 0);

        long minCube = 100L << 20;
        String matureCubeId = UUID.randomUUID().toString();
        String partialCubeId = UUID.randomUUID().toString();

        // 1. Mature ZCube (120 MiB >= minCube 100 MiB) with logical ZCUBE_ZORDER_BY ["region","user_id"] -> skipped!
        var matureFile = addFileEntry("aa/mature.parquet", 120L << 20, Map.of(), 500L, 0L, 1L);
        matureFile.put("clusteringProvider", "liquid");
        matureFile.put("tags", Map.of("ZCUBE_ID", matureCubeId,
                "ZCUBE_ZORDER_BY", "[\"region\",\"user_id\"]"));

        // 2. Partial ZCube (30 MiB < minCube 100 MiB) -> merged with new unclustered file!
        var partialFile = addFileEntry("bb/partial.parquet", 30L << 20, Map.of(), 100L, 500L, 1L);
        partialFile.put("clusteringProvider", "liquid");
        partialFile.put("tags", Map.of("ZCUBE_ID", partialCubeId,
                "ZCUBE_ZORDER_BY", "[\"region\",\"user_id\"]"));

        // 3. Unclustered newly appended file (20 MiB).
        var unclusteredFile = addFileEntry("cc/new.parquet", 20L << 20, Map.of(), 80L, 600L, 1L);

        log(1, Map.of("add", matureFile), Map.of("add", partialFile), Map.of("add", unclusteredFile),
                Map.of("domainMetadata", Map.of("domain", "delta.rowTracking",
                        "configuration", "{\"rowIdHighWaterMark\":679}", "removed", false)));

        var ops = newOps();
        var handle = new DeltaLakeTableHandle("db", "t", latest());

        // Reject WHERE and zorder_by on Liquid Clustering tables!
        var badWhere = new ConnectorPredicate(new ConnectorComparison(Operator.EQ,
                new ConnectorColumnRef("region", ConnectorType.of("STRING")),
                ConnectorLiteral.ofString("us")));
        Assertions.assertThrows(DorisConnectorException.class,
                () -> ops.planRewrite(new TestingConnectorSession("lc-where"), handle,
                        "optimize", Map.of(), badWhere, List.of()));
        Assertions.assertThrows(DorisConnectorException.class,
                () -> ops.planRewrite(new TestingConnectorSession("lc-zorder"), handle,
                        "optimize", Map.of("zorder_by", "region"), null, List.of()));

        // Incremental OPTIMIZE selects ONLY partialFile + unclusteredFile (skips matureFile!).
        var sInc = newSession("51-52");
        List<ConnectorRewriteGroup> incGroups = ops.planRewrite(
                sInc, handle, "optimize",
                Map.of("min_cube_size_bytes", Long.toString(minCube)),
                null, List.of());
        Assertions.assertEquals(1, incGroups.size());
        Assertions.assertEquals(Set.of("bb/partial.parquet", "cc/new.parquet"),
                incGroups.get(0).getDataFilePaths());
        Assertions.assertEquals(ConnectorRewriteClusteringSpec.Algorithm.HILBERT,
                incGroups.get(0).getClusteringSpec().orElseThrow().getAlgorithm());

        var meta = new DeltaLakeConnectorMetadata(runtime,
                DeltaLakeCatalogProperties.of(Map.of("warehouse", warehouse.toString())),
                null, null, null, CatalogMetaCache.managed(0L, "deltalake", Map.of()));
        DeltaLakeConnectorTransaction txInc = (DeltaLakeConnectorTransaction) meta.beginTransaction(sInc);
        txInc.registerOptimizeGroupExecution("group-0", "f1-f2",
                DeltaLakeWriteSchema.from(txInc.pinnedSnapshot()), runtime.writeStorage(handle.reference()));
        txInc.addCommitData(serialize(data("dd/" + name("f1-f2", 0), List.of())
                .setFileSize(50L << 20).setRowCount(180)));
        txInc.registerRewriteSourceFiles(incGroups.get(0).getDataFilePaths());
        txInc.commit();

        var incMetrics = ops.buildSessionRewriteResult(sInc, handle, "optimize", null, txInc).orElseThrow();
        // z_cubes_optimized (col 6) == 1!
        Assertions.assertEquals("1", incMetrics.getRows().get(0).get(6));

        // Verify v2 AddFile carries top-level clusteringProvider="liquid", ZCUBE_ID, and logical ZCUBE_ZORDER_BY!
        JsonNode v2Add = actions(2, "add").get(0);
        Assertions.assertFalse(v2Add.path("dataChange").asBoolean());
        Assertions.assertEquals("liquid", v2Add.path("clusteringProvider").asText());
        String newZcubeId = v2Add.path("tags").path("ZCUBE_ID").asText();
        Assertions.assertFalse(newZcubeId.isBlank());
        Assertions.assertEquals("[\"region\",\"user_id\"]",
                v2Add.path("tags").path("ZCUBE_ZORDER_BY").asText());
        JsonNode v2Info = actions(2, "commitInfo").get(0);
        Assertions.assertEquals("[\"region\",\"user_id\"]",
                v2Info.path("operationParameters").path("clusterBy").asText());

        // Immediate second incremental OPTIMIZE is IDEMPOTENT (mature ZCube >= 100 MiB skipped,
        // and the single 50 MiB partial ZCube has 0 new unclustered files & 0 high-DV files -> 0 groups!).
        var handleV2 = new DeltaLakeTableHandle("db", "t", latest());
        var sIdem = newSession("61-62");
        Assertions.assertTrue(ops.planRewrite(
                sIdem, handleV2, "optimize",
                Map.of("min_cube_size_bytes", Long.toString(minCube)),
                null, List.of()).isEmpty());
        var idemRes = ops.buildSessionRewriteResult(sIdem, handleV2, "optimize", null, null).orElseThrow();
        Assertions.assertEquals("0", idemRes.getRows().get(0).get(1));
        Assertions.assertEquals("0", idemRes.getRows().get(0).get(6));

        // OPTIMIZE FULL ("full"="true") selects ALL active files (including mature.parquet + consolidated partial ZCube)!
        var sFull = newSession("71-72");
        List<ConnectorRewriteGroup> fullGroups = ops.planRewrite(
                sFull, handleV2, "optimize",
                Map.of("full", "true", "min_cube_size_bytes", Long.toString(minCube)),
                null, List.of());
        Assertions.assertEquals(1, fullGroups.size());
        Assertions.assertEquals(2, fullGroups.get(0).getDataFileCount());
        Assertions.assertTrue(fullGroups.get(0).getDataFilePaths().contains("aa/mature.parquet"));
    }
}
