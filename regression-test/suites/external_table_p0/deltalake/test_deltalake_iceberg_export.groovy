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

import groovy.json.JsonSlurper

suite("test_deltalake_iceberg_export", "p0,external,deltalake,external_docker") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    def support = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy")).newInstance(delegate)
    support.filesystem("delta_iceberg_export", "m9_export")
    support.withSpark("m9_export") { reference, actions ->
        sql "drop table if exists plain_table"
        sql "create table plain_table (id int)"
        test {
            sql "alter table plain_table execute export_iceberg()"
            exception "requires icebergCompatV2 or icebergCompatV3"
        }
        sql "drop table if exists shared_data"
        sql """create table shared_data (id int, payload string, p string) partition by list(p) ()
               properties ('delta.columnMapping.mode'='name', 'delta.enableIcebergCompatV2'='true')"""
        sql "insert into shared_data values (1, 'first', 'a'), (2, 'second', 'b')"
        sql "alter table shared_data rename column payload new_payload"
        String source = "delta.`${support.warehouse}/m9_export/shared_data`"
        def version = { sql('select max(version) from `shared_data$history`')[0][0].toString() }
        def read = { path ->
            String json = reference("select value from text.`${path}`").collect { it[0] }.join('\n')
            new JsonSlurper().parseText(json)
        }
        def export = {
            String before = version()
            def result = sql("alter table shared_data execute export_iceberg()")
            assertEquals(1, result.size())
            assertEquals(before, result[0][0].toString())
            assertEquals(before, version())
            String path = result[0][2]
            assertTrue(path.contains("/shared_data/_delta_log/_iceberg/${before}-"))
            def metadata = read(path)
            assertEquals(2, metadata['format-version'])
            assertEquals('false', metadata.properties['gc.enabled'])
            assertEquals(before, metadata.properties['delta.source.version'])
            assertEquals(['id', 'new_payload', 'p'], metadata.schemas[0].fields.collect { it.name })
            assertEquals(['p'], metadata['partition-specs'][0].fields.collect { it.name })
            assertEquals(result[0][1].toString(), metadata.snapshots[0].summary['total-data-files'])
            return [path, metadata]
        }
        def first = export()
        assertEquals('2', first[1].snapshots[0].summary['total-records'])
        sql "insert into shared_data values (3, 'third', 'a')"
        def second = export()
        assertTrue(first[0] != second[0])
        assertEquals('3', second[1].snapshots[0].summary['total-records'])
        assertEquals(first[1], read(first[0]))
        assertSparkDorisResultEquals(reference("select id, new_payload, p from ${source} order by id"),
                sql("select id, new_payload, p from shared_data order by id"))

        // Updated rows keep their source IDs. Deleted positions still belong to the original file.
        sql "drop table if exists tracked_export"
        sql """create table tracked_export (id int, label string)
               properties ('delta.columnMapping.mode'='id', 'delta.enableIcebergCompatV3'='true',
                           'delta.enableDeletionVectors'='true')"""
        sql "insert into tracked_export values (1, 'a'), (2, 'b'), (3, 'c')"
        sql "insert into tracked_export values (4, 'd'), (5, 'e')"
        sql "update tracked_export set label='changed' where id=2"
        sql "delete from tracked_export where id=4"
        def tracking = (1L..4L).collectMany { versionNumber ->
            actions("tracked_export", versionNumber).findAll { it.domainMetadata?.domain == "delta.rowTracking" }
        }
        assertFalse(tracking.isEmpty())
        long high = new JsonSlurper().parseText(tracking.last().domainMetadata.configuration).rowIdHighWaterMark
        def result = sql("alter table tracked_export execute export_iceberg()")
        assertEquals('4', result[0][0].toString())
        def metadata = read(result[0][2])
        assertEquals(3, metadata['format-version'])
        assertEquals(high + 1L, metadata['next-row-id'] as long)
        assertEquals('4', metadata.properties['delta.source.version'])
        assertTrue((metadata.snapshots[0].summary['total-position-deletes'] as long) > 0)
        String tracked = "delta.`${support.warehouse}/m9_export/tracked_export`"
        assertSparkDorisResultEquals(reference("select id, label from ${tracked} order by id"),
                sql("select id, label from tracked_export order by id"))
    }
}
