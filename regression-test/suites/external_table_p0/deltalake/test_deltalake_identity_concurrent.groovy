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

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

suite("test_deltalake_identity_concurrent", "p0,external,deltalake,external_docker") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    def support = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy")).newInstance(delegate)
    String db = "m8_identity_conflicts"
    String name = "identity_race"
    String location = "${support.warehouse}/${db}/${name}"
    String source = "delta.`${location}`"
    String target = "delta_sequence_race.${db}.${name}"
    support.filesystem("delta_sequence_seed", db)
    sql "drop table if exists ${name}"
    sql """create table ${name} (id bigint generated always as identity
            (start with 100 increment by 5), payload int)"""
    support.withInventory { inventory ->
        support.withSpark(db) { reference, actions ->
            support.withGlue("delta_sequence_race", db, support.warehouse, [name]) { callback ->
                def original = inventory(location)
                def ready = new CountDownLatch(1)
                def resume = new CountDownLatch(1)
                callback.set({ table ->
                    // Block the next registration check after the BE has closed its first data
                    // file. The two engines must actually overlap on the same generation.
                    if (table.Name == name && ready.count && !(inventory(location, true) - original).isEmpty()) {
                        ready.countDown()
                        if (!resume.await(60, TimeUnit.SECONDS)) {
                            table.VersionId = "barrier-timeout"
                        }
                    }
                })
                def stale = thread("delta-stale-sequence-writer") {
                    test {
                        sql "insert into ${target} (payload) values (11), (12)"
                        exception "Concurrent table change during Delta INSERT"
                    }
                }
                try {
                    assertTrue(ready.await(35, TimeUnit.SECONDS), "No closed Delta output before publication")
                    assertEquals(0L, reference("describe history ${source} limit 1")[0][0] as long)
                    reference("insert into ${source} (payload) values (21)")
                    assertFalse(stale.isDone())
                } finally {
                    callback.set(null)
                    resume.countDown()
                }
                stale.get(60, TimeUnit.SECONDS)
                assertEquals(1L, reference("describe history ${source} limit 1")[0][0] as long)
                def winner = reference("select id, payload from ${source} order by id")
                assertEquals(1, winner.size())
                assertEquals(21, winner[0][1] as int)
                long high = winner[0][0] as long
                sql "refresh table ${target}"
                sql "insert into ${target} (payload) values (11), (12)"
                def actual = sql("select id, payload from ${target} order by id")
                assertEquals([high, high + 5L, high + 10L], actual.collect { it[0] as long })
                assertEquals([11, 12, 21], actual.collect { it[1] as int }.sort())
                assertSparkDorisResultEquals(reference("select id, payload from ${source} order by id"), actual)
                def published = actions(name, 2)
                assertEquals(1, published.count { it.metaData })
                assertTrue(published.any { it.add })
            }
        }
    }
}
