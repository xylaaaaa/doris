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

suite("test_deltalake_optimize_clustering", "p0,external,deltalake,external_docker") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    def support = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy")).newInstance(delegate)
    support.filesystem("delta_opt_lc", "m6_opt_lc")

    sql "drop table if exists lc_orders"
    sql """create table lc_orders (region string, customer_id int, amount decimal(10, 2))
           properties (
               'delta.clusteringColumns'='region, customer_id',
               'delta.columnMapping.mode'='name',
               'delta.enableDeletionVectors'='true',
               'delta.enableRowTracking'='true'
           )"""

    sql "insert into lc_orders values ('us', 101, 12.50), ('eu', 202, 45.00)"
    sql "insert into lc_orders values ('us', 102, 18.75), ('apac', 303, 99.99)"
    sql "insert into lc_orders values ('eu', 201, 33.10)"

    // Liquid Clustering tables reject WHERE and zorder_by.
    test {
        sql "alter table lc_orders execute optimize() where region = 'us'"
        exception "Liquid Clustering"
    }
    test {
        sql """alter table lc_orders execute optimize("zorder_by"="region")"""
        exception "Liquid Clustering"
    }

    // Incremental OPTIMIZE clusters the 3 unclustered files into 1 ZCube with clusteringProvider="liquid".
    def opt1 = sql("alter table lc_orders execute optimize()")
    assertEquals(1, opt1.size())
    assertEquals(1L, opt1[0][1] as long) // num_files_added
    assertEquals(3L, opt1[0][2] as long) // num_files_removed
    assertEquals(1L, opt1[0][6] as long) // z_cubes_optimized

    // Immediate second incremental OPTIMIZE is idempotent (0 files added/removed, no new Delta commit).
    long vAfterOpt1 = sql('select max(version) from `lc_orders$history`')[0][0] as long
    def optIdem = sql("alter table lc_orders execute optimize()")
    assertEquals(0L, optIdem[0][1] as long)
    assertEquals(0L, optIdem[0][2] as long)
    assertEquals(0L, optIdem[0][6] as long)
    assertEquals(vAfterOpt1, sql('select max(version) from `lc_orders$history`')[0][0] as long)

    // Spark 4.0.1 recognizes Doris's ZCube (numFilesRemoved == 0 on Spark incremental OPTIMIZE!) and reads all rows!
    support.withSpark("m6_opt_lc") { reference, actions ->
        def sparkOpt = reference("optimize delta.`${support.warehouse}/m6_opt_lc/lc_orders`")
        assertEquals(1, sparkOpt.size())
        assertSparkDorisResultEquals(
                reference("select region, customer_id, amount from delta.`${support.warehouse}/m6_opt_lc/lc_orders` order by region, customer_id"),
                sql("select region, customer_id, amount from lc_orders order by region, customer_id"))
    }

    // OPTIMIZE FULL forces full reclustering into a fresh ZCube even with 0 unclustered files.
    def optFull = sql("""alter table lc_orders execute optimize("full"="true")""")
    assertEquals(1L, optFull[0][1] as long)
    assertEquals(1L, optFull[0][2] as long)
    assertEquals(1L, optFull[0][6] as long)
    assertEquals([['apac', 303, 99.99], ['eu', 201, 33.10], ['eu', 202, 45.00], ['us', 101, 12.50], ['us', 102, 18.75]],
            sql("select region, customer_id, amount from lc_orders order by region, customer_id"))
}
