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

suite("test_deltalake_constraints", "p0,external,deltalake,external_docker") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    def support = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy")).newInstance(delegate)
    support.filesystem("delta_checks", "m8_checks")
    sql "drop table if exists checked_rows"
    sql """create table checked_rows (id int, amount int, region string) partition by list(region) ()
           properties ("delta.checkpointPolicy"="v2", "delta.checkpointInterval"="2")"""
    sql "insert into checked_rows values (1, null, 'west'), (2, 2, 'east')"
    def head = { sql('select max(version) from `checked_rows$history`') }
    def before = head()
    test {
        sql "alter table checked_rows add constraint positive check (amount > 0)"
        exception "Existing rows violate CHECK"
    }
    assertEquals(before, head())
    sql "update checked_rows set amount = 4 where id = 1"
    sql "alter table checked_rows add constraint positive check (amount > 0 and region is not null)"
    before = head()
    [
        "insert into checked_rows values (3, 5, 'north'), (4, -1, 'north')",
        "insert into checked_rows values (4, null, 'west')",
        "insert into checked_rows values (4, 1, '')",
        "insert overwrite table checked_rows values (4, 0, 'east')",
        "update checked_rows set amount = -1 where id = 1",
        "merge into checked_rows t using (select 1 as id) s on s.id = t.id when matched then update set amount = 0"
    ].each { statement ->
        test {
            sql statement
            exception "Check constraint failed"
        }
        assertEquals(before, head())
    }
    sql "insert into checked_rows values (3, 8, 'east')"
    support.withSpark("m8_checks") { reference, actions ->
        String remote = "delta.`${support.warehouse}/m8_checks/checked_rows`"
        reference("insert into ${remote} values (4, 10, 'west')")
        sql "refresh table checked_rows"
        assertSparkDorisResultEquals(reference("select * from ${remote} order by id"),
                sql("select * from checked_rows order by id"))
        sql "alter table checked_rows drop constraint POSITIVE"
        sql "insert into checked_rows values (5, -1, 'west')"
        assertSparkDorisResultEquals(reference("select * from ${remote} order by id"),
                sql("select * from checked_rows order by id"))
        reference("alter table ${remote} add constraint valid_id check (id > 0)")
        sql "refresh table checked_rows"
        test {
            sql "insert into checked_rows values (-1, 3, 'north')"
            exception "Check constraint failed"
        }
    }

    String user = "delta_check_ddl"
    String target = "delta_checks.m8_checks.checked_rows"
    sql "drop user if exists ${user}"
    try {
        sql "create user ${user}"
        sql "grant select_priv on internal.`${context.config.defaultDb}`.* to ${user}"
        sql "grant alter_priv on ${target} to ${user}"
        if (isCloudMode()) {
            def clusters = sql "show clusters"
            sql "grant usage_priv on cluster `${clusters[0][0]}` to ${user}"
        }
        connect(user, "", context.config.jdbcUrl) {
            test {
                sql "alter table ${target} add constraint more check (id < 100)"
                exception "SELECT"
            }
        }
        sql "grant select_priv on ${target} to ${user}"
        connect(user, "", context.config.jdbcUrl) {
            sql "alter table ${target} add constraint more check (id < 100)"
            sql "alter table ${target} drop constraint more"
        }
    } finally {
        sql "drop user if exists ${user}"
    }
}
