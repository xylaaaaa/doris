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

package org.apache.doris.nereids.trees.plans.commands;

import org.apache.doris.nereids.analyzer.UnboundRelation;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.NullSafeEqual;
import org.apache.doris.nereids.trees.plans.logical.LogicalCheckPolicy;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalLimit;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

class ConnectorCheckConstraintTest {
    @Test
    void parsesChecksWithoutChangingKeyConstraints() {
        var parser = new NereidsParser();
        for (String clause : List.of("CHECK (id > 0 AND value IS NOT NULL)", "PRIMARY KEY (id)",
                "UNIQUE (id)", "FOREIGN KEY (id) REFERENCES src (id)")) {
            Assertions.assertInstanceOf(AddConstraintCommand.class,
                    parser.parseSingle("ALTER TABLE db.t ADD CONSTRAINT c " + clause));
        }
        Assertions.assertInstanceOf(DropConstraintCommand.class,
                parser.parseSingle("ALTER TABLE db.t DROP CONSTRAINT c"));
    }

    @Test
    void findsNullAndFalseAtTheRequestedVersionAndReturnsNoTableData() {
        List<String> parts = List.of("catalog", "db", "t");
        ConnectorCheckConstraint check = new ConnectorCheckConstraint(parts, new UnboundSlot("valid"), "valid");
        var query = check.violationQuery(parts, 19L);
        LogicalLimit<?> limit = Assertions.assertInstanceOf(LogicalLimit.class, query.child(0));
        Assertions.assertEquals(1, limit.getLimit());
        LogicalProject<?> project = Assertions.assertInstanceOf(LogicalProject.class, limit.child());
        Assertions.assertTrue(project.getProjects().get(0).getInputSlots().isEmpty());
        LogicalFilter<?> filter = Assertions.assertInstanceOf(LogicalFilter.class, project.child());
        Not not = Assertions.assertInstanceOf(Not.class, filter.getPredicate());
        Assertions.assertInstanceOf(NullSafeEqual.class, not.child(0));
        LogicalCheckPolicy<?> policy = Assertions.assertInstanceOf(LogicalCheckPolicy.class, filter.child());
        UnboundRelation relation = Assertions.assertInstanceOf(UnboundRelation.class, policy.child());
        Assertions.assertEquals(parts, relation.getNameParts());
        Assertions.assertEquals("19", relation.getTableSnapshot().orElseThrow().getValue());
    }
}
