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

import org.apache.doris.analysis.TableSnapshot;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.Status;
import org.apache.doris.common.UserException;
import org.apache.doris.connector.spi.ConnectorCapability;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundRelation;
import org.apache.doris.nereids.analyzer.UnboundResultSink;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.parser.LogicalPlanBuilderAssistant;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.rules.analysis.ConnectorWriteRuleBinder;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.NullSafeEqual;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.plans.LimitPhase;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalLimit;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.util.RelationUtil;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.StmtExecutor;

import java.util.List;
import java.util.Optional;
import java.util.Set;

/** An enforced external CHECK. Only a constant indicating a violation leaves the validation scan. */
final class ConnectorCheckConstraint {
    private final List<String> parts;
    private final Expression predicate;
    // CompoundPredicate.toSql() renders AND[...] or OR[...], which cannot be parsed as SQL.
    private final String sql;

    ConnectorCheckConstraint(List<String> parts, Expression predicate, String sql) {
        this.parts = List.copyOf(parts);
        this.predicate = predicate;
        this.sql = sql;
    }

    TableIf resolve(ConnectContext context) {
        return RelationUtil.getTable(RelationUtil.getQualifierName(context, parts), context.getEnv(), Optional.empty());
    }

    void add(ConnectContext ctx, StmtExecutor executor, TableIf target, TableNameInfo table, String name)
            throws UserException {
        if (!(target.getDatabase().getCatalog() instanceof PluginDrivenExternalCatalog catalog)
                || !catalog.hasConnectorCapability(ConnectorCapability.SUPPORTS_CHECK_CONSTRAINTS)) {
            throw new AnalysisException("CHECK constraints are not supported by this catalog");
        }
        if (!ctx.getEnv().getAccessManager().checkTblPriv(ctx, table.getCtl(), table.getDb(), table.getTbl(),
                PrivPredicate.SELECT)) {
            throw new AnalysisException("ADD CONSTRAINT CHECK requires SELECT to validate existing rows");
        }
        catalog.alterCheckConstraint(target, name, Optional.of(sql), (version, columns) ->
                validate(ctx, executor, table, name, version, columns));
    }

    private void validate(ConnectContext ctx, StmtExecutor executor, TableNameInfo table, String name, long version,
            List<ConnectorColumn> columns) {
        // Use a new query ID, execution scope and metadata cache for each OCC attempt, with the caller's identity.
        ConnectContext validation = ctx.createInternalQueryContext();
        validation.getSessionVariable().enableSqlCache = false;
        validation.getSessionVariable().enableQueryCache = false;
        validation.getSessionVariable().enableMaterializedViewRewrite = false;
        try (AutoCloseConnectContext scope = new AutoCloseConnectContext(validation);
                StatementContext statement = new StatementContext(validation, executor.getOriginStmt())) {
            scope.call();
            statement.requireUnfilteredConstraintScan();
            validation.setStatementContext(statement);
            LogicalPlan query = violationQuery(List.of(table.getCtl(), table.getDb(), table.getTbl()), version);
            ConnectorWriteRuleBinder.validateCheck(sql, columns,
                    CascadesContext.initContext(statement, query, PhysicalProperties.ANY));
            LogicalPlanAdapter adapter = new LogicalPlanAdapter(query, statement);
            adapter.setOrigStmt(executor.getOriginStmt());
            StmtExecutor scan = new StmtExecutor(validation, adapter);
            validation.setExecutor(scan);
            executor.setCancelDelegate(scan::cancel);
            Status cancelled = executor.getPendingCancelReason();
            if (cancelled != null) {
                throw new AnalysisException(cancelled.getErrorMsg());
            }
            if (!scan.executeInternalQuery().isEmpty()) {
                throw new AnalysisException("Existing rows violate CHECK constraint " + name);
            }
            if (executor.getPendingCancelReason() != null) {
                throw new AnalysisException("Cancelled while validating CHECK constraint " + name);
            }
        } finally {
            executor.clearCancelDelegate();
        }
    }

    LogicalPlan violationQuery(List<String> table, long version) {
        UnboundRelation relation = new UnboundRelation(StatementScopeIdGenerator.newRelationId(), table,
                List.of(), false, List.of(), List.of(), Optional.empty(), Optional.empty(), null,
                Optional.of(TableSnapshot.versionOf(Long.toString(version))));
        Expression violation = new Not(new NullSafeEqual(predicate, BooleanLiteral.TRUE));
        LogicalPlan filtered = new LogicalFilter<>(Set.of(violation),
                LogicalPlanBuilderAssistant.withCheckPolicy(relation));
        LogicalPlan projected = new LogicalProject<>(List.of(new Alias(new IntegerLiteral(1))), filtered);
        return new UnboundResultSink<>(new LogicalLimit<>(1, 0, LimitPhase.ORIGIN, projected));
    }
}
