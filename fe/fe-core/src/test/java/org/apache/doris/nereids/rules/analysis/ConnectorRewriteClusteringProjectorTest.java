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

package org.apache.doris.nereids.rules.analysis;

import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.ExprToThriftVisitor;
import org.apache.doris.analysis.FunctionCallExpr;
import org.apache.doris.catalog.BuiltinScalarFunctions;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Type;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.procedure.ConnectorRewriteClusteringSpec;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.glue.translator.ExpressionTranslator;
import org.apache.doris.nereids.rules.expression.ExpressionMatchingContext;
import org.apache.doris.nereids.rules.expression.ExpressionRewriteContext;
import org.apache.doris.nereids.rules.expression.rules.FoldConstantRuleOnBE;
import org.apache.doris.nereids.rules.expression.rules.FoldConstantRuleOnFE;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.scalar.RewriteHilbertKey;
import org.apache.doris.nereids.trees.expressions.functions.scalar.RewriteRangeBucket;
import org.apache.doris.nereids.trees.expressions.functions.scalar.RewriteZOrderKey;
import org.apache.doris.nereids.trees.expressions.literal.ArrayLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.TimeStampTzType;
import org.apache.doris.nereids.types.VarBinaryType;
import org.apache.doris.thrift.TExpr;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Set;

public class ConnectorRewriteClusteringProjectorTest {

    @Test
    public void projectsZOrderSpaceKeyAndWriterBucketAcrossScalarTypes() {
        StatementContext stmtCtx = new StatementContext();
        List<Column> baseCols = ImmutableList.of(new Column("x", Type.INT));
        Assertions.assertSame(baseCols,
                ConnectorRewriteClusteringProjector.appendTargetColumnsIfPresent(stmtCtx, baseCols));

        ConnectorRewriteClusteringSpec spec = new ConnectorRewriteClusteringSpec(
                ConnectorRewriteClusteringSpec.Algorithm.ZORDER,
                List.of(
                        new ConnectorRewriteClusteringSpec.ColumnInput("x",
                                List.of(ConnectorLiteral.ofInt(10), ConnectorLiteral.ofInt(20))),
                        new ConnectorRewriteClusteringSpec.ColumnInput("tag",
                                List.of(ConnectorLiteral.ofString("alpha"), ConnectorLiteral.ofString("omega"))),
                        new ConnectorRewriteClusteringSpec.ColumnInput("amt",
                                List.of(ConnectorLiteral.ofDecimal(new BigDecimal("12.34"), 10, 2))),
                        new ConnectorRewriteClusteringSpec.ColumnInput("ts",
                                List.of(new ConnectorLiteral(ConnectorType.of("TIMESTAMPTZ", 6, 0),
                                        LocalDateTime.of(2026, 12, 25, 0, 0, 0))))),
                10,
                List.of(new byte[] {0, 0, 0, 9}),
                "__DORIS_REWRITE_WRITER_BUCKET__",
                "__DORIS_REWRITE_SPACE_KEY__");
        stmtCtx.setRewriteClusteringSpec(spec);

        List<Column> extended = ConnectorRewriteClusteringProjector.appendTargetColumnsIfPresent(stmtCtx, baseCols);
        Assertions.assertEquals(3, extended.size());
        Assertions.assertFalse(extended.get(1).isVisible());
        Assertions.assertTrue(extended.get(1).isReservedPassthrough());
        Assertions.assertFalse(extended.get(2).isVisible());
        Assertions.assertTrue(extended.get(2).isReservedPassthrough());

        LogicalPlan source = new LogicalProject<>(
                ImmutableList.of(
                        new SlotReference("x", IntegerType.INSTANCE, true),
                        new SlotReference("tag", StringType.INSTANCE, true),
                        new SlotReference("amt", DecimalV3Type.createDecimalV3Type(10, 2), true),
                        new SlotReference("ts", TimeStampTzType.MAX, true)),
                new LogicalOneRowRelation(new RelationId(1), ImmutableList.of(new Alias(new IntegerLiteral(1), "d"))));

        LogicalPlan projected = ConnectorRewriteClusteringProjector.projectIfPresent(stmtCtx, source);
        Assertions.assertEquals(6, projected.getOutput().size());
        Assertions.assertEquals("__DORIS_REWRITE_WRITER_BUCKET__", projected.getOutput().get(4).getName());
        Assertions.assertEquals(IntegerType.INSTANCE, projected.getOutput().get(4).getDataType());
        Assertions.assertFalse(projected.getOutput().get(4).nullable());
        Assertions.assertEquals("__DORIS_REWRITE_SPACE_KEY__", projected.getOutput().get(5).getName());
        Assertions.assertEquals(VarBinaryType.INSTANCE, projected.getOutput().get(5).getDataType());
        Assertions.assertFalse(projected.getOutput().get(5).nullable());

        LogicalProject<?> outer = (LogicalProject<?>) projected;
        Assertions.assertTrue(((Alias) outer.getProjects().get(4)).child() instanceof RewriteRangeBucket);
        LogicalProject<?> inner = (LogicalProject<?>) outer.child();
        Assertions.assertTrue(((Alias) inner.getProjects().get(4)).child() instanceof RewriteZOrderKey);

        ConnectorRewriteClusteringSpec hilbertSpec = new ConnectorRewriteClusteringSpec(
                ConnectorRewriteClusteringSpec.Algorithm.HILBERT,
                List.of(new ConnectorRewriteClusteringSpec.ColumnInput("x", List.of(ConnectorLiteral.ofInt(5)))),
                10,
                List.of(),
                "__DORIS_REWRITE_WRITER_BUCKET__",
                "__DORIS_REWRITE_SPACE_KEY__");
        stmtCtx.setRewriteClusteringSpec(hilbertSpec);
        LogicalProject<?> hilbertOuter = (LogicalProject<?>) ConnectorRewriteClusteringProjector
                .projectIfPresent(stmtCtx, source);
        LogicalProject<?> hilbertInner = (LogicalProject<?>) hilbertOuter.child();
        Assertions.assertTrue(((Alias) hilbertInner.getProjects().get(4)).child() instanceof RewriteHilbertKey);
    }

    @Test
    public void clusteringPrimitivesAreInternalOnlyAndTranslateWithoutRegistry() {
        Set<String> forbiddenPublic = Set.of(
                "rewrite_range_bucket", "rewrite_zorder_key", "rewrite_hilbert_key",
                "delta_range_bucket", "delta_zorder_key", "delta_hilbert_key");
        boolean anyRegistered = BuiltinScalarFunctions.INSTANCE.scalarFunctions.stream()
                .flatMap(f -> f.names.stream())
                .anyMatch(name -> forbiddenPublic.contains(name.toLowerCase()));
        Assertions.assertFalse(anyRegistered,
                "Internal rewrite clustering primitives must not be registered in BuiltinScalarFunctions");

        Expression rangeBucket = new RewriteRangeBucket(
                new IntegerLiteral(15),
                new ArrayLiteral(ImmutableList.of(new IntegerLiteral(10), new IntegerLiteral(20)),
                        ArrayType.of(IntegerType.INSTANCE)));
        Expression zorder = new RewriteZOrderKey(new IntegerLiteral(2), new IntegerLiteral(1));
        Expression hilbert = new RewriteHilbertKey(
                new IntegerLiteral(10), new IntegerLiteral(2), new IntegerLiteral(1));

        ExpressionRewriteContext rewriteContext = new ExpressionRewriteContext(CascadesContext.initTempContext());
        for (Expression expr : List.of(rangeBucket, zorder, hilbert)) {
            Assertions.assertSame(expr, FoldConstantRuleOnFE.evaluateWithoutContext(expr));
            Assertions.assertSame(expr,
                    FoldConstantRuleOnBE.foldByBE(new ExpressionMatchingContext<>(expr, null, rewriteContext)));
            Expr legacy = ExpressionTranslator.translate(expr, null);
            Assertions.assertTrue(legacy instanceof FunctionCallExpr);
            TExpr thrift = ExprToThriftVisitor.treeToThrift(legacy);
            Assertions.assertFalse(thrift.getNodes().isEmpty());
        }
        Assertions.assertEquals("rewrite_range_bucket",
                ((FunctionCallExpr) ExpressionTranslator.translate(rangeBucket, null)).getFnName().getFunction());
        Assertions.assertEquals("rewrite_zorder_key",
                ((FunctionCallExpr) ExpressionTranslator.translate(zorder, null)).getFnName().getFunction());
        Assertions.assertEquals("rewrite_hilbert_key",
                ((FunctionCallExpr) ExpressionTranslator.translate(hilbert, null)).getFnName().getFunction());
    }
}
