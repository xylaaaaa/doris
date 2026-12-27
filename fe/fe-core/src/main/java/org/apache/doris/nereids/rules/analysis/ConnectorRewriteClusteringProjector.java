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

import org.apache.doris.catalog.Column;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.procedure.ConnectorRewriteClusteringSpec;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.datasource.connector.converter.ConnectorColumnConverter;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.functions.scalar.RewriteHilbertKey;
import org.apache.doris.nereids.trees.expressions.functions.scalar.RewriteRangeBucket;
import org.apache.doris.nereids.trees.expressions.functions.scalar.RewriteZOrderKey;
import org.apache.doris.nereids.trees.expressions.literal.ArrayLiteral;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.CharLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.DateV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.expressions.literal.DoubleLiteral;
import org.apache.doris.nereids.trees.expressions.literal.FloatLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.LargeIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.SmallIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TimestampTzLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarBinaryLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.BooleanType;
import org.apache.doris.nereids.types.CharType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DateV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.FloatType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.LargeIntType;
import org.apache.doris.nereids.types.SmallIntType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.TimeStampTzType;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.types.VarBinaryType;
import org.apache.doris.nereids.types.VarcharType;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Maps;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Projects spatial clustering expressions ({@code space_key} and {@code writer_bucket}) onto
 * the bound source plan of a distributed {@code RewriteTableCommand} when the rewrite group carries
 * a {@link ConnectorRewriteClusteringSpec}.
 */
final class ConnectorRewriteClusteringProjector {

    private ConnectorRewriteClusteringProjector() {
    }

    static List<Column> appendTargetColumnsIfPresent(StatementContext stmtCtx, List<Column> targetWriteSchema) {
        if (stmtCtx == null || stmtCtx.getRewriteClusteringSpec() == null) {
            return targetWriteSchema;
        }
        ConnectorRewriteClusteringSpec spec = stmtCtx.getRewriteClusteringSpec();
        Column writerBucketCol = ConnectorColumnConverter.convertColumn(
                new ConnectorColumn(spec.getWriterBucketColumnName(), ConnectorType.of("INT"), "", false, null)
                        .invisible().reservedPassthrough());
        Column spaceKeyCol = ConnectorColumnConverter.convertColumn(
                new ConnectorColumn(spec.getSpaceKeyColumnName(), ConnectorType.of("VARBINARY"), "", false, null)
                        .invisible().reservedPassthrough());
        return ImmutableList.<Column>builder()
                .addAll(targetWriteSchema)
                .add(writerBucketCol)
                .add(spaceKeyCol)
                .build();
    }

    static LogicalPlan projectIfPresent(StatementContext stmtCtx, LogicalPlan child) {
        if (stmtCtx == null || stmtCtx.getRewriteClusteringSpec() == null) {
            return child;
        }
        ConnectorRewriteClusteringSpec spec = stmtCtx.getRewriteClusteringSpec();
        Map<String, Slot> slotByName = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
        for (Slot slot : child.getOutput()) {
            slotByName.put(slot.getName(), slot);
        }

        List<Expression> rankExprs = new ArrayList<>(spec.getColumns().size());
        for (ConnectorRewriteClusteringSpec.ColumnInput colInput : spec.getColumns()) {
            Slot colSlot = slotByName.get(colInput.getColumnName());
            if (colSlot == null) {
                throw new AnalysisException("Clustering column '" + colInput.getColumnName()
                        + "' is missing from rewrite source output");
            }
            DataType colType = colSlot.getDataType();
            List<Literal> splitLiterals = new ArrayList<>(colInput.getSplitPoints().size());
            for (ConnectorLiteral raw : colInput.getSplitPoints()) {
                splitLiterals.add(toNereidsLiteral(raw, colType));
            }
            ArrayLiteral splitArray = new ArrayLiteral(splitLiterals, ArrayType.of(colType));
            rankExprs.add(new RewriteRangeBucket(colSlot, splitArray));
        }

        Expression spaceKeyExpr = buildSpaceKeyExpression(spec, rankExprs);
        Alias spaceKeyAlias = new Alias(spaceKeyExpr, spec.getSpaceKeyColumnName());

        ImmutableList.Builder<NamedExpression> stage1Outputs = ImmutableList.builder();
        stage1Outputs.addAll(child.getOutput());
        stage1Outputs.add(spaceKeyAlias);
        LogicalProject<LogicalPlan> stage1 = new LogicalProject<>(stage1Outputs.build(), child);

        Expression writerBucketExpr;
        if (spec.getWriterSplitKeys().isEmpty()) {
            writerBucketExpr = new IntegerLiteral(0);
        } else {
            List<Literal> splitKeyLiterals = new ArrayList<>(spec.getWriterSplitKeys().size());
            for (byte[] keyBytes : spec.getWriterSplitKeys()) {
                splitKeyLiterals.add(new VarBinaryLiteral(keyBytes));
            }
            ArrayLiteral splitKeysArray = new ArrayLiteral(
                    splitKeyLiterals, ArrayType.of(VarBinaryType.INSTANCE));
            writerBucketExpr = new RewriteRangeBucket(spaceKeyAlias.toSlot(), splitKeysArray);
        }
        Alias writerBucketAlias = new Alias(writerBucketExpr, spec.getWriterBucketColumnName());

        ImmutableList.Builder<NamedExpression> stage2Outputs = ImmutableList.builder();
        stage2Outputs.addAll(child.getOutput());
        stage2Outputs.add(writerBucketAlias);
        stage2Outputs.add(spaceKeyAlias.toSlot());
        return new LogicalProject<>(stage2Outputs.build(), stage1);
    }

    private static Expression buildSpaceKeyExpression(
            ConnectorRewriteClusteringSpec spec, List<Expression> rankExprs) {
        switch (spec.getAlgorithm()) {
            case ZORDER:
                return new RewriteZOrderKey(rankExprs);
            case HILBERT:
                List<Expression> hilbertArgs = new ArrayList<>(rankExprs.size() + 1);
                hilbertArgs.add(new IntegerLiteral(spec.getHilbertBits()));
                hilbertArgs.addAll(rankExprs);
                return new RewriteHilbertKey(hilbertArgs);
            default:
                throw new AnalysisException("Unsupported rewrite clustering algorithm: " + spec.getAlgorithm());
        }
    }

    private static Literal toNereidsLiteral(ConnectorLiteral raw, DataType targetType) {
        Object val = raw.getValue();
        if (val == null) {
            throw new AnalysisException("Clustering split point literal cannot be NULL");
        }
        if (targetType instanceof BooleanType) {
            return BooleanLiteral.of((Boolean) val);
        }
        if (targetType instanceof TinyIntType) {
            return new TinyIntLiteral(((Number) val).byteValue());
        }
        if (targetType instanceof SmallIntType) {
            return new SmallIntLiteral(((Number) val).shortValue());
        }
        if (targetType instanceof IntegerType) {
            return new IntegerLiteral(((Number) val).intValue());
        }
        if (targetType instanceof BigIntType) {
            return new BigIntLiteral(((Number) val).longValue());
        }
        if (targetType instanceof LargeIntType) {
            return new LargeIntLiteral(val instanceof BigInteger ? (BigInteger) val : new BigInteger(val.toString()));
        }
        if (targetType instanceof FloatType) {
            return new FloatLiteral(((Number) val).floatValue());
        }
        if (targetType instanceof DoubleType) {
            return new DoubleLiteral(((Number) val).doubleValue());
        }
        if (targetType instanceof DecimalV3Type) {
            DecimalV3Type decType = (DecimalV3Type) targetType;
            BigDecimal bd = val instanceof BigDecimal ? (BigDecimal) val : new BigDecimal(val.toString());
            return new DecimalV3Literal(decType, bd.setScale(decType.getScale()));
        }
        if (targetType instanceof DateV2Type) {
            LocalDate ld = (LocalDate) val;
            return new DateV2Literal(ld.getYear(), ld.getMonthValue(), ld.getDayOfMonth());
        }
        if (targetType instanceof DateTimeV2Type) {
            DateTimeV2Type dtType = (DateTimeV2Type) targetType;
            LocalDateTime ldt = (LocalDateTime) val;
            return new DateTimeV2Literal(dtType, ldt.getYear(), ldt.getMonthValue(), ldt.getDayOfMonth(),
                    ldt.getHour(), ldt.getMinute(), ldt.getSecond(), ldt.getNano() / 1000L);
        }
        if (targetType instanceof TimeStampTzType) {
            TimeStampTzType tsType = (TimeStampTzType) targetType;
            LocalDateTime utc = (LocalDateTime) val;
            return new TimestampTzLiteral(tsType, utc.getYear(), utc.getMonthValue(), utc.getDayOfMonth(),
                    utc.getHour(), utc.getMinute(), utc.getSecond(), utc.getNano() / 1000L);
        }
        if (targetType instanceof CharType) {
            return new CharLiteral(val.toString(), ((CharType) targetType).getLen());
        }
        if (targetType instanceof VarcharType) {
            return new VarcharLiteral(val.toString(), ((VarcharType) targetType).getLen());
        }
        if (targetType instanceof StringType) {
            return new StringLiteral(val.toString());
        }
        if (targetType instanceof VarBinaryType) {
            byte[] bytes = val instanceof byte[]
                    ? (byte[]) val
                    : val.toString().getBytes(java.nio.charset.StandardCharsets.ISO_8859_1);
            return new VarBinaryLiteral(bytes);
        }
        throw new AnalysisException("Unsupported clustering column type: " + targetType);
    }
}
