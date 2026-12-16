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

import org.apache.doris.catalog.Column;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.ArrayItemReference;
import org.apache.doris.nereids.trees.expressions.CaseWhen;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.NullSafeEqual;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.BoundFunction;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Array;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayMap;
import org.apache.doris.nereids.trees.expressions.functions.scalar.AssertTrue;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CreateNamedStruct;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CreateStruct;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ElementAt;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Lambda;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MapEntries;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MapFromEntries;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MapSize;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ShortCircuitIf;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.MapType;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.util.TypeCoercionUtils;

import com.google.common.base.Preconditions;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

/** Connector policies for converting one selected action to its pinned write schema. */
record RowLevelAssignments(boolean strict, boolean byName) {
    static final RowLevelAssignments DEFAULT = new RowLevelAssignments(false, false);
    private static final RowLevelAssignments NAMES_ONLY = new RowLevelAssignments(false, true);

    static RowLevelAssignments forTable(PluginDrivenExternalTable table) {
        return new RowLevelAssignments(table.requiresStrictRowLevelAssignments(),
                table.matchesRowLevelStructFieldsByName());
    }

    Expression update(Expression value, Column column) {
        // Other providers leave ordinary UPDATE coercion to the sink binder.
        return strict || (byName && column.getType().isComplexType())
                ? cast(value, DataType.fromCatalogType(column.getType())) : value;
    }

    Expression cast(Expression value, DataType type) {
        if ((byName || strict) && type.isComplexType() && !value.isNullLiteral()) {
            return new AssignmentCast(value, type, this);
        }
        return strict && !value.isNullLiteral() ? new Cast(value, type, false, true)
                : TypeCoercionUtils.castUnbound(value, type);
    }

    // The input can still be an unbound source slot when the action is built. Resolve its
    // field order and map key types after binding, before casts can discard names or entries.
    // Only ordinary expressions survive analysis, including for nested arrays and maps.
    private static final class AssignmentCast extends Cast {
        private final RowLevelAssignments policy;

        AssignmentCast(Expression value, DataType type, RowLevelAssignments policy) {
            super(value, type, false, policy.strict);
            this.policy = policy;
        }

        @Override
        public Cast withChildren(List<Expression> children) {
            Preconditions.checkArgument(children.size() == 1);
            return new AssignmentCast(children.get(0), targetType, policy);
        }

        @Override
        public Expression prepareBeforeTypeCoercion() {
            if (policy.byName) {
                validateInputOrder(child());
            }
            return new Cast(policy.align(child(), targetType), targetType, false, isStrict());
        }
    }

    private boolean needsAlignment(DataType source, DataType target) {
        if (source instanceof StructType input && target instanceof StructType output) {
            if (input.getFields().size() != output.getFields().size()) {
                throw new AnalysisException("Struct assignment requires the same fields: " + input + " and " + output);
            }
            boolean reorder = false;
            for (int i = 0; i < output.getFields().size(); i++) {
                StructField field = output.getFields().get(i);
                StructField found = byName ? input.getField(field.getName()) : input.getFields().get(i);
                if (found == null) {
                    throw new AnalysisException("Missing struct assignment field: " + field.getName());
                }
                reorder |= input.getFields().get(i) != found;
                reorder |= needsAlignment(found.getDataType(), field.getDataType());
            }
            return reorder;
        }
        if (source instanceof ArrayType input && target instanceof ArrayType output) {
            return needsAlignment(input.getItemType(), output.getItemType());
        }
        if (source instanceof MapType input && target instanceof MapType output) {
            return needsEntryAlignment(input, output)
                    || (strict && !input.getKeyType().equals(output.getKeyType()));
        }
        return false;
    }

    private boolean needsEntryAlignment(MapType input, MapType output) {
        boolean keys = needsAlignment(input.getKeyType(), output.getKeyType());
        boolean values = needsAlignment(input.getValueType(), output.getValueType());
        return keys || values;
    }

    private static void validateInputOrder(Expression value) {
        // A common type can unify IF branches or container elements by position. Once the
        // input has two layouts, a single permutation at the assignment cannot recover it.
        // Respect the layout a user explicitly requested with CAST.
        if (value instanceof Cast cast && cast.isExplicitType()) {
            return;
        }
        if (value instanceof BoundFunction function) {
            List<DataType> expected = function.expectedInputTypes();
            for (int i = 0; i < value.arity(); i++) {
                requireSameOrder(value.child(i), expected.get(i));
            }
        } else if (value instanceof CaseWhen || value instanceof Cast) {
            for (Expression child : value.children()) {
                requireSameOrder(child, value.getDataType());
            }
        }
        for (Expression child : value.children()) {
            if (child.getDataType().isComplexType() || child instanceof Lambda) {
                validateInputOrder(child);
            }
        }
    }

    private static void requireSameOrder(Expression value, DataType expected) {
        if (NAMES_ONLY.needsAlignment(value.getDataType(), expected)) {
            throw new AnalysisException("Inconsistent struct field order in assignment expression");
        }
    }

    private Expression align(Expression value, DataType target) {
        DataType source = value.getDataType();
        if (!needsAlignment(source, target)) {
            return value;
        }
        if (target instanceof ArrayType array) {
            return mapItems(value, item -> align(item, array.getItemType()));
        }
        if (target instanceof MapType map) {
            MapType input = (MapType) source;
            Expression ordered = value;
            if (needsEntryAlignment(input, map)) {
                ordered = new MapFromEntries(mapItems(new MapEntries(value), entry -> new CreateStruct(
                        align(new ElementAt(entry, new IntegerLiteral(1)), map.getKeyType()),
                        align(new ElementAt(entry, new IntegerLiteral(2)), map.getValueType()))));
            }
            return strict && !input.getKeyType().equals(map.getKeyType()) ? checkedMapCast(ordered, map) : ordered;
        }
        // Extracting several fields from a volatile expression must observe the same row value.
        if (value.containsNondeterministic()) {
            return new ElementAt(mapItems(new Array(value), item -> align(item, target)), new BigIntLiteral(1));
        }
        List<Expression> fields = new ArrayList<>();
        List<StructField> output = ((StructType) target).getFields();
        for (int i = 0; i < output.size(); i++) {
            StructField field = output.get(i);
            StringLiteral name = new StringLiteral(field.getName());
            fields.add(name);
            Expression key = byName ? name : new IntegerLiteral(i + 1);
            fields.add(align(new ElementAt(value, key), field.getDataType()));
        }
        Expression result = new CreateNamedStruct(fields.toArray(new Expression[0]));
        // A null struct and a present struct containing only null fields are distinct.
        return value.nullable() ? new ShortCircuitIf(new IsNull(value), new NullLiteral(result.getDataType()), result)
                : result;
    }

    private static Expression checkedMapCast(Expression value, MapType target) {
        // Bind a computed map once. The size check and the converted result must see
        // the same value even if a key or value is non-deterministic.
        if (!(value instanceof Slot)) {
            return new ElementAt(mapItems(new Array(value), item -> checkedMapCast(item, target)),
                    new BigIntLiteral(1));
        }
        // Ordinary MAP casts keep the last value on a key collision. A strict assignment
        // must retain every entry. A NULL map on both sides also satisfies this check.
        Expression converted = new Cast(value, target, false, true);
        Expression sameSize = new NullSafeEqual(new MapSize(value), new MapSize(converted));
        Expression check = new AssertTrue(sameSize,
                new VarcharLiteral("Duplicate MAP key after assignment conversion"));
        return new ShortCircuitIf(check, converted, new NullLiteral(target));
    }

    private static ArrayMap mapItems(Expression array, Function<Expression, Expression> transform) {
        ExprId id = StatementScopeIdGenerator.newExprId();
        String name = "$_item_" + id.asInt() + "_$";
        ArrayItemReference input = new ArrayItemReference(id, name, array);
        return new ArrayMap(new Lambda(List.of(name), transform.apply(input.toSlot()), List.of(input)));
    }
}
