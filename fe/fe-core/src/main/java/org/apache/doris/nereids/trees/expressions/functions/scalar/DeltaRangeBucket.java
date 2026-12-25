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

package org.apache.doris.nereids.trees.expressions.functions.scalar;

import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.ExplicitlyCastableSignature;
import org.apache.doris.nereids.trees.expressions.shape.BinaryExpression;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.coercion.AnyDataType;
import org.apache.doris.nereids.types.coercion.FollowToAnyDataType;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import java.util.List;

/**
 * Internal scalar function {@code delta_range_bucket(val, split_points) -> INT} used by
 * distributed Delta Lake {@code OPTIMIZE} clustering to binary-search sorted quantile split points
 * without expanding large {@code CASE WHEN} trees. {@code NULL} inputs map deterministically to {@code 0}.
 */
public class DeltaRangeBucket extends ScalarFunction
        implements BinaryExpression, ExplicitlyCastableSignature {

    private static final List<FunctionSignature> FALLBACK_SIGNATURE = ImmutableList.of(
            FunctionSignature.ret(IntegerType.INSTANCE)
                    .args(new AnyDataType(0), ArrayType.of(new FollowToAnyDataType(0))));

    public DeltaRangeBucket(Expression value, Expression splitPoints) {
        super("delta_range_bucket", value, splitPoints);
    }

    private DeltaRangeBucket(ScalarFunctionParams functionParams) {
        super(functionParams);
    }

    @Override
    public DeltaRangeBucket withChildren(List<Expression> children) {
        Preconditions.checkArgument(children.size() == 2);
        return new DeltaRangeBucket(getFunctionParams(children));
    }

    @Override
    public void checkLegalityBeforeTypeCoercion() {
        if (!getArgument(1).isConstant()) {
            throw new AnalysisException("The second argument split_points of delta_range_bucket must be constant.");
        }
    }

    @Override
    public boolean nullable() {
        return false;
    }

    @Override
    public List<FunctionSignature> getSignatures() {
        DataType valType = getArgument(0).getDataType();
        DataType arrType = getArgument(1).getDataType();
        if (arrType.isArrayType()
                && ((ArrayType) arrType).getItemType().isSameTypeForComplexTypeParam(valType)) {
            DataType itemType = ((ArrayType) arrType).getItemType();
            return ImmutableList.of(
                    FunctionSignature.ret(IntegerType.INSTANCE).args(itemType, ArrayType.of(itemType)));
        }
        return FALLBACK_SIGNATURE;
    }
}
