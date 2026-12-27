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
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.VarBinaryType;
import org.apache.doris.nereids.util.ExpressionUtils;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import java.util.List;

/**
 * Internal variadic scalar function {@code rewrite_hilbert_key(num_bits, r_1, ..., r_k) -> VARBINARY}
 * computing big-endian John Skilling Hilbert curve indices for distributed table rewrite spatial clustering.
 *
 * <p>Intentionally omitted from {@code BuiltinScalarFunctions}; only constructed directly as a bound
 * expression during distributed rewrite planning.</p>
 */
public class RewriteHilbertKey extends ScalarFunction implements ExplicitlyCastableSignature {

    private static final List<FunctionSignature> SIGNATURES = ImmutableList.of(
            FunctionSignature.ret(VarBinaryType.INSTANCE)
                    .varArgs(IntegerType.INSTANCE, IntegerType.INSTANCE));

    public RewriteHilbertKey(Expression numBits, Expression firstCoord, Expression... moreCoords) {
        super("rewrite_hilbert_key",
                ImmutableList.<Expression>builder()
                        .add(numBits)
                        .addAll(ExpressionUtils.mergeArguments(firstCoord, moreCoords))
                        .build());
    }

    public RewriteHilbertKey(List<Expression> arguments) {
        super("rewrite_hilbert_key", arguments);
        Preconditions.checkArgument(arguments.size() >= 2,
                "rewrite_hilbert_key requires num_bits and at least 1 coordinate argument");
    }

    private RewriteHilbertKey(ScalarFunctionParams functionParams) {
        super(functionParams);
    }

    @Override
    public RewriteHilbertKey withChildren(List<Expression> children) {
        Preconditions.checkArgument(children.size() >= 2);
        return new RewriteHilbertKey(getFunctionParams(children));
    }

    @Override
    public void checkLegalityBeforeTypeCoercion() {
        if (!getArgument(0).isConstant()) {
            throw new AnalysisException(
                    "The first argument num_bits of rewrite_hilbert_key must be constant.");
        }
    }

    @Override
    public boolean nullable() {
        return false;
    }

    @Override
    public List<FunctionSignature> getSignatures() {
        return SIGNATURES;
    }
}
