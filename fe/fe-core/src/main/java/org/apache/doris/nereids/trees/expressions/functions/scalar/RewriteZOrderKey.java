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
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.ExplicitlyCastableSignature;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.VarBinaryType;
import org.apache.doris.nereids.util.ExpressionUtils;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import java.util.List;

/**
 * Internal variadic scalar function {@code rewrite_zorder_key(r_1, ..., r_k) -> VARBINARY}
 * computing big-endian bit-interleaved Morton keys for distributed table rewrite spatial clustering.
 *
 * <p>Intentionally omitted from {@code BuiltinScalarFunctions}; only constructed directly as a bound
 * expression during distributed rewrite planning.</p>
 */
public class RewriteZOrderKey extends ScalarFunction implements ExplicitlyCastableSignature {

    private static final List<FunctionSignature> SIGNATURES = ImmutableList.of(
            FunctionSignature.ret(VarBinaryType.INSTANCE).varArgs(IntegerType.INSTANCE));

    public RewriteZOrderKey(Expression arg, Expression... varArgs) {
        super("rewrite_zorder_key", ExpressionUtils.mergeArguments(arg, varArgs));
    }

    public RewriteZOrderKey(List<Expression> arguments) {
        super("rewrite_zorder_key", arguments);
        Preconditions.checkArgument(!arguments.isEmpty(), "rewrite_zorder_key requires at least 1 argument");
    }

    private RewriteZOrderKey(ScalarFunctionParams functionParams) {
        super(functionParams);
    }

    @Override
    public RewriteZOrderKey withChildren(List<Expression> children) {
        Preconditions.checkArgument(!children.isEmpty());
        return new RewriteZOrderKey(getFunctionParams(children));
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
