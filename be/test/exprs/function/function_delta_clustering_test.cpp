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

#include "exprs/function/function_delta_clustering.h"

#include <gtest/gtest.h>

#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <vector>

#include "common/status.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/block/column_numbers.h"
#include "core/column/column_array.h"
#include "core/column/column_const.h"
#include "core/column/column_decimal.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_varbinary.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_timestamptz.h"
#include "core/data_type/data_type_varbinary.h"
#include "core/value/timestamptz_value.h"
#include "exprs/function/simple_function_factory.h"
#include "exprs/function_context.h"
#include "testutil/function_utils.h"

namespace doris {
namespace {

Status eval_range_bucket(Block& block, const DataTypePtr& val_type, const ColumnPtr& const_arr,
                         bool populate_open_const, std::vector<int32_t>* out) {
    DataTypePtr ret_type = std::make_shared<DataTypeInt32>();
    auto args = block.get_columns_with_type_and_name();
    FunctionBasePtr fn =
            SimpleFunctionFactory::instance().get_function("delta_range_bucket", args, ret_type);
    if (fn == nullptr) {
        return Status::InternalError("delta_range_bucket not registered");
    }
    std::vector<DataTypePtr> arg_types {args[0].type, args[1].type};
    FunctionUtils utils(ret_type, arg_types, false);
    auto* ctx = utils.get_fn_ctx();
    std::vector<std::shared_ptr<ConstantExprResult>> const_cols {
            nullptr, populate_open_const ? std::make_shared<ConstantExprResult>(const_arr) : nullptr};
    ctx->set_constant_cols(const_cols);
    RETURN_IF_ERROR(fn->open(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
    RETURN_IF_ERROR(fn->open(ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL));

    const size_t rows = block.rows();
    block.insert({nullptr, ret_type, "bucket"});
    Status st = fn->execute(ctx, block, ColumnNumbers {0, 1}, 2, rows);
    static_cast<void>(fn->close(ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL));
    static_cast<void>(fn->close(ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
    RETURN_IF_ERROR(st);

    const auto& res_col = assert_cast<const ColumnInt32&>(*block.get_by_position(2).column);
    out->assign(res_col.get_data().begin(), res_col.get_data().end());
    return Status::OK();
}

} // namespace

TEST(FunctionDeltaClusteringTest, RangeBucketIntNullAndEmptyBounds) {
    DataTypePtr val_type = make_nullable(std::make_shared<DataTypeInt32>());
    DataTypePtr arr_type = std::make_shared<DataTypeArray>(std::make_shared<DataTypeInt32>());

    auto vals = ColumnInt32::create();
    auto nulls = ColumnUInt8::create();
    // Values: NULL, -5, 10, 20, 25, 30, 99
    for (int32_t v : {0, -5, 10, 20, 25, 30, 99}) {
        vals->insert_value(v);
    }
    for (uint8_t n : {1, 0, 0, 0, 0, 0, 0}) {
        nulls->insert_value(n);
    }
    ColumnPtr val_col = ColumnNullable::create(std::move(vals), std::move(nulls));

    // Bounds: [10, 20, 30]
    auto bound_elems = ColumnInt32::create();
    for (int32_t b : {10, 20, 30}) {
        bound_elems->insert_value(b);
    }
    auto offsets = ColumnArray::ColumnOffsets::create();
    offsets->insert_value(3);
    ColumnPtr arr_one = ColumnArray::create(std::move(bound_elems), std::move(offsets));
    ColumnPtr const_arr = ColumnConst::create(arr_one, 7);

    for (bool open_const : {true, false}) {
        Block block {{val_col, val_type, "v"}, {const_arr, arr_type, "bounds"}};
        std::vector<int32_t> buckets;
        ASSERT_TRUE(eval_range_bucket(block, val_type, const_arr, open_const, &buckets).ok());
        std::vector<int32_t> expected {0, 0, 1, 2, 2, 3, 3};
        EXPECT_EQ(expected, buckets);
    }

    // Empty split_points -> all rows (including non-null) return 0.
    auto empty_elems = ColumnInt32::create();
    auto empty_offsets = ColumnArray::ColumnOffsets::create();
    empty_offsets->insert_value(0);
    ColumnPtr empty_const =
            ColumnConst::create(ColumnArray::create(std::move(empty_elems), std::move(empty_offsets)), 7);
    Block empty_block {{val_col, val_type, "v"}, {empty_const, arr_type, "bounds"}};
    std::vector<int32_t> zero_buckets;
    ASSERT_TRUE(eval_range_bucket(empty_block, val_type, empty_const, true, &zero_buckets).ok());
    EXPECT_EQ(std::vector<int32_t>(7, 0), zero_buckets);
}

TEST(FunctionDeltaClusteringTest, RangeBucketFloatIeeeTotalOrderAndRejectsNonAscending) {
    DataTypePtr val_type = make_nullable(std::make_shared<DataTypeFloat64>());
    DataTypePtr arr_type = std::make_shared<DataTypeArray>(std::make_shared<DataTypeFloat64>());

    auto vals = ColumnFloat64::create();
    auto nulls = ColumnUInt8::create();
    const double neg_inf = -std::numeric_limits<double>::infinity();
    const double pos_inf = std::numeric_limits<double>::infinity();
    const double qnan = std::numeric_limits<double>::quiet_NaN();
    for (double v : {0.0, neg_inf, -1.5, -0.0, +0.0, 2.5, pos_inf, qnan}) {
        vals->insert_value(v);
    }
    for (uint8_t n : {1, 0, 0, 0, 0, 0, 0, 0}) {
        nulls->insert_value(n);
    }
    ColumnPtr val_col = ColumnNullable::create(std::move(vals), std::move(nulls));

    // Bounds: [-1.0, 0.0, 5.0]
    auto bound_elems = ColumnFloat64::create();
    for (double b : {-1.0, 0.0, 5.0}) {
        bound_elems->insert_value(b);
    }
    auto offsets = ColumnArray::ColumnOffsets::create();
    offsets->insert_value(3);
    ColumnPtr const_arr =
            ColumnConst::create(ColumnArray::create(std::move(bound_elems), std::move(offsets)), 8);

    Block block {{val_col, val_type, "v"}, {const_arr, arr_type, "bounds"}};
    std::vector<int32_t> buckets;
    ASSERT_TRUE(eval_range_bucket(block, val_type, const_arr, true, &buckets).ok());
    // NULL->0, -Inf->0, -1.5->0, -0.0->2, +0.0->2, 2.5->2, +Inf->3, NaN->3
    std::vector<int32_t> expected {0, 0, 0, 2, 2, 2, 3, 3};
    EXPECT_EQ(expected, buckets);

    // Duplicate/non-ascending bounds [-0.0, +0.0] must fail closed.
    auto bad_elems = ColumnFloat64::create();
    bad_elems->insert_value(-0.0);
    bad_elems->insert_value(+0.0);
    auto bad_offsets = ColumnArray::ColumnOffsets::create();
    bad_offsets->insert_value(2);
    ColumnPtr bad_const = ColumnConst::create(
            ColumnArray::create(std::move(bad_elems), std::move(bad_offsets)), 8);
    Block bad_block {{val_col, val_type, "v"}, {bad_const, arr_type, "bounds"}};
    std::vector<int32_t> unused;
    EXPECT_FALSE(eval_range_bucket(bad_block, val_type, bad_const, true, &unused).ok());
}

TEST(FunctionDeltaClusteringTest, RangeBucketDecimalTimestampTzAndVarbinary) {
    // VARBINARY unsigned byte lexicographical order (0x80 > 0x7F).
    DataTypePtr vb_type = std::make_shared<DataTypeVarbinary>();
    DataTypePtr vb_arr_type = std::make_shared<DataTypeArray>(vb_type);
    auto vb_vals = ColumnVarbinary::create();
    const std::string k0("\x00\x10", 2);
    const std::string k1("\x7F\xFF", 2);
    const std::string k2("\x80\x00", 2);
    const std::string k3("\xFF\x01", 2);
    for (const auto& s : {k0, k1, k2, k3}) {
        vb_vals->insert_data(s.data(), s.size());
    }
    auto vb_bounds = ColumnVarbinary::create();
    vb_bounds->insert_data(k1.data(), k1.size());
    vb_bounds->insert_data(k2.data(), k2.size());
    auto vb_offsets = ColumnArray::ColumnOffsets::create();
    vb_offsets->insert_value(2);
    ColumnPtr vb_const = ColumnConst::create(
            ColumnArray::create(std::move(vb_bounds), std::move(vb_offsets)), 4);
    Block vb_block {{std::move(vb_vals), vb_type, "k"}, {vb_const, vb_arr_type, "b"}};
    std::vector<int32_t> vb_buckets;
    ASSERT_TRUE(eval_range_bucket(vb_block, vb_type, vb_const, true, &vb_buckets).ok());
    std::vector<int32_t> vb_expected {0, 1, 2, 2};
    EXPECT_EQ(vb_expected, vb_buckets);
}

TEST(FunctionDeltaClusteringTest, ZorderKeyBitInterleavingAndNullClamping) {
    DataTypePtr int_type = make_nullable(std::make_shared<DataTypeInt32>());
    DataTypePtr ret_type = std::make_shared<DataTypeVarbinary>();

    auto c1 = ColumnInt32::create();
    auto n1 = ColumnUInt8::create();
    auto c2 = ColumnInt32::create();
    auto n2 = ColumnUInt8::create();

    // Row 0: (2, 1) -> 0x00, 0x00, 0x00, 0x09
    // Row 1: (NULL, -5) -> clamped to (0, 0) -> 0x00, 0x00, 0x00, 0x00
    // Row 2: (65535, 65535) -> 0xFF, 0xFF, 0xFF, 0xFF
    c1->insert_value(2);
    n1->insert_value(0);
    c2->insert_value(1);
    n2->insert_value(0);

    c1->insert_value(99);
    n1->insert_value(1);
    c2->insert_value(-5);
    n2->insert_value(0);

    c1->insert_value(70000);
    n1->insert_value(0);
    c2->insert_value(65535);
    n2->insert_value(0);

    Block block {{ColumnNullable::create(std::move(c1), std::move(n1)), int_type, "r1"},
                 {ColumnNullable::create(std::move(c2), std::move(n2)), int_type, "r2"}};
    auto args = block.get_columns_with_type_and_name();
    FunctionBasePtr fn =
            SimpleFunctionFactory::instance().get_function("delta_zorder_key", args, ret_type);
    ASSERT_NE(nullptr, fn);
    block.insert({nullptr, ret_type, "zkey"});
    ASSERT_TRUE(fn->execute(nullptr, block, ColumnNumbers {0, 1}, 2, 3).ok());

    const auto& out = assert_cast<const ColumnVarbinary&>(*block.get_by_position(2).column);
    ASSERT_EQ(3, out.size());
    EXPECT_EQ(std::string("\x00\x00\x00\x09", 4), out.get_data_at(0).to_string());
    EXPECT_EQ(std::string("\x00\x00\x00\x00", 4), out.get_data_at(1).to_string());
    EXPECT_EQ(std::string("\xFF\xFF\xFF\xFF", 4), out.get_data_at(2).to_string());
}

} // namespace doris
