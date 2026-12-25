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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/status.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/block/column_numbers.h"
#include "core/column/column.h"
#include "core/column/column_array.h"
#include "core/column/column_const.h"
#include "core/column/column_decimal.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_varbinary.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_varbinary.h"
#include "core/data_type/primitive_type.h"
#include "core/types.h"
#include "core/value/timestamptz_value.h"
#include "core/value/vdatetime_value.h"
#include "exprs/function/function.h"
#include "exprs/function/simple_function_factory.h"
#include "exprs/function_context.h"

namespace doris {
namespace {

struct RangeBucketStateBase {
    virtual ~RangeBucketStateBase() = default;
    virtual Status evaluate(const IColumn& value_col, const NullMap* null_map, size_t rows,
                            PaddedPODArray<Int32>& out) const = 0;
};

template <typename ColumnT, typename ValueT, typename ExtractFn, typename LessFn>
struct ScalarRangeBucketState final : RangeBucketStateBase {
    std::vector<ValueT> bounds;
    ExtractFn extract;
    LessFn less;

    ScalarRangeBucketState(std::vector<ValueT>&& parsed_bounds, ExtractFn extract_fn,
                           LessFn less_fn)
            : bounds(std::move(parsed_bounds)),
              extract(std::move(extract_fn)),
              less(std::move(less_fn)) {}

    Status evaluate(const IColumn& value_col, const NullMap* null_map, size_t rows,
                    PaddedPODArray<Int32>& out) const override {
        if (bounds.empty()) {
            out.assign(rows, Int32(0));
            return Status::OK();
        }
        const auto& typed_col = assert_cast<const ColumnT&>(value_col);
        const auto* data = typed_col.get_data().data();
        out.resize(rows);
        for (size_t i = 0; i < rows; ++i) {
            if (null_map != nullptr && (*null_map)[i] != 0) {
                out[i] = 0;
                continue;
            }
            const ValueT v = extract(data[i]);
            auto it = std::upper_bound(bounds.begin(), bounds.end(), v, less);
            out[i] = static_cast<Int32>(it - bounds.begin());
        }
        return Status::OK();
    }
};

struct BytesRangeBucketState final : RangeBucketStateBase {
    std::vector<std::string> owned_bounds;
    std::vector<std::string_view> views;

    explicit BytesRangeBucketState(std::vector<std::string>&& parsed)
            : owned_bounds(std::move(parsed)) {
        views.reserve(owned_bounds.size());
        for (const auto& s : owned_bounds) {
            views.emplace_back(s.data(), s.size());
        }
    }

    Status evaluate(const IColumn& value_col, const NullMap* null_map, size_t rows,
                    PaddedPODArray<Int32>& out) const override {
        if (views.empty()) {
            out.assign(rows, Int32(0));
            return Status::OK();
        }
        out.resize(rows);
        delta_clustering::UnsignedBytesLess less;
        for (size_t i = 0; i < rows; ++i) {
            if (null_map != nullptr && (*null_map)[i] != 0) {
                out[i] = 0;
                continue;
            }
            const StringRef ref = value_col.get_data_at(i);
            const std::string_view sv(ref.data, ref.size);
            auto it = std::upper_bound(views.begin(), views.end(), sv, less);
            out[i] = static_cast<Int32>(it - views.begin());
        }
        return Status::OK();
    }
};

template <typename ColumnT, typename ValueT, typename ExtractFn, typename LessFn>
Status build_scalar_state(const IColumn& elem_col, size_t offset, size_t len, ExtractFn extract,
                          LessFn less, std::shared_ptr<RangeBucketStateBase>* state_out) {
    const auto& typed_col = assert_cast<const ColumnT&>(elem_col);
    const auto* data = typed_col.get_data().data();
    std::vector<ValueT> bounds;
    bounds.reserve(len);
    for (size_t i = 0; i < len; ++i) {
        ValueT cur = extract(data[offset + i]);
        if (i > 0 && !less(bounds.back(), cur)) {
            return Status::InvalidArgument(
                    "delta_range_bucket split_points must be strictly ascending at index {}", i);
        }
        bounds.push_back(cur);
    }
    *state_out = std::make_shared<ScalarRangeBucketState<ColumnT, ValueT, ExtractFn, LessFn>>(
            std::move(bounds), std::move(extract), std::move(less));
    return Status::OK();
}

Status parse_range_bucket_state(const IColumn& raw_array_col, PrimitiveType val_ptype,
                                std::shared_ptr<RangeBucketStateBase>* state_out) {
    const IColumn* unwrapped = &raw_array_col;
    if (const auto* const_col = check_and_get_column<ColumnConst>(unwrapped)) {
        unwrapped = &const_col->get_data_column();
    }
    if (const auto* nullable_arr = check_and_get_column<ColumnNullable>(unwrapped)) {
        if (nullable_arr->is_null_at(0)) {
            return Status::InvalidArgument("delta_range_bucket split_points array cannot be NULL");
        }
        unwrapped = &nullable_arr->get_nested_column();
    }
    const auto* array_col = check_and_get_column<ColumnArray>(unwrapped);
    if (array_col == nullptr || array_col->empty()) {
        return Status::InvalidArgument(
                "delta_range_bucket second argument must be a non-empty constant ARRAY column");
    }
    const auto& offsets = array_col->get_offsets();
    const size_t start = 0;
    const size_t len = offsets[0];
    const IColumn* elem_col = &array_col->get_data();
    if (const auto* elem_nullable = check_and_get_column<ColumnNullable>(elem_col)) {
        const auto& null_map = elem_nullable->get_null_map_data();
        for (size_t i = 0; i < len; ++i) {
            if (null_map[start + i] != 0) {
                return Status::InvalidArgument(
                        "delta_range_bucket split_points cannot contain NULL elements");
            }
        }
        elem_col = &elem_nullable->get_nested_column();
    }

    switch (val_ptype) {
    case PrimitiveType::TYPE_BOOLEAN:
        return build_scalar_state<ColumnUInt8, UInt8>(
                *elem_col, start, len, [](UInt8 v) { return static_cast<UInt8>(v != 0); },
                std::less<UInt8> {}, state_out);
    case PrimitiveType::TYPE_TINYINT:
        return build_scalar_state<ColumnInt8, Int8>(
                *elem_col, start, len, [](Int8 v) { return v; }, std::less<Int8> {}, state_out);
    case PrimitiveType::TYPE_SMALLINT:
        return build_scalar_state<ColumnInt16, Int16>(
                *elem_col, start, len, [](Int16 v) { return v; }, std::less<Int16> {}, state_out);
    case PrimitiveType::TYPE_INT:
        return build_scalar_state<ColumnInt32, Int32>(
                *elem_col, start, len, [](Int32 v) { return v; }, std::less<Int32> {}, state_out);
    case PrimitiveType::TYPE_BIGINT:
        return build_scalar_state<ColumnInt64, Int64>(
                *elem_col, start, len, [](Int64 v) { return v; }, std::less<Int64> {}, state_out);
    case PrimitiveType::TYPE_LARGEINT:
        return build_scalar_state<ColumnInt128, Int128>(
                *elem_col, start, len, [](Int128 v) { return v; }, std::less<Int128> {}, state_out);
    case PrimitiveType::TYPE_FLOAT:
        return build_scalar_state<ColumnFloat32, float>(
                *elem_col, start, len, [](float v) { return v == 0.0F ? 0.0F : v; },
                delta_clustering::ieee_total_less<float>, state_out);
    case PrimitiveType::TYPE_DOUBLE:
        return build_scalar_state<ColumnFloat64, double>(
                *elem_col, start, len, [](double v) { return v == 0.0 ? 0.0 : v; },
                delta_clustering::ieee_total_less<double>, state_out);
    case PrimitiveType::TYPE_DECIMAL32:
        return build_scalar_state<ColumnDecimal32, Int32>(
                *elem_col, start, len, [](const Decimal32& d) { return d.value; },
                std::less<Int32> {}, state_out);
    case PrimitiveType::TYPE_DECIMAL64:
        return build_scalar_state<ColumnDecimal64, Int64>(
                *elem_col, start, len, [](const Decimal64& d) { return d.value; },
                std::less<Int64> {}, state_out);
    case PrimitiveType::TYPE_DECIMAL128I:
        return build_scalar_state<ColumnDecimal128V3, Int128>(
                *elem_col, start, len, [](const Decimal128V3& d) { return d.value; },
                std::less<Int128> {}, state_out);
    case PrimitiveType::TYPE_DECIMAL256:
        return build_scalar_state<ColumnDecimal256, wide::Int256>(
                *elem_col, start, len, [](const Decimal256& d) { return d.value; },
                std::less<wide::Int256> {}, state_out);
    case PrimitiveType::TYPE_DATEV2:
        return build_scalar_state<ColumnDateV2, uint32_t>(
                *elem_col, start, len,
                [](const DateV2Value<DateV2ValueType>& d) { return d.to_date_int_val(); },
                std::less<uint32_t> {}, state_out);
    case PrimitiveType::TYPE_DATETIMEV2:
        return build_scalar_state<ColumnDateTimeV2, uint64_t>(
                *elem_col, start, len,
                [](const DateV2Value<DateTimeV2ValueType>& d) { return d.to_date_int_val(); },
                std::less<uint64_t> {}, state_out);
    case PrimitiveType::TYPE_TIMESTAMPTZ:
        return build_scalar_state<ColumnTimeStampTz, uint64_t>(
                *elem_col, start, len, [](const TimestampTzValue& d) { return d.to_date_int_val(); },
                std::less<uint64_t> {}, state_out);
    case PrimitiveType::TYPE_CHAR:
    case PrimitiveType::TYPE_VARCHAR:
    case PrimitiveType::TYPE_STRING:
    case PrimitiveType::TYPE_VARBINARY: {
        std::vector<std::string> bounds;
        bounds.reserve(len);
        delta_clustering::UnsignedBytesLess less;
        for (size_t i = 0; i < len; ++i) {
            const StringRef ref = elem_col->get_data_at(start + i);
            const std::string_view cur(ref.data, ref.size);
            if (i > 0 && !less(bounds.back(), cur)) {
                return Status::InvalidArgument(
                        "delta_range_bucket split_points must be strictly ascending at index {}",
                        i);
            }
            bounds.emplace_back(ref.data, ref.size);
        }
        *state_out = std::make_shared<BytesRangeBucketState>(std::move(bounds));
        return Status::OK();
    }
    default:
        return Status::InvalidArgument("Unsupported data type for delta_range_bucket: {}",
                                       static_cast<int>(val_ptype));
    }
}

class FunctionDeltaRangeBucket final : public IFunction {
public:
    static constexpr auto name = "delta_range_bucket";
    static FunctionPtr create() { return std::make_shared<FunctionDeltaRangeBucket>(); }

    String get_name() const override { return name; }
    size_t get_number_of_arguments() const override { return 2; }
    bool use_default_implementation_for_nulls() const override { return false; }

    DataTypePtr get_return_type_impl(const DataTypes& /*arguments*/) const override {
        return std::make_shared<DataTypeInt32>();
    }

    Status open(FunctionContext* context, FunctionContext::FunctionStateScope scope) override {
        if (scope != FunctionContext::FunctionStateScope::FRAGMENT_LOCAL || context == nullptr) {
            return Status::OK();
        }
        if (context->get_num_args() != 2) {
            return Status::InvalidArgument("delta_range_bucket requires exactly 2 arguments");
        }
        const DataTypePtr val_type = remove_nullable(context->get_arg_type(0));
        const DataTypePtr arr_type = remove_nullable(context->get_arg_type(1));
        const auto* typed_arr = check_and_get_data_type<DataTypeArray>(arr_type.get());
        if (typed_arr == nullptr ||
            remove_nullable(typed_arr->get_nested_type())->get_primitive_type() !=
                    val_type->get_primitive_type()) {
            return Status::InvalidArgument(
                    "delta_range_bucket split_points element type must match value type");
        }
        if (auto* const_arg = context->get_constant_col(1); const_arg != nullptr) {
            std::shared_ptr<RangeBucketStateBase> state;
            RETURN_IF_ERROR(parse_range_bucket_state(*const_arg->column_ptr,
                                                     val_type->get_primitive_type(), &state));
            context->set_function_state(FunctionContext::FunctionStateScope::FRAGMENT_LOCAL,
                                        std::move(state));
        }
        return Status::OK();
    }

    Status execute_impl(FunctionContext* context, Block& block, const ColumnNumbers& arguments,
                        uint32_t result, size_t input_rows_count) const override {
        const DataTypePtr val_type = remove_nullable(block.get_by_position(arguments[0]).type);
        const RangeBucketStateBase* state = nullptr;
        std::shared_ptr<RangeBucketStateBase> ephemeral_state;
        if (context != nullptr) {
            state = static_cast<const RangeBucketStateBase*>(
                    context->get_function_state(FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
            if (state == nullptr) {
                state = static_cast<const RangeBucketStateBase*>(context->get_function_state(
                        FunctionContext::FunctionStateScope::THREAD_LOCAL));
            }
        }
        if (state == nullptr) {
            const ColumnPtr& arr_col = block.get_by_position(arguments[1]).column;
            if (!is_column_const(*arr_col)) {
                return Status::InvalidArgument(
                        "delta_range_bucket second argument split_points must be constant");
            }
            RETURN_IF_ERROR(parse_range_bucket_state(*arr_col, val_type->get_primitive_type(),
                                                     &ephemeral_state));
            state = ephemeral_state.get();
            if (context != nullptr) {
                context->set_function_state(FunctionContext::FunctionStateScope::THREAD_LOCAL,
                                            ephemeral_state);
            }
        }

        ColumnPtr val_col =
                block.get_by_position(arguments[0]).column->convert_to_full_column_if_const();
        const NullMap* null_map = nullptr;
        if (const auto* nullable = check_and_get_column<ColumnNullable>(val_col.get())) {
            null_map = &nullable->get_null_map_data();
            val_col = nullable->get_nested_column_ptr();
        }

        auto out_col = ColumnInt32::create();
        RETURN_IF_ERROR(state->evaluate(*val_col, null_map, input_rows_count, out_col->get_data()));
        block.replace_by_position(result, std::move(out_col));
        return Status::OK();
    }
};

class FunctionDeltaZorderKey final : public IFunction {
public:
    static constexpr auto name = "delta_zorder_key";
    static FunctionPtr create() { return std::make_shared<FunctionDeltaZorderKey>(); }

    String get_name() const override { return name; }
    bool is_variadic() const override { return true; }
    size_t get_number_of_arguments() const override { return 0; }
    bool use_default_implementation_for_nulls() const override { return false; }

    DataTypePtr get_return_type_impl(const DataTypes& /*arguments*/) const override {
        return std::make_shared<DataTypeVarbinary>();
    }

    Status execute_impl(FunctionContext* /*context*/, Block& block, const ColumnNumbers& arguments,
                        uint32_t result, size_t input_rows_count) const override {
        const size_t dims = arguments.size();
        if (dims == 0) {
            return Status::InvalidArgument("delta_zorder_key requires at least 1 INT argument");
        }
        struct IntInput {
            ColumnPtr holder;
            const Int32* data = nullptr;
            const UInt8* nulls = nullptr;
        };
        std::vector<IntInput> inputs(dims);
        for (size_t d = 0; d < dims; ++d) {
            const auto& arg = block.get_by_position(arguments[d]);
            if (remove_nullable(arg.type)->get_primitive_type() != PrimitiveType::TYPE_INT) {
                return Status::InvalidArgument(
                        "delta_zorder_key argument {} must be INT, got {}", d,
                        arg.type->get_name());
            }
            ColumnPtr full = arg.column->convert_to_full_column_if_const();
            if (const auto* nullable = check_and_get_column<ColumnNullable>(full.get())) {
                inputs[d].nulls = nullable->get_null_map_data().data();
                inputs[d].data =
                        assert_cast<const ColumnInt32&>(nullable->get_nested_column()).get_data().data();
            } else {
                inputs[d].data = assert_cast<const ColumnInt32&>(*full).get_data().data();
            }
            inputs[d].holder = std::move(full);
        }

        auto out_col = ColumnVarbinary::create();
        out_col->get_data().reserve(input_rows_count);
        const size_t key_bytes = dims * 2;
        std::vector<int32_t> coords(dims);
        std::vector<uint8_t> buf(key_bytes);

        for (size_t row = 0; row < input_rows_count; ++row) {
            for (size_t d = 0; d < dims; ++d) {
                coords[d] = (inputs[d].nulls != nullptr && inputs[d].nulls[row] != 0)
                                    ? 0
                                    : inputs[d].data[row];
            }
            delta_clustering::zorder_interleave(coords.data(), dims, buf.data());
            out_col->insert_data(reinterpret_cast<const char*>(buf.data()), key_bytes);
        }

        block.replace_by_position(result, std::move(out_col));
        return Status::OK();
    }
};

class FunctionDeltaHilbertKey final : public IFunction {
public:
    static constexpr auto name = "delta_hilbert_key";
    static FunctionPtr create() { return std::make_shared<FunctionDeltaHilbertKey>(); }

    String get_name() const override { return name; }
    bool is_variadic() const override { return true; }
    size_t get_number_of_arguments() const override { return 0; }
    bool use_default_implementation_for_nulls() const override { return false; }

    DataTypePtr get_return_type_impl(const DataTypes& /*arguments*/) const override {
        return std::make_shared<DataTypeVarbinary>();
    }

    Status execute_impl(FunctionContext* /*context*/, Block& block, const ColumnNumbers& arguments,
                        uint32_t result, size_t input_rows_count) const override {
        if (arguments.size() < 2) {
            return Status::InvalidArgument(
                    "delta_hilbert_key requires (num_bits, r_1, ..., r_k) with k >= 1");
        }
        const auto& bits_arg = block.get_by_position(arguments[0]);
        if (remove_nullable(bits_arg.type)->get_primitive_type() != PrimitiveType::TYPE_INT ||
            !is_column_const(*bits_arg.column)) {
            return Status::InvalidArgument(
                    "delta_hilbert_key first argument num_bits must be a constant INT");
        }
        if (bits_arg.column->is_null_at(0)) {
            return Status::InvalidArgument("delta_hilbert_key num_bits cannot be NULL");
        }
        const int num_bits = static_cast<int>(bits_arg.column->get_int(0));
        if (num_bits < 1 || num_bits > 20) {
            return Status::InvalidArgument(
                    "delta_hilbert_key num_bits must be within [1, 20], got {}", num_bits);
        }

        const size_t dims = arguments.size() - 1;
        struct IntInput {
            ColumnPtr holder;
            const Int32* data = nullptr;
            const UInt8* nulls = nullptr;
        };
        std::vector<IntInput> inputs(dims);
        for (size_t d = 0; d < dims; ++d) {
            const auto& arg = block.get_by_position(arguments[d + 1]);
            if (remove_nullable(arg.type)->get_primitive_type() != PrimitiveType::TYPE_INT) {
                return Status::InvalidArgument(
                        "delta_hilbert_key coordinate argument {} must be INT, got {}", d + 1,
                        arg.type->get_name());
            }
            ColumnPtr full = arg.column->convert_to_full_column_if_const();
            if (const auto* nullable = check_and_get_column<ColumnNullable>(full.get())) {
                inputs[d].nulls = nullable->get_null_map_data().data();
                inputs[d].data =
                        assert_cast<const ColumnInt32&>(nullable->get_nested_column()).get_data().data();
            } else {
                inputs[d].data = assert_cast<const ColumnInt32&>(*full).get_data().data();
            }
            inputs[d].holder = std::move(full);
        }

        auto out_col = ColumnVarbinary::create();
        out_col->get_data().reserve(input_rows_count);
        const size_t key_bytes = delta_clustering::hilbert_byte_length(num_bits, dims);
        std::vector<int32_t> coords(dims);
        std::vector<uint8_t> buf(key_bytes);

        for (size_t row = 0; row < input_rows_count; ++row) {
            for (size_t d = 0; d < dims; ++d) {
                coords[d] = (inputs[d].nulls != nullptr && inputs[d].nulls[row] != 0)
                                    ? 0
                                    : inputs[d].data[row];
            }
            delta_clustering::hilbert_encode(num_bits, coords.data(), dims, buf.data());
            out_col->insert_data(reinterpret_cast<const char*>(buf.data()), key_bytes);
        }

        block.replace_by_position(result, std::move(out_col));
        return Status::OK();
    }
};

} // namespace

void register_function_delta_clustering(SimpleFunctionFactory& factory) {
    factory.register_function<FunctionDeltaRangeBucket>();
    factory.register_function<FunctionDeltaZorderKey>();
    factory.register_function<FunctionDeltaHilbertKey>();
}

} // namespace doris
