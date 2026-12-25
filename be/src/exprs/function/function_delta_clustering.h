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

#pragma once

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string_view>
#include <vector>

namespace doris::delta_clustering {

// Total strict-weak ordering for IEEE-754 floats used by Delta Z-ORDER / Liquid Clustering
// quantile bucketing:
//   -Inf < negative finite < (-0.0 == +0.0) < positive finite < +Inf < (all NaNs equal).
// Example:
//   bounds = [-1.0, 0.0, 1.0]
//   upper_bound(-Inf) -> 0, upper_bound(-0.0) -> 2, upper_bound(+0.0) -> 2,
//   upper_bound(+Inf) -> 3, upper_bound(NaN)  -> 3.
template <typename FloatT>
inline bool ieee_total_less(FloatT a, FloatT b) noexcept {
    if (std::isnan(b)) {
        return !std::isnan(a);
    }
    if (std::isnan(a)) {
        return false;
    }
    if (a == FloatT(0)) {
        a = FloatT(0);
    }
    if (b == FloatT(0)) {
        b = FloatT(0);
    }
    return a < b;
}

// Unsigned byte lexicographical comparator matching ColumnVarbinary::compare_at,
// ColumnString::compare_at, and Java Arrays.compareUnsigned(byte[], byte[]).
struct UnsignedBytesLess {
    bool operator()(std::string_view a, std::string_view b) const noexcept {
        const size_t n = std::min(a.size(), b.size());
        const int cmp = n == 0 ? 0 : std::memcmp(a.data(), b.data(), n);
        return cmp != 0 ? (cmp < 0) : (a.size() < b.size());
    }
};

// Interleaves the low 16 bits of each coordinate coords[0..dims-1] from MSB (bit 15) to
// LSB (bit 0) into a big-endian byte buffer of length 2 * dims bytes.
// Negative coordinates clamp to 0; coordinates > 65535 clamp to 65535.
// Example (dims = 2, coords = {2, 1}):
//   bits 15..2 are 0 -> bytes 0..2 are 0x00 and high nibble of byte 3 is 0b0000;
//   bit 1 interleaves (1, 0) and bit 0 interleaves (0, 1) -> byte 3 = 0b00001001 = 0x09.
inline void zorder_interleave(const int32_t* coords, size_t dims, uint8_t* out) noexcept {
    const size_t byte_len = dims * 2;
    std::memset(out, 0, byte_len);
    size_t out_bit_pos = 0;
    for (int bit = 15; bit >= 0; --bit) {
        for (size_t d = 0; d < dims; ++d) {
            const int32_t raw = coords[d];
            const uint32_t clamped =
                    raw <= 0 ? 0U : (raw >= 65535 ? 65535U : static_cast<uint32_t>(raw));
            if (((clamped >> bit) & 1U) != 0U) {
                out[out_bit_pos >> 3] |= static_cast<uint8_t>(1U << (7U - (out_bit_pos & 7U)));
            }
            ++out_bit_pos;
        }
    }
}

inline size_t hilbert_byte_length(int num_bits, size_t dims) noexcept {
    if (dims <= 1) {
        return 4;
    }
    const size_t total_bits = static_cast<size_t>(num_bits) * dims;
    return total_bits <= 64 ? 8 : ((total_bits + 7) >> 3);
}

// Encodes dims-dimensional grid coordinates coords[0..dims-1] (each quantized to num_bits bits,
// 1 <= num_bits <= 20) into a big-endian Hilbert curve index using John Skilling's Gray-code
// transpose algorithm (AIP Conf. Proc. 707, 381-387, 2004).
// Example (num_bits = 2, dims = 2):
//   (0,0)->0, (1,0)->1, (1,1)->2, (0,1)->3, (0,2)->4 (every step has Manhattan distance 1).
inline void hilbert_encode(int num_bits, const int32_t* coords, size_t dims,
                           uint8_t* out) noexcept {
    const uint32_t max_coord = (1U << num_bits) - 1U;
    if (dims == 1) {
        const int32_t raw = coords[0];
        const uint32_t v =
                raw <= 0 ? 0U : (static_cast<uint32_t>(raw) > max_coord ? max_coord
                                                                        : static_cast<uint32_t>(raw));
        out[0] = static_cast<uint8_t>((v >> 24) & 0xFFU);
        out[1] = static_cast<uint8_t>((v >> 16) & 0xFFU);
        out[2] = static_cast<uint8_t>((v >> 8) & 0xFFU);
        out[3] = static_cast<uint8_t>(v & 0xFFU);
        return;
    }

    uint32_t stack_x[16];
    std::vector<uint32_t> heap_x;
    uint32_t* x = stack_x;
    if (dims > 16) {
        heap_x.resize(dims);
        x = heap_x.data();
    }
    for (size_t d = 0; d < dims; ++d) {
        const int32_t raw = coords[d];
        x[d] = raw <= 0 ? 0U
                        : (static_cast<uint32_t>(raw) > max_coord ? max_coord
                                                                  : static_cast<uint32_t>(raw));
    }

    if (num_bits > 1) {
        const uint32_t m = 1U << (num_bits - 1);
        // 1. Inverse undo of Skilling sub-hypercube rotations/reflections.
        for (uint32_t q = m; q > 1U; q >>= 1) {
            const uint32_t p = q - 1U;
            for (size_t i = 0; i < dims; ++i) {
                if ((x[i] & q) != 0U) {
                    x[0] ^= p;
                } else {
                    const uint32_t t = (x[0] ^ x[i]) & p;
                    x[0] ^= t;
                    x[i] ^= t;
                }
            }
        }
        // 2. Gray encode across dimensions.
        for (size_t i = 1; i < dims; ++i) {
            x[i] ^= x[i - 1];
        }
        uint32_t t = 0U;
        for (uint32_t q = m; q > 1U; q >>= 1) {
            if ((x[dims - 1] & q) != 0U) {
                t ^= (q - 1U);
            }
        }
        for (size_t i = 0; i < dims; ++i) {
            x[i] ^= t;
        }
    }

    // 3. Interleave transposed Gray bits from MSB (num_bits - 1) to LSB (0).
    const size_t total_bits = static_cast<size_t>(num_bits) * dims;
    if (total_bits <= 64) {
        uint64_t index = 0ULL;
        for (int b = num_bits - 1; b >= 0; --b) {
            for (size_t d = 0; d < dims; ++d) {
                index = (index << 1) | static_cast<uint64_t>((x[d] >> b) & 1U);
            }
        }
        for (int byte_idx = 7; byte_idx >= 0; --byte_idx) {
            out[byte_idx] = static_cast<uint8_t>(index & 0xFFULL);
            index >>= 8;
        }
        return;
    }

    const size_t out_bytes = (total_bits + 7) >> 3;
    std::memset(out, 0, out_bytes);
    size_t out_bit_pos = out_bytes * 8 - total_bits;
    for (int b = num_bits - 1; b >= 0; --b) {
        for (size_t d = 0; d < dims; ++d) {
            if (((x[d] >> b) & 1U) != 0U) {
                out[out_bit_pos >> 3] |= static_cast<uint8_t>(1U << (7U - (out_bit_pos & 7U)));
            }
            ++out_bit_pos;
        }
    }
}

} // namespace doris::delta_clustering
