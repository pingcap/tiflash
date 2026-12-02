// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#include <Core/Types.h>
#include <TiDB/Schema/NGramBloomIndex.h>

#include <array>
#include <memory>
#include <optional>
#include <string_view>
#include <vector>

namespace DB::DM
{

/// Scratch bitmap for building one DMFile pack with seven hash probes.
struct NGramBloomFilter
{
    static constexpr size_t HashCount = 7;
    static constexpr size_t Bytes = 16 * 1024;
    static constexpr size_t MaxValueBytes = 1024 * 1024;
    // At 808 remaining zero bits the independent-bit model gives at least
    // 50% pass probability even with 16 distinct missing grams and 7 probes.
    static constexpr size_t NearSaturationZeroBits = 808;

    explicit NGramBloomFilter(UInt8 gram_size_ = DefaultNGramBloomGramSize);
    void add(std::string_view value);
    static std::vector<UInt64> compilePattern(
        std::string_view pattern,
        char escape,
        UInt8 gram_size = DefaultNGramBloomGramSize);
    bool mayMatch(const std::vector<UInt64> & grams) const;
    const auto & bitmap() const { return bits; }

    bool covered = true;

private:
    friend struct NGramBloomPayload;
    UInt8 gram_size;
    std::array<UInt8, Bytes> bits{};
    // Construction-only occupancy at the original (unfolded) size.
    UInt32 set_bits = 0;
};

/// Each raw entry records its physical size and the number of probes used to build it.
struct NGramBloomParameters
{
    UInt32 hash_count = NGramBloomFilter::HashCount;
    UInt32 logical_bytes = NGramBloomFilter::Bytes;

    static bool supports(UInt64 hash_count, UInt64 logical_bytes);
    UInt8 pack() const;
    static std::optional<NGramBloomParameters> unpack(UInt8 packed);
};

/// Bit 0 is the low bit of byte 0. Folding ORs bits that share the smaller mask.
struct NGramBloomPayload
{
    NGramBloomParameters params;
    std::vector<UInt8> bytes;

    static NGramBloomPayload encode(const NGramBloomFilter & filter);
    bool isValid() const;
    bool mayMatch(const std::vector<UInt64> & grams) const;
};

/// A null entry means that the pack has no loaded summary.
using NGramBloomPacks = std::vector<std::shared_ptr<const NGramBloomPayload>>;

} // namespace DB::DM
