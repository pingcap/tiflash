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

#include <Common/UTF8Helpers.h>
#include <Functions/CharUtil.h>
#include <Storages/DeltaMerge/Index/NGramBloomFilter.h>
#include <city.h>

#include <algorithm>

namespace DB::DM
{
namespace
{
// Each Unicode scalar occupies at most 21 bits, so a complete trigram fits
// in one integer. Keep the last three scalars across successive calls.
class Trigrams
{
public:
    template <typename Emit>
    void push(UInt32 codepoint, Emit emit)
    {
        static_assert(NGramBloomFilter::GramSize == 3);
        if (codepoint >= 'A' && codepoint <= 'Z')
            codepoint += 'a' - 'A';
        else if (codepoint >= 0x80)
            codepoint = CharUtil::unicodeToLower(codepoint);
        window = ((window << 21) | codepoint) & ((UInt64{1} << 63) - 1);
        if (++length >= NGramBloomFilter::GramSize)
            emit(CityHash_v1_0_2::Hash128to64({window, 0x9e3779b97f4a7c15ULL}));
    }

private:
    UInt64 window = 0;
    size_t length = 0;
};

UInt32 takeCodepoint(std::string_view & input)
{
    auto first = static_cast<UInt8>(input.front());
    if (first < 0x80)
    {
        input.remove_prefix(1);
        return first;
    }

    auto [rune, length] = UTF8::utf8Decode(input.data(), static_cast<UInt32>(input.size()));
    input.remove_prefix(length);
    return rune;
}

// Double hashing over a power-of-two bitmap. An odd stride visits distinct
// bits on the first HashCount probes, including when the high hash bits are zero.
template <typename Visit>
bool visitBits(UInt64 hash, Visit visit)
{
    constexpr size_t bit_count = NGramBloomFilter::Bytes * 8;
    static_assert((bit_count & (bit_count - 1)) == 0);
    UInt32 pos = static_cast<UInt32>(hash);
    const UInt32 stride = static_cast<UInt32>(hash >> 32) | 1;
    for (size_t i = 0; i < NGramBloomFilter::HashCount; ++i, pos += stride)
    {
        const auto bit = pos & (bit_count - 1);
        if (!visit(bit / 8, UInt8(1u << (bit % 8))))
            return false;
    }
    return true;
}
} // namespace

void NGramBloomFilter::add(std::string_view value)
{
    if (!covered)
        return;
    if (value.size() > MaxValueBytes)
    {
        covered = false;
        return;
    }

    Trigrams trigrams;
    while (!value.empty())
    {
        auto codepoint = takeCodepoint(value);
        if (codepoint == UTF8::UTF8_Error)
        {
            // A partial row can never establish a negative for the entire pack.
            covered = false;
            return;
        }
        trigrams.push(codepoint, [&](UInt64 hash) {
            visitBits(hash, [&](size_t byte, UInt8 mask) {
                bits[byte] |= mask;
                return true;
            });
        });
    }
}

std::vector<UInt64> NGramBloomFilter::compilePattern(std::string_view pattern, char escape)
{
    if (static_cast<UInt8>(escape) >= 0x80 || pattern.size() > MaxValueBytes)
        return {};

    // Every emitted gram is necessary. Bound probe costs for large patterns
    // by taking a subset, while still validating the complete pattern.
    constexpr size_t max_probes = 256;
    std::vector<UInt64> grams;
    Trigrams trigrams;
    while (!pattern.empty())
    {
        auto codepoint = takeCodepoint(pattern);
        if (codepoint == static_cast<UInt8>(escape))
        {
            if (!pattern.empty())
                codepoint = takeCodepoint(pattern);
            // A trailing escape stands for itself in the TiDB LIKE matcher.
        }
        else if (codepoint == '%' || codepoint == '_')
        {
            trigrams = {};
            continue;
        }
        if (codepoint == UTF8::UTF8_Error)
            return {};
        if (grams.size() < max_probes)
            trigrams.push(codepoint, [&](UInt64 hash) { grams.push_back(hash); });
    }
    std::sort(grams.begin(), grams.end());
    grams.erase(std::unique(grams.begin(), grams.end()), grams.end());
    return grams;
}

bool NGramBloomFilter::mayMatch(const std::vector<UInt64> & grams) const
{
    // A binary literal match implies equal normalized scalars. The same
    // implication holds after LOWER since its scalar mapping is idempotent.
    if (!covered)
        return true;

    return std::all_of(grams.begin(), grams.end(), [&](UInt64 hash) {
        return visitBits(hash, [&](size_t byte, UInt8 mask) { return (bits[byte] & mask) != 0; });
    });
}
} // namespace DB::DM
