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

#include <Common/Exception.h>
#include <Common/UTF8Helpers.h>
#include <Functions/CharUtil.h>
#include <Storages/DeltaMerge/Index/NGramBloomFilter.h>
#include <TiDB/Schema/NGramBloomIndex.h>
#include <city.h>

#include <algorithm>
#include <bit>
#include <cmath>

namespace DB::DM
{
namespace
{
constexpr UInt32 default_bit_count = NGramBloomFilter::Bytes * 8;

bool isValidNGramSize(NGramSize size)
{
    return parseNGramSize(static_cast<UInt8>(size)).has_value();
}

// Two or three normalized Unicode scalars fit in a UInt64 at 21 bits per scalar.
// The mask retains the last 42 or 63 bits for the chosen gram size.
class NGramWindow
{
public:
    explicit NGramWindow(NGramSize gram_size_)
        : gram_size(static_cast<UInt8>(gram_size_))
        , mask((UInt64{1} << (21 * gram_size)) - 1)
    {}

    void reset() { length = 0; }

    template <typename Emit>
    void push(UInt32 codepoint, Emit emit)
    {
        if (codepoint >= 'A' && codepoint <= 'Z')
            codepoint += 'a' - 'A';
        else if (codepoint >= 0x80)
            codepoint = CharUtil::unicodeToLower(codepoint);
        window = ((window << 21) | codepoint) & mask;
        if (++length >= gram_size)
            emit(CityHash_v1_0_2::Hash128to64({window, 0x9e3779b97f4a7c15ULL}));
    }

private:
    const UInt8 gram_size;
    const UInt64 mask;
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
// bits on the first k probes, including when the high hash bits are zero.
template <typename Visit>
bool visitBits(UInt64 hash, NGramBloomParameters params, Visit visit)
{
    const auto bit_mask = params.logical_bytes * 8 - 1;
    auto pos = static_cast<UInt32>(hash);
    const UInt32 stride = static_cast<UInt32>(hash >> 32) | 1;
    for (UInt32 i = 0; i < params.hash_count; ++i, pos += stride)
    {
        if (!visit(pos & bit_mask))
            return false;
    }
    return true;
}

UInt8 bitMask(UInt32 bit)
{
    return static_cast<UInt8>(1u << (bit % 8));
}

template <typename TestBit>
bool containsGrams(const std::vector<UInt64> & grams, NGramBloomParameters params, TestBit test_bit)
{
    return std::all_of(grams.begin(), grams.end(), [&](UInt64 hash) { return visitBits(hash, params, test_bit); });
}

} // namespace

NGramBloomFilter::NGramBloomFilter(NGramSize gram_size_, UInt64 hash_count_)
    : gram_size(gram_size_)
{
    RUNTIME_CHECK(isValidNGramSize(gram_size));
    RUNTIME_CHECK(NGramBloomParameters::supports(hash_count_, Bytes));
    hash_count = static_cast<UInt32>(hash_count_);
    // Stop when even 16 distinct absent grams pass with probability >= 1/2
    // in the independent-bit model: (set_bits / total_bits)^(16 * k) >= 1/2.
    saturation_bits = static_cast<UInt32>(std::ceil(default_bit_count * std::exp2(-1.0 / (16 * hash_count))));
}

void NGramBloomFilter::add(std::string_view value)
{
    if (!covered)
        return;
    if (value.size() > MaxValueBytes)
    {
        covered = false;
        return;
    }

    NGramWindow window(gram_size);
    while (covered && !value.empty())
    {
        auto codepoint = takeCodepoint(value);
        if (codepoint == UTF8::UTF8_Error)
        {
            // A partial row can never establish a negative for the entire pack.
            covered = false;
            return;
        }
        window.push(codepoint, [&](UInt64 hash) {
            visitBits(hash, {hash_count, Bytes}, [&](UInt32 bit) {
                const auto byte = bit / 8;
                const auto mask = bitMask(bit);
                if ((bits[byte] & mask) == 0)
                {
                    bits[byte] |= mask;
                    if (++set_bits == saturation_bits)
                    {
                        covered = false;
                        return false;
                    }
                }
                return true;
            });
        });
    }
}

std::vector<UInt64> NGramBloomFilter::compilePattern(std::string_view pattern, char escape, NGramSize gram_size)
{
    if (!isValidNGramSize(gram_size) || static_cast<UInt8>(escape) >= 0x80 || pattern.size() > MaxValueBytes)
        return {};

    // Every emitted gram is necessary. Bound probe costs for large patterns
    // by taking a subset, while still validating the complete pattern.
    // TODO: If repetitive prefixes hurt pruning in practice, consider counting
    // only distinct gram hashes toward this limit.
    constexpr size_t max_probes = 256;
    std::vector<UInt64> grams;
    NGramWindow window(gram_size);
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
            window.reset();
            continue;
        }
        if (codepoint == UTF8::UTF8_Error)
            return {};
        if (grams.size() < max_probes)
            window.push(codepoint, [&](UInt64 hash) { grams.push_back(hash); });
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

    return containsGrams(grams, {hash_count, Bytes}, [&](UInt32 bit) { return (bits[bit / 8] & bitMask(bit)) != 0; });
}

bool NGramBloomParameters::supports(UInt64 hash_count, UInt64 logical_bytes)
{
    return hash_count >= 1 && hash_count <= NGramBloomFilter::MaxHashCount && std::has_single_bit(logical_bytes)
        && logical_bytes <= NGramBloomFilter::Bytes;
}

UInt8 NGramBloomParameters::pack() const
{
    RUNTIME_CHECK(supports(hash_count, logical_bytes));
    return static_cast<UInt8>((std::countr_zero(logical_bytes) << 3) | hash_count);
}

std::optional<NGramBloomParameters> NGramBloomParameters::unpack(UInt8 packed)
{
    const UInt32 bytes = UInt32{1} << (packed >> 3);
    const UInt32 probes = packed & 7;
    if (!supports(probes, bytes))
        return {};
    return NGramBloomParameters{probes, bytes};
}

NGramBloomPayload NGramBloomPayload::encode(const NGramBloomFilter & filter)
{
    RUNTIME_CHECK(filter.covered);
    if (filter.set_bits == 0)
        return {{filter.hash_count, 1}, {0}};

    // With a power-of-two mask each pair of positions separated by half the
    // original bit count maps to the same folded bit. Density cannot decrease
    // when halving. Keep the last accepted bitmap until the next size is tested.
    const UInt8 * data = filter.bits.data();
    UInt32 size = filter.bits.size();
    std::array<UInt8, NGramBloomFilter::Bytes - 1> workspace{};
    UInt8 * next = workspace.data();
    // For one absent gram the estimated false-positive probability is density^k.
    // Cap folding at 1% estimated probability and at 50% density.
    const double max_density = std::min(0.5, std::pow(0.01, 1.0 / filter.hash_count));
    auto max_set_bits = static_cast<UInt32>(size * 8 * max_density);
    if (filter.set_bits <= max_set_bits)
    {
        while (size > 1)
        {
            const UInt32 half = size / 2;
            UInt32 occupied = 0;
            for (UInt32 i = 0; i < half; ++i)
            {
                next[i] = data[i] | data[half + i];
                occupied += std::popcount(next[i]);
            }
            max_set_bits /= 2;
            if (occupied > max_set_bits)
                break;
            data = next;
            next += half;
            size = half;
        }
    }
    // The DMFile writer retains these vectors until finalization. Allocate only the selected size.
    return {{filter.hash_count, size}, {data, data + size}};
}

bool NGramBloomPayload::isValid() const
{
    return NGramBloomParameters::supports(params.hash_count, params.logical_bytes)
        && bytes.size() == params.logical_bytes
        && std::any_of(bytes.begin(), bytes.end(), [](UInt8 byte) { return byte != 0xff; });
}

bool NGramBloomPayload::mayMatch(const std::vector<UInt64> & grams) const
{
    return containsGrams(grams, params, [&](UInt32 bit) { return (bytes[bit / 8] & bitMask(bit)) != 0; });
}
} // namespace DB::DM
