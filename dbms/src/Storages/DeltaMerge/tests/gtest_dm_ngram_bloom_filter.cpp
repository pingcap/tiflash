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
#include <Core/Types.h>
#include <Functions/CharUtil.h>
#include <IO/Endian.h>
#include <Poco/SHA2Engine.h>
#include <Storages/DeltaMerge/Index/NGramBloomFilter.h>
#include <TiDB/Collation/Collator.h>
#include <TiDB/Schema/NGramBloomIndex.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <magic_enum.hpp>
#include <random>
#include <string>

namespace DB::DM::tests
{
namespace
{
auto compileTrigrams(std::string_view pattern, char escape = '\\')
{
    return NGramBloomFilter::compilePattern(pattern, escape, NGramSize::Trigram);
}

TEST(NGramBloomFilterTest, ValidatesGramSize)
{
    EXPECT_EQ(tryParseNGramSize(2), NGramSize::Bigram);
    EXPECT_EQ(tryParseNGramSize(3), NGramSize::Trigram);
    EXPECT_FALSE(tryParseNGramSize(0));
    EXPECT_FALSE(tryParseNGramSize(1));
    EXPECT_FALSE(tryParseNGramSize(4));
    EXPECT_FALSE(tryParseNGramSize(256 + 2));
    EXPECT_FALSE(tryParseNGramSize(256 + 3));
    EXPECT_FALSE(tryParseNGramSize((UInt64{1} << 32) + 3));

    constexpr auto invalid = static_cast<NGramSize>(4);
    EXPECT_TRUE(NGramBloomFilter::compilePattern("needle", '!', invalid).empty());
    EXPECT_ANY_THROW(NGramBloomFilter{invalid});
}

TEST(NGramBloomFilterTest, TrigramsAndOnDiskHash)
{
    EXPECT_TRUE(compileTrigrams("%a_é%𐐀%价钱%").empty());
    EXPECT_EQ(compileTrigrams("%a文𐐀%").size(), 1u);
    EXPECT_EQ(compileTrigrams("abc"), compileTrigrams("AbC"));
    EXPECT_EQ(compileTrigrams("aaaaa_aaaaa"), compileTrigrams("aaa"));

    NGramBloomFilter filter(NGramSize::Trigram);
    filter.add("abc");
    ASSERT_EQ(compileTrigrams("abc"), (std::vector<UInt64>{0x0eef94a6f2585e29ULL}));
    std::array<UInt8, NGramBloomFilter::Bytes> expected{};
    for (auto bit : {24105, 127696, 100215, 72734, 45253, 17772, 121363})
        expected[bit / 8] |= 1u << (bit % 8);
    EXPECT_EQ(filter.bitmap(), expected);

    const auto payload = NGramBloomPayload::encode(filter);
    ASSERT_EQ(payload.params.hash_count, 7u);
    ASSERT_EQ(payload.params.logical_bytes, 2u); // seven set bits fit the density target at 16 bits
    EXPECT_EQ(payload.bytes, (std::vector<UInt8>{0xa9, 0x52}));
    const auto hash = compileTrigrams("abc")[0];
    EXPECT_TRUE(payload.mayMatch({hash, hash ^ (UInt64{1} << 17)}));
    // This hash becomes a false positive at the smaller mask.
    EXPECT_FALSE(filter.mayMatch({hash ^ (UInt64{1} << 4)}));
    EXPECT_TRUE(payload.mayMatch({hash ^ (UInt64{1} << 4)}));
}

TEST(NGramBloomFilterTest, BigramsUseTwoNormalizedUnicodeScalars)
{
    const auto bigrams = [](std::string_view pattern) {
        return NGramBloomFilter::compilePattern(pattern, '!', NGramSize::Bigram);
    };
    EXPECT_EQ(bigrams("ab"), (std::vector<UInt64>{0x836a9a4ad8b14e1aULL}));
    EXPECT_TRUE(bigrams("%界%").empty());
    EXPECT_TRUE(bigrams("%界_文%").empty());
    EXPECT_EQ(bigrams("界_𐐀文"), bigrams("𐐨文"));
    EXPECT_EQ(bigrams("a%Kb"), bigrams("kb"));
    EXPECT_EQ(bigrams("a!_"), bigrams("A!_"));
    EXPECT_EQ(bigrams("%界文字%").size(), 2U);

    NGramBloomFilter filter(NGramSize::Bigram);
    filter.add("甲针线乙");
    filter.add("KB");
    const auto payload = NGramBloomPayload::encode(filter);
    EXPECT_TRUE(payload.mayMatch(bigrams("针线")));
    EXPECT_TRUE(payload.mayMatch(bigrams("kb")));
}

TEST(NGramBloomFilterTest, EscapeAndWildcardBoundaries)
{
    EXPECT_EQ(compileTrigrams("ab_cd%ef_ghi"), compileTrigrams("ghi"));
    EXPECT_EQ(compileTrigrams("ab!_!%!!cd!", '!'), compileTrigrams("ab\\_\\%!cd!"));
    EXPECT_EQ(compileTrigrams("ab!界", '!'), compileTrigrams("ab界"));
    EXPECT_EQ(compileTrigrams("ab!", '!'), compileTrigrams("ab!"));
    EXPECT_EQ(compileTrigrams("ab%%cd", '%'), compileTrigrams("ab\\%cd"));
    EXPECT_EQ(compileTrigrams("ab__cd", '_'), compileTrigrams("ab\\_cd"));
    EXPECT_EQ(compileTrigrams("aXxCd", 'X'), compileTrigrams("axCd"));
    EXPECT_EQ(compileTrigrams(std::string_view("ab\0%cd", 6), '\0'), compileTrigrams("ab\\%cd"));
    EXPECT_TRUE(compileTrigrams("object123", static_cast<char>(0xff)).empty());
}

TEST(NGramBloomFilterTest, PerPackUnionAndResidual)
{
    NGramBloomFilter filter(NGramSize::Trigram);
    filter.add("ABC中国語");
    filter.add("def-12 /345");
    EXPECT_TRUE(filter.covered);
    EXPECT_TRUE(filter.mayMatch(compileTrigrams("%中国語%")));
    EXPECT_TRUE(filter.mayMatch(compileTrigrams("%F-12 /3%")));
    EXPECT_FALSE(filter.mayMatch(compileTrigrams("%語de%"))); // no gram across rows
    EXPECT_TRUE(filter.mayMatch(compileTrigrams("%345%ABC%"))); // different rows, residual must decide
    EXPECT_FALSE(filter.mayMatch(compileTrigrams("%a rare phrase%")));
    EXPECT_TRUE(filter.mayMatch(compileTrigrams("%a%")));
}

TEST(NGramBloomFilterTest, Coverage)
{
    NGramBloomFilter filter(NGramSize::Trigram);
    EXPECT_FALSE(filter.mayMatch(compileTrigrams("%rare%"))); // empty or all-NULL pack
    filter.add("");
    filter.add("Admiral-0123");
    EXPECT_TRUE(filter.mayMatch(compileTrigrams("%admiral-0123%")));
    EXPECT_FALSE(filter.mayMatch(compileTrigrams("%zzzzzz%")));
    filter.add("Key");
    EXPECT_TRUE(filter.mayMatch(compileTrigrams("%key%"))); // LOWER(Key) = key
    EXPECT_TRUE(filter.mayMatch(compileTrigrams("%Key%")));
    filter.add("İT界ΑБ");
    EXPECT_TRUE(filter.mayMatch(compileTrigrams("it界αб")));
    EXPECT_FALSE(filter.mayMatch(compileTrigrams("a rare phrase")));

    for (std::string_view invalid : {"\x80", "\xc0\x80", "\xe0\xa0", "\xed\xa0\x80", "\xf4\x90\x80\x80"})
    {
        NGramBloomFilter partial(NGramSize::Trigram);
        partial.add("complete prefix");
        partial.add(std::string("another prefix") + std::string(invalid));
        EXPECT_FALSE(partial.covered);
        partial.add("a later row");
        EXPECT_TRUE(partial.mayMatch(compileTrigrams("absent")));
        EXPECT_TRUE(compileTrigrams(std::string("literal%") + std::string(invalid)).empty());
        EXPECT_TRUE(compileTrigrams(std::string("literal\\") + std::string(invalid)).empty());
    }
}

TEST(NGramBloomFilterTest, ExecutorLowerIsIdempotentForEveryUnicodeScalar)
{
    for (Int32 codepoint = 0; codepoint <= CharUtil::MaxRune; ++codepoint)
    {
        if (codepoint >= 0xd800 && codepoint <= 0xdfff)
            continue;
        const auto lower = CharUtil::unicodeToLower(codepoint);
        ASSERT_EQ(lower, CharUtil::unicodeToLower(lower)) << codepoint;
    }
}

TEST(NGramBloomFilterTest, UnicodeLowerMappingForNormalizationId1)
{
    // Hash the lowercase output for each Unicode scalar in order, as a little-endian UInt32.
    Poco::SHA2Engine digest(Poco::SHA2Engine::SHA_256);
    for (Int32 codepoint = 0; codepoint <= CharUtil::MaxRune; ++codepoint)
    {
        if (codepoint >= 0xd800 && codepoint <= 0xdfff)
            continue;
        const auto lower = toLittleEndian(static_cast<UInt32>(CharUtil::unicodeToLower(codepoint)));
        digest.update(&lower, sizeof(lower));
    }
    EXPECT_EQ(
        Poco::DigestEngine::digestToHex(digest.digest()),
        "10a1522878b42be935ecf849f2689253e6818040e1f683683336581cebb3fd47")
        << "Changing the mapping requires a new on-disk NGram Bloom normalization ID.";
}

TEST(NGramBloomFilterTest, BoundedWork)
{
    std::string text(NGramBloomFilter::MaxValueBytes, 'a');
    text.replace(text.size() - 4, 4, "tail");
    NGramBloomFilter filter(NGramSize::Trigram);
    filter.add(text);
    EXPECT_TRUE(filter.covered);
    EXPECT_TRUE(filter.mayMatch(compileTrigrams("%tail")));
    filter.add(text + "!");
    EXPECT_FALSE(filter.covered);
    EXPECT_TRUE(filter.mayMatch(compileTrigrams("absent")));
    EXPECT_TRUE(compileTrigrams(text + "!").empty());
    EXPECT_TRUE(compileTrigrams(std::string(8192, 'a') + "\xff").empty());
}

class NGramBloomProbeCountTest : public ::testing::TestWithParam<UInt32>
{
};

INSTANTIATE_TEST_CASE_P(All, NGramBloomProbeCountTest, ::testing::Range(1u, 8u));

TEST_P(NGramBloomProbeCountTest, NearSaturationStopsConstruction)
{
    NGramBloomFilter filter(NGramSize::Trigram, GetParam());
    std::mt19937_64 random(11390);
    // Stop within the row that crosses the density limit; later rows cannot lower occupancy.
    for (size_t row = 0; row < 16384 && filter.covered; ++row)
    {
        String value;
        for (size_t i = 0; i < 64; ++i)
        {
            char bytes[4];
            size_t length = 0;
            UTF8::utf8Encode(bytes, length, 0x4e00 + random() % 8192);
            value.append(bytes, length);
        }
        filter.add(value);
    }
    ASSERT_FALSE(filter.covered);
    size_t zero_bits = 0;
    for (auto byte : filter.bitmap())
        zero_bits += 8 - std::popcount(byte);
    constexpr std::array<size_t, 7> expected_zero_bits{5557, 2808, 1879, 1411, 1130, 942, 808};
    EXPECT_EQ(zero_bits, expected_zero_bits[GetParam() - 1]);
    EXPECT_ANY_THROW(NGramBloomPayload::encode(filter));

    // The builder must remain disabled, including for later matching rows and
    // invalid/oversized input. An uncovered pack can never prove a negative.
    const auto bits = filter.bitmap();
    filter.add("a matching needle added after saturation");
    filter.add(String(NGramBloomFilter::MaxValueBytes + 1, 'x'));
    filter.add("\xff");
    EXPECT_EQ(filter.bitmap(), bits);
    EXPECT_FALSE(filter.covered);
    EXPECT_TRUE(filter.mayMatch(compileTrigrams("%needle%")));
    EXPECT_TRUE(filter.mayMatch(compileTrigrams("%guaranteed absent phrase%")));
}

TEST_P(NGramBloomProbeCountTest, FoldingUsesSmallestAcceptableBitmap)
{
    NGramBloomFilter filter(NGramSize::Trigram, GetParam());
    filter.add("ab");
    auto empty = NGramBloomPayload::encode(filter);
    ASSERT_TRUE(empty.isValid());
    EXPECT_EQ(empty.params.logical_bytes, 1u);
    EXPECT_EQ(empty.bytes, (std::vector<UInt8>{0}));
    EXPECT_TRUE(empty.mayMatch({}));
    EXPECT_FALSE(empty.mayMatch(compileTrigrams("abc")));

    std::mt19937_64 rows(11390);
    // Together these grams occupy exactly 8 of 16 bits at k=6 and k=7.
    // The 2-byte fold meets the target at k=7, but exceeds it at k=6.
    filter.add("abc");
    filter.add("but");
    size_t row = 0;
    size_t last_size = 0;
    for (size_t row_count : {0, 5, 30, 200, 1200})
    {
        String value;
        for (; row < row_count; ++row)
        {
            value.clear();
            for (size_t i = 0; i < 64; ++i)
            {
                char bytes[4];
                size_t length = 0;
                UTF8::utf8Encode(bytes, length, 0x4e00 + rows() % 8192);
                value.append(bytes, length);
            }
            filter.add(value);
        }
        ASSERT_TRUE(filter.covered);
        auto payload = NGramBloomPayload::encode(filter);
        ASSERT_TRUE(payload.isValid());
        ASSERT_EQ(payload.params.hash_count, GetParam());
        ASSERT_GE(payload.bytes.size(), last_size);
        last_size = payload.bytes.size();
        EXPECT_TRUE(filter.mayMatch(compileTrigrams("abc")));
        EXPECT_TRUE(payload.mayMatch(compileTrigrams("abc")));
        EXPECT_TRUE(payload.mayMatch(compileTrigrams("but")));
        if (!value.empty())
            EXPECT_TRUE(payload.mayMatch(compileTrigrams(value)));

        // Independent reference: project every original byte modulo the target
        // byte count and choose the first size meeting the density bound.
        for (size_t size = 1; size <= NGramBloomFilter::Bytes; size *= 2)
        {
            std::vector<UInt8> expected(size);
            for (size_t i = 0; i < filter.bitmap().size(); ++i)
                expected[i % size] |= filter.bitmap()[i];
            size_t occupied = 0;
            for (auto byte : expected)
                occupied += std::popcount(byte);
            const double density = static_cast<double>(occupied) / (size * 8);
            if ((density <= 0.5 && std::pow(density, GetParam()) <= 0.01) || size == NGramBloomFilter::Bytes)
            {
                EXPECT_EQ(payload.bytes, expected);
                break;
            }
        }
    }
    EXPECT_EQ(last_size, NGramBloomFilter::Bytes);
}

TEST(NGramBloomFilterTest, ValidatesEntryParametersAndRawPayload)
{
    EXPECT_ANY_THROW(NGramBloomFilter(NGramSize::Trigram, 0));
    EXPECT_ANY_THROW(NGramBloomFilter(NGramSize::Trigram, 8));
    EXPECT_ANY_THROW(NGramBloomFilter(NGramSize::Trigram, (UInt64{1} << 32) + 3));
    size_t supported = 0;
    for (unsigned packed = 0; packed <= 255; ++packed)
    {
        const auto params = NGramBloomParameters::unpack(packed);
        const auto exponent = packed >> 3;
        ASSERT_EQ(params.has_value(), exponent <= 14 && (packed & 7) != 0);
        if (!params)
            continue;
        ++supported;
        EXPECT_EQ(params->hash_count, packed & 7);
        EXPECT_EQ(params->logical_bytes, 1u << exponent);
        EXPECT_EQ(params->pack(), packed);
    }
    ASSERT_EQ(supported, 15u * 7u);

    EXPECT_FALSE(NGramBloomParameters::supports(1, 3));
    EXPECT_FALSE(NGramBloomParameters::supports(8, 16));
    EXPECT_FALSE(NGramBloomParameters::supports(0, 16));
    EXPECT_FALSE(NGramBloomParameters::supports(1, UInt64{1} << 32));
    EXPECT_FALSE((NGramBloomPayload{{1, 1}, {}}.isValid()));
    EXPECT_FALSE((NGramBloomPayload{{7, 2}, {0}}.isValid()));
    EXPECT_FALSE((NGramBloomPayload{{7, 1}, {0, 0}}.isValid()));
    EXPECT_FALSE((NGramBloomPayload{{7, 2}, {0xff, 0xff}}.isValid()));
    EXPECT_TRUE((NGramBloomPayload{{7, 1}, {0}}.isValid()));
}

TEST(NGramBloomFilterTest, ProbesUseActualPerEntryHashCountAndSize)
{
    const auto hash = compileTrigrams("abc")[0];
    const std::array<size_t, 7> positions{24105, 127696, 100215, 72734, 45253, 17772, 121363};
    for (UInt32 k : {1, 2, 7})
    {
        for (UInt32 size : {8, 64, 16384})
        {
            // Construct fresh bytes using exactly k known positions. Relabeling
            // a seven-probe bitmap would not test the reader's stored parameters.
            NGramBloomPayload payload{{k, size}, std::vector<UInt8>(size)};
            for (size_t i = 0; i < k; ++i)
            {
                const auto bit = positions[i] % (size * 8);
                payload.bytes[bit / 8] |= UInt8(1u << (bit % 8));
            }
            ASSERT_TRUE(payload.isValid());
            EXPECT_TRUE(payload.mayMatch({hash}));
            EXPECT_TRUE(payload.mayMatch({hash ^ (UInt64(size) * 8)}));
            // Keep the first probe unchanged and vary the odd stride.
            EXPECT_EQ(payload.mayMatch({hash ^ (UInt64{1} << 33)}), k == 1);
        }
    }
}

TEST(NGramBloomFilterTest, NecessaryGramsSurviveLiteralAndWildcardCombinations)
{
    // Generate matches by construction, including wildcard escapes, escaped
    // ordinary letters, trailing escapes, supplementary scalars and NULs.
    struct Fragment
    {
        std::string pattern;
        std::string text;
    };
    const std::vector<Fragment> pieces = {
        {"Ab", "Ab"},
        {"lower", "lower"},
        {"a01-", "a01-"},
        {"界𐐀", "界𐐀"},
        {"!_", "_"},
        {"!%", "%"},
        {"!!", "!"},
        {"!É", "É"},
        {"_", "猫"},
        {"%", ""},
        {"%", "long suffix"},
        {std::string(1, '\0'), std::string(1, '\0')},
    };
    const auto collator = TiDB::ITiDBCollator::getCollator(TiDB::ITiDBCollator::UTF8MB4_BIN);
    const auto matcher = collator->pattern();
    for (const auto & first : pieces)
        for (const auto & middle : pieces)
            for (const auto & last : pieces)
            {
                // End with a literal escape to cover the matcher's trailing-escape rule.
                std::string pattern = first.pattern + middle.pattern + last.pattern + "!";
                std::string row = first.text + middle.text + last.text + "!";
                matcher->compile(pattern, '!');
                ASSERT_TRUE(matcher->match(row.data(), row.size()));
                for (auto gram_size : magic_enum::enum_values<NGramSize>())
                {
                    NGramBloomFilter filter(gram_size);
                    filter.add(row);
                    const auto grams = NGramBloomFilter::compilePattern(pattern, '!', gram_size);
                    EXPECT_TRUE(filter.mayMatch(grams));
                    EXPECT_TRUE(NGramBloomPayload::encode(filter).mayMatch(grams));
                }
            }
}
} // namespace
} // namespace DB::DM::tests
