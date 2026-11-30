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

#include <Core/Types.h>
#include <Functions/CharUtil.h>
#include <Storages/DeltaMerge/Index/NGramBloomFilter.h>
#include <TiDB/Collation/Collator.h>
#include <gtest/gtest.h>

#include <string>

namespace DB::DM::tests
{
namespace
{
auto compile(std::string_view pattern, char escape = '\\')
{
    return NGramBloomFilter::compilePattern(pattern, escape);
}

TEST(NGramBloomFilterTest, TrigramsAndOnDiskHash)
{
    EXPECT_TRUE(compile("%a_é%𐐀%价钱%").empty());
    EXPECT_EQ(compile("%a文𐐀%").size(), 1u);
    EXPECT_EQ(compile("abc"), compile("AbC"));
    EXPECT_EQ(compile("aaaaa_aaaaa"), compile("aaa"));

    NGramBloomFilter filter;
    filter.add("abc");
    ASSERT_EQ(compile("abc"), (std::vector<UInt64>{0x0eef94a6f2585e29ULL}));
    std::array<UInt8, NGramBloomFilter::Bytes> expected{};
    for (auto bit : {24105, 127696, 100215, 72734, 45253, 17772, 121363})
        expected[bit / 8] |= 1u << (bit % 8);
    EXPECT_EQ(filter.bits, expected);
}

TEST(NGramBloomFilterTest, EscapeAndWildcardBoundaries)
{
    EXPECT_EQ(compile("ab_cd%ef_ghi"), compile("ghi"));
    EXPECT_EQ(compile("ab!_!%!!cd!", '!'), compile("ab\\_\\%!cd!"));
    EXPECT_EQ(compile("ab!界", '!'), compile("ab界"));
    EXPECT_EQ(compile("ab!", '!'), compile("ab!"));
    EXPECT_EQ(compile("ab%%cd", '%'), compile("ab\\%cd"));
    EXPECT_EQ(compile("ab__cd", '_'), compile("ab\\_cd"));
    EXPECT_EQ(compile("aXxCd", 'X'), compile("axCd"));
    EXPECT_EQ(compile(std::string_view("ab\0%cd", 6), '\0'), compile("ab\\%cd"));
    EXPECT_TRUE(compile("object123", static_cast<char>(0xff)).empty());
}

TEST(NGramBloomFilterTest, PerPackUnionAndResidual)
{
    NGramBloomFilter filter;
    filter.add("ABC中国語");
    filter.add("def-12 /345");
    EXPECT_TRUE(filter.covered);
    EXPECT_TRUE(filter.mayMatch(compile("%中国語%")));
    EXPECT_TRUE(filter.mayMatch(compile("%F-12 /3%")));
    EXPECT_FALSE(filter.mayMatch(compile("%語de%"))); // no gram across rows
    EXPECT_TRUE(filter.mayMatch(compile("%345%ABC%"))); // different rows, residual must decide
    EXPECT_FALSE(filter.mayMatch(compile("%a rare phrase%")));
    EXPECT_TRUE(filter.mayMatch(compile("%a%")));
}

TEST(NGramBloomFilterTest, Coverage)
{
    NGramBloomFilter filter;
    EXPECT_FALSE(filter.mayMatch(compile("%rare%"))); // empty or all-NULL pack
    filter.add("");
    filter.add("Admiral-0123");
    EXPECT_TRUE(filter.mayMatch(compile("%admiral-0123%")));
    EXPECT_FALSE(filter.mayMatch(compile("%zzzzzz%")));
    filter.add("Key");
    EXPECT_TRUE(filter.mayMatch(compile("%key%"))); // LOWER(Key) = key
    EXPECT_TRUE(filter.mayMatch(compile("%Key%")));
    filter.add("İT界ΑБ");
    EXPECT_TRUE(filter.mayMatch(compile("it界αб")));
    EXPECT_FALSE(filter.mayMatch(compile("a rare phrase")));

    for (std::string_view invalid : {"\x80", "\xc0\x80", "\xe0\xa0", "\xed\xa0\x80", "\xf4\x90\x80\x80"})
    {
        NGramBloomFilter partial;
        partial.add("complete prefix");
        partial.add(std::string("another prefix") + std::string(invalid));
        EXPECT_FALSE(partial.covered);
        partial.add("a later row");
        EXPECT_TRUE(partial.mayMatch(compile("absent")));
        EXPECT_TRUE(compile(std::string("literal%") + std::string(invalid)).empty());
        EXPECT_TRUE(compile(std::string("literal\\") + std::string(invalid)).empty());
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

TEST(NGramBloomFilterTest, BoundedWork)
{
    std::string text(NGramBloomFilter::MaxValueBytes, 'a');
    text.replace(text.size() - 4, 4, "tail");
    NGramBloomFilter filter;
    filter.add(text);
    EXPECT_TRUE(filter.covered);
    EXPECT_TRUE(filter.mayMatch(compile("%tail")));
    filter.add(text + "!");
    EXPECT_FALSE(filter.covered);
    EXPECT_TRUE(filter.mayMatch(compile("absent")));
    EXPECT_TRUE(compile(text + "!").empty());
    EXPECT_TRUE(compile(std::string(8192, 'a') + "\xff").empty());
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
                NGramBloomFilter filter;
                filter.add(row);
                EXPECT_TRUE(filter.mayMatch(compile(pattern, '!')));
            }
}
} // namespace
} // namespace DB::DM::tests
