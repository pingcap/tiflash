// Copyright 2023 PingCAP, Inc.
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

#include <Debug/TiFlashTestEnv.h>
#include <Interpreters/Context.h>
#include <Interpreters/Settings.h>
#include <Storages/DeltaMerge/File/DMFileWriter.h>
#include <TestUtils/ConfigTestUtils.h>
#include <gtest/gtest.h>

#include <future>

namespace DB::tests
{
namespace
{
constexpr auto budget = "dt_ngram_bloom_max_pack_input_bytes";
constexpr auto hashes = "dt_ngram_bloom_hash_count";

TEST(NGramBloomSettings, StrictUInt64)
{
    Settings settings;
    for (UInt64 count = 1; count <= 7; ++count)
    {
        settings.set(hashes, std::to_string(count));
        EXPECT_EQ(settings.dt_ngram_bloom_hash_count.get(), count);
    }
    for (UInt64 bytes : {0, 1, 524288, 1048576, 4194304, 8388608})
    {
        settings.set(budget, std::to_string(bytes));
        EXPECT_EQ(settings.dt_ngram_bloom_max_pack_input_bytes.get(), bytes);
    }
    settings.set(budget, String("18446744073709551615"));
    EXPECT_EQ(settings.dt_ngram_bloom_max_pack_input_bytes.get(), std::numeric_limits<UInt64>::max());
    settings.dt_ngram_bloom_max_pack_input_bytes = UInt64{524288};
    settings.dt_ngram_bloom_hash_count = UInt64{3};
    for (const auto * key : {budget, hashes})
    {
        for (const auto * value :
             {"",
              " ",
              "-1",
              "1.5",
              "3.5",
              "3junk",
              "2MiB",
              "512KB",
              "garbage",
              "3 ",
              " 3",
              "18446744073709551616",
              "18446744073709551619"})
        {
            SCOPED_TRACE(value);
            EXPECT_THROW(settings.set(key, String(value)), Exception);
        }
        EXPECT_THROW(settings.set(key, Field(Int64{-1})), Exception);
        EXPECT_THROW(settings.set(key, Field(3.5)), Exception);
        EXPECT_THROW(settings.set(key, Field(String("3junk"))), Exception);
    }
    for (const auto * value : {"0", "8", "4294967299"})
        EXPECT_THROW(settings.set(hashes, String(value)), Exception);
    EXPECT_THROW(settings.dt_ngram_bloom_hash_count = 0, Exception);
    EXPECT_THROW(settings.dt_ngram_bloom_hash_count = 3.5, Exception);
    EXPECT_THROW(settings.dt_ngram_bloom_max_pack_input_bytes = -1, Exception);
    EXPECT_EQ(settings.dt_ngram_bloom_max_pack_input_bytes.get(), 524288u);
    EXPECT_EQ(settings.dt_ngram_bloom_hash_count.get(), 3u);
}

TEST(NGramBloomSettings, IgnoreInvalidSettingsInUnusedProfile)
{
    auto context = Context::createGlobal(Context::ApplicationType::LOCAL);
    const auto config = loadConfigFromString(R"(
[profiles.default]
dt_ngram_bloom_hash_count = 3
[profiles.unused]
dt_ngram_bloom_hash_count = 8
dt_ngram_bloom_max_pack_input_bytes = -1
)");

    ASSERT_NO_THROW(context->setUsersConfig(config));
    context->setDefaultProfiles();
    EXPECT_EQ(context->getSettingsRef().dt_ngram_bloom_hash_count.get(), 3u);
}

TEST(NGramBloomSettings, ProfileAndWriterReload)
{
    auto config = [](const String & bytes, const String & count) {
        return loadConfigFromString(fmt::format("[profiles.default]\n{}={}\n{}={}\n", budget, bytes, hashes, count));
    };
    auto context = TiFlashTestEnv::getContext();
    auto options = [&] {
        return DM::DMFileWriter::Options(*context, {{2, 3}});
    };
    auto first = config("0", "\"3\"");
    const auto second = config("\"1048576\"", "7");
    context->getSettingsRef().setProfile("default", *first);
    const auto initial = options();
    for (auto bad :
         {config("1048576", "3.0"), config("1048576", "\"3junk\""), config("1.5", "7"), config("\"2MiB\"", "7")})
    {
        EXPECT_THROW(Settings{}.setProfile("default", *bad), Exception);
        EXPECT_THROW(context->reloadDeltaTreeConfig(*bad), Exception);
        EXPECT_THROW(context->setUsersConfig(bad), Exception);
        EXPECT_EQ(options().ngram_bloom_max_pack_input_bytes, 0u);
        EXPECT_EQ(options().ngram_bloom_hash_count, 3u);
    }
    context->reloadDeltaTreeConfig(*second);
    const auto updated = options();
    EXPECT_EQ(initial.ngram_bloom_max_pack_input_bytes, 0u);
    EXPECT_EQ(initial.ngram_bloom_hash_count, 3u);
    EXPECT_EQ(updated.ngram_bloom_max_pack_input_bytes, 1048576u);
    EXPECT_EQ(updated.ngram_bloom_hash_count, 7u);

    auto reload = std::async(std::launch::async, [&] {
        for (size_t i = 0; i < 100; ++i)
            context->reloadDeltaTreeConfig(i % 2 ? *second : *first);
    });
    for (size_t i = 0; i < 1000; ++i)
    {
        const auto current = options();
        EXPECT_TRUE(
            (current.ngram_bloom_max_pack_input_bytes == 0 && current.ngram_bloom_hash_count == 3)
            || (current.ngram_bloom_max_pack_input_bytes == 1048576 && current.ngram_bloom_hash_count == 7));
    }
    reload.get();

    context->reloadDeltaTreeConfig(*loadConfigFromString("[profiles.default]\ndt_ngram_bloom_hash_count=1\n"));
    EXPECT_EQ(options().ngram_bloom_max_pack_input_bytes, 1048576u);
    EXPECT_EQ(options().ngram_bloom_hash_count, 1u);
}
} // namespace
} // namespace DB::tests
