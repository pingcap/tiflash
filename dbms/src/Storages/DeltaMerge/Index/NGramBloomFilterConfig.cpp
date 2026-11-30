// Copyright 2024 PingCAP, Inc.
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

#include <Interpreters/Context.h>
#include <Interpreters/SharedContexts/Disagg.h>
#include <Poco/StringTokenizer.h>
#include <Storages/DeltaMerge/Index/NGramBloomFilterConfig.h>
#include <fmt/format.h>

#include <charconv>

namespace DB::DM
{
ColIds getNGramBloomColumns(
    const Context & context,
    const String & configured,
    KeyspaceID keyspace_id,
    TableID table_id)
{
    if (configured.empty() || keyspace_id != NullspaceID || table_id <= 0
        || !context.getSharedContextDisagg()->notDisaggregatedMode())
        return {};

    const auto prefix = fmt::format("{}:", table_id);
    ColIds columns;
    for (const auto & entry : Poco::StringTokenizer(configured, ",", Poco::StringTokenizer::TOK_TRIM))
    {
        if (!entry.starts_with(prefix))
            continue;
        ColId id = 0;
        const auto * end = entry.data() + entry.size();
        auto [pos, ec] = std::from_chars(entry.data() + prefix.size(), end, id);
        if (ec == std::errc{} && pos == end && id > 0)
            columns.push_back(id);
    }
    return columns;
}
} // namespace DB::DM
