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

#pragma once

#include <Common/ProfileEvents.h>
#include <Storages/DeltaMerge/Filter/RSOperator.h>
#include <Storages/DeltaMerge/Index/NGramBloomFilter.h>

namespace ProfileEvents
{
extern const Event DMFileNGramBloomPackProbes;
extern const Event DMFileNGramBloomPackMisses;
} // namespace ProfileEvents

namespace DB::DM
{

class Like : public ColCmpVal
{
public:
    Like(const Attr & attr_, const Field & value_, char escape, bool has_lower_utf8_input_)
        : ColCmpVal(attr_, value_)
        , has_lower_utf8_input(has_lower_utf8_input_)
        , grams(NGramBloomFilter::compilePattern(value_.safeGet<String>(), escape))
    {}

    String name() override { return "like"; }

    // LIKE does not use a min/max index.
    ColIds getColumnIDs() override { return {}; }
    void collectNGramPredicates(NGramPredicates & result) const override
    {
        if (grams.empty())
            return;
        const auto it = std::find_if(result.begin(), result.end(), [&](const auto & group) {
            return group.col_id == attr.col_id;
        });
        if (it == result.end())
            result.push_back({attr.col_id, {this}});
        else
            it->predicates.push_back(this);
    }

    RSResults roughCheck(size_t, size_t pack_count, const RSCheckParam &) override
    {
        return RSResults(pack_count, !attr.type || attr.type->isNullable() ? RSResult::SomeNull : RSResult::Some);
    }

    // A positive LIKE can only disprove a remaining candidate. Keep NULL
    // information already accumulated by the ordinary rough-set predicates.
    struct ProbeResult
    {
        size_t probes = 0;
        size_t misses = 0;
    };

    bool hasLowerUTF8Input() const { return has_lower_utf8_input; }

    ProbeResult refineCandidates(
        size_t start_pack,
        RSResults & results,
        const DataTypePtr & type,
        const NGramBloomPacks & packs) const
    {
        if (grams.empty() || !attr.type || !type->equals(*attr.type) || start_pack > packs.size()
            || results.size() > packs.size() - start_pack)
            return {};
        ProbeResult count;
        for (size_t i = 0; i < results.size(); ++i)
        {
            const auto & bloom = packs[start_pack + i];
            if (!results[i].isUse() || !bloom)
                continue;
            ++count.probes;
            if (!bloom->mayMatch(grams))
            {
                ++count.misses;
                results[i] = results[i] && RSResult::None;
            }
        }
        ProfileEvents::increment(ProfileEvents::DMFileNGramBloomPackProbes, count.probes);
        ProfileEvents::increment(ProfileEvents::DMFileNGramBloomPackMisses, count.misses);
        return count;
    }

private:
    const bool has_lower_utf8_input;
    const std::vector<UInt64> grams;
};

} // namespace DB::DM
