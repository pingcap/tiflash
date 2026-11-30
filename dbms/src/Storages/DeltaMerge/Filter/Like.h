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
    Like(const Attr & attr_, const Field & value_, char escape)
        : ColCmpVal(attr_, value_)
        , grams(NGramBloomFilter::compilePattern(value_.safeGet<String>(), escape))
    {}

    String name() override { return "like"; }

    // LIKE does not use a min/max index.
    ColIds getColumnIDs() override { return {}; }
    ColIds getNGramColumnIDs() const override { return grams.empty() ? ColIds{} : ColIds{attr.col_id}; }

    RSResults roughCheck(size_t start_pack, size_t pack_count, const RSCheckParam & param) override
    {
        const bool nullable = !attr.type || attr.type->isNullable();
        RSResults results(pack_count, nullable ? RSResult::SomeNull : RSResult::Some);
        const auto it = param.ngram_indexes.find(attr.col_id);
        if (grams.empty() || it == param.ngram_indexes.end() || !attr.type || !it->second.type->equals(*attr.type))
            return results;

        const auto & packs = *it->second.packs;
        if (start_pack > packs.size() || pack_count > packs.size() - start_pack)
            return results;
        size_t probes = 0;
        size_t misses = 0;
        for (size_t i = 0; i < pack_count; ++i)
        {
            const auto & bloom = packs[start_pack + i];
            if (!bloom.covered)
                continue;
            ++probes;
            if (!bloom.mayMatch(grams))
            {
                ++misses;
                results[i] = nullable ? RSResult::NoneNull : RSResult::None;
            }
        }
        ProfileEvents::increment(ProfileEvents::DMFileNGramBloomPackProbes, probes);
        ProfileEvents::increment(ProfileEvents::DMFileNGramBloomPackMisses, misses);
        return results;
    }

private:
    const std::vector<UInt64> grams;
};

} // namespace DB::DM
