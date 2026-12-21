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

#include <algorithm>
#include <mutex>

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
    Like(const Attr & attr_, const Field & value_, char escape_, bool has_lower_utf8_input_)
        : ColCmpVal(attr_, value_)
        , has_lower_utf8_input(has_lower_utf8_input_)
        , escape(escape_)
    {}

    String name() override { return "like"; }

    // LIKE does not use a min/max index.
    ColIds getColumnIDs() override { return {}; }
    void collectNGramPredicates(NGramPredicates & result, const NGramBloomColumnSizes & columns) const override
    {
        const auto index = columns.find(attr.col_id);
        if (index == columns.end() || !isSupportedNGramBloomGramSize(index->second) || gramsFor(index->second).empty())
            return;
        const auto it = std::find_if(result.begin(), result.end(), [&](const auto & group) {
            return group.col_id == attr.col_id;
        });
        if (it == result.end())
            result.push_back({attr.col_id, index->second, {this}});
        else
            it->predicates.push_back(this);
    }

    RSResults roughCheck(size_t, size_t pack_count, const RSCheckParam &) override
    {
        return RSResults(pack_count, !attr.type || attr.type->isNullable() ? RSResult::SomeNull : RSResult::Some);
    }

    ColumnRangePtr buildSets(const google::protobuf::RepeatedPtrField<tipb::ColumnarIndexInfo> &) override
    {
        return UnsupportedColumnRange::create();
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
        const NGramBloomPacks & packs,
        UInt8 gram_size) const
    {
        const auto & grams = gramsFor(gram_size);
        if (grams.empty() || !attr.type || !type || !type->equals(*attr.type) || start_pack > packs.size()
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
    const char escape;
    struct CompiledPattern
    {
        std::once_flag initialized;
        std::vector<UInt64> grams;
    };
    mutable CompiledPattern bigram;
    mutable CompiledPattern trigram;

    const std::vector<UInt64> & gramsFor(UInt8 gram_size) const
    {
        auto & pattern = gram_size == 2 ? bigram : trigram;
        std::call_once(pattern.initialized, [&] {
            pattern.grams = NGramBloomFilter::compilePattern(value.safeGet<String>(), escape, gram_size);
        });
        return pattern.grams;
    }
};

} // namespace DB::DM
