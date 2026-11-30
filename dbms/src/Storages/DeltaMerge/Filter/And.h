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

#include <Storages/DeltaMerge/Filter/RSOperator.h>

namespace DB::DM
{

class And : public LogicalOp
{
public:
    explicit And(const RSOperators & children_)
        : LogicalOp(children_)
    {
        if (children.empty())
            throw Exception("Unexpected empty children");
    }

    String name() override { return "and"; }

    ColIds getNGramColumnIDs() const override
    {
        ColIds ids;
        for (const auto & child : children)
        {
            auto child_ids = child->getNGramColumnIDs();
            ids.insert(ids.end(), child_ids.begin(), child_ids.end());
        }
        std::sort(ids.begin(), ids.end());
        ids.erase(std::unique(ids.begin(), ids.end()), ids.end());
        return ids;
    }

    RSResults roughCheck(size_t start_pack, size_t pack_count, const RSCheckParam & param) override
    {
        RSResults res(pack_count, RSResult::All); // All && X = X
        for (const auto & child : children)
        {
            const auto tmp = child->roughCheck(start_pack, pack_count, param);
            std::transform(res.begin(), res.end(), tmp.cbegin(), res.begin(), [](const auto a, const auto b) {
                return a && b;
            });
        }
        return res;
    }
};

} // namespace DB::DM
