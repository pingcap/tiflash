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

#include <Storages/KVStore/Types.h>

#include <limits>
#include <magic_enum.hpp>
#include <map>
#include <optional>

namespace DB
{
enum class NGramSize : UInt8
{
    Bigram = 2,
    Trigram = 3,
};

using NGramBloomColumnSizes = std::map<ColumnID, NGramSize>;

constexpr std::optional<NGramSize> tryParseNGramSize(UInt64 size)
{
    if (size > std::numeric_limits<UInt8>::max())
        return std::nullopt;
    return magic_enum::enum_cast<NGramSize>(static_cast<UInt8>(size));
}
} // namespace DB
