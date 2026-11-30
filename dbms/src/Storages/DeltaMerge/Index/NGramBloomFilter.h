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

#pragma once

#include <Core/Types.h>

#include <array>
#include <string_view>
#include <vector>

namespace DB::DM
{

/// One immutable DMFile pack. All parameters and the hash/normalization algorithm
/// are part of the on-disk format. Changing them requires a new format version.
struct NGramBloomFilter
{
    static constexpr size_t GramSize = 3;
    static constexpr size_t HashCount = 7;
    static constexpr size_t Bytes = 16 * 1024;
    static constexpr size_t MaxValueBytes = 1024 * 1024;

    void add(std::string_view value);
    static std::vector<UInt64> compilePattern(std::string_view pattern, char escape);
    bool mayMatch(const std::vector<UInt64> & grams) const;

    bool covered = true;
    std::array<UInt8, Bytes> bits{};
};

} // namespace DB::DM
