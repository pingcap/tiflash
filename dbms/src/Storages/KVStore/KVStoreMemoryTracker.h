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

#include <Common/MemoryTracker.h>

namespace DB
{
class KVStoreMemoryTracker
{
public:
    static void reportAlloc(Int64 bytes) { reportDelta(bytes); }
    static void reportDealloc(Int64 bytes) { reportDelta(-bytes); }
    static void reportDelta(Int64 delta);

#ifdef DBMS_PUBLIC_GTEST
    // Legacy tests check exact balances on the current thread.
    static void setBatchingEnabledForTest(bool enabled);
#endif

private:
    static KVStoreMemoryTracker & current();
    KVStoreMemoryTracker();
    ~KVStoreMemoryTracker();
    KVStoreMemoryTracker(const KVStoreMemoryTracker &) = delete;
    KVStoreMemoryTracker & operator=(const KVStoreMemoryTracker &) = delete;

    void releaseCredit();

    static constexpr Int64 default_batch_size = 1024 * 1024;
    const MemoryTrackerPtr root;
    Int64 credit = 0;
    Int64 batch_size = default_batch_size;
};
} // namespace DB
