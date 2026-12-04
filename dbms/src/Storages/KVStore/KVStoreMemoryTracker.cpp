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

#include <Storages/KVStore/KVStoreMemoryTracker.h>

#include <algorithm>

namespace DB
{
KVStoreMemoryTracker & KVStoreMemoryTracker::current()
{
    static thread_local KVStoreMemoryTracker tracker;
    return tracker;
}

KVStoreMemoryTracker::KVStoreMemoryTracker()
    : root(root_of_kvstore_mem_trackers)
{}

KVStoreMemoryTracker::~KVStoreMemoryTracker()
{
    releaseCredit();
}

void KVStoreMemoryTracker::reportDelta(Int64 delta)
{
    // Charge allocations before another thread can release them. Each thread keeps up to a batch of credit.
    auto & tracker = current();
    tracker.credit -= delta;
    if (tracker.credit < 0)
    {
        const auto bytes = std::max(tracker.batch_size, -tracker.credit);
        tracker.root->alloc(bytes, false);
        tracker.credit += bytes;
    }
    else if (tracker.credit > tracker.batch_size)
    {
        tracker.releaseCredit();
    }
}

void KVStoreMemoryTracker::releaseCredit()
{
    if (credit > 0)
    {
        root->free(credit);
        credit = 0;
    }
}

#ifdef DBMS_PUBLIC_GTEST
void KVStoreMemoryTracker::setBatchingEnabledForTest(bool enabled)
{
    auto & tracker = current();
    tracker.releaseCredit();
    tracker.batch_size = enabled ? default_batch_size : 0;
}
#endif
} // namespace DB
