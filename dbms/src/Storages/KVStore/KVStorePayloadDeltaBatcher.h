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

#include <utility>

namespace DB
{

namespace tests
{
class ScopedKVStoreMemoryTracker;
}

/// Batch signed KVStore payload changes on the thread that records them.
class KVStorePayloadDeltaBatcher
{
public:
    static constexpr Int64 payload_report_threshold = 128 * 1024;

    static void add(Int64 delta) noexcept
    {
        if (delta == 0)
            return;

        auto & batcher = getThreadLocalBatcher();
        batcher.pending_delta += delta;
        if (batcher.pending_delta >= payload_report_threshold || batcher.pending_delta <= -payload_report_threshold)
            batcher.flush();
    }

    static KVStorePayloadDeltaBatcher & getThreadLocalBatcher() noexcept
    {
        // Release Regions during normal execution or explicit shutdown. Keeping Region ownership
        // in thread-local or static storage would make payload accounting depend on destruction order.
        static thread_local KVStorePayloadDeltaBatcher batcher;
        return batcher;
    }

    void flush() noexcept
    {
        if (pending_delta != 0)
            root_tracker->addSignedDelta(std::exchange(pending_delta, 0));
    }

    KVStorePayloadDeltaBatcher(const KVStorePayloadDeltaBatcher &) = delete;
    KVStorePayloadDeltaBatcher & operator=(const KVStorePayloadDeltaBatcher &) = delete;

private:
    friend class tests::ScopedKVStoreMemoryTracker;

    KVStorePayloadDeltaBatcher() = default;

    // Workers can exit while TiFlash is still running. Flush the remaining delta
    // to prevent accounting errors from accumulating across worker exits.
    ~KVStorePayloadDeltaBatcher() { flush(); }

    // Keep the root tracker alive through the thread-exit flush.
    MemoryTrackerPtr root_tracker = root_of_kvstore_mem_trackers;
    Int64 pending_delta = 0;
};

} // namespace DB
