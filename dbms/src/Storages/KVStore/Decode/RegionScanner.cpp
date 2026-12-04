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

#include <Storages/KVStore/Region.h>

namespace DB
{
Region::CommittedScanner::CommittedScanner(const RegionPtr & region_, bool use_lock, bool need_value)
    : region(region_)
    , need_val(need_value)
{
    if (use_lock)
        lock = std::shared_lock<std::shared_mutex>(region_->mutex);

    const auto & data = region->data.writeCF().getData();

    write_map_size = data.size();
    write_map_it = data.begin();
    write_map_it_end = data.end();
}

bool Region::CommittedScanner::hasNext() const
{
    return write_map_it != write_map_it_end;
}

RegionDataReadInfo Region::CommittedScanner::next()
{
    RUNTIME_CHECK_MSG(hasNext(), "Call CommittedScanner::next() past the end");
    return region->readDataByWriteIt(write_map_it++, need_val);
}
} // namespace DB
