// Copyright 2025 PingCAP, Inc.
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

#include <Common/Exception.h>
#include <Storages/DeltaMerge/Filter/ColumnRange.h>

namespace DB::ErrorCodes
{
extern const int BAD_ARGUMENTS;
}

namespace DB::DM
{
namespace
{
// IntegerSet's element type T comes from the local ColumnDefine of this column_id.
// Both sides of a merge share that column_id, so they have the same T and
// intersectWith/unionWith's dynamic_pointer_cast does not return null.
void ensureSameColumn(IndexID index_id, ColumnID existing_column_id, ColumnID incoming_column_id)
{
    if (existing_column_id != incoming_column_id)
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Cannot merge inverted index ranges on index_id {} for different columns {} and {}",
            index_id,
            existing_column_id,
            incoming_column_id);
    }
}
} // namespace


const ColumnRangePtr UnsupportedColumnRange::Instance = std::make_shared<UnsupportedColumnRange>();

ColumnRangePtr AndColumnRange::invert() const
{
    ColumnRanges inverted_children;
    inverted_children.reserve(children.size());
    for (const auto & child : children)
        inverted_children.push_back(child->invert());
    return OrColumnRange::create(inverted_children);
}

ColumnRangePtr AndColumnRange::tryOptimize()
{
    // Flatten nested AndColumnRange
    ColumnRanges new_children;
    for (auto & child : children)
    {
        if (auto * and_child = dynamic_cast<AndColumnRange *>(child.get()); and_child)
            new_children.insert(new_children.end(), and_child->children.begin(), and_child->children.end());
        else
            new_children.push_back(child);
    }
    children.swap(new_children);
    new_children.clear();

    // Merge single sets on the same index by intersecting their integer sets
    // Keep unsupported predicates for subsequent inversion.
    bool has_unsupported = false;
    std::unordered_map<IndexID, std::pair<ColumnID, IntegerSetPtr>> merged_sets;
    for (auto & child : children)
    {
        if (auto single_child = std::dynamic_pointer_cast<SingleColumnRange>(child); single_child)
        {
            if (auto it = merged_sets.find(single_child->index_id); it != merged_sets.end())
            {
                ensureSameColumn(single_child->index_id, it->second.first, single_child->column_id);
                it->second.second = it->second.second->intersectWith(single_child->set);
            }
            else
                merged_sets[single_child->index_id] = {single_child->column_id, single_child->set};
        }
        else if (child->type == ColumnRangeType::Unsupported)
        {
            has_unsupported = true;
        }
        else
        {
            // Non-single sets are kept as is
            new_children.push_back(child);
        }
    }

    // Replace children with merged single sets
    children.clear();
    for (const auto & [index_id, value] : merged_sets)
    {
        children.push_back(SingleColumnRange::create(value.first, index_id, value.second));
    }
    children.insert(children.end(), new_children.begin(), new_children.end());

    // If there is only one child, return that child
    if (children.empty())
        return UnsupportedColumnRange::Instance;
    // Dropping this marker would turn NOT(unsupported AND B) into NOT B,
    // which can exclude matching rows. Keep it even when only one supported child remains.
    if (has_unsupported)
        children.push_back(UnsupportedColumnRange::create());
    if (children.size() == 1)
        return children.front();
    return this->shared_from_this();
}

BitmapFilterPtr AndColumnRange::check(std::function<BitmapFilterPtr(const SingleColumnRangePtr &)> search, size_t size)
{
    BitmapFilterPtr result = nullptr;
    for (const auto & child : children)
    {
        // Unsupported is needed by invert(), but cannot narrow this intersection.
        if (child->type == ColumnRangeType::Unsupported)
            continue;
        auto child_result = child->check(search, size);
        // A child that cannot be evaluated must not narrow the intersection.
        if (!child_result)
            continue;
        if (!result)
            result = child_result;
        else
            result->logicalAnd(*child_result);
    }
    return result;
}

ColumnRangePtr OrColumnRange::invert() const
{
    ColumnRanges inverted_children;
    inverted_children.reserve(children.size());
    for (const auto & child : children)
        inverted_children.push_back(child->invert());
    return AndColumnRange::create(inverted_children);
}

ColumnRangePtr OrColumnRange::tryOptimize()
{
    // Flatten nested OrColumnRange
    ColumnRanges new_children;
    for (auto & child : children)
    {
        if (auto * or_child = dynamic_cast<OrColumnRange *>(child.get()); or_child)
            new_children.insert(new_children.end(), or_child->children.begin(), or_child->children.end());
        else
            new_children.push_back(child);
    }
    children.swap(new_children);
    new_children.clear();

    // Merge single sets on the same index by unioning their integer sets
    // Return UnsupportedColumnRange if there is any
    std::unordered_map<IndexID, std::pair<ColumnID, IntegerSetPtr>> merged_sets;
    for (auto & child : children)
    {
        if (auto single_child = std::dynamic_pointer_cast<SingleColumnRange>(child); single_child)
        {
            if (auto it = merged_sets.find(single_child->index_id); it != merged_sets.end())
            {
                ensureSameColumn(single_child->index_id, it->second.first, single_child->column_id);
                it->second.second = it->second.second->unionWith(single_child->set);
            }
            else
                merged_sets[single_child->index_id] = {single_child->column_id, single_child->set};
        }
        else if (child->type == ColumnRangeType::Unsupported)
        {
            return UnsupportedColumnRange::Instance;
        }
        else
        {
            // Non-single sets are kept as is
            new_children.push_back(child);
        }
    }

    // Replace children with merged single sets
    children.clear();
    for (const auto & [index_id, value] : merged_sets)
    {
        children.push_back(SingleColumnRange::create(value.first, index_id, value.second));
    }
    children.insert(children.end(), new_children.begin(), new_children.end());

    // If there is only one child, return that child
    if (children.size() == 1)
        return children.front();
    return this->shared_from_this();
}

BitmapFilterPtr OrColumnRange::check(std::function<BitmapFilterPtr(const SingleColumnRangePtr &)> search, size_t size)
{
    BitmapFilterPtr result = nullptr;
    for (const auto & child : children)
    {
        auto child_result = child->check(search, size);
        // A child that cannot be evaluated makes the whole disjunction unknown.
        if (!child_result)
            return nullptr;
        if (!result)
            result = child_result;
        else
            result->logicalOr(*child_result);
    }
    return result;
}

} // namespace DB::DM
