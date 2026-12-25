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


#include <Common/Exception.h>
#include <IO/Compression/CompressionCodecNone.h>
#include <IO/Compression/CompressionInfo.h>

#include <cstring>

namespace DB
{
namespace ErrorCodes
{
extern const int CANNOT_DECOMPRESS;
} // namespace ErrorCodes

CompressionCodecNone::CompressionCodecNone() = default;

uint8_t CompressionCodecNone::getMethodByte() const
{
    return static_cast<UInt8>(CompressionMethodByte::NONE);
}

UInt32 CompressionCodecNone::doCompressData(const char * source, UInt32 source_size, char * dest) const
{
    memcpy(dest, source, source_size);
    return source_size;
}

void CompressionCodecNone::doDecompressData(
    const char * source,
    UInt32 source_size,
    char * dest,
    UInt32 uncompressed_size) const
{
    // NONE stores the original bytes as-is, so the payload size must match the
    // decompressed size from the frame header. A larger uncompressed_size would
    // otherwise memcpy past the end of the source buffer.
    if (unlikely(uncompressed_size != source_size))
        throw Exception(
            ErrorCodes::CANNOT_DECOMPRESS,
            "Cannot decompress NONE-encoded data, uncompressed size {} does not match source size {}",
            uncompressed_size,
            source_size);
    memcpy(dest, source, uncompressed_size);
}

} // namespace DB
