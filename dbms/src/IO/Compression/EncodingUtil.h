// Copyright 2024 PingCAP, Inc.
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

#include <Common/BitpackingPrimitives.h>
#include <Common/Exception.h>
#include <common/types.h>
#include <common/unaligned.h>

#include <cstring>
#include <vector>


namespace DB::ErrorCodes
{
extern const int CANNOT_COMPRESS;
extern const int CANNOT_DECOMPRESS;
} // namespace DB::ErrorCodes

namespace DB::Compression
{

template <std::integral T>
char * writeSameValueMultipleTime(T value, UInt32 count, char * dest);

/// Constant encoding

template <std::integral T>
inline size_t constantEncoding(T constant, char * dest)
{
    unalignedStore<T>(dest, constant);
    return sizeof(T);
}

template <std::integral T>
void constantDecoding(const char * src, UInt32 source_size, char * dest, UInt32 dest_size);

/// Constant delta encoding

template <std::integral T>
inline size_t constantDeltaEncoding(T first_value, T constant_delta, char * dest)
{
    unalignedStore<T>(dest, first_value);
    dest += sizeof(T);
    unalignedStore<T>(dest, constant_delta);
    return sizeof(T) + sizeof(T);
}

template <std::integral T>
void constantDeltaDecoding(const char * src, UInt32 source_size, char * dest, UInt32 dest_size);

/// Run-length encoding

// <value, num_of_value>
template <std::integral T>
using RunLengthPair = std::pair<T, UInt8>;
template <std::integral T>
using RunLengthPairs = std::vector<RunLengthPair<T>>;
template <std::integral T>
static constexpr size_t RunLengthPairLength = sizeof(T) + sizeof(UInt8);

// Return the approximate size of the run-length encoded data. The actual size may be larger.
template <std::integral T>
size_t runLengthEncodedApproximateSize(const T * source, UInt32 source_size);

// After run-length encoding, the values stored in `dest` are:
// [val1, val2, val3, ..., valn, cnt1, cnt2, ..., cntn]
template <std::integral T>
size_t runLengthEncoding(const T * source, UInt32 source_size, char * dest);

template <std::integral T>
void runLengthDecoding(const char * src, UInt32 source_size, char * dest, UInt32 dest_size);

/// Frame of Reference encoding

template <std::integral T>
void subtractFrameOfReference(T * dst, T frame_of_reference, UInt32 count);

template <std::integral T>
size_t FOREncoding(T * values, UInt32 count, T frame_of_reference, UInt8 width, char * dest)
{
    assert(count != 0); // caller must ensure input is not empty

    subtractFrameOfReference(values, frame_of_reference, count);
    // store frame of reference
    unalignedStore<T>(dest, frame_of_reference);
    dest += sizeof(T);
    // store width
    unalignedStore<UInt8>(dest, width);
    dest += sizeof(UInt8);
    // if width == 0, skip bitpacking
    if (width == 0)
        return sizeof(T) + sizeof(UInt8);
    auto required_size = BitpackingPrimitives::getRequiredSize(count, width);
    // after applying frame of reference, all values are bigger than 0.
    BitpackingPrimitives::packBuffer(reinterpret_cast<unsigned char *>(dest), values, count, width);
    return sizeof(T) + sizeof(UInt8) + required_size;
}

template <std::integral T>
void applyFrameOfReference(T * dst, T frame_of_reference, UInt32 count);

template <std::integral T>
void FORDecoding(const char * src, UInt32 source_size, char * dest, UInt32 dest_size)
{
    static constexpr UInt8 BYTES_SIZE = sizeof(T);
    if unlikely (dest_size % BYTES_SIZE != 0)
        throw Exception(
            ErrorCodes::CANNOT_DECOMPRESS,
            "uncompressed size {} is not aligned to {}",
            dest_size,
            BYTES_SIZE);

    const auto count = dest_size / BYTES_SIZE;
    T frame_of_reference = unalignedLoad<T>(src);
    src += BYTES_SIZE;
    auto width = unalignedLoad<UInt8>(src);
    src += sizeof(UInt8);
    const auto required_size = source_size - BYTES_SIZE - sizeof(UInt8);
    RUNTIME_CHECK(BitpackingPrimitives::getRequiredSize(count, width) == required_size);
    auto round_size = BitpackingPrimitives::roundUpToAlgorithmGroupSize(count);
    if (round_size != count)
    {
        // Reserve enough space for the temporary buffer.
        std::vector<unsigned char> tmp_buffer(round_size * BYTES_SIZE);
        BitpackingPrimitives::unPackBuffer<T>(
            tmp_buffer.data(),
            reinterpret_cast<const unsigned char *>(src),
            count,
            width);
        applyFrameOfReference(reinterpret_cast<T *>(tmp_buffer.data()), frame_of_reference, count);
        memcpy(dest, tmp_buffer.data(), dest_size);
        return;
    }
    BitpackingPrimitives::unPackBuffer<T>(
        reinterpret_cast<unsigned char *>(dest),
        reinterpret_cast<const unsigned char *>(src),
        count,
        width);
    applyFrameOfReference(reinterpret_cast<T *>(dest), frame_of_reference, count);
}

/// ZigZag encoding

template <std::integral T>
void zigZagEncoding(const T * source, UInt32 count, T * dest);

template <std::integral T>
void zigZagDecoding(const T * source, UInt32 count, T * dest);

/// Delta encoding

template <std::integral T>
void deltaEncoding(const T * source, UInt32 count, T * dest);

template <std::integral T>
void ordinaryDeltaDecoding(const char * source, UInt32 source_size, char * dest)
{
    T accumulator{};
    const char * const source_end = source + source_size;
    while (source < source_end)
    {
        accumulator += unalignedLoad<T>(source);
        unalignedStore<T>(dest, accumulator);

        source += sizeof(T);
        dest += sizeof(T);
    }
}

template <std::integral T>
void deltaDecoding(const char * source, UInt32 source_size, char * dest);

/// Delta + Frame of Reference encoding

template <std::integral T>
void checkDeltaFORDecodingSize(UInt32 source_size, UInt32 dest_size)
{
    if (unlikely(source_size < sizeof(T) || dest_size < sizeof(T) || dest_size % sizeof(T) != 0))
        throw Exception(
            ErrorCodes::CANNOT_DECOMPRESS,
            "Cannot use DeltaFOR decoding, source_size={} dest_size={} is invalid for element_size_{}",
            source_size,
            dest_size,
            sizeof(T));
}

template <std::integral T>
void ordinaryDeltaFORDecoding(const char * src, UInt32 source_size, char * dest, UInt32 dest_size)
{
    checkDeltaFORDecodingSize<T>(source_size, dest_size);

    // copy first value to dest
    memcpy(dest, src, sizeof(T));
    if (unlikely(source_size == sizeof(T)))
        return;
    // FOR decode deltas
    FORDecoding<T>(src + sizeof(T), source_size - sizeof(T), dest + sizeof(T), dest_size - sizeof(T));
    // ZigZag decode deltas
    auto * deltas = reinterpret_cast<T *>(dest + sizeof(T));
    zigZagDecoding<T>(deltas, (dest_size - sizeof(T)) / sizeof(T), deltas);
    // delta decode
    using TS = typename std::make_signed<T>::type;
    ordinaryDeltaDecoding<TS>(dest, dest_size, dest);
}

template <std::integral T>
void deltaFORDecoding(const char * src, UInt32 source_size, char * dest, UInt32 dest_size);

} // namespace DB::Compression
