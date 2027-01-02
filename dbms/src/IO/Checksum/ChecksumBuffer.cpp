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

#include <IO/Checksum/ChecksumBuffer.h>
#include <common/logger_useful.h>

namespace DB
{
using namespace DB::Digest;

namespace
{
template <typename Backend>
void writeFrames(WriteBuffer & out, size_t frame_size, std::string_view data)
{
    ChecksumFrame<Backend> frame{};
    // Padding is part of the on-disk header, as in FramedChecksumWriteBuffer.
    std::memset(&frame, 0, sizeof(frame));
    while (!data.empty())
    {
        const auto size = std::min(frame_size, data.size());
        frame.compute(data.data(), size);
        out.write(reinterpret_cast<const char *>(&frame), sizeof(frame));
        out.write(data.data(), size);
        data.remove_prefix(size);
    }
}
} // namespace

void writeChecksumFrames(WriteBuffer & out, ChecksumAlgo algorithm, size_t frame_size, std::string_view data)
{
    RUNTIME_CHECK(frame_size > 0);
    switch (algorithm)
    {
    case ChecksumAlgo::None:
        return writeFrames<None>(out, frame_size, data);
    case ChecksumAlgo::CRC32:
        return writeFrames<CRC32>(out, frame_size, data);
    case ChecksumAlgo::CRC64:
        return writeFrames<CRC64>(out, frame_size, data);
    case ChecksumAlgo::City128:
        return writeFrames<City128>(out, frame_size, data);
    case ChecksumAlgo::XXH3:
        return writeFrames<XXH3>(out, frame_size, data);
    }
    throw TiFlashException("unrecognized checksum algorithm", Errors::Checksum::Internal);
}

template <typename Backend>
off_t FramedChecksumReadBuffer<Backend>::doSeek(off_t offset, int whence)
{
    auto & frame = reinterpret_cast<ChecksumFrame<Backend> &>(
        *(this->working_buffer.begin() - sizeof(ChecksumFrame<Backend>))); // align should not fail

    if (whence == SEEK_CUR)
    {
        offset = getPositionInFile() + offset;
    }
    else if (whence != SEEK_SET)
    {
        throw TiFlashException(
            "FramedChecksumReadBuffer::seek expects SEEK_SET or SEEK_CUR as whence",
            Errors::Checksum::Internal);
    }
    auto target_frame = offset / frame_size;
    auto target_offset = offset % frame_size;

    // If we have already seek to EOF, then working_buffer was cleared
    if (target_frame == current_frame && working_buffer.size() > 0)
    {
        if (unlikely(target_offset > working_buffer.size()))
            pos = working_buffer.end();
        else
            pos = working_buffer.begin() + target_offset;
        return offset;
    }

    // Seek according to `target_frame` and `target_offset`
    // read the header and the body
    auto header_offset = target_frame * (sizeof(ChecksumFrame<Backend>) + frame_size);
    auto result = in->seek(static_cast<off_t>(header_offset), SEEK_SET);
    if (result < 0)
    {
        LOG_WARNING(
            Logger::get("FramedChecksumReadBuffer"),
            "failed to seek underlying reader while loading checksum frame, file={} whence={} target_frame={} "
            "target_offset={} header_offset={} underlying_seek_ret={}",
            in->getFileName(),
            whence,
            target_frame,
            target_offset,
            header_offset,
            result);
        throw TiFlashException(
            Errors::Checksum::IOFailure,
            "failed to seek checksum framed file {} to frame boundary: underlying reader returned {} for "
            "header_offset={} target_frame={} target_offset={} whence={}",
            in->getFileName(),
            result,
            header_offset,
            target_frame,
            target_offset,
            whence);
    }
    auto length = expectRead(
        working_buffer.begin() - sizeof(ChecksumFrame<Backend>),
        sizeof(ChecksumFrame<Backend>) + frame_size);
    if (length == 0)
    {
        current_frame = target_frame;
        pos = working_buffer.begin();
        working_buffer.resize(0);
        return offset; // EOF
    }
    if (unlikely(length != sizeof(ChecksumFrame<Backend>) + frame.bytes))
    {
        throw TiFlashException(
            Errors::Checksum::DataCorruption,
            "frame length (header = {}, body = {}, read = {}) mismatch for {}",
            sizeof(ChecksumFrame<Backend>),
            frame.bytes,
            length,
            in->getFileName());
    }

    // body checksum examination
    checkBody();

    // update statistics
    current_frame = target_frame;
    if (unlikely(target_offset > working_buffer.size()))
        pos = working_buffer.end();
    else
        pos = working_buffer.begin() + target_offset;

    return offset;
}

template class FramedChecksumReadBuffer<None>;
template class FramedChecksumReadBuffer<CRC32>;
template class FramedChecksumReadBuffer<CRC64>;
template class FramedChecksumReadBuffer<City128>;
template class FramedChecksumReadBuffer<XXH3>;

template class FramedChecksumWriteBuffer<None>;
template class FramedChecksumWriteBuffer<CRC32>;
template class FramedChecksumWriteBuffer<CRC64>;
template class FramedChecksumWriteBuffer<City128>;
template class FramedChecksumWriteBuffer<XXH3>;

} // namespace DB
