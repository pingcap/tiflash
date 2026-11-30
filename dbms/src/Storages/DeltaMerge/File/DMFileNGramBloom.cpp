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

#include <Common/ProfileEvents.h>
#include <Common/SipHash.h>
#include <IO/FileProvider/ChecksumReadBufferBuilder.h>
#include <IO/FileProvider/ReadBufferFromRandomAccessFileBuilder.h>
#include <Storages/DeltaMerge/File/DMFileWriter.h>

#include <span>

namespace ProfileEvents
{
extern const Event DMFileNGramBloomReadBytes;
}

namespace DB::DM
{
namespace
{
// Format 1 fixes TiDB Unicode lowercase mapping, scalar tokenization and hash algorithm.
// The physical file ID identifies the immutable pack layout across logical splits
// and vector-index metadata updates. The PageStorage reference ID can change.
// The same column in this file has identical bits after a logical index is dropped and recreated.
using Header = std::array<UInt64, 9>;
Header headerFor(const DMFile & file, ColId col_id)
{
    return {
        0x4e4752414d424c4dULL,
        1,
        file.fileId(),
        file.keyspaceId(),
        static_cast<UInt64>(col_id),
        file.getPacks(),
        NGramBloomFilter::GramSize,
        NGramBloomFilter::HashCount,
        NGramBloomFilter::Bytes};
}

String indexFileName(ColId col_id)
{
    return fmt::format("{}.ngb", col_id);
}

// Limit the working set during both construction and loading to 16 MiB of bits
// per DMFile column. Oversized files are left entirely uncovered.
constexpr size_t max_packs = (16 * 1024 * 1024) / NGramBloomFilter::Bytes;

size_t serializedSize(size_t packs)
{
    return sizeof(Header) + packs * (sizeof(UInt32) + sizeof(UInt8) + NGramBloomFilter::Bytes) + sizeof(UInt64);
}

template <typename T>
void writeChecked(const T & value, WriteBuffer & buffer, SipHash & checksum)
{
    writePODBinary(value, buffer);
    checksum.update(value);
}

template <typename T>
void readChecked(T & value, ReadBuffer & buffer, SipHash & checksum)
{
    readPODBinary(value, buffer);
    checksum.update(value);
}
// The checksummed record stream is independent of the merged file's frame
// boundaries. Validate the entire stream before handing any pack to rough check.
void writeSummary(
    WriteBuffer & buf,
    const Header & header,
    std::span<const DMFileMeta::PackStat> stats,
    const std::vector<NGramBloomFilter> & packs)
{
    SipHash checksum;
    writeChecked(header, buf, checksum);
    for (size_t i = 0; i < packs.size(); ++i)
    {
        writeChecked(stats[i].rows, buf, checksum);
        writeChecked(static_cast<UInt8>(packs[i].covered), buf, checksum);
        writeChecked(packs[i].bits, buf, checksum);
    }
    writeIntBinary(checksum.get64(), buf);
}

std::shared_ptr<const std::vector<NGramBloomFilter>> readSummary(
    ReadBuffer & buf,
    const Header & expected_header,
    std::span<const DMFileMeta::PackStat> stats)
{
    Header header;
    SipHash checksum;
    readChecked(header, buf, checksum);
    if (header != expected_header)
        return {};

    auto packs = std::make_shared<std::vector<NGramBloomFilter>>(stats.size());
    for (size_t i = 0; i < packs->size(); ++i)
    {
        UInt32 rows;
        UInt8 covered;
        readChecked(rows, buf, checksum);
        readChecked(covered, buf, checksum);
        if (rows != stats[i].rows || covered > 1)
            return {};
        auto & pack = (*packs)[i];
        pack.covered = covered != 0;
        readChecked(pack.bits, buf, checksum);
    }
    UInt64 expected_checksum;
    readIntBinary(expected_checksum, buf);
    return checksum.get64() == expected_checksum ? packs : nullptr;
}
} // namespace

void DMFileWriter::addNGramBloomPack(ColId col_id, const IColumn & column)
{
    auto it = ngram_indexes.find(col_id);
    if (it == ngram_indexes.end())
        return;
    if (it->second.size() == max_packs)
    {
        ngram_indexes.erase(it);
        return;
    }

    auto & pack = it->second.emplace_back();
    for (size_t row = 0; row < column.size() && pack.covered; ++row)
    {
        if (!column.isNullAt(row))
            pack.add(column.getDataAt(row).toStringView());
    }
}

void DMFileWriter::writeNGramBloomFilters()
{
    auto & meta = static_cast<DMFileMetaV2 &>(*dmfile->meta);
    for (const auto & [col_id, packs] : ngram_indexes)
    {
        if (packs.empty())
            continue;
        RUNTIME_CHECK(packs.size() == dmfile->getPacks());
        meta.checkMergedFile(merged_file, file_provider, write_limiter);
        const auto & config = *dmfile->getConfiguration();
        auto buffer = ChecksumWriteBufferBuilder::build(
            merged_file.buffer,
            config.getChecksumAlgorithm(),
            config.getChecksumFrameLength());
        const auto & stats = dmfile->getPackStats();
        writeSummary(*buffer, headerFor(*dmfile, col_id), {stats.data(), stats.size()}, packs);
        const auto name = indexFileName(col_id);
        const size_t size = buffer->getMaterializedBytes();
        buffer->next();
        meta.merged_sub_file_infos.emplace(
            name,
            MergedSubFileInfo{name, merged_file.file_info.number, merged_file.file_info.size, size});
        merged_file.file_info.size += size;
        meta.getColumnStats().at(col_id).serialized_bytes += size;
    }
}

std::shared_ptr<const std::vector<NGramBloomFilter>> DMFile::loadNGramBloomFilter(
    ColId col_id,
    const FileProviderPtr & file_provider,
    const ReadLimiterPtr & read_limiter) const
{
    if (!useMetaV2() || !getConfiguration() || !isColumnExist(col_id)
        || S3::S3FilenameView::fromKeyWithPrefix(parentPath()).isValid() || getPacks() > max_packs)
        return {};
    const auto & file_meta = static_cast<const DMFileMetaV2 &>(*meta);
    auto it = file_meta.merged_sub_file_infos.find(indexFileName(col_id));
    if (it == file_meta.merged_sub_file_infos.end())
        return {};

    // Fail open on missing, damaged or incompatible optional index data.
    // A partial read must never expose a prefix of verified packs.
    try
    {
        const auto & info = it->second;
        const auto & config = *getConfiguration();
        const auto frame_size = config.getChecksumFrameLength();
        RUNTIME_CHECK(frame_size > 0);
        const auto payload_size = serializedSize(getPacks());
        const auto frames = (payload_size - 1) / frame_size + 1;
        RUNTIME_CHECK(info.size == payload_size + frames * config.getChecksumHeaderLength());
        const auto path = file_meta.mergedPath(info.number);
        auto raw = ReadBufferFromRandomAccessFileBuilder::build(
            file_provider,
            path,
            file_meta.encryptionMergedPath(info.number),
            std::min<size_t>(info.size, DBMS_DEFAULT_BUFFER_SIZE),
            read_limiter);
        RUNTIME_CHECK(raw.seek(info.offset) == static_cast<off_t>(info.offset));
        String data(info.size, '\0');
        raw.readStrict(data.data(), data.size());
        ProfileEvents::increment(ProfileEvents::DMFileNGramBloomReadBytes, info.size);
        auto buffer
            = ChecksumReadBufferBuilder::build(std::move(data), path, config.getChecksumAlgorithm(), frame_size);
        const auto & stats = getPackStats();
        auto packs = readSummary(*buffer, headerFor(*this, col_id), {stats.data(), stats.size()});
        RUNTIME_CHECK(packs != nullptr);
        return packs;
    }
    catch (...)
    {
        tryLogCurrentException(log, fmt::format("Ignoring ngram Bloom filter for file {} column {}", fileId(), col_id));
        return {};
    }
}
} // namespace DB::DM
