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
#include <IO/BaseFile/RandomAccessFile.h>
#include <IO/Checksum/ChecksumBuffer.h>
#include <IO/Endian.h>
#include <IO/FileProvider/ChecksumReadBufferBuilder.h>
#include <IO/FileProvider/FileProvider.h>
#include <Storages/DeltaMerge/File/DMFileWriter.h>
#include <common/unaligned.h>

#include <algorithm>
#include <limits>

namespace ProfileEvents
{
extern const Event DMFileNGramBloomReadBytes;
}

namespace DB::DM
{
namespace
{
// All integers are little-endian, without padding. The header, directory and each
// covered pack form separate DMFile checksum streams. A seek never needs
// a frame belonging to another pack.
constexpr std::string_view magic{"NGBLOOM\0", 8};
constexpr UInt8 layout = 1;
constexpr UInt8 flags = 0;
constexpr UInt8 city_hash_double_hashing = 1;
// UnicodeLowerMappingForNormalizationId1 pins the lowercase mapping used on disk.
constexpr UInt8 tidb_unicode_lower = 1;
constexpr size_t header_size = 35;
// Pack count is a wire limit. Separate budgets bound the total bitmap bytes
// in the column, the directory and the checksum-framed subfile.
constexpr size_t max_packs = std::numeric_limits<UInt16>::max();
constexpr size_t max_directory_bytes = 1024 * 1024;
constexpr size_t max_payload_bytes = 16 * 1024 * 1024;
constexpr size_t max_subfile_bytes = 32 * 1024 * 1024;
constexpr size_t coalesced_read_bytes = 256 * 1024;

String indexFileName(ColId col_id)
{
    return fmt::format("{}.ngb", col_id);
}

template <typename T>
void appendLE(String & data, T value)
{
    const auto le = toLittleEndian(value);
    data.append(reinterpret_cast<const char *>(&le), sizeof(T));
}

template <typename T>
T takeLE(std::string_view & data)
{
    RUNTIME_CHECK(data.size() >= sizeof(T));
    const auto value = toLittleEndian(unalignedLoad<T>(data.data()));
    data.remove_prefix(sizeof(T));
    return value;
}

String makeHeader(const DMFile & file, ColId column, UInt8 gram_size)
{
    String header(magic);
    appendLE(header, layout);
    appendLE(header, flags);
    // The PageStorage reference ID may change on a logical split. The physical
    // file ID identifies the immutable packs across splits and metadata updates.
    appendLE<UInt64>(header, file.fileId());
    appendLE<UInt32>(header, file.keyspaceId());
    appendLE<UInt64>(header, column);
    appendLE<UInt16>(header, file.getPacks());
    appendLE<UInt8>(header, gram_size);
    appendLE(header, city_hash_double_hashing);
    appendLE(header, tidb_unicode_lower);
    return header;
}

UInt8 checkHeader(std::string_view data, const DMFile & file, ColId column)
{
    RUNTIME_CHECK(data.starts_with(magic));
    data.remove_prefix(magic.size());
    RUNTIME_CHECK(takeLE<UInt8>(data) == layout);
    RUNTIME_CHECK(takeLE<UInt8>(data) == flags);
    RUNTIME_CHECK(takeLE<UInt64>(data) == file.fileId());
    RUNTIME_CHECK(takeLE<UInt32>(data) == file.keyspaceId());
    RUNTIME_CHECK(takeLE<UInt64>(data) == static_cast<UInt64>(column));
    RUNTIME_CHECK(takeLE<UInt16>(data) == file.getPacks());
    const auto gram_size = takeLE<UInt8>(data);
    RUNTIME_CHECK(takeLE<UInt8>(data) == city_hash_double_hashing);
    RUNTIME_CHECK(takeLE<UInt8>(data) == tidb_unicode_lower);
    RUNTIME_CHECK(data.empty());
    return gram_size;
}

UInt64 payloadChecksum(const NGramBloomPayload & payload)
{
    SipHash hash;
    hash.update(payload.params.pack());
    hash.update(reinterpret_cast<const char *>(payload.bytes.data()), payload.bytes.size());
    return hash.get64();
}

UInt64 directoryChecksum(const String & header, std::string_view directory)
{
    SipHash hash;
    hash.update(header);
    hash.update(directory.data(), directory.size());
    return hash.get64();
}

constexpr size_t directorySize(size_t packs)
{
    return packs * (sizeof(UInt32) + sizeof(UInt8) + sizeof(UInt64)) + sizeof(UInt64);
}

static_assert(directorySize(max_packs) <= max_directory_bytes);

size_t framedSize(size_t bytes, const DMChecksumConfig & config)
{
    if (bytes == 0)
        return 0;
    return bytes + (1 + (bytes - 1) / config.getChecksumFrameLength()) * config.getChecksumHeaderLength();
}

// Read exactly the subfile range through the FileProvider (encryption and limiter
// included). A buffered reader can read unrequested neighbors in the merged file.
class SummaryReader
{
public:
    SummaryReader(
        RandomAccessFilePtr file_,
        const MergedSubFileInfo & info_,
        const DMChecksumConfig & config_,
        UInt64 * bytes_read_)
        : file(std::move(file_))
        , info(info_)
        , config(config_)
        , bytes_read(bytes_read_)
    {
        RUNTIME_CHECK(config.getChecksumFrameLength() > 0);
        RUNTIME_CHECK(info.size <= max_subfile_bytes);
        RUNTIME_CHECK(info.offset <= static_cast<UInt64>(std::numeric_limits<off_t>::max()) - info.size);
    }

    String readRange(size_t offset, size_t size) const
    {
        RUNTIME_CHECK(offset <= info.size && size <= info.size - offset);
        String data(size, '\0');
        size_t done = 0;
        while (done < size)
        {
            const auto n = file->pread(data.data() + done, size - done, info.offset + offset + done);
            if (n < 0 && errno == EINTR)
                continue;
            RUNTIME_CHECK(n > 0);
            done += n;
            ProfileEvents::increment(ProfileEvents::DMFileNGramBloomReadBytes, n);
            if (bytes_read)
                *bytes_read += n;
        }
        return data;
    }

    void unframe(String frames, char * destination, size_t size) const
    {
        if (size == 0)
            return;
        auto reader = ChecksumReadBufferBuilder::build(
            std::move(frames),
            file->getFileName(),
            config.getChecksumAlgorithm(),
            std::min(size, config.getChecksumFrameLength()));
        reader->readStrict(destination, size);
        RUNTIME_CHECK(reader->eof());
    }

    String readMetadata(size_t & offset, size_t size) const
    {
        const auto physical_size = framedSize(size, config);
        auto frames = readRange(offset, physical_size);
        offset += physical_size;
        String plaintext(size, '\0');
        unframe(std::move(frames), plaintext.data(), size);
        return plaintext;
    }

private:
    RandomAccessFilePtr file;
    const MergedSubFileInfo & info;
    const DMChecksumConfig & config;
    UInt64 * bytes_read;
};

struct SelectedPack
{
    size_t index;
    NGramBloomParameters params;
    UInt64 checksum;
    size_t offset;
    size_t physical_size;
};

bool readSummary(
    const DMFile & file,
    ColId column,
    const SummaryReader & reader,
    size_t file_size,
    const RSResults * candidates,
    UInt8 expected_gram_size,
    const NGramBloomPackVisitor & visit)
{
    size_t offset = 0;
    const auto header_bytes = reader.readMetadata(offset, header_size);
    // A DROP/ADD can change the gram size while immutable files still hold the previous definition.
    if (checkHeader(header_bytes, file, column) != expected_gram_size)
        return false;
    const auto & stats = file.getPackStats();
    const auto directory_size = directorySize(stats.size());
    RUNTIME_CHECK(directory_size <= max_directory_bytes);
    const auto directory = reader.readMetadata(offset, directory_size);
    const std::string_view directory_view = directory;
    auto contents = directory_view.substr(0, directory_view.size() - sizeof(UInt64));
    auto trailer = directory_view.substr(contents.size());
    RUNTIME_CHECK(takeLE<UInt64>(trailer) == directoryChecksum(header_bytes, contents));

    const auto & config = *file.getConfiguration();
    size_t payload_bytes = 0;
    std::vector<SelectedPack> selected;
    UInt32 max_bitmap_size = 0;
    for (size_t i = 0; i < stats.size(); ++i)
    {
        RUNTIME_CHECK(takeLE<UInt32>(contents) == stats[i].rows);
        const auto packed = takeLE<UInt8>(contents);
        const auto checksum = takeLE<UInt64>(contents);
        if (packed == 0)
        {
            RUNTIME_CHECK(checksum == 0);
            continue;
        }
        const auto params = NGramBloomParameters::unpack(packed);
        RUNTIME_CHECK(params.has_value() && params->logical_bytes <= max_payload_bytes - payload_bytes);
        payload_bytes += params->logical_bytes;
        const auto size = framedSize(params->logical_bytes, config);
        RUNTIME_CHECK(offset <= file_size && size <= file_size - offset);
        if (!candidates || (*candidates)[i].isUse())
        {
            selected.push_back({i, *params, checksum, offset, size});
            max_bitmap_size = std::max(max_bitmap_size, params->logical_bytes);
        }
        offset += size;
    }
    RUNTIME_CHECK(contents.empty() && offset == file_size);
    if (selected.empty())
        return false;

    // Reserve once so growing from a folded bitmap never needs a second allocation.
    NGramBloomPayload payload;
    payload.bytes.reserve(max_bitmap_size);

    // Coalesce only contiguous physical ranges belonging to surviving packs.
    for (size_t i = 0; i < selected.size();)
    {
        const auto start_offset = selected[i].offset;
        size_t size = selected[i].physical_size;
        size_t end = i + 1;
        while (end < selected.size() && selected[end].offset == start_offset + size
               && size + selected[end].physical_size <= coalesced_read_bytes)
            size += selected[end++].physical_size;
        auto range = reader.readRange(start_offset, size);
        for (; i < end; ++i)
        {
            const auto & entry = selected[i];
            payload.params = entry.params;
            payload.bytes.resize(entry.params.logical_bytes);
            reader.unframe(
                range.substr(entry.offset - start_offset, entry.physical_size),
                reinterpret_cast<char *>(payload.bytes.data()),
                payload.bytes.size());
            RUNTIME_CHECK(payloadChecksum(payload) == entry.checksum && payload.isValid());
            visit(entry.index, payload);
        }
    }
    return true;
}
} // namespace

void DMFileWriter::addNGramBloomPack(ColId col_id, const IColumn & column)
{
    const auto it = ngram_indexes.find(col_id);
    if (it == ngram_indexes.end())
        return;
    auto & index = it->second;
    if (index.packs.size() == max_packs)
    {
        ngram_indexes.erase(it);
        return;
    }

    auto & pack = index.packs.emplace_back();
    if (index.retained_bytes == max_payload_bytes)
        return;
    // Check row lengths before hashing so even a low-entropy pack that never
    // saturates the bitmap costs only a size scan when it exceeds the budget.
    auto remaining = options.ngram_bloom_max_pack_input_bytes;
    for (size_t row = 0; row < column.size(); ++row)
    {
        if (column.isNullAt(row))
            continue;
        const auto bytes = column.getDataAt(row).size;
        if (bytes > remaining || bytes > NGramBloomFilter::MaxValueBytes)
            return;
        remaining -= bytes;
    }

    NGramBloomFilter scratch(index.gram_size, options.ngram_bloom_hash_count);
    for (size_t row = 0; row < column.size() && scratch.covered; ++row)
        if (!column.isNullAt(row))
            scratch.add(column.getDataAt(row).toStringView());
    if (!scratch.covered)
        return;

    auto payload = NGramBloomPayload::encode(scratch);
    const auto & config = *dmfile->getConfiguration();
    const auto physical_bytes = framedSize(payload.bytes.size(), config);
    // Reserve on-disk space for every representable pack descriptor. A later
    // uncovered pack must not invalidate a previously accepted prefix.
    const auto max_metadata_bytes = framedSize(header_size, config) + framedSize(directorySize(max_packs), config);
    if (payload.bytes.capacity() > max_payload_bytes - index.retained_bytes
        || max_metadata_bytes + index.framed_payload_bytes + physical_bytes > max_subfile_bytes)
        return;
    index.retained_bytes += payload.bytes.capacity();
    index.framed_payload_bytes += physical_bytes;
    pack = std::move(payload);
}

void DMFileWriter::writeNGramBloomFilters()
{
    auto & meta = static_cast<DMFileMetaV2 &>(*dmfile->meta);
    for (const auto & [col_id, index] : ngram_indexes)
    {
        if (index.retained_bytes == 0)
            continue;
        const auto & stats = dmfile->getPackStats();
        RUNTIME_CHECK(index.packs.size() == stats.size());
        const auto & config = *dmfile->getConfiguration();
        RUNTIME_CHECK(config.getChecksumFrameLength() > 0);
        const auto header = makeHeader(*dmfile, col_id, index.gram_size);
        String directory;
        directory.reserve(directorySize(stats.size()));
        for (size_t i = 0; i < stats.size(); ++i)
        {
            const auto & payload = index.packs[i];
            appendLE<UInt32>(directory, stats[i].rows);
            appendLE<UInt8>(directory, payload.bytes.empty() ? 0 : payload.params.pack());
            appendLE<UInt64>(directory, payload.bytes.empty() ? 0 : payloadChecksum(payload));
        }
        appendLE(directory, directoryChecksum(header, directory));
        const auto size
            = framedSize(header.size(), config) + framedSize(directory.size(), config) + index.framed_payload_bytes;
        RUNTIME_CHECK(size <= max_subfile_bytes);

        meta.checkMergedFile(merged_file, file_provider, write_limiter);
        // Each segment starts a new checksum frame, while the merged file's
        // buffer combines their physical writes, including one-byte bitmaps.
        auto & out = *merged_file.buffer;
        const auto start = out.count();
        const auto write_segment = [&](std::string_view data) {
            writeChecksumFrames(out, config.getChecksumAlgorithm(), config.getChecksumFrameLength(), data);
        };
        write_segment(header);
        write_segment(directory);
        for (const auto & payload : index.packs)
        {
            if (!payload.bytes.empty())
                write_segment({reinterpret_cast<const char *>(payload.bytes.data()), payload.bytes.size()});
        }
        RUNTIME_CHECK(out.count() - start == size);
        const auto name = indexFileName(col_id);
        meta.merged_sub_file_infos.emplace(
            name,
            MergedSubFileInfo{name, merged_file.file_info.number, merged_file.file_info.size, size});
        merged_file.file_info.size += size;
        meta.getColumnStats().at(col_id).serialized_bytes += size;
    }
}

bool DMFile::readNGramBloomFilter(
    ColId col_id,
    UInt8 expected_gram_size,
    const FileProviderPtr & file_provider,
    const ReadLimiterPtr & read_limiter,
    const NGramBloomPackVisitor & visit,
    const RSResults * candidates,
    UInt64 * bytes_read,
    bool * skipped_for_cost) const
{
    if (skipped_for_cost)
        *skipped_for_cost = false;
    // NGram Bloom summaries belong to local classic DMFiles. Disaggregated S3
    // files and files beyond the pack-count field take the ordinary read path.
    const auto & config = getConfiguration();
    if (!isSupportedNGramBloomGramSize(expected_gram_size) || !useMetaV2() || !config
        || config->getChecksumAlgorithm() == ChecksumAlgo::None || config->getChecksumFrameLength() == 0
        || !isColumnExist(col_id) || S3::S3FilenameView::fromKeyWithPrefix(parentPath()).isValid()
        || getPacks() > max_packs)
        return false;
    if (candidates
        && (candidates->size() != getPacks()
            || std::none_of(candidates->begin(), candidates->end(), [](const auto & pack) { return pack.isUse(); })))
        return false;
    const auto & file_meta = static_cast<const DMFileMetaV2 &>(*meta);
    const auto it = file_meta.merged_sub_file_infos.find(indexFileName(col_id));
    if (it == file_meta.merged_sub_file_infos.end())
        return false;

    try
    {
        // Compare the unavoidable index I/O with one average compressed data pack.
        // The directory is known before opening the file. The bitmap size is known only after reading it.
        if (skipped_for_cost && getPacks() > 1)
        {
            const auto data_bytes = getColumnStat(col_id).data_bytes;
            const auto metadata_bytes
                = framedSize(header_size, *config) + framedSize(directorySize(getPacks()), *config);
            if (data_bytes > 0 && metadata_bytes * static_cast<UInt64>(getPacks()) >= data_bytes)
            {
                *skipped_for_cost = true;
                return false;
            }
        }
        const auto & info = it->second;
        auto file = file_provider->newRandomAccessFile(
            file_meta.mergedPath(info.number),
            file_meta.encryptionMergedPath(info.number),
            read_limiter);
        SummaryReader reader(std::move(file), info, *config, bytes_read);
        return readSummary(*this, col_id, reader, info.size, candidates, expected_gram_size, visit);
    }
    catch (...)
    {
        tryLogCurrentException(log, fmt::format("Ignoring ngram Bloom filter for file {} column {}", fileId(), col_id));
        return false;
    }
}
} // namespace DB::DM
