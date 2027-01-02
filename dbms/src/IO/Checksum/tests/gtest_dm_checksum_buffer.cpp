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

#include <Common/Logger.h>
#include <IO/BaseFile/PosixRandomAccessFile.h>
#include <IO/BaseFile/PosixWritableFile.h>
#include <IO/BaseFile/RateLimiter.h>
#include <IO/Checksum/ChecksumBuffer.h>
#include <IO/Compression/CompressedReadBuffer.h>
#include <IO/Compression/CompressedWriteBuffer.h>
#include <IO/Encryption/MockKeyManager.h>
#include <IO/FileProvider/ChecksumWriteBufferBuilder.h>
#include <IO/FileProvider/CompressedReadBufferFromFileBuilder.h>
#include <Poco/File.h>
#include <Poco/TemporaryFile.h>
#include <Storages/DeltaMerge/DMChecksumConfig.h>
#include <Storages/Page/PageUtil.h>
#include <TestUtils/TiFlashTestBasic.h>
#include <fmt/format.h>
#include <unistd.h>

#include <ext/scope_guard.h>
#include <fstream>
#include <random>

namespace DB::tests
{

namespace
{
std::random_device dev; // NOLINT(cert-err58-cpp)
uint64_t seed = dev(); // NOLINT(cert-err58-cpp)
std::mt19937_64 eng(seed); // NOLINT(cert-err58-cpp)

std::pair<std::vector<char>, uint64_t> randomData(size_t size)
{
    std::vector<char> data(size);
    std::uniform_int_distribution<UInt8> dist{};
    for (auto & i : data)
    {
        i = dist(eng);
    }
    return {data, size};
}

// seek offset, whence, read length, update offset
std::tuple<off_t, int, size_t, off_t> randomOperation(size_t size, off_t current)
{
    std::uniform_int_distribution<off_t> dist{};
    int whence = dist(eng) & 1 ? SEEK_CUR : SEEK_SET;
    off_t offset;
    size_t length;
    off_t update;
    if (whence == SEEK_SET)
    {
        std::uniform_int_distribution<off_t> pos{0, static_cast<off_t>(size)};
        offset = pos(eng);
        update = offset;
        std::uniform_int_distribution<off_t> len{0, static_cast<off_t>(size) - update};
        length = len(eng);
    }
    else
    {
        std::uniform_int_distribution<off_t> delta{-current, static_cast<off_t>(size) - current};
        offset = delta(eng);
        update = current + offset;
        std::uniform_int_distribution<off_t> len{0, static_cast<off_t>(size) - update};
        length = len(eng);
    }

    return {offset, whence, length, update};
}

constexpr char CHECKSUM_BUFFER_TEST_PATH[] = "/tmp/tiflash_checksum_gtest";

auto prepareIO()
{
    auto rate_limiter = std::make_shared<DB::IORateLimiter>();
    auto key_manager = std::make_shared<DB::MockKeyManager>();
    auto file_provider = std::make_shared<DB::FileProvider>(key_manager, true);
    return std::make_pair(std::move(rate_limiter), std::move(file_provider));
}

} // namespace

TEST(ChecksumBuffer, BatchIndependentFrames)
{
    class CountingFile : public PosixWritableFile
    {
    public:
        using PosixWritableFile::PosixWritableFile;
        ssize_t write(char * buf, size_t size) override
        {
            ++writes;
            return PosixWritableFile::write(buf, size);
        }

        size_t writes = 0;
    };

    class CountingBuffer final : public WriteBufferFromWritableFile
    {
    public:
        using WriteBufferFromWritableFile::WriteBufferFromWritableFile;
        size_t flushes = 0;

    protected:
        void nextImpl() override
        {
            // A single flush may retry write() after a short write or EINTR.
            WriteBufferFromWritableFile::nextImpl();
            ++flushes;
        }
    };

    constexpr size_t frame_size = 64;
    constexpr size_t io_buffer_size = 4096;
    // Header, a directory spanning many frames, and one-byte all-NULL pack bitmaps.
    std::vector<String> segments{String(35, 'h'), String(13 * 1024 + 8, 'd')};
    segments.resize(1026, String(1, '\0'));

    for (const auto algo :
         {ChecksumAlgo::None, ChecksumAlgo::CRC32, ChecksumAlgo::CRC64, ChecksumAlgo::City128, ChecksumAlgo::XXH3})
    {
        SCOPED_TRACE(static_cast<UInt64>(algo));
        Poco::TemporaryFile reference_path;
        Poco::TemporaryFile batched_path;
        auto reference_file = std::make_shared<CountingFile>(reference_path.path(), true, -1, 0600);
        auto batched_file = std::make_shared<PosixWritableFile>(batched_path.path(), true, -1, 0600);
        auto reference_out = std::make_unique<WriteBufferFromWritableFile>(reference_file);
        auto reference = ChecksumWriteBufferBuilder::build(reference_out, algo, frame_size);
        CountingBuffer batched(batched_file, io_buffer_size);

        for (const auto & segment : segments)
        {
            reference->write(segment.data(), segment.size());
            reference->next();
            writeChecksumFrames(batched, algo, frame_size, segment);
        }
        batched.next();
        ASSERT_EQ(batched.count(), reference->getMaterializedBytes());
        EXPECT_GE(reference_file->writes, segments.size());
        EXPECT_EQ(batched.flushes, (batched.count() + io_buffer_size - 1) / io_buffer_size);
        auto contents = [](const String & path) {
            std::ifstream in(path, std::ios::binary);
            return String(std::istreambuf_iterator<char>(in), {});
        };
        EXPECT_EQ(contents(reference_path.path()), contents(batched_path.path()));
    }
}

#define TEST_STREAM(ALGO)                 \
    TEST(ChecksumBuffer##ALGO, Streaming) \
    {                                     \
        runStreamingTest<Digest::ALGO>(); \
    } // NOLINT(cert-err58-cpp)

template <class D>
void runStreamingTest()
{
    const std::string filename = fmt::format(
        "{}_{}_{}",
        CHECKSUM_BUFFER_TEST_PATH,
        ::testing::UnitTest::GetInstance()->current_test_info()->test_case_name(),
        ::testing::UnitTest::GetInstance()->current_test_info()->name());
    for (auto size = 1; size <= 1024 * 1024; size <<= 1)
    {
        auto [data, seed] = randomData(size);
        {
            auto writable_file_ptr = std::make_shared<PosixWritableFile>(filename, true, -1, 0755);
            auto buffer = DB::FramedChecksumWriteBuffer<D>(writable_file_ptr);
            buffer.write(data.data(), data.size());
        }

        {
            auto readable_file_ptr = std::make_shared<PosixRandomAccessFile>(filename, -1);
            auto buffer = DB::FramedChecksumReadBuffer<D>(readable_file_ptr);
            auto cmp = std::vector<char>(size);
            ASSERT_EQ(buffer.read(cmp.data(), size), size) << "random seed: " << seed << std::endl;
            ASSERT_EQ(data, cmp) << "random seed: " << seed << std::endl;
        }
    }
    Poco::File file{filename};
    file.remove();
}

TEST_STREAM(None)
TEST_STREAM(CRC32)
TEST_STREAM(CRC64)
TEST_STREAM(City128)
TEST_STREAM(XXH3)

#define TEST_SEEK(ALGO)                 \
    TEST(ChecksumBuffer##ALGO, Seeking) \
    {                                   \
        runSeekingTest<Digest::ALGO>(); \
    } // NOLINT(cert-err58-cpp)

template <class D>
void runSeekingTest()
{
    const std::string filename = fmt::format(
        "{}_{}_{}",
        CHECKSUM_BUFFER_TEST_PATH,
        ::testing::UnitTest::GetInstance()->current_test_info()->test_case_name(),
        ::testing::UnitTest::GetInstance()->current_test_info()->name());
    for (auto size = 1024; size <= 256 * 1024; size <<= 1)
    {
        auto [data, seed] = randomData(size);
        {
            auto writable_file_ptr = std::make_shared<PosixWritableFile>(filename, true, -1, 0755);
            auto buffer = DB::FramedChecksumWriteBuffer<D>(writable_file_ptr);
            buffer.write(data.data(), data.size());
        }
        {
            auto readable_file_ptr = std::make_shared<PosixRandomAccessFile>(filename, -1);
            auto buffer = DB::FramedChecksumReadBuffer<D>(readable_file_ptr);
            off_t current = 0;
            for (auto i = 0; i < 1024; ++i)
            {
                auto [offset, whence, length, next] = randomOperation(size, current);
                current = next;
                auto ret = buffer.seek(offset, whence);
                ASSERT_GE(ret, 0);
                ASSERT_EQ(current, buffer.getPositionInFile());
                std::vector<char> data_slice(length);
                std::vector<char> file_slice(length);
                std::copy(
                    data.begin() + current,
                    data.begin() + current + static_cast<off_t>(length),
                    data_slice.begin());
                buffer.read(file_slice.data(), length);
                ASSERT_EQ(data_slice, file_slice)
                    << "seed: " << seed << "size: " << size << ", whence: " << whence << ", off: " << offset
                    << ", pos: " << current << ", length: " << length << std::endl;
                current += static_cast<off_t>(length);
                ASSERT_EQ(current, buffer.getPositionInFile());
            }
        };
    }
    Poco::File file{filename};
    file.remove();
}

TEST_SEEK(None)
TEST_SEEK(CRC32)
TEST_SEEK(CRC64)
TEST_SEEK(City128)
TEST_SEEK(XXH3)

template <class D>
void runReadBigTest()
{
    const std::string filename = fmt::format(
        "{}_{}_{}",
        CHECKSUM_BUFFER_TEST_PATH,
        ::testing::UnitTest::GetInstance()->current_test_info()->test_case_name(),
        ::testing::UnitTest::GetInstance()->current_test_info()->name());
    auto [limiter, provider] = prepareIO();
    size_t size = 1024 * 1024 * 4;
    auto [data, seed] = randomData(size);
    auto compare = data;
    {
        auto file
            = provider
                  ->newWritableFile(filename, {"/tmp/test.enc", "test.enc"}, true, true, limiter->getWriteLimiter());
        auto buffer = FramedChecksumWriteBuffer<D>(file);
        buffer.write(data.data(), data.size());
    }
    {
        auto file = provider->newRandomAccessFile(filename, {"/tmp/test.enc", "test.enc"}, limiter->getReadLimiter());
        auto buffer = FramedChecksumReadBuffer<D>(file);
        buffer.readBig(compare.data(), compare.size());
        ASSERT_EQ(std::memcmp(compare.data(), data.data(), data.size()), 0) << "seed: " << seed;
    }

    for (size_t i = 1; i <= data.size() / 2; i <<= 1)
    {
        auto file = provider->newRandomAccessFile(filename, {"/tmp/test.enc", "test.enc"}, limiter->getReadLimiter());
        auto buffer = FramedChecksumReadBuffer<D>(file);
        auto ret = buffer.seek(static_cast<ssize_t>(i));
        ASSERT_GE(ret, 0);
        buffer.readBig(compare.data(), i);
        ASSERT_EQ(std::memcmp(compare.data(), data.data() + i, i), 0) << "seed: " << seed;
    }
    Poco::File file{filename};
    file.remove();
}

#define TEST_BIG_READING(ALGO)              \
    TEST(ChecksumBuffer##ALGO, BigReading)  \
    {                                       \
        runReadBigTest<DB::Digest::ALGO>(); \
    } // NOLINT(cert-err58-cpp)

TEST_BIG_READING(None)
TEST_BIG_READING(CRC32)
TEST_BIG_READING(CRC64)
TEST_BIG_READING(City128)
TEST_BIG_READING(XXH3)

template <ChecksumAlgo D>
void runStackingTest()
{
    const std::string filename = fmt::format(
        "{}_{}_{}",
        CHECKSUM_BUFFER_TEST_PATH,
        ::testing::UnitTest::GetInstance()->current_test_info()->test_case_name(),
        ::testing::UnitTest::GetInstance()->current_test_info()->name());
    auto [limiter, provider] = prepareIO();
    auto config = DM::DMChecksumConfig{{}, TIFLASH_DEFAULT_CHECKSUM_FRAME_SIZE, D};
    for (auto size = 1024; size <= 4096 * 1024; size <<= 1)
    {
        auto [data, seed] = randomData(size);
        {
            auto buffer = ChecksumWriteBufferBuilder::build(
                true,
                provider,
                filename,
                {"/tmp/test.enc", "test.enc"},
                true,
                limiter->getReadLimiter(),
                config.getChecksumAlgorithm(),
                config.getChecksumFrameLength());
            auto compression_buffer = CompressedWriteBuffer<false>(*buffer);
            compression_buffer.write(data.data(), data.size());
        }
        {
            auto buffer = CompressedReadBufferFromFileBuilder::build(
                provider,
                filename,
                {"/tmp/test.enc", "test.enc"},
                config.getChecksumFrameLength(),
                limiter->getReadLimiter(),
                config.getChecksumAlgorithm(),
                config.getChecksumFrameLength());
            auto cmp = std::vector<char>(size);
            ASSERT_EQ(buffer->read(cmp.data(), size), size) << "random seed: " << seed << std::endl;
            ASSERT_EQ(data, cmp) << "random seed: " << seed << std::endl;
        }
    }
    Poco::File file{filename};
    file.remove();
}

#define TEST_STACKING(ALGO)                    \
    TEST(DMChecksumBuffer##ALGO, Stacking)     \
    {                                          \
        runStackingTest<ChecksumAlgo::ALGO>(); \
    } // NOLINT(cert-err58-cpp)

TEST_STACKING(None)
TEST_STACKING(CRC32)
TEST_STACKING(CRC64)
TEST_STACKING(City128)
TEST_STACKING(XXH3)


template <ChecksumAlgo D>
void runStackedSeekingTest()
{
    const std::string filename = fmt::format(
        "{}_{}_{}",
        CHECKSUM_BUFFER_TEST_PATH,
        ::testing::UnitTest::GetInstance()->current_test_info()->test_case_name(),
        ::testing::UnitTest::GetInstance()->current_test_info()->name());
    auto local_engine = std::mt19937_64{seed};
    auto [limiter, provider] = prepareIO();
    auto config = DM::DMChecksumConfig{{}, TIFLASH_DEFAULT_CHECKSUM_FRAME_SIZE, D};
    size_t size = 1024 * 1024 * 4;
    std::vector<std::tuple<std::vector<char>, size_t, size_t>> slices;
    auto [data, seed] = randomData(size);
    {
        auto buffer = ChecksumWriteBufferBuilder::build(
            true,
            provider,
            filename,
            {"/tmp/test.enc", "test.enc"},
            true,
            limiter->getWriteLimiter(),
            config.getChecksumAlgorithm(),
            config.getChecksumFrameLength());
        auto compression_buffer = CompressedWriteBuffer<false>(*buffer);
        size_t acc = 0;
        for (size_t length = 1; acc + length <= size; acc += length, length <<= 1)
        {
            std::vector<char> slice;
            slice.resize(length);
            std::copy(data.begin() + acc, data.begin() + acc + length, slice.begin());
            if (local_engine() & 1)
            {
                compression_buffer.next();
            }
            auto x = buffer->count(); // compressed position
            auto y = compression_buffer.offset(); // uncompressed position
            compression_buffer.write(slice.data(), slice.size());
            slices.emplace_back(std::move(slice), x, y);
        }
    }
    {
        auto buffer = CompressedReadBufferFromFileBuilder::build(
            provider,
            filename,
            {"/tmp/test.enc", "test.enc"},
            config.getChecksumFrameLength(),
            limiter->getReadLimiter(),
            config.getChecksumAlgorithm(),
            config.getChecksumFrameLength());
        std::shuffle(slices.begin(), slices.end(), local_engine);
        for (const auto & [x, y, z] : slices)
        {
            buffer->seek(y, z);
            auto cmp = std::vector<char>(x.size());
            ASSERT_EQ(buffer->read(cmp.data(), cmp.size()), cmp.size()) << "random seed: " << seed << std::endl;
            ASSERT_EQ(x, cmp) << "random seed: " << seed << std::endl;
        }
    }
    Poco::File file{filename};
    file.remove();
}

#define TEST_STACKED_SEEKING(ALGO)                       \
    TEST(DMChecksumBuffer##ALGO, StackedSeeking)         \
    {                                                    \
        runStackedSeekingTest<DB::ChecksumAlgo::ALGO>(); \
    } // NOLINT(cert-err58-cpp)

TEST_STACKED_SEEKING(None)
TEST_STACKED_SEEKING(CRC32)
TEST_STACKED_SEEKING(CRC64)
TEST_STACKED_SEEKING(City128)
TEST_STACKED_SEEKING(XXH3)

std::string makeUniqueCompressedSeekTestPath()
{
    const auto * test_info = ::testing::UnitTest::GetInstance()->current_test_info();
    return fmt::format(
        "/tmp/tiflash_compressed_seek_test_{}_{}_{}.dat",
        test_info->test_case_name(),
        test_info->name(),
        ::getpid());
}

template <ChecksumAlgo D>
void runCompressedSeekableReaderBufferTest()
try
{
    auto log = Logger::get();
    // Create a unique temporary file path to avoid conflicts in parallel tests
    const auto temp_file_path = makeUniqueCompressedSeekTestPath();
    SCOPE_EXIT({
        Poco::File file(temp_file_path);
        if (file.exists())
            file.remove();
    });
    // Test data - create multiple blocks with different patterns
    std::vector<std::string> test_blocks;

    test_blocks = {
        std::string(1500, 'A') + "BLOCK0_END",
        std::string(800, 'B') + "BLOCK1_END",
        "", // Block 2 is empty
        "", // Block 3 is empty
    };

    std::vector<size_t> block_compressed_offsets;
    std::vector<size_t> block_decompressed_sizes;

    auto [limiter, provider] = prepareIO();
    auto config = DM::DMChecksumConfig{{}, TIFLASH_DEFAULT_CHECKSUM_FRAME_SIZE, D};

    // Write compressed data to file
    {
        auto plain_file = ChecksumWriteBufferBuilder::build(
            true,
            provider,
            temp_file_path,
            EncryptionPath(temp_file_path, temp_file_path),
            false,
            limiter->getWriteLimiter(),
            config.getChecksumAlgorithm(),
            config.getChecksumFrameLength(),
            /*flags*/
            -1,
            /*mode*/ 0666,
            1048576);
        auto compressed_buf
            = CompressedWriteBuffer<>::build(*plain_file, CompressionSettings(CompressionMethod::LZ4), false);

        for (const auto & block_data : test_blocks)
        {
            // Record the compressed file offset before writing this block
            block_compressed_offsets.push_back(plain_file->count());
            block_decompressed_sizes.push_back(block_data.size());

            // Write the block data
            compressed_buf->write(block_data.data(), block_data.size());
            compressed_buf->next(); // Force compression of this block
        }
    }

    LOG_INFO(log, "Created compressed file with {} blocks", test_blocks.size());
    for (size_t i = 0; i < block_compressed_offsets.size(); ++i)
    {
        LOG_INFO(
            log,
            "Block {}: compressed_offset={}, decompressed_size={}",
            i,
            block_compressed_offsets[i],
            block_decompressed_sizes[i]);
    }


    auto compressed_in = CompressedReadBufferFromFileBuilder::build(
        provider,
        temp_file_path,
        EncryptionPath(temp_file_path, temp_file_path),
        config.getChecksumFrameLength(),
        limiter->getReadLimiter(),
        config.getChecksumAlgorithm(),
        config.getChecksumFrameLength());

    // 1. Check seek + read
    for (size_t i = 0; i < test_blocks.size(); ++i)
    {
        // Seek to the start of each block
        LOG_INFO(log, "Seeking to block {} at offset {}", i, block_compressed_offsets[i]);
        compressed_in->seek(block_compressed_offsets[i], 0);

        // Read the data
        std::string read_data;
        read_data.resize(block_decompressed_sizes[i]);
        compressed_in->readBig(read_data.data(), block_decompressed_sizes[i]);

        // Verify the data matches
        ASSERT_EQ(read_data, test_blocks[i]) << "Block " << i << " data mismatch";
    }

    // Seek in inverse order to test seek again
    for (size_t i = 0; i < test_blocks.size(); ++i)
    {
        assert(i + 1 <= test_blocks.size());
        const size_t target_block = test_blocks.size() - i - 1;
        compressed_in->seek(block_compressed_offsets[target_block], 0);
        std::string read_data;
        read_data.resize(block_decompressed_sizes[target_block]);
        size_t num_read = compressed_in->readBig(read_data.data(), test_blocks[target_block].size());
        ASSERT_EQ(num_read, test_blocks[target_block].size());
        read_data.resize(num_read);
        ASSERT_EQ(read_data, test_blocks[target_block])
            << "Block " << target_block << " data mismatch after seek again";
    }
}
CATCH

#define TEST_COMPRESSEDSEEKABLE(ALGO)                                \
    TEST(DMChecksumBuffer##ALGO, CompressedSeekable)                 \
    {                                                                \
        runCompressedSeekableReaderBufferTest<ChecksumAlgo::ALGO>(); \
    } // NOLINT(cert-err58-cpp)

TEST_COMPRESSEDSEEKABLE(None)
TEST_COMPRESSEDSEEKABLE(CRC32)
TEST_COMPRESSEDSEEKABLE(CRC64)
TEST_COMPRESSEDSEEKABLE(City128)
TEST_COMPRESSEDSEEKABLE(XXH3)

template <ChecksumAlgo D>
void runEmptyCompressedSeekableReaderBufferTest()
{
    auto config = DM::DMChecksumConfig{{}, TIFLASH_DEFAULT_CHECKSUM_FRAME_SIZE, D};
    auto compressed_in = CompressedReadBufferFromFileBuilder::build(
        String{},
        "empty-compressed-buffer",
        config.getChecksumAlgorithm(),
        config.getChecksumFrameLength());

    compressed_in->seek(0, 0);
}

#define TEST_EMPTY_COMPRESSEDSEEKABLE(ALGO)                               \
    TEST(DMChecksumBuffer##ALGO, EmptyCompressedSeekable)                 \
    {                                                                     \
        runEmptyCompressedSeekableReaderBufferTest<ChecksumAlgo::ALGO>(); \
    } // NOLINT(cert-err58-cpp)

TEST_EMPTY_COMPRESSEDSEEKABLE(None)
TEST_EMPTY_COMPRESSEDSEEKABLE(CRC32)
TEST_EMPTY_COMPRESSEDSEEKABLE(CRC64)
TEST_EMPTY_COMPRESSEDSEEKABLE(City128)
TEST_EMPTY_COMPRESSEDSEEKABLE(XXH3)

} // namespace DB::tests
